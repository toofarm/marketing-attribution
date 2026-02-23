"""
Google Ads pipeline: daily extract from Google Ads API, validate, load into raw.google_ads_insights.
Runs at 2AM UTC. Uses (ingestion_date, date, campaign_id) as primary key; conflicts are skipped.
"""

import logging
import os
import subprocess
import sys
import pendulum
from airflow.sdk import dag, task, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]
from typing import Optional
from src.dbt import dbt_run, dbt_test

# Allow importing from airflow/src when DAG runs (workspace mounted at /workspace)
if "/workspace/airflow" not in sys.path:
    sys.path.insert(0, "/workspace/airflow")

from src.validation import (
    validate_google_ads_campaign_row,
    validate_google_ads_campaign_row_date_range,
)

LOG = logging.getLogger(__name__)

# GAQL: campaign performance for a single day; cost_micros = spend * 1e6
GOOGLE_ADS_QUERY_FIELDS = (
    "campaign.id, campaign.name, segments.date, "
    "metrics.impressions, metrics.clicks, metrics.cost_micros"
)


def _on_failure_email(context: dict) -> None:
    """On-failure callback: log and optionally send email when SMTP is configured."""
    task_instance = context.get("task_instance")
    exception = context.get("exception")
    dag_id = context.get("dag", {}).get("dag_id", "?") if context.get("dag") else "?"
    task_id = (task_instance.task_id if task_instance else None) or context.get(
        "task", {}
    ).get("task_id", "?")
    logical_date = context.get("logical_date")
    msg = (
        f"Google Ads pipeline failed: dag_id={dag_id}, task_id={task_id}, "
        f"logical_date={logical_date}, exception={exception!r}"
    )
    LOG.error(msg)
    smtp_host = os.environ.get("SMTP_HOST")
    if smtp_host:
        LOG.info("SMTP configured (%s); email dispatch can be added here", smtp_host)


def _row_from_google_ads_row(ga_row: object) -> dict:
    """Build a dict matching GoogleAdsCampaignRow from a GoogleAdsRow protobuf."""
    # GoogleAdsRow has campaign, segments, metrics as nested objects
    campaign = getattr(ga_row, "campaign", None) or {}
    segments = getattr(ga_row, "segments", None) or {}
    metrics = getattr(ga_row, "metrics", None) or {}
    return {
        "campaign": {
            "id": str(getattr(campaign, "id", "") or ""),
            "name": str(getattr(campaign, "name", "") or ""),
        },
        "segments": {
            "date": str(getattr(segments, "date", "") or ""),
        },
        "metrics": {
            "impressions": int(getattr(metrics, "impressions", 0) or 0),
            "clicks": int(getattr(metrics, "clicks", 0) or 0),
            "cost_micros": int(getattr(metrics, "cost_micros", 0) or 0),
        },
    }


@dag(
    dag_id="google_ads_pipeline",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["google", "ingestion"],
    default_args={
        "on_failure_callback": _on_failure_email,
    },
)
def google_ads_pipeline():
    @task.python(task_id="extract")
    def extract(
        data_interval_start: Optional[pendulum.DateTime] = None,
        logical_date: Optional[pendulum.DateTime] = None,
    ) -> list[dict]:
        """Fetch previous day's campaign insights from Google Ads API. Fails on empty or API error."""
        logical_date = logical_date or data_interval_start
        if not logical_date:
            raise RuntimeError("Could not get logical_date from context")
        if hasattr(logical_date, "subtract"):
            data_date = logical_date.subtract(days=1)
        else:
            from datetime import timedelta

            data_date = logical_date - timedelta(days=1)
        data_date_str = data_date.strftime("%Y-%m-%d")

        customer_id = (
            os.environ.get("GOOGLE_ADS_CUSTOMER_ID", "").strip().replace("-", "")
        )
        developer_token = os.environ.get("GOOGLE_ADS_DEVELOPER_TOKEN")
        client_id = os.environ.get("GOOGLE_ADS_CLIENT_ID")
        client_secret = os.environ.get("GOOGLE_ADS_CLIENT_SECRET")
        refresh_token = os.environ.get("GOOGLE_ADS_REFRESH_TOKEN")

        if not customer_id or not developer_token:
            raise RuntimeError(
                "GOOGLE_ADS_CUSTOMER_ID and GOOGLE_ADS_DEVELOPER_TOKEN must be set"
            )
        if not all([client_id, client_secret, refresh_token]):
            raise RuntimeError(
                "GOOGLE_ADS_CLIENT_ID, GOOGLE_ADS_CLIENT_SECRET, and GOOGLE_ADS_REFRESH_TOKEN must be set"
            )

        config = {
            "developer_token": developer_token,
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
        }
        from google.ads.googleads.client import GoogleAdsClient  # type: ignore[import-untyped]

        client = GoogleAdsClient.load_from_dict(config)
        ga_service = client.get_service("GoogleAdsService")
        query = (
            f"SELECT {GOOGLE_ADS_QUERY_FIELDS} "
            f"FROM campaign "
            f"WHERE segments.date = '{data_date_str}'"
        )
        rows: list[dict] = []
        try:
            response = ga_service.search_stream(customer_id=customer_id, query=query)
            for batch in response:
                for ga_row in batch.results:
                    rows.append(_row_from_google_ads_row(ga_row))
        except Exception as e:
            raise RuntimeError(f"Google Ads API request failed: {e!r}") from e

        if not rows:
            raise ValueError("Google Ads API returned empty data")

        return rows

    @task.python(task_id="validate")
    def validate(rows: list[dict] | None = None) -> list[dict]:
        """Validate each row (required fields, non-negative metrics, date range). Fail loudly on invalid."""
        if not rows:
            raise ValueError("Validate received empty rows")
        ctx = get_current_context()
        logical_date = ctx.get("logical_date") or ctx.get("data_interval_start")
        if not logical_date:
            raise RuntimeError("Could not get logical_date from context")
        if hasattr(logical_date, "subtract"):
            data_date = logical_date.subtract(days=1)
        else:
            from datetime import timedelta

            data_date = logical_date - timedelta(days=1)
        requested_date_str = data_date.strftime("%Y-%m-%d")

        for i, row in enumerate(rows):
            if not validate_google_ads_campaign_row(row):  # type: ignore[arg-type]
                raise ValueError(f"Validation failed for row index {i}: {row!r}")
            if not validate_google_ads_campaign_row_date_range(
                row, requested_date_str  # type: ignore[arg-type]
            ):
                raise ValueError(
                    f"Row index {i} date {row.get('segments', {}).get('date')!r} "
                    f"does not match requested date {requested_date_str!r}"
                )
        return rows

    @task.python(task_id="load")
    def load(
        rows: list[dict] | None = None,
        logical_date: Optional[pendulum.DateTime] = None,
        data_interval_start: Optional[pendulum.DateTime] = None,
        conn_id: str = "marketing_postgres",
    ) -> int:
        """Insert into raw.google_ads_insights; skip on conflict (ingestion_date, date, campaign_id)."""
        from psycopg2.extras import Json  # type: ignore[import-untyped]

        if not rows:
            raise ValueError("Load received empty rows")
        logical_date = logical_date or data_interval_start
        if not logical_date:
            raise RuntimeError("Could not get logical_date from context")
        ingestion_date = (
            logical_date.strftime("%Y-%m-%d")
            if hasattr(logical_date, "strftime")
            else str(logical_date)[:10]
        )
        conn = PostgresHook(conn_id=conn_id).get_conn()
        sql = """
            INSERT INTO raw.google_ads_insights (
                ingestion_date, date, campaign_id, campaign_name,
                impressions, clicks, spend, payload
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ingestion_date, date, campaign_id) DO NOTHING
        """
        inserted = 0
        try:
            with conn.cursor() as cur:
                for row in rows:
                    campaign = row.get("campaign", {})
                    segments = row.get("segments", {})
                    metrics = row.get("metrics", {})
                    cost_micros = metrics.get("cost_micros") or 0
                    spend = cost_micros / 1_000_000.0
                    cur.execute(
                        sql,
                        (
                            ingestion_date,
                            segments.get("date"),
                            campaign.get("id"),
                            campaign.get("name"),
                            metrics.get("impressions"),
                            metrics.get("clicks"),
                            spend,
                            Json(row),
                        ),
                    )
                    inserted += cur.rowcount
            conn.commit()
        finally:
            conn.close()
        return inserted

    @task.python(task_id="trigger_dbt")
    def do_dbt_run() -> str:
        """Run dbt: stg_google_insights and all downstream (int_google_performance, mart_campaign_performance)."""
        return dbt_run(
            [
                "stg_google_insights",
                "int_google_performance",
                "mart_campaign_performance",
            ]
        )

    @task.bash(task_id="dbt_test")
    def do_dbt_test() -> str:
        """Run dbt tests on staging and intermediate; fails pipeline if schema/quality checks fail."""
        return dbt_test(
            [
                "stg_google_insights",
                "int_google_performance",
                "mart_campaign_performance",
            ]
        )

    extract() >> validate() >> load() >> do_dbt_run() >> do_dbt_test()


google_ads_pipeline()  # pyright: ignore[reportUnusedExpression]
