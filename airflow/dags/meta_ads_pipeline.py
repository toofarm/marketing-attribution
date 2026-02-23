"""
Meta Ads pipeline: daily extract from Meta Marketing API, validate, load into raw.meta_insights,
then run dbt (staging -> intermediate -> marts) and dbt test. Fails pipeline if tests fail.
Runs at 2AM UTC. Uses (ingestion_date, date_start, date_stop) as primary key; conflicts are skipped.
"""

import json
import logging
import os
import sys
import pendulum
import requests
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]
from typing import Optional
from src.dbt import dbt_run, dbt_test

# Allow importing from airflow/src when DAG runs (workspace mounted at /workspace)
if "/workspace/airflow" not in sys.path:
    sys.path.insert(0, "/workspace/airflow")

from src.validation import validate_meta_insights_data_row

LOG = logging.getLogger(__name__)

META_API_VERSION = "v21.0"
META_INSIGHTS_FIELDS = (
    "date_start,date_stop,impressions,clicks,spend,campaign_id,campaign_name"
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
        f"Meta Ads pipeline failed: dag_id={dag_id}, task_id={task_id}, "
        f"logical_date={logical_date}, exception={exception!r}"
    )
    LOG.error(msg)
    # Optional: send email when SMTP is configured (to be wired later)
    smtp_host = os.environ.get("SMTP_HOST")
    if smtp_host:
        # Placeholder: actual email send would use smtplib / Airflow email config
        LOG.info("SMTP configured (%s); email dispatch can be added here", smtp_host)


def _normalize_meta_row(raw: dict) -> dict:
    """Convert API string metrics to int/float for validation and DB."""
    row = dict(raw)
    for key in ("impressions", "clicks"):
        if key in row and row[key] is not None:
            row[key] = int(row[key]) if not isinstance(row[key], int) else row[key]
    if "spend" in row and row["spend"] is not None:
        row["spend"] = (
            float(row["spend"])
            if not isinstance(row["spend"], (int, float))
            else float(row["spend"])
        )
    return row


@dag(
    dag_id="meta_ads_pipeline",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["meta", "ingestion"],
    default_args={
        "on_failure_callback": _on_failure_email,
    },
)
def meta_ads_pipeline():
    @task.python(task_id="extract")
    def extract(
        data_interval_start: Optional[pendulum.DateTime] = None,
        logical_date: Optional[pendulum.DateTime] = None,
    ) -> list[dict]:
        """Fetch previous day's insights from Meta Marketing API. Fails on empty payload or network error."""
        logical_date = logical_date or data_interval_start
        if not logical_date:
            raise RuntimeError("Could not get logical_date from context")
        if hasattr(logical_date, "subtract"):
            data_date = logical_date.subtract(days=1)
        else:
            from datetime import timedelta

            data_date = logical_date - timedelta(days=1)
        data_date_str = data_date.strftime("%Y-%m-%d")

        account_id = os.environ.get("META_ADS_ACCOUNT_ID") or os.environ.get(
            "META_ACCOUNT_ID"
        )
        access_token = os.environ.get("META_ACCESS_TOKEN")
        if not account_id or not access_token:
            raise RuntimeError(
                "META_ADS_ACCOUNT_ID (or META_ACCOUNT_ID) and META_ACCESS_TOKEN must be set"
            )

        url = f"https://graph.facebook.com/{META_API_VERSION}/act_{account_id.strip().replace('act_', '')}/insights"
        params = {
            "time_range": json.dumps({"since": data_date_str, "until": data_date_str}),
            "fields": META_INSIGHTS_FIELDS,
            "access_token": access_token,
        }
        try:
            response = requests.get(url, params=params, timeout=60)
            response.raise_for_status()
        except requests.RequestException as e:
            raise RuntimeError(f"Meta API request failed: {e!r}") from e

        body = response.json()
        if "data" not in body:
            raise ValueError("Meta API response missing 'data' key")
        rows = body["data"]
        if not rows:
            raise ValueError("Meta API returned empty data")

        # Pagination: follow paging.next and merge data
        while body.get("paging", {}).get("next"):
            try:
                next_response = requests.get(body["paging"]["next"], timeout=60)
                next_response.raise_for_status()
                body = next_response.json()
                rows.extend(body.get("data") or [])
            except requests.RequestException as e:
                raise RuntimeError(f"Meta API pagination failed: {e!r}") from e

        return rows

    @task.python(task_id="validate")
    def validate(rows: list[dict] | None = None) -> list[dict]:
        """Normalize types and validate each row; fail loudly on invalid or empty."""
        if not rows:
            raise ValueError("Validate received empty rows")
        normalized = []
        for i, raw in enumerate(rows):
            row = _normalize_meta_row(raw)
            if not validate_meta_insights_data_row(dict(row)):  # type: ignore[arg-type]
                raise ValueError(f"Validation failed for row index {i}: {row!r}")
            normalized.append(row)
        return normalized

    @task.python(task_id="load")
    def load(
        rows: list[dict] | None = None,
        logical_date: Optional[pendulum.DateTime] = None,
        data_interval_start: Optional[pendulum.DateTime] = None,
        conn_id: str = "marketing_postgres",
    ) -> int:
        """Insert into raw.meta_insights; skip on conflict (ingestion_date, date_start, date_stop)."""
        import psycopg2  # type: ignore[import-untyped]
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
            INSERT INTO raw.meta_insights (
                ingestion_date, date_start, date_stop, campaign_id, campaign_name,
                impressions, clicks, spend, payload
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ingestion_date, date_start, date_stop) DO NOTHING
        """
        inserted = 0
        try:
            with conn.cursor() as cur:
                for row in rows:
                    cur.execute(
                        sql,
                        (
                            ingestion_date,
                            row.get("date_start"),
                            row.get("date_stop"),
                            row.get("campaign_id"),
                            row.get("campaign_name"),
                            row.get("impressions"),
                            row.get("clicks"),
                            row.get("spend"),
                            Json(row),
                        ),
                    )
                    inserted += cur.rowcount
            conn.commit()
        finally:
            conn.close()
        return inserted

    @task.bash(task_id="dbt_run")
    def do_dbt_run() -> str:
        """Run dbt: stg_meta_insights and all downstream (int_ad_performance, mart_campaign_performance)."""
        return dbt_run(
            ["stg_meta_insights", "int_ad_performance", "mart_campaign_performance"]
        )

    @task.bash(task_id="dbt_test")
    def do_dbt_test() -> str:
        """Run dbt tests on staging and intermediate; fails pipeline if schema/quality checks fail."""
        return dbt_test(
            ["stg_meta_insights", "int_ad_performance", "mart_campaign_performance"]
        )

    extract() >> validate() >> load() >> do_dbt_run() >> do_dbt_test()


meta_ads_pipeline()
