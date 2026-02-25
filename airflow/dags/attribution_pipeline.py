"""
Attribution ML pipeline: train Ridge on mart_attribution_inputs (weekly),
score with SHAP and write to predictions.attribution_results (daily).
Runs at 4 AM UTC; train runs only on Sundays per project overview.
"""

import logging
import os
import sys
import pendulum
from airflow.sdk import dag, task, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]

# Workspace is mounted at /workspace; ml package lives at /workspace/ml
if "/workspace" not in sys.path:
    sys.path.insert(0, "/workspace")

LOG = logging.getLogger(__name__)

ARTIFACT_DIR = "/workspace/ml/artifacts"


@dag(
    dag_id="attribution_pipeline",
    schedule="0 4 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ml", "attribution"],
)
def attribution_pipeline():
    @task.python(task_id="train")
    def train_model(conn_id: str = "marketing_postgres") -> str:
        """Train Ridge on mart_attribution_inputs (runs only on Sundays)."""
        context = get_current_context()
        logical_date = context.get("logical_date") or context.get("data_interval_start")
        if logical_date is None or logical_date.weekday() != 6:
            return "skipped (train runs on Sundays only)"

        from ml.attribution_train import run as train_run

        hook = PostgresHook(conn_id=conn_id)
        conn_uri = hook.get_uri()
        return train_run(conn_uri=conn_uri, artifact_dir=ARTIFACT_DIR)

    @task.python(task_id="score")
    def score_and_write(
        conn_id: str = "marketing_postgres", score_days: int = 7
    ) -> int:
        """Load model, score with SHAP, upsert into predictions.attribution_results."""
        from ml.attribution_score import run as score_run

        hook = PostgresHook(conn_id=conn_id)
        conn_uri = hook.get_uri()
        return score_run(
            conn_uri=conn_uri, artifact_dir=ARTIFACT_DIR, score_days=score_days
        )

    train_model() >> score_and_write()


attribution_pipeline()
