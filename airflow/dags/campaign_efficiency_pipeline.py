"""
Campaign efficiency ML pipeline: train Random Forest on marts.mart_campaign_performance,
then score and write to predictions.campaign_efficiency.
Runs daily at 4 AM UTC after ingestion DAGs have refreshed marts.
"""

import logging
import os
import sys
import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]

# Workspace is mounted at /workspace; ml package lives at /workspace/ml
if "/workspace" not in sys.path:
    sys.path.insert(0, "/workspace")

LOG = logging.getLogger(__name__)

ARTIFACT_DIR = "/workspace/ml/artifacts"


@dag(
    dag_id="campaign_efficiency_pipeline",
    schedule="0 4 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ml", "campaign_efficiency"],
)
def campaign_efficiency_pipeline():
    @task.python(task_id="train")
    def train_model(conn_id: str = "marketing_postgres") -> str:
        """Train Random Forest on marts.mart_campaign_performance; save model to ml/artifacts."""
        from ml.train import run as train_run

        hook = PostgresHook(conn_id=conn_id)
        conn_uri = hook.get_uri()
        return train_run(conn_uri=conn_uri, artifact_dir=ARTIFACT_DIR)

    @task.python(task_id="score")
    def score_and_write(
        conn_id: str = "marketing_postgres", score_days: int = 7
    ) -> int:
        """Load model, score recent mart rows, upsert into predictions.campaign_efficiency."""
        from ml.score import run as score_run

        hook = PostgresHook(conn_id=conn_id)
        conn_uri = hook.get_uri()
        return score_run(
            conn_uri=conn_uri, artifact_dir=ARTIFACT_DIR, score_days=score_days
        )

    train_model() >> score_and_write()


campaign_efficiency_pipeline()
