"""
Score campaign efficiency: load model, read recent marts.mart_campaign_performance,
predict efficiency, upsert into predictions.campaign_efficiency.
Runnable as script or via run(conn_uri=..., artifact_dir=..., score_days=...).
"""

import logging
import os
from datetime import date, timedelta
from typing import Optional

import joblib
import pandas as pd

from ml.db import get_connection
from ml.features import build_features

LOG = logging.getLogger(__name__)

DEFAULT_ARTIFACT_DIR = os.path.join(
    os.environ.get(
        "WORKSPACE_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    ),
    "ml",
    "artifacts",
)
MODEL_FILENAME = "campaign_efficiency_model.joblib"


def run(
    conn_uri: Optional[str] = None,
    conn_id: Optional[str] = "marketing_postgres",
    artifact_dir: Optional[str] = None,
    score_days: int = 7,
) -> int:
    """
    Load model, score recent mart rows, upsert into predictions.campaign_efficiency.
    Returns the number of rows written.
    """
    artifact_dir = artifact_dir or DEFAULT_ARTIFACT_DIR
    artifact_path = os.path.join(artifact_dir, MODEL_FILENAME)
    if not os.path.isfile(artifact_path):
        raise FileNotFoundError(
            f"Model artifact not found: {artifact_path}. Run train first."
        )

    bundle = joblib.load(artifact_path)
    model = bundle["model"]
    feature_columns = bundle.get(
        "feature_columns", None
    )  # optional; build_features uses same order

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        since = (date.today() - timedelta(days=score_days)).isoformat()
        df = pd.read_sql(
            "SELECT date, platform, campaign_id, campaign_name, impressions, clicks, spend, conversions FROM marts.mart_campaign_performance WHERE date >= %s",
            conn,
            params=(since,),
        )
    finally:
        conn.close()

    if df.empty:
        LOG.info("No mart rows in last %s days; nothing to score", score_days)
        return 0

    X = build_features(df)
    if feature_columns and list(X.columns) != feature_columns:
        LOG.warning(
            "Feature columns order differs from training; using current build_features order"
        )
    pred = model.predict(X)

    df = df.copy()
    df["predicted_efficiency"] = pred
    df["actual_efficiency"] = df.apply(
        lambda r: (
            (float(r["clicks"]) / float(r["spend"])) if float(r["spend"]) > 0 else None
        ),
        axis=1,
    )

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        with conn.cursor() as cur:
            upsert_sql = """
                INSERT INTO predictions.campaign_efficiency
                    (date, platform, campaign_id, predicted_efficiency, actual_efficiency, created_at)
                VALUES (%s, %s, %s, %s, %s, now())
                ON CONFLICT (date, platform, campaign_id)
                DO UPDATE SET
                    predicted_efficiency = EXCLUDED.predicted_efficiency,
                    actual_efficiency = EXCLUDED.actual_efficiency,
                    created_at = now()
            """
            count = 0
            for _, row in df.iterrows():
                cur.execute(
                    upsert_sql,
                    (
                        (
                            row["date"].isoformat()
                            if hasattr(row["date"], "isoformat")
                            else row["date"]
                        ),
                        str(row["platform"]),
                        str(row["campaign_id"]),
                        float(row["predicted_efficiency"]),
                        (
                            float(row["actual_efficiency"])
                            if row["actual_efficiency"] is not None
                            else None
                        ),
                    ),
                )
                count += cur.rowcount
            conn.commit()
    finally:
        conn.close()

    LOG.info("Upserted %s rows into predictions.campaign_efficiency", count)
    return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
