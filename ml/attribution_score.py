"""
Score attribution: load Ridge model, read recent mart_attribution_inputs,
predict and compute SHAP contributions, upsert into predictions.attribution_results.
Runnable as script or via run(conn_uri=..., artifact_dir=..., score_days=...).
"""

import logging
import os
from datetime import date, timedelta
from typing import Optional

import joblib
import numpy as np
import pandas as pd
import shap

from ml.attribution_features import build_features
from ml.db import get_connection

LOG = logging.getLogger(__name__)

DEFAULT_ARTIFACT_DIR = os.path.join(
    os.environ.get(
        "WORKSPACE_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    ),
    "ml",
    "artifacts",
)
MODEL_FILENAME = "attribution_model.joblib"


def run(
    conn_uri: Optional[str] = None,
    conn_id: Optional[str] = "marketing_postgres",
    artifact_dir: Optional[str] = None,
    score_days: int = 7,
) -> int:
    """
    Load model, score recent attribution rows, compute SHAP-weighted attributed_conversions,
    upsert into predictions.attribution_results. Returns the number of rows written.
    """
    artifact_dir = artifact_dir or DEFAULT_ARTIFACT_DIR
    artifact_path = os.path.join(artifact_dir, MODEL_FILENAME)
    if not os.path.isfile(artifact_path):
        raise FileNotFoundError(
            f"Attribution model artifact not found: {artifact_path}. Run attribution train first."
        )

    bundle = joblib.load(artifact_path)
    model = bundle["model"]
    feature_columns = bundle.get("feature_columns")

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        since = (date.today() - timedelta(days=score_days)).isoformat()
        df = pd.read_sql(
            "SELECT conversion_date, platform, campaign_id, touchpoint_sequence, conversion_value FROM marts.mart_attribution_inputs WHERE conversion_date >= %s",
            conn,
            params=(since,),
        )
    finally:
        conn.close()

    if df.empty:
        LOG.info("No attribution rows in last %s days; nothing to score", score_days)
        return 0

    X = build_features(df)
    if feature_columns and list(X.columns) != feature_columns:
        LOG.warning(
            "Attribution feature columns order differs from training; using current build_features order"
        )

    # SHAP (exact for Ridge): attributed value = base + sum(shap values) = prediction
    explainer = shap.LinearExplainer(model, X)
    shap_values = explainer.shap_values(X)
    base_value = explainer.expected_value
    # Per-row: attributed_conversions = base_value + sum(shap_values[row])
    sv = np.atleast_2d(np.asarray(shap_values))
    attributed = base_value + sv.sum(axis=1)
    df = df.copy()
    df["attributed_conversions"] = attributed

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        with conn.cursor() as cur:
            upsert_sql = """
                INSERT INTO predictions.attribution_results
                    (date, platform, campaign_id, attributed_conversions, created_at)
                VALUES (%s, %s, %s, %s, now())
                ON CONFLICT (date, platform, campaign_id)
                DO UPDATE SET
                    attributed_conversions = EXCLUDED.attributed_conversions,
                    created_at = now()
            """
            count = 0
            for _, row in df.iterrows():
                d = row["conversion_date"]
                date_val = d.isoformat() if hasattr(d, "isoformat") else str(d)  # type: ignore[arg-type]
                cur.execute(
                    upsert_sql,
                    (
                        date_val,
                        str(row["platform"]),
                        str(row["campaign_id"]),
                        float(row["attributed_conversions"]),  # type: ignore[arg-type]
                    ),
                )
                count += cur.rowcount
            conn.commit()
    finally:
        conn.close()

    LOG.info("Upserted %s rows into predictions.attribution_results", count)
    return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
