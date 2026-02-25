"""
Train campaign efficiency model: load marts.mart_campaign_performance,
fit RandomForestRegressor on efficiency (clicks/spend), save artifact.
Runnable as script or via run(conn_uri=..., artifact_dir=...).
"""

import os
import logging
from typing import Optional, cast

import joblib
import pandas as pd
from sklearn.ensemble import RandomForestRegressor

from ml.db import get_connection
from ml.features import FEATURE_COLUMNS, build_features, compute_efficiency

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
) -> str:
    """
    Load mart data, train Random Forest, save model to artifact_dir.
    Returns the path to the saved artifact.
    """
    artifact_dir = artifact_dir or DEFAULT_ARTIFACT_DIR
    os.makedirs(artifact_dir, exist_ok=True)
    artifact_path = os.path.join(artifact_dir, MODEL_FILENAME)

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        df = pd.read_sql(
            "SELECT date, platform, campaign_id, campaign_name, impressions, clicks, spend, conversions FROM marts.mart_campaign_performance",
            conn,
        )
    finally:
        conn.close()

    if df.empty:
        raise ValueError("marts.mart_campaign_performance is empty; cannot train")

    # Filter to rows where spend > 0 so efficiency is defined
    df = df[df["spend"].astype(float) > 0].copy()
    if df.empty:
        raise ValueError("No rows with spend > 0; cannot train")

    X = build_features(cast(pd.DataFrame, df))
    y = compute_efficiency(cast(pd.DataFrame, df))

    model = RandomForestRegressor(n_estimators=100, max_depth=10, random_state=42)
    model.fit(X, y)

    bundle = {
        "model": model,
        "feature_columns": FEATURE_COLUMNS,
    }
    joblib.dump(bundle, artifact_path)
    LOG.info("Saved model to %s", artifact_path)
    return artifact_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
