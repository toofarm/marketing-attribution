"""
Train attribution model: load marts.mart_attribution_inputs,
fit Ridge regressor on conversion_value, save artifact for score + SHAP.
Runnable as script or via run(conn_uri=..., artifact_dir=...).
"""

import logging
import os
from typing import Optional

import joblib
import pandas as pd
from sklearn.linear_model import Ridge

from ml.attribution_features import ATTRIBUTION_FEATURE_COLUMNS, build_features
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
) -> str:
    """
    Load mart_attribution_inputs, fit Ridge on conversion_value, save model bundle to artifact_dir.
    Returns the path to the saved artifact.
    """
    artifact_dir = artifact_dir or DEFAULT_ARTIFACT_DIR
    os.makedirs(artifact_dir, exist_ok=True)
    artifact_path = os.path.join(artifact_dir, MODEL_FILENAME)

    conn = get_connection(conn_uri=conn_uri, conn_id=conn_id)
    try:
        df = pd.read_sql(
            "SELECT conversion_date, platform, campaign_id, touchpoint_sequence, conversion_value FROM marts.mart_attribution_inputs",
            conn,
        )
    finally:
        conn.close()

    if df.empty:
        raise ValueError("marts.mart_attribution_inputs is empty; cannot train")

    X = build_features(df)
    y = df["conversion_value"].astype(float)

    model = Ridge(alpha=1.0, random_state=42)
    model.fit(X, y)

    bundle = {
        "model": model,
        "feature_columns": ATTRIBUTION_FEATURE_COLUMNS,
    }
    joblib.dump(bundle, artifact_path)
    LOG.info("Saved attribution model to %s", artifact_path)
    return artifact_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
