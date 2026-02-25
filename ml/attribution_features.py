"""
Feature construction for attribution model (Ridge + SHAP).
Train and score use the same logic and feature order.
"""

import hashlib
import pandas as pd
from typing import cast

# Fixed number of hash buckets for campaign_id so vocabulary stays bounded
CAMPAIGN_ID_N_BUCKETS = 32

ATTRIBUTION_FEATURE_COLUMNS = [
    "platform_google",
    "campaign_id_bucket",
    "day_of_week",
]


def _campaign_id_bucket(campaign_id: str) -> int:
    """Hash campaign_id to a bucket in [0, CAMPAIGN_ID_N_BUCKETS - 1] (stable across runs)."""
    h = (
        int(hashlib.md5(str(campaign_id).encode()).hexdigest(), 16)
        % CAMPAIGN_ID_N_BUCKETS
    )
    return h


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build the feature matrix from mart_attribution_inputs-like rows.

    Expects columns: conversion_date, platform, campaign_id (and optionally touchpoint_sequence, conversion_value).
    Output: platform_google (0/1), campaign_id_bucket (0..N-1), day_of_week (0-6).
    """
    out = pd.DataFrame(index=df.index)
    out["platform_google"] = (
        df["platform"].astype(str).str.lower() == "google"
    ).astype(int)
    out["campaign_id_bucket"] = df["campaign_id"].astype(str).apply(_campaign_id_bucket)
    out["day_of_week"] = (
        pd.to_datetime(df["conversion_date"], errors="coerce")
        .dt.dayofweek.fillna(0)
        .astype(int)
    )
    return cast(pd.DataFrame, out[ATTRIBUTION_FEATURE_COLUMNS])
