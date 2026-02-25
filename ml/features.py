"""
Shared feature construction for campaign efficiency model.
Train and score use the same logic and feature order.
"""

import pandas as pd

FEATURE_COLUMNS = [
    "platform_google",
    "impressions",
    "spend",
    "conversions",
    "day_of_week",
]


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build the feature matrix from mart_campaign_performance-like rows.

    Expects columns: date, platform, impressions, spend, conversions.
    Adds platform one-hot (meta=0, google=1) and day_of_week (0-6).
    """
    out = pd.DataFrame(index=df.index)
    # One-hot: platform_google = 1 when platform == "google", else 0
    out["platform_google"] = (df["platform"].astype(str).str.lower() == "google").astype(int)
    out["impressions"] = df["impressions"].astype(float).fillna(0)
    out["spend"] = df["spend"].astype(float).fillna(0)
    out["conversions"] = df["conversions"].astype(float).fillna(0)
    # day_of_week: Monday=0, Sunday=6
    out["day_of_week"] = pd.to_datetime(df["date"], errors="coerce").dt.dayofweek.fillna(0).astype(int)
    return out[FEATURE_COLUMNS]


def compute_efficiency(df: pd.DataFrame) -> pd.Series:
    """
    Compute target efficiency = clicks / spend for rows with spend > 0.
    Caller should filter to spend > 0 before using as target.
    """
    clicks = df["clicks"].astype(float)
    spend = df["spend"].astype(float)
    return clicks / spend
