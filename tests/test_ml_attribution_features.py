"""Unit tests for attribution ML feature construction."""

import pandas as pd

from ml.attribution_features import (
    ATTRIBUTION_FEATURE_COLUMNS,
    CAMPAIGN_ID_N_BUCKETS,
    build_features,
)


def test_attribution_feature_columns_list():
    """Attribution feature list has the expected columns."""
    assert ATTRIBUTION_FEATURE_COLUMNS == [
        "platform_google",
        "campaign_id_bucket",
        "day_of_week",
    ]


def test_build_features_output_columns_and_dtypes():
    """build_features returns a DataFrame with expected columns and numeric dtypes."""
    df = pd.DataFrame(
        {
            "conversion_date": ["2025-01-06"],  # Monday -> day_of_week 0
            "platform": ["meta"],
            "campaign_id": ["camp_123"],
            "touchpoint_sequence": ["meta:camp_123"],
            "conversion_value": [1.0],
        }
    )
    X = build_features(df)
    assert list(X.columns) == ATTRIBUTION_FEATURE_COLUMNS
    assert X.shape == (1, 3)
    assert X["platform_google"].iloc[0] == 0
    assert 0 <= X["campaign_id_bucket"].iloc[0] < CAMPAIGN_ID_N_BUCKETS
    assert X["day_of_week"].iloc[0] == 0
    for col in ATTRIBUTION_FEATURE_COLUMNS:
        assert X[col].dtype in ("int", "int32", "int64", "float", "float32", "float64")


def test_build_features_platform_google_one_hot():
    """platform_google is 1 for google, 0 for meta."""
    df_meta = pd.DataFrame(
        {
            "conversion_date": ["2025-01-01"],
            "platform": ["meta"],
            "campaign_id": ["c1"],
            "conversion_value": [0.0],
        }
    )
    df_google = pd.DataFrame(
        {
            "conversion_date": ["2025-01-01"],
            "platform": ["google"],
            "campaign_id": ["c1"],
            "conversion_value": [0.0],
        }
    )
    X_meta = build_features(df_meta)
    X_google = build_features(df_google)
    assert X_meta["platform_google"].iloc[0] == 0
    assert X_google["platform_google"].iloc[0] == 1


def test_build_features_campaign_id_bucket_stable():
    """Same campaign_id yields same bucket (stable hash)."""
    df = pd.DataFrame(
        {
            "conversion_date": ["2025-01-01", "2025-01-02"],
            "platform": ["meta", "meta"],
            "campaign_id": ["same_campaign", "same_campaign"],
            "conversion_value": [1.0, 2.0],
        }
    )
    X = build_features(df)
    assert X["campaign_id_bucket"].iloc[0] == X["campaign_id_bucket"].iloc[1]
