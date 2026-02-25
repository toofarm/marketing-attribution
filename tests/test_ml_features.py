"""Unit tests for campaign efficiency ML feature construction."""

import pandas as pd
import pytest

from ml.features import FEATURE_COLUMNS, build_features, compute_efficiency


def test_feature_columns_list():
    """Feature list has exactly the 5 expected columns."""
    assert FEATURE_COLUMNS == [
        "platform_google",
        "impressions",
        "spend",
        "conversions",
        "day_of_week",
    ]


def test_build_features_output_columns_and_dtypes():
    """build_features returns a DataFrame with expected columns and numeric dtypes."""
    df = pd.DataFrame(
        {
            "date": ["2025-01-06"],  # Monday -> day_of_week 0
            "platform": ["meta"],
            "campaign_id": ["c1"],
            "impressions": [1000],
            "clicks": [50],
            "spend": [10.0],
            "conversions": [2],
        }
    )
    X = build_features(df)
    assert list(X.columns) == FEATURE_COLUMNS
    assert X.shape == (1, 5)
    assert X["platform_google"].iloc[0] == 0
    assert X["impressions"].iloc[0] == 1000
    assert X["spend"].iloc[0] == 10.0
    assert X["conversions"].iloc[0] == 2
    assert X["day_of_week"].iloc[0] == 0
    for col in FEATURE_COLUMNS:
        assert X[col].dtype in ("int", "int32", "int64", "float", "float32", "float64")


def test_build_features_platform_google_one_hot():
    """platform_google is 1 for google, 0 for meta."""
    df_meta = pd.DataFrame(
        {
            "date": ["2025-01-01"],
            "platform": ["meta"],
            "impressions": [0],
            "spend": [1.0],
            "conversions": [0],
        }
    )
    df_google = pd.DataFrame(
        {
            "date": ["2025-01-01"],
            "platform": ["google"],
            "impressions": [0],
            "spend": [1.0],
            "conversions": [0],
        }
    )
    X_meta = build_features(df_meta)
    X_google = build_features(df_google)
    assert X_meta["platform_google"].iloc[0] == 0
    assert X_google["platform_google"].iloc[0] == 1


def test_compute_efficiency_spend_positive():
    """efficiency = clicks / spend when spend > 0."""
    df = pd.DataFrame(
        {
            "clicks": [30],
            "spend": [10.0],
        }
    )
    eff = compute_efficiency(df)
    assert eff.iloc[0] == pytest.approx(3.0)


def test_compute_efficiency_zero_spend():
    """Zero spend yields inf (caller should filter spend > 0)."""
    df = pd.DataFrame(
        {
            "clicks": [5],
            "spend": [0.0],
        }
    )
    eff = compute_efficiency(df)
    assert eff.iloc[0] == float("inf")
