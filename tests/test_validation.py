import pytest

from airflow.src.validation import (  # type: ignore[import-untyped]
    validate_meta_insights_data_row,
    validate_google_ads_campaign_row,
    validate_google_ads_campaign_row_date_range,
)


def test_validate_meta_insights_data_row_missing_fields():
    with pytest.raises(KeyError, match="impressions"):
        validate_meta_insights_data_row(
            {  # pyright: ignore[reportArgumentType]
                "date_start": "2025-01-01",
                "date_stop": "2025-01-01",
            }
        )


def test_validate_meta_insights_data_row_negative_metrics():
    assert not validate_meta_insights_data_row(
        {
            "date_start": "2025-01-01",
            "date_stop": "2025-01-01",
            "impressions": -100,
            "clicks": -100,
            "spend": -100,
        }
    )


def test_validate_meta_insights_data_row():
    assert validate_meta_insights_data_row(
        {
            "date_start": "2025-01-01",
            "date_stop": "2025-01-01",
            "impressions": 100,
            "clicks": 100,
            "spend": 100,
        }
    )


def test_validate_google_ads_campaign_row():
    assert validate_google_ads_campaign_row(
        {
            "campaign": {
                "id": "123",
                "name": "Test Campaign",
            },
            "segments": {
                "date": "2025-01-01",
            },
            "metrics": {
                "impressions": 100,
                "clicks": 100,
                "cost_micros": 100,
            },
        }
    )


def test_validate_google_ads_campaign_row_missing_fields():
    with pytest.raises(KeyError, match="segments"):
        validate_google_ads_campaign_row(
            {  # pyright: ignore[reportArgumentType]
                "campaign": {
                    "id": "123",
                    "name": "Test Campaign",
                },
            }
        )


def test_validate_google_ads_campaign_row_negative_metrics():
    assert not validate_google_ads_campaign_row(
        {
            "campaign": {
                "id": "123",
                "name": "Test Campaign",
            },
            "segments": {
                "date": "2025-01-01",
            },
            "metrics": {
                "impressions": -100,
                "clicks": -100,
                "cost_micros": -100,
            },
        }
    )


def test_validate_google_ads_campaign_row_date_range_match():
    row = {
        "campaign": {"id": "1", "name": "C"},
        "segments": {"date": "2025-01-15"},
        "metrics": {"impressions": 1, "clicks": 0, "cost_micros": 0},
    }
    assert validate_google_ads_campaign_row_date_range(
        row, "2025-01-15"  # type: ignore[arg-type]
    )


def test_validate_google_ads_campaign_row_date_range_mismatch():
    row = {
        "campaign": {"id": "1", "name": "C"},
        "segments": {"date": "2025-01-15"},
        "metrics": {"impressions": 1, "clicks": 0, "cost_micros": 0},
    }
    assert not validate_google_ads_campaign_row_date_range(
        row, "2025-01-16"  # type: ignore[arg-type]
    )
