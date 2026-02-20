from .app_types.meta import MetaInsightsDataRow
from .app_types.google import GoogleAdsCampaignRow


def validate_meta_insights_data_row(row: MetaInsightsDataRow) -> bool:
    if (
        not row["date_start"]
        or not row["date_stop"]
        or not row["impressions"]
        or not row["clicks"]
        or not row["spend"]
    ):
        return False
    if row["impressions"] < 0 or row["clicks"] < 0 or row["spend"] < 0:
        return False
    return True


def validate_google_ads_campaign_row(row: GoogleAdsCampaignRow) -> bool:
    if (
        not row["campaign"]["id"]
        or not row["campaign"]["name"]
        or not row["segments"]["date"]
        or not row["metrics"]["impressions"]
        or not row["metrics"]["clicks"]
        or not row["metrics"]["cost_micros"]
    ):
        return False
    if (
        row["metrics"]["impressions"] < 0
        or row["metrics"]["clicks"] < 0
        or row["metrics"]["cost_micros"] < 0
    ):
        return False
    return True


def validate_google_ads_campaign_row_date_range(
    row: GoogleAdsCampaignRow, requested_date_str: str
) -> bool:
    """Return True iff row's segments.date matches the requested date (YYYY-MM-DD)."""
    return (row.get("segments") or {}).get("date") == requested_date_str
