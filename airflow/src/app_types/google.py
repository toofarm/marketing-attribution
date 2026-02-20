"""
Type definitions for Google Ads API campaign performance report rows.

Used for validation and extraction in the Google Ads ingestion DAG. Cost
is returned as metrics.cost_micros (integer); convert to currency units
(spend = cost_micros / 1e6) when loading to raw tables.
See: https://developers.google.com/google-ads/api/docs/reporting/overview
"""

from typing import TypedDict


class GoogleAdsCampaign(TypedDict, total=True):
    """Campaign resource in a report row."""

    id: str
    name: str


class GoogleAdsSegments(TypedDict, total=True):
    """Segments in a report row (e.g. date, device)."""

    date: str


class GoogleAdsMetrics(TypedDict, total=True):
    """Metrics in a report row. cost_micros is in micros (1e6 = 1 unit)."""

    impressions: int
    clicks: int
    cost_micros: int


class GoogleAdsCampaignRow(TypedDict, total=True):
    """One row from a Google Ads campaign performance report (SearchStream)."""

    campaign: GoogleAdsCampaign
    segments: GoogleAdsSegments
    metrics: GoogleAdsMetrics


__all__ = [
    "GoogleAdsCampaign",
    "GoogleAdsCampaignRow",
    "GoogleAdsMetrics",
    "GoogleAdsSegments",
]
