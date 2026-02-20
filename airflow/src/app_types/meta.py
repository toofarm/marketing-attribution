"""
Type definitions for Meta Marketing API (Facebook Ads) Insights responses.

Used for validation and extraction in the Meta ingestion DAG. API returns
metrics as strings; cast to numbers in validation/load tasks.
See: https://developers.facebook.com/docs/marketing-api/insights
"""

from typing import NotRequired, TypedDict


class MetaInsightsDataRow(TypedDict, total=True):
    """A single insights row in the 'data' array of an Insights API response."""

    date_start: str
    date_stop: str
    impressions: int
    clicks: int
    spend: float
    campaign_id: NotRequired[str]
    campaign_name: NotRequired[str]


class MetaInsightsPagingCursors(TypedDict):
    """Cursor values for pagination."""

    before: str
    after: str


class MetaInsightsPaging(TypedDict, total=True):
    """Paging object in an Insights API response."""

    cursors: MetaInsightsPagingCursors
    next: NotRequired[str]


class MetaInsightsResponse(TypedDict, total=True):
    """Root response from Meta Insights API (e.g. GET /{id}/insights)."""

    data: list[MetaInsightsDataRow]
    paging: NotRequired[MetaInsightsPaging]


__all__ = [
    "MetaInsightsDataRow",
    "MetaInsightsPaging",
    "MetaInsightsPagingCursors",
    "MetaInsightsResponse",
]
