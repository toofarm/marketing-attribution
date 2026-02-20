"""
Shared type definitions for ingestion DAGs (Meta and Google Ads API payloads).
"""

from .google import (
    GoogleAdsCampaign,
    GoogleAdsCampaignRow,
    GoogleAdsMetrics,
    GoogleAdsSegments,
)
from .meta import (
    MetaInsightsDataRow,
    MetaInsightsPaging,
    MetaInsightsPagingCursors,
    MetaInsightsResponse,
)

__all__ = [
    "GoogleAdsCampaign",
    "GoogleAdsCampaignRow",
    "GoogleAdsMetrics",
    "GoogleAdsSegments",
    "MetaInsightsDataRow",
    "MetaInsightsPaging",
    "MetaInsightsPagingCursors",
    "MetaInsightsResponse",
]
