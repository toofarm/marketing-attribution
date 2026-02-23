-- Mart: campaign performance summary for dashboards.
-- Aggregated from int_ad_performance (one row per date, platform, campaign).
select
    date,
    platform,
    campaign_id,
    max(campaign_name) as campaign_name,
    sum(impressions) as impressions,
    sum(clicks) as clicks,
    sum(spend) as spend,
    sum(coalesce(conversions, 0)) as conversions
from {{ ref('int_ad_performance') }}
group by date, platform, campaign_id
