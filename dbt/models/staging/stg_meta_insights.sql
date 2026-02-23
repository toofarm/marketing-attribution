-- Staging: raw.meta_insights -> staging.stg_meta_insights
-- 1:1 from raw with consistent types and column names (date, campaign_id, campaign_name, impressions, clicks, spend).
-- Matches MetaInsightsDataRow: date_start/date_stop, campaign_id, campaign_name, impressions, clicks, spend.
select
    (date_start::date) as date,
    (campaign_id::text) as campaign_id,
    (campaign_name::text) as campaign_name,
    coalesce(impressions::bigint, 0) as impressions,
    coalesce(clicks::bigint, 0) as clicks,
    coalesce(spend::double precision, 0.0) as spend
from {{ source('raw', 'meta_insights') }}
