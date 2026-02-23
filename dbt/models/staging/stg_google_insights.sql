-- Staging: raw.google_ads_insights -> staging.stg_google_insights
-- Clean and type-cast raw data; unified schema with stg_meta_insights (date, campaign_id, campaign_name, impressions, clicks, spend).
select
    (date::date) as date,
    (campaign_id::text) as campaign_id,
    (campaign_name::text) as campaign_name,
    coalesce(impressions::bigint, 0.0) as impressions,
    coalesce(clicks::bigint, 0.0) as clicks,
    coalesce(spend::double precision, 0.0) as spend
from raw.google_ads_insights
