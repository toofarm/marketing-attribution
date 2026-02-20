-- Staging: raw.google_ads_insights -> staging.stg_google_insights
-- Clean and type-cast raw data; unified schema with stg_meta_insights (date, campaign_id, campaign_name, impressions, clicks, spend).
select
    date::date as date,
    campaign_id::text as campaign_id,
    campaign_name::text as campaign_name,
    impressions::bigint as impressions,
    clicks::bigint as clicks,
    spend::double precision as spend
from raw.google_ads_insights
