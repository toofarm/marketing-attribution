-- Staging: raw.google_ads_insights -> staging.stg_google_insights (placeholder until raw table exists)
-- Select from raw.google_ads_insights in Phase 2; for now return empty result set.
select
    cast(null as date) as date,
    cast(null as text) as campaign_id,
    cast(null as text) as campaign_name,
    cast(null as bigint) as impressions,
    cast(null as bigint) as clicks,
    cast(null as double precision) as spend
where 1 = 0
