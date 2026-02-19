-- Intermediate: unify Meta and Google into int_ad_performance (placeholder)
-- In Phase 3: union stg_meta_insights and stg_google_insights with platform column.
select
    cast(null as date) as date,
    cast(null as text) as platform,
    cast(null as text) as campaign_id,
    cast(null as text) as campaign_name,
    cast(null as text) as ad_set_id,
    cast(null as bigint) as impressions,
    cast(null as bigint) as clicks,
    cast(null as double precision) as spend,
    cast(null as bigint) as conversions
where 1 = 0
