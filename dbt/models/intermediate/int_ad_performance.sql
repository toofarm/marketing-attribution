-- Intermediate: unify Meta (and later Google) into int_ad_performance.
-- Meta path: from stg_meta_insights with platform = 'meta'; ad_set_id and conversions not in Meta insights API, so null.
select
    date::date as date,
    'meta'::text as platform,
    campaign_id::text as campaign_id,
    campaign_name::text as campaign_name,
    cast(null as text) as ad_set_id,
    impressions::bigint as impressions,
    clicks::bigint as clicks,
    spend::double precision as spend,
    cast(null as bigint) as conversions
from {{ ref('stg_meta_insights') }}
