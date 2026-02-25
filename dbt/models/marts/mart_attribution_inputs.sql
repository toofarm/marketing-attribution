-- Mart: conversion events with ordered touchpoints for ML attribution.
-- One row per (date, platform, campaign_id) from int_ad_performance where conversions > 0.
-- Single touchpoint per row: touchpoint_sequence = platform:campaign_id.
select
    date::date as conversion_date,
    platform::text as platform,
    campaign_id::text as campaign_id,
    (platform || ':' || campaign_id)::text as touchpoint_sequence,
    (coalesce(conversions, 0))::double precision as conversion_value
from {{ ref('int_ad_performance') }}
where coalesce(conversions, 0) > 0
