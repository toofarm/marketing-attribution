-- Example analysis: average spend per Meta campaign
select
    campaign_id,
    avg(spend) as avg_spend
from {{ ref('int_ad_performance') }}
where platform = 'meta'
group by campaign_id