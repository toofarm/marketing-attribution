-- Fails if clicks eclipse impressions
select clicks, impressions, date, platform, campaign_id
from {{ ref('int_ad_performance' )}}
where clicks > impressions