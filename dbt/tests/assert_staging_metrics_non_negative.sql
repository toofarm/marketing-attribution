-- Fails if any row has a negative metric.
with metrics as (
    select * from {{ ref('stg_meta_insights') }}
    union all
    select * from {{ ref('stg_google_insights') }}
)
select * from metrics
where impressions < 0
   or clicks < 0
   or spend < 0