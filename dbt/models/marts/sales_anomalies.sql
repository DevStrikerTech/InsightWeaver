{{ config(materialized='table') }}

-- Flag months revenue deviates > 2σ from the overall mean
with stats as (
  select
    month,
    revenue,
    avg(revenue)  over ()           as avg_revenue,
    stddev_samp(revenue) over ()    as stddev_revenue,
    lag(revenue)   over (order by month) as prev_revenue
  from {{ ref('monthly_revenue') }}
),

anomalies as (
  select
    month,
    revenue,
    prev_revenue,
    (revenue - prev_revenue) / prev_revenue * 100 as pct_change,
    case
      when abs(revenue - avg_revenue) > 2 * stddev_revenue then true
      else false
    end as is_anomaly
  from stats
)

select
  month,
  revenue,
  prev_revenue,
  pct_change,
  is_anomaly
from anomalies
where is_anomaly
order by month
