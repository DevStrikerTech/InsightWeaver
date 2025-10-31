{{ config(materialized='table') }}

with sales as (select
                   -- parse the ISO string into a TIMESTAMP
                   cast(sale_date as timestamp) as sale_ts,
                   price,
                   quantity
               from {{ ref('stg_sales') }})

select
    -- truncate to the month, then cast back to DATE
    date(date_trunc(sale_ts, month)) as month,
    sum(price * quantity)            as revenue
from sales s
group by month
order by month
