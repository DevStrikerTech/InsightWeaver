{{ config(materialized='table') }}

with sales_raw as (select *
                   from {{ source('raw', 'sales') }}),

     flattened as (select sales_raw.id     as sale_id,
                          prod.productId   as product_id,
                          sales_raw.userId as user_id,
                          prod.quantity    as quantity,
                          sales_raw.date   as sale_date
                   from sales_raw
                            cross join unnest(sales_raw.products) as prod)

select f.sale_id,
       f.product_id,
       f.user_id,
       f.quantity,
       p.price,
       f.sale_date
from flattened f
         left join {{ ref('stg_products') }} p
                   on p.product_id = f.product_id
