{{ config(materialized='table') }}

-- Normalize raw_products source into a clean products staging table
select
  id           as product_id,
  title,
  price,
  category,
  description
from {{ source('raw', 'products') }}
