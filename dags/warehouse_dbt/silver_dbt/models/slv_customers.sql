{{ 
    config(
        materialized='incremental',
        unique_key = 'customer_id'
        )
}}

-- ============================================================
-- CTE: customers
-- Pull raw columns from bronze and apply cleaning rules.
-- No joins — this model is strictly 1:1 with the source table.
-- ============================================================

with customers as ( 
    select 
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,

        -- Coalesce to 'unknown' to prevent null propagation in downstream GROUP BY and aggregation models
        coalesce(nullif(trim(customer_city), ''), 'unknown') as customer_city,
        coalesce(nullif(trim(customer_state), ''), 'unknown') as customer_state
from {{ source("brz", "customers") }}

-- Incremental filter: only process new or updated rows on each run. On full-refresh, this block is ignored.
{% if is_incremental() %}
where customer_id not in (select customer_id from {{ this }})
{% endif %}

)

select  * ,
        -- audit
        -- set once on first load, never updated
        {{ dbt_date.now() }} as created_at,
        -- refreshed on every upsert for this row
        {{ dbt_date.now() }} as updated_at
from customers 