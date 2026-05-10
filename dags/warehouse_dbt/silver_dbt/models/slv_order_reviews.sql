{{ 
    config(
        materialized='incremental',
        unique_key = 'review_id'
        )
}}

-- ============================================================
-- CTE: order_reviews
-- Pull raw columns from bronze and apply cleaning rules.
-- No joins — this model is strictly 1:1 with the source table.
-- ============================================================

with orders as ( 
    select 
    review_id,
    order_id,
    
    review_score,
    (review_score::INTEGER <= 2) as is_low_score,

    -- Trim and coalesce to NULL so empty strings are treated not as blank text.
    nullif(trim(review_comment_title), '') as review_comment_title,
    nullif(trim(review_comment_message), '') as review_comment_message,

    review_creation_date::timestamp as review_creation_date,
    review_answer_timestamp::timestamp as review_answer_timestamp
    from {{ source("brz", "order_reviews") }}


where review_id is not null

{% if is_incremental() %}
    and review_id not in (select review_id from {{ this }})
{% endif %}
)

select  *,
        -- audit
        {{ dbt_date.now() }} as created_at,
        {{ dbt_date.now() }} as updated_at
from orders

   
   
