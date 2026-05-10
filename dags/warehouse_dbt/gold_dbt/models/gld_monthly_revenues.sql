{{
    config(
        materialized='incremental',
        unique_key='revenue_month',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

{#

    PURPOSE:
        Monthly revenue and order performance summary for business
        reporting and dashboards. Each row represents one calendar
        month, containing total revenue, order volume, and
        month-over-month growth rates for both metrics.

        This is a data mart which consumed directly by
        dashboards, analysts, and stakeholders.
#}


with delivered_orders as (
    select
        order_id,
        order_purchase_timestamp
    from {{ ref('slv_orders_enriched') }}
    where is_delivered = true
        and order_purchase_timestamp is not null
)

,payments_agg as (
    select
        order_id,
        round(sum(payment_value), 2) as total_payment_value,
        count(*) as payment_installments_count
    from {{ ref('slv_order_payments') }}
    group by order_id
)

,joined as (
    select
        date_trunc('month', o.order_purchase_timestamp::timestamp)  as revenue_month,
        o.order_id,
        p.total_payment_value
    from delivered_orders o
    left join payments_agg p on o.order_id = p.order_id
)

,monthly as (
    select
        revenue_month,
        count(distinct order_id) as order_count,
        round(sum(total_payment_value), 2) as total_revenue,
        round(
            sum(total_payment_value)
            / nullif(count(distinct order_id), 0), 2) as avg_order_value

    from joined
    group by revenue_month
),

growth as (
    select
        revenue_month,
        order_count,
        total_revenue,
        avg_order_value,
        lag(total_revenue) over (order by revenue_month) as prev_month_revenue,
        lag(order_count) over (order by revenue_month) as prev_month_order_count,

        -- MoM revenue growth rate (%)
        case
            when lag(total_revenue) over (order by revenue_month) is not null
                 and lag(total_revenue) over (order by revenue_month) != 0
            then round(
                (
                    total_revenue
                    - lag(total_revenue) over (order by revenue_month)
                )
                / lag(total_revenue) over (order by revenue_month)
                * 100
            , 2)
            else null
        end as revenue_mom_growth_pct,
    from monthly
)

select
    revenue_month,
    order_count,
    prev_month_order_count,
    order_count_mom_growth_pct,
    total_revenue,
    avg_order_value,
    prev_month_revenue,
    revenue_mom_growth_pct,

    -- Audit 
    {{ dbt_date.now() }}                        as created_at,
    {{ dbt_date.now() }}                        as updated_at

from growth

{% if is_incremental() %}
    where revenue_month >= date_trunc('month', current_date - interval '1 month')
{% endif %}