{{ config(severity='warn') }}

select
    order_id,
    total_amount,
    refunded_amount
from {{ ref('fct_orders') }}
where refunded_amount > total_amount