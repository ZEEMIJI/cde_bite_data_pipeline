select
    payment_id,
    order_id,
    payment_method,
    payment_status,
    amount,
    currency,
    attempt_number,
    created_at,
    updated_at
from {{ ref('stg_payments') }}