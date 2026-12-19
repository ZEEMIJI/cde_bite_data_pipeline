select
    ticket_id,
    order_id,
    reason,
    refund_amount,
    status,
    created_at
from {{ ref('stg_support_refunds_disputes') }}