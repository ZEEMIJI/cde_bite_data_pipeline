select
    ticket_id,
    lower(trim(replace(order_id, '#', ''))) as order_id,
    lower(trim(reason)) as reason,
    try_cast(trim(refund_amount) as double) as refund_amount,
    lower(trim(status)) as status,
    try_cast(trim(created_at) as timestamp) as created_at
from {{ source('bronze', 'support_refunds_disputes') }}
qualify row_number() over (
    partition by ticket_id
    order by _loaded_at desc
) = 1