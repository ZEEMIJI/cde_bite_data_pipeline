select
    payment_id,
    order_id,
    lower(trim(payment_method)) as payment_method,
    lower(trim(payment_status)) as payment_status,
    amount,
    upper(trim(currency)) as currency,
    trim(provider_txn_ref) as provider_txn_ref,
    attempt_number,
    created_at,
    updated_at
from {{ source('bronze', 'payments') }}
qualify row_number() over (
    partition by payment_id
    order by updated_at desc, _loaded_at desc
) = 1