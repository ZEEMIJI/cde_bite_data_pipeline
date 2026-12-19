select
    contract_id,
    restaurant_id,
    trim(restaurant_name) as restaurant_name,
    try_cast(trim(commission_pct) as double) as commission_pct,
    try_cast(trim(onboarding_fee) as double) as onboarding_fee,
    try_cast(trim(effective_from) as date) as effective_from,
    try_cast(trim(effective_to) as date) as effective_to
from {{ source('bronze', 'restaurant_commission_contracts') }}
qualify row_number() over (
    partition by contract_id
    order by _loaded_at desc
) = 1