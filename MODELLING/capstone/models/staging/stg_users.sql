select
    user_id,
    trim(full_name) as full_name,
    lower(trim(email)) as email,
    trim(phone_number) as phone_number,
    lower(trim(city)) as city,
    signup_at,
    lower(trim(account_status)) as account_status,
    updated_at
from {{ source('bronze', 'users') }}
qualify row_number() over (
    partition by user_id
    order by updated_at desc, _loaded_at desc
) = 1