select
    user_id,
    full_name,
    city,
    signup_at,
    account_status
from {{ ref('stg_users') }}