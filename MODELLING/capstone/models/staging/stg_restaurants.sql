select
    restaurant_id,
    trim(restaurant_name) as restaurant_name,
    lower(trim(cuisine_type)) as cuisine_type,
    lower(trim(city)) as city,
    trim(street_address) as street_address,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at,
    updated_at
from {{ source('bronze', 'restaurants') }}
qualify row_number() over (
    partition by restaurant_id
    order by updated_at desc, _loaded_at desc
) = 1