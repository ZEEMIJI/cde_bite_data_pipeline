select
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at
from {{ ref('stg_restaurants') }}