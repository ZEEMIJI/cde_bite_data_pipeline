select
    event_id,
    session_id,
    user_id,
    order_id,
    restaurant_id,
    lower(trim(event_name)) as event_name,
    event_timestamp,
    ingested_at,
    nullif(upper(trim(promo_code)), '') as promo_code,
    lower(trim(device_platform)) as device_platform,
    trim(app_version) as app_version,
    lower(trim(city)) as city,
    event_properties
from {{ source('bronze', 'app_events') }}
qualify row_number() over (
    partition by event_id
    order by ingested_at desc
) = 1