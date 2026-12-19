select
    event_id,
    session_id,
    user_id,
    order_id,
    restaurant_id,
    event_name,
    event_timestamp,
    cast(event_timestamp as date) as event_date,
    promo_code,
    device_platform,
    city,
    ingested_at,
   timestampdiff(second, event_timestamp, ingested_at) as ingestion_lag_seconds
from {{ ref('stg_app_events') }}