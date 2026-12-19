select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    cast(ping_timestamp as date) as ping_date,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct
from {{ ref('stg_driver_gps_pings') }}