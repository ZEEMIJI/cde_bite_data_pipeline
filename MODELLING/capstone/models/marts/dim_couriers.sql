select
    courier_id,
    full_name,
    city,
    vehicle_type,
    created_at
from {{ ref('stg_couriers') }}