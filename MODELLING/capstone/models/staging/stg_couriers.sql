select
    courier_id,
    trim(full_name) as full_name,
    trim(phone_number) as phone_number,
    lower(trim(city)) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    created_at
from {{ source('bronze', 'couriers') }}
qualify row_number() over (
    partition by courier_id
    order by _loaded_at desc
) = 1