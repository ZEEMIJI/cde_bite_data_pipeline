select
    shift_id,
    courier_id,
    lower(trim(city)) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    try_cast(trim(shift_start_ts) as timestamp) as shift_start_ts,
    try_cast(trim(shift_end_ts) as timestamp) as shift_end_ts,
    try_cast(trim(base_hourly_rate) as double) as base_hourly_rate,
    try_cast(trim(peak_bonus_per_order) as double) as peak_bonus_per_order
from {{ source('bronze', 'courier_shift_incentives') }}
qualify row_number() over (
    partition by shift_id
    order by _loaded_at desc
) = 1