select
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    nullif(upper(trim(promo_code)), '') as promo_code,
    lower(trim(order_status)) as order_status,
    delivery_latitude,
    delivery_longitude,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at
from {{ source('bronze', 'orders') }}
qualify row_number() over (
    partition by order_id
    order by updated_at desc, _loaded_at desc
) = 1