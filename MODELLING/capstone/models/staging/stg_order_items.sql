select
    order_item_id,
    order_id,
    trim(item_name) as item_name,
    lower(trim(item_category)) as item_category,
    quantity,
    unit_price,
    line_total,
    created_at
from {{ source('bronze', 'order_items') }}
qualify row_number() over (
    partition by order_item_id
    order by _loaded_at desc
) = 1