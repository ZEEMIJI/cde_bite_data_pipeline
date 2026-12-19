select
    order_item_id,
    order_id,
    item_name,
    item_category,
    quantity,
    unit_price,
    line_total,
    created_at
from {{ ref('stg_order_items') }}