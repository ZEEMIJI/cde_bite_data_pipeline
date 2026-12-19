select
    campaign_promo_id,
    trim(campaign_name) as campaign_name,
    nullif(upper(trim(promo_code)), '') as promo_code,
    lower(trim(discount_type)) as discount_type,
    try_cast(trim(discount_value) as double) as discount_value,
    try_cast(trim(min_order_subtotal) as double) as min_order_subtotal,
    try_cast(trim(start_date) as date) as start_date,
    try_cast(trim(end_date) as date) as end_date,
    lower(trim(target_city)) as target_city
from {{ source('bronze', 'marketing_campaigns_promos') }}
qualify row_number() over (
    partition by campaign_promo_id
    order by _loaded_at desc
) = 1