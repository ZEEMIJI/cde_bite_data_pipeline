select order_id
from {{ ref('fct_orders') }}
where order_status != 'cancelled'
  and not is_paid