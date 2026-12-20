select order_id
from {{ ref('fct_orders') }}
where order_status != 'cancelled'
  and payment_id is null