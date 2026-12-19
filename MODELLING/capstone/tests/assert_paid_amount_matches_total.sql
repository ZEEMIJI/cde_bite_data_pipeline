select o.order_id
from {{ ref('stg_orders') }} o
join {{ ref('stg_payments') }} p on p.order_id = o.order_id
where p.payment_status = 'succeeded'
  and round(p.amount, 2) != round(o.total_amount, 2)