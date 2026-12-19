select order_id
from {{ ref('stg_payments') }}
where payment_status = 'succeeded'
group by order_id
having count(*) > 1