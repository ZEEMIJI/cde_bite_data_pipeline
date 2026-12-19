with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select
        order_id,
        count_if(payment_status = 'failed') as failed_attempts,
        count_if(payment_status = 'succeeded') > 0 as is_paid,
        max(case when payment_status = 'succeeded' then payment_id end) as payment_id,
        max(case when payment_status = 'succeeded' then payment_method end) as paid_method
    from {{ ref('stg_payments') }}
    group by order_id
),

refunds as (
    select
        order_id,
        sum(refund_amount) as refunded_amount,
        max_by(ticket_id, created_at) as refund_ticket_id
    from {{ ref('stg_support_refunds_disputes') }}
    where status = 'approved'
    group by order_id
),

campaigns as (
    select campaign_promo_id, promo_code
    from {{ ref('stg_marketing_campaigns_promos') }}
),

contracts as (
    select
        contract_id,
        restaurant_id,
        commission_pct / 100 as commission_rate,
        effective_from,
        coalesce(effective_to, to_date('9999-12-31')) as effective_to
    from {{ ref('stg_restaurant_commission_contracts') }}
),

courier_shifts as (
    select
        o.order_id,
        s.shift_id,
        s.base_hourly_rate,
        s.peak_bonus_per_order
    from orders o
    join {{ ref('stg_courier_shift_incentives') }} s
        on s.courier_id = o.courier_id
        and o.picked_up_at between s.shift_start_ts and s.shift_end_ts
    qualify row_number() over (
        partition by o.order_id
        order by s.shift_start_ts desc
    ) = 1
),

joined as (
    select
        -- keys
        o.order_id,
        o.user_id,
        o.restaurant_id,
        o.courier_id,
        c.campaign_promo_id,
        ct.contract_id,
        cs.shift_id,
        p.payment_id,
        r.refund_ticket_id,

        -- order details
        o.order_status,
        o.promo_code,
        o.promo_code is not null as used_promo,
        case
            when o.order_status != 'cancelled' then row_number() over (
                partition by o.user_id, (o.order_status != 'cancelled')
                order by o.placed_at
            ) > 1
        end as is_repeat_order,

        -- amounts from the order
        o.subtotal_amount,
        o.delivery_fee,
        o.discount_amount,
        o.total_amount,
        coalesce(r.refunded_amount, 0) as refunded_amount,

        -- payment summary
        coalesce(p.is_paid, false) as is_paid,
        p.paid_method,
        coalesce(p.failed_attempts, 0) as payment_failed_attempts,

        -- rates used in the calculations
        ct.commission_rate,
        cs.base_hourly_rate,
        cs.peak_bonus_per_order,

        -- timing
        o.placed_at,
        cast(o.placed_at as date) as placed_date,
        hour(o.placed_at) as placed_hour,
        dayofweek(o.placed_at) as placed_day_of_week,
        o.preparing_at,
        o.picked_up_at,
        o.delivered_at,
        o.cancelled_at,
        timestampdiff(minute, o.placed_at, o.preparing_at) as minutes_to_accept,
        timestampdiff(minute, o.preparing_at, o.picked_up_at) as minutes_preparing,
        timestampdiff(minute, o.picked_up_at, o.delivered_at) as minutes_in_transit,
        timestampdiff(minute, o.placed_at, o.delivered_at) as minutes_placed_to_delivered,
        case
            when o.cancelled_at is null then null
            when o.picked_up_at is not null then 'after_pickup'
            when o.preparing_at is not null then 'during_prep'
            else 'before_prep'
        end as cancelled_stage
    from orders o
    left join payments p on p.order_id = o.order_id
    left join refunds r on r.order_id = o.order_id
    left join campaigns c on c.promo_code = o.promo_code
    left join contracts ct
        on ct.restaurant_id = o.restaurant_id
        and cast(o.placed_at as date) between ct.effective_from and ct.effective_to
    left join courier_shifts cs on cs.order_id = o.order_id
),

costed as (
    select
        *,
        case when is_paid then (subtotal_amount - discount_amount) * commission_rate else 0 end as commission_amount,
        case when is_paid then delivery_fee else 0 end as delivery_fee_revenue,
        case when is_paid then discount_amount else 0 end as discount_cost
    from joined
)

select
    -- keys
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    campaign_promo_id,
    contract_id,
    shift_id,
    payment_id,
    refund_ticket_id,

    -- order details
    order_status,
    cancelled_stage,
    promo_code,
    is_repeat_order,

    -- when it happened
    placed_date,
    placed_at,
    placed_hour,
    placed_day_of_week,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,

    -- how long each stage took (minutes)
    minutes_to_accept,
    minutes_preparing,
    minutes_in_transit,
    minutes_placed_to_delivered,

    -- money
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    commission_rate,
    commission_amount,

    -- payment and refund
    payment_failed_attempts,
    refunded_amount
from costed