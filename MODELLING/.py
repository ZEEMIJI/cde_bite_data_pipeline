KEYS = {
    "users": "user_id",
    "restaurants": "restaurant_id",
    "couriers": "courier_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
    "courier_shift_incentives": "shift_id",
    "marketing_campaigns_promos": "campaign_promo_id",
    "restaurant_commission_contracts": "contract_id",
    "support_refunds_disputes": "ticket_id",
    "app_events": "event_id",
    "driver_gps_pings": "ping_id",
}

queries = [
    f"select '{t}' as table_name, count(*) as total_rows, "
    f"count(distinct {k}) as distinct_keys, "
    f"count(*) - count(distinct {k}) as duplicate_rows, "
    f"count_if({k} is null) as null_keys "
    f"from cde_bite.bronze.{t}"
    for t, k in KEYS.items()
]
print("\nunion all\n".join(queries))