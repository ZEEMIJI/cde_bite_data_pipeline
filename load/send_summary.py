import argparse
import os
from datetime import datetime, timezone

import requests
from databricks import sql
from dotenv import load_dotenv, find_dotenv

environment = os.getenv("ENVIRONMENT", "dev")
load_dotenv(find_dotenv(f".env.{environment}"))

# dev uses cde_bite, prod uses cde_bite_prod (set in the env files)
CATALOG = os.environ["DATABRICKS_CATALOG"]
BRONZE_SCHEMA = f"{CATALOG}.bronze"
GOLD_SCHEMA = f"{CATALOG}.gold"

TABLES_WITH_LOAD_DATE = [
    "users", "restaurants", "couriers", "orders", "order_items", "payments",
    "courier_shift_incentives", "marketing_campaigns_promos",
    "restaurant_commission_contracts", "support_refunds_disputes",
]
EVENT_TABLES = ["app_events", "driver_gps_pings"]
GOLD_TABLES = [
    "fct_orders", "fct_order_items", "fct_payments",
    "fct_refunds", "fct_app_events", "fct_driver_gps_pings",
]


def count_rows(cursor, table_name, where_clause=""):
    # Ask Databricks how many rows the table has, optionally filtered
    cursor.execute(f"select count(*) from {table_name} {where_clause}")
    return cursor.fetchone()[0]


def build_summary(cursor):
    run_date = datetime.now(timezone.utc).date()
    lines = []

    lines.append("Bronze rows loaded today:")
    for table in TABLES_WITH_LOAD_DATE:
        rows = count_rows(cursor, f"{BRONZE_SCHEMA}.{table}", f"where load_date = '{run_date}'")
        lines.append(f"  {table}: {rows:,}")

    lines.append("")
    lines.append("Event tables (total rows):")
    for table in EVENT_TABLES:
        rows = count_rows(cursor, f"{BRONZE_SCHEMA}.{table}")
        lines.append(f"  {table}: {rows:,}")

    lines.append("")
    lines.append("GOLD tables (total rows):")
    for table in GOLD_TABLES:
        rows = count_rows(cursor, f"{GOLD_SCHEMA}.{table}")
        lines.append(f"  {table}: {rows:,}")

    return "\n".join(lines)


def send_to_discord(message):
    requests.post(
        os.environ["DISCORD_WEBHOOK_URL"],
        json={"content": message},
        timeout=10,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--status", default="success")
    parser.add_argument("--failed-task", default="")
    arguments = parser.parse_args()

    # nothing was loaded, so no counts are needed. Send one line and stop.
    if arguments.status == "nothing_new":
        message = f"Pipeline ran ({environment}): no new data, nothing was loaded."
        send_to_discord(message)
        print(message)
        return

    if arguments.status == "success":
        header = f"Pipeline SUCCEEDED ({environment})"
    else:
        header = f"Pipeline FAILED at task: {arguments.failed_task} ({environment})"

    # If Databricks itself is why we failed, the counts can't be fetched.
    # The alert must still go out, so catch the error and say so.
    try:
        with sql.connect(
            server_hostname=os.environ["DATABRICKS_HOST"],
            http_path=os.environ["DATABRICKS_HTTP_PATH"],
            access_token=os.environ["DATABRICKS_TOKEN"],
        ) as connection:
            with connection.cursor() as cursor:
                body = build_summary(cursor)
    except Exception as error:
        body = f"Row counts unavailable: {str(error)[:200]}"

    message = f"{header}\n\n{body}"
    send_to_discord(message)
    print(message)


if __name__ == "__main__":
    main()
