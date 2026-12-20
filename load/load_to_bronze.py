import os

from databricks import sql
from dotenv import find_dotenv, load_dotenv

environment = os.getenv("ENVIRONMENT", "dev")
load_dotenv(find_dotenv(f".env.{environment}"))

CATALOG = os.environ["DATABRICKS_CATALOG"]
SCHEMA = 'bronze'
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw_landing"

# (source folder, table name)
TABLES = [
    ("supabase", "users"),
    ("supabase", "restaurants"),
    ("supabase", "couriers"),
    ("supabase", "orders"),
    ("supabase", "order_items"),
    ("supabase", "payments"),
    ("gsheets", "courier_shift_incentives"),
    ("gsheets", "marketing_campaigns_promos"),
    ("gsheets", "restaurant_commission_contracts"),
    ("gsheets", "support_refunds_disputes"),
    ("s3_events", "app_events"),
    ("s3_events", "driver_gps_pings"),
]


def load_table(cursor, source, table_name):
    full_table_name = f"{CATALOG}.{SCHEMA}.{table_name}"

    # empty table first, mergeSchema lets databricks take the columns from the files
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {full_table_name}")

    # copy into skips files it has already loaded, so reruns only pick up new files
    cursor.execute(f"""
        COPY INTO {full_table_name}
        FROM '{VOLUME_PATH}/{source}/{table_name}/'
        FILEFORMAT = PARQUET
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)
    print(f"{table_name}: {cursor.fetchall()}")


def load_to_bronze():
    connection = sql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )
    try:
        with connection.cursor() as cursor:
            for source, table_name in TABLES:
                load_table(cursor, source, table_name)
    finally:
        connection.close()


if __name__ == "__main__":
    load_to_bronze()
    