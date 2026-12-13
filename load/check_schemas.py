import io
import os
from collections import defaultdict

import boto3
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()
BUCKET = os.environ["RAW_BUCKET"]
s3_client = boto3.client("s3", region_name="eu-central-1")


def check_schemas(prefix):
    # prefix is one table folder, e.g. raw/supabase/orders/
    schemas = defaultdict(list)   # schema -> files that have it
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                body = s3_client.get_object(Bucket=BUCKET, Key=item["Key"])["Body"].read()
                schema = pq.read_schema(io.BytesIO(body))
                columns = tuple((field.name, str(field.type)) for field in schema)
                schemas[columns].append(item["Key"])

    print(f"{prefix}: {len(schemas)} different schema(s)")
    if len(schemas) > 1:
        for columns, files in schemas.items():
            print(f"  {len(files)} files, e.g. {files[0]}")
            print(f"  columns: {columns}")

if __name__ == "__main__":
    table_prefixes = [
        "raw/supabase/users/",
        "raw/supabase/restaurants/",
        "raw/supabase/couriers/",
        "raw/supabase/orders/",
        "raw/supabase/order_items/",
        "raw/supabase/payments/",
        "raw/gsheets/courier_shift_incentives/",
        "raw/gsheets/marketing_campaigns_promos/",
        "raw/gsheets/restaurant_commission_contracts/",
        "raw/gsheets/support_refunds_disputes/",
        "raw/s3_events/app_events/",
        "raw/s3_events/driver_gps_pings/",
    ]
    for table_prefix in table_prefixes:
        check_schemas(table_prefix)