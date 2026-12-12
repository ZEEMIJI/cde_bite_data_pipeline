import re
from datetime import date, timedelta

import boto3

from write_to_s3 import BUCKET

SOURCE_BUCKET = "cde-capstone-project"

# table name -> folder in the source bucket
SOURCE_TABLES = {
    "app_events": "cdebite/app_events/",
    "driver_gps_pings": "cdebite/driver_gps_pings/",
}

# start copying this many days before the newest partition i already have
LOOKBACK_DAYS = 3

s3_client = boto3.client("s3", region_name="eu-central-1")


def list_keys(bucket, prefix):
    # every file path under this prefix (only the ones inside a year=/month=/day= folder)
    keys = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if "year=" in item["Key"]:
                keys.append(item["Key"])
    return keys


def get_partition_date(key):
    # pulls the date out of .../year=2026/month=10/day=31/...
    match = re.search(r"year=(\d{4})/month=(\d{2})/day=(\d{2})", key)
    return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))


def copy_table(table_name, source_prefix):
    destination_prefix = f"raw/s3_events/{table_name}/"

    source_keys = list_keys(SOURCE_BUCKET, source_prefix)
    my_keys = list_keys(BUCKET, destination_prefix)

    # newest date i already have, minus the lookback
    # if i have nothing yet, copy_from_date stays None and everything gets copied
    copy_from_date = None
    if my_keys:
        newest_date = max(get_partition_date(key) for key in my_keys)
        copy_from_date = newest_date - timedelta(days=LOOKBACK_DAYS)

    files_copied = 0
    for source_key in source_keys:
        if copy_from_date is not None and get_partition_date(source_key) < copy_from_date:
            continue

        destination_key = destination_prefix + source_key[len(source_prefix):]
        s3_client.copy(
            CopySource={"Bucket": SOURCE_BUCKET, "Key": source_key},
            Bucket=BUCKET,
            Key=destination_key,
        )
        files_copied += 1

    print(f"{table_name}: {files_copied} files copied")


def copy_s3_events():
    for table_name, source_prefix in SOURCE_TABLES.items():
        copy_table(table_name, source_prefix)


if __name__ == "__main__":
    copy_s3_events()