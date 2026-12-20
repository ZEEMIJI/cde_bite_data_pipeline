import re
from datetime import date, timedelta

import boto3
import pandas as pd

from state import write_latest_fingerprint, make_fingerprint
from write_to_s3 import BUCKET

SOURCE_BUCKET = "cde-capstone-project"

# Process for this file:
# 1. list the files in the source bucket and the files I already copied
# 2. work out the copy window: newest date I have, minus the lookback
# 3. copy every source file inside that window
# 4. save a fingerprint of ALL the source files (name + size), so the pipeline
#    can tell if a new or changed file showed up anywhere in the source

# table name -> folder in the source bucket
SOURCE_TABLES = {
    "app_events": "cdebite/app_events/",
    "driver_gps_pings": "cdebite/driver_gps_pings/",
}

# start copying this many days before the newest partition I already have
LOOKBACK_DAYS = 3

s3_client = boto3.client("s3", region_name="eu-central-1")


def list_keys(bucket, prefix):
    # every file under this prefix (only inside a year=/month=/day= folder)
    # returns {file path: file size in bytes}
    keys = {}
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if "year=" in item["Key"]:
                keys[item["Key"]] = item["Size"]
    return keys


def get_partition_date(key):
    # pulls the date out of .../year=2026/month=10/day=31/...
    match = re.search(r"year=(\d{4})/month=(\d{2})/day=(\d{2})", key)
    return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))


def copy_table(table_name, source_prefix):
    destination_prefix = f"raw/s3_events/{table_name}/"

    source_keys = list_keys(SOURCE_BUCKET, source_prefix)
    my_keys = list_keys(BUCKET, destination_prefix)

    # newest date I already have, minus the lookback
    # nothing copied yet means copy_from_date stays None and everything is copied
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

    # the fingerprint covers every file in the source (path and size), not just
    # the copy window, so it only changes when a file is added or changed
    # saved after the copy worked
    all_source_files = pd.DataFrame(
        list(source_keys.items()), columns=["file_path", "file_size"]
    )
    write_latest_fingerprint(
        source_name=f"s3_events/{table_name}",
        latest_fingerprint=make_fingerprint(table_data=all_source_files),
    )

    print(f"{table_name}: {files_copied} files copied")


def copy_s3_events():
    for table_name, source_prefix in SOURCE_TABLES.items():
        copy_table(table_name, source_prefix)


if __name__ == "__main__":
    copy_s3_events()
