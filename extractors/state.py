import json

import boto3
import pandas as pd
from botocore.exceptions import ClientError
from write_to_s3 import BUCKET

s3_client = boto3.client("s3", region_name="eu-central-1")


def state_key(table_name):
    return f"state/supabase/{table_name}.json"


def read_state(table_name):
    # returns None if the table has never been loaded
    try:
        state_file = s3_client.get_object(Bucket=BUCKET, Key=state_key(table_name))
        return json.loads(state_file["Body"].read())
    except ClientError as error:
        if error.response["Error"]["Code"] == "NoSuchKey":
            return None
        raise


def write_state(table_name, watermark, previous_watermark, run_date):
    state = {
        "watermark": watermark,
        "previous_watermark": previous_watermark,
        "run_date": run_date,
    }
    s3_client.put_object(Bucket=BUCKET, Key=state_key(table_name), Body=json.dumps(state))


METADATA_COLUMNS = ["_loaded_at", "_source_system", "_source_object"]


def make_fingerprint(table_data):
    # one number for the whole batch, it changes if any value in any row changes
    # metadata columns are left out because _loaded_at is different on every run
    data_only = table_data.drop(columns=METADATA_COLUMNS, errors="ignore")
    row_hashes = pd.util.hash_pandas_object(data_only.astype(str), index=False)
    return str(int(row_hashes.sum()))


def fingerprint_key(source_name):
    return f"state/fingerprints/{source_name}.json"


def read_fingerprints(source_name):
    # "latest" = the batch the extractor just wrote
    # "loaded" = the batch the pipeline last finished loading
    try:
        fingerprint_file = s3_client.get_object(Bucket=BUCKET, Key=fingerprint_key(source_name))
        return json.loads(fingerprint_file["Body"].read())
    except ClientError as error:
        if error.response["Error"]["Code"] == "NoSuchKey":
            return {"latest": None, "loaded": None}
        raise


def write_latest_fingerprint(source_name, latest_fingerprint):
    # only "latest" changes here, "loaded" keeps whatever it said before
    fingerprints = read_fingerprints(source_name=source_name)
    fingerprints["latest"] = latest_fingerprint
    s3_client.put_object(
        Bucket=BUCKET,
        Key=fingerprint_key(source_name),
        Body=json.dumps(fingerprints),
    )


FINGERPRINT_FOLDER = "state/fingerprints/"


def list_fingerprint_sources():
    # every source that has a fingerprint file, e.g. "supabase/orders"
    source_names = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=FINGERPRINT_FOLDER):
        for item in page.get("Contents", []):
            source_name = item["Key"][len(FINGERPRINT_FOLDER):-len(".json")]
            source_names.append(source_name)
    return source_names


def find_changed_sources():
    # a source has new data when the batch just extracted ("latest")
    # is different from the batch last loaded ("loaded")
    changed_sources = []
    for source_name in list_fingerprint_sources():
        fingerprints = read_fingerprints(source_name=source_name)
        if fingerprints["latest"] != fingerprints["loaded"]:
            changed_sources.append(source_name)
    return changed_sources


def mark_all_as_loaded():
    # called at the very end, after dbt has finished
    # "loaded" becomes whatever "latest" is, so the next run compares against it
    for source_name in list_fingerprint_sources():
        fingerprints = read_fingerprints(source_name=source_name)
        fingerprints["loaded"] = fingerprints["latest"]
        s3_client.put_object(
            Bucket=BUCKET,
            Key=fingerprint_key(source_name),
            Body=json.dumps(fingerprints),
        )
