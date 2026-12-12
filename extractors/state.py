import json

import boto3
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