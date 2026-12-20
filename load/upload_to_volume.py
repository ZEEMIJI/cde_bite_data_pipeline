import io
import os
from dotenv import load_dotenv
import boto3
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv, find_dotenv

environment = os.getenv("ENVIRONMENT", "dev")
load_dotenv(find_dotenv(f".env.{environment}"))

BUCKET = os.environ["RAW_BUCKET"]

CATALOG = os.environ["DATABRICKS_CATALOG"]
VOLUME_PATH = f"/Volumes/{CATALOG}/bronze/raw_landing"
RAW_PREFIX = "raw/"

s3_client = boto3.client("s3", region_name="eu-central-1")

def list_raw_keys():
    # every parquet file under my raw/ in my bucket (state/ is left out)
    keys = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=RAW_PREFIX):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                keys.append(item["Key"])
    return keys

def upload_to_volume():
    workspace = WorkspaceClient(
        host=f"https://{os.environ['DATABRICKS_HOST']}",
        token=os.environ["DATABRICKS_TOKEN"],
    )

    keys = list_raw_keys()
    for key in keys:
        file_content = s3_client.get_object(Bucket=BUCKET, Key=key)["Body"].read()

        # drop the leading raw/ so the volume looks like supabase/orders/load_date=.../
        volume_file_path = f"{VOLUME_PATH}/{key[len(RAW_PREFIX):]}"

        # overwrite=True so rerunning the job just replaces the same file
        workspace.files.upload(volume_file_path, io.BytesIO(file_content), overwrite=True)

    print(f"{len(keys)} files uploaded to {VOLUME_PATH}")


if __name__ == "__main__":
    upload_to_volume()
