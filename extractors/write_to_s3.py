import os

import awswrangler as wr
from dotenv import find_dotenv, load_dotenv

environment = os.getenv("ENVIRONMENT", "dev")
load_dotenv(find_dotenv(f".env.{environment}"))

BUCKET = os.environ["RAW_BUCKET"]


def write_raw(df, source, table, run_date):
    """to write raw data into s3 bucket"""
    path = f"s3://{BUCKET}/raw/{source}/{table}/load_date={run_date}/part-000.parquet"
    wr.s3.to_parquet(df=df, path=path, index=False)
    return path
