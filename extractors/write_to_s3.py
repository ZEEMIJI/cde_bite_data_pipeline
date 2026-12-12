import os
from dotenv import load_dotenv
import awswrangler as wr

load_dotenv()

BUCKET = os.environ["RAW_BUCKET"]

def write_raw(df, source, table, run_date):
    """to write raw data into s3 bucket"""
    path = f"s3://{BUCKET}/raw/{source}/{table}/load_date={run_date}/part-000.parquet"
    wr.s3.to_parquet(df=df, path=path, index=False)
    return path