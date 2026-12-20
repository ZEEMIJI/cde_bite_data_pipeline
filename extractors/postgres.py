import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg2

from ssm_params import get_parameters
from state import read_state, write_state, write_latest_fingerprint, make_fingerprint
from write_to_s3 import write_raw

# Process for this file:
# 1. get the database login from SSM and connect to Supabase
# 2. small tables: pull everything, write it to S3
# 3. big tables: pull only rows changed since the last run, write them to S3
# 4. after each write, save a fingerprint of the batch so the pipeline
#    can tell later whether anything actually changed

# tables small enough to pull in full on every run
FULL_SNAPSHOT_TABLES = ["users", "restaurants", "couriers"]

# tables pulled in part, as table name -> column that shows a row is new or edited
INCREMENTAL_TABLES = {
    "orders": "updated_at",
    "payments": "updated_at",
    "order_items": "created_at",
}

# each run starts one day before the saved watermark, so rows that were
# committed late or edited are still caught. The cost is that some rows
# arrive twice, and the staging models keep only the latest copy
OVERLAP_WINDOW = timedelta(days=1)


def connect_postgres(database, user, host, password, port):
    try:
        conn = psycopg2.connect(database=database, user=user, host=host, password=password, port=port)
        print("Connected to Postgres")
        return conn
    except psycopg2.OperationalError as error:
        print(f"could not connect to db: {error}")
        raise


def extract_table(conn, table_name, watermark_column=None, extract_from=None):
    # no extract_from means a full pull, otherwise only rows after that time
    if extract_from is None:
        query = f"SELECT * FROM cde_capstone_project.{table_name}"
        table_data = pd.read_sql(query, conn)
    else:
        query = f"SELECT * FROM cde_capstone_project.{table_name} WHERE {watermark_column} > %s"
        table_data = pd.read_sql(query, conn, params=(extract_from.to_pydatetime(),))

    # these columns tell us where each row came from and when it was loaded
    table_data["_loaded_at"] = datetime.now(timezone.utc)
    table_data["_source_system"] = "supabase_postgres"
    table_data["_source_object"] = table_name
    return table_data


def load_full_snapshot_table(conn, table_name, run_date):
    # pull the whole table and write it to today's folder in S3.
    # running twice on the same day just overwrites that day's file
    table_data = extract_table(conn=conn, table_name=table_name)
    write_raw(df=table_data, source="supabase", table=table_name, run_date=run_date)

    # fingerprint of this batch, saved so the gate can compare it later
    write_latest_fingerprint(
        source_name=f"supabase/{table_name}",
        latest_fingerprint=make_fingerprint(table_data=table_data),
    )


def load_incremental_table(conn, table_name, watermark_column, run_date):
    # step 1: find out where the last run stopped
    state = read_state(table_name=table_name)

    if state is None:
        # table has never been loaded, so start from the beginning
        start_watermark = None
    elif state["run_date"] == run_date:
        # a rerun on the same day: go back to where today's first run started
        # so today's folder is rebuilt in full
        start_watermark = state["previous_watermark"]
    else:
        start_watermark = state["watermark"]

    # step 2: move the start back by the overlap window
    if start_watermark is None:
        extract_from = None
    else:
        extract_from = pd.Timestamp(start_watermark) - OVERLAP_WINDOW

    # step 3: pull the rows
    table_data = extract_table(
        conn=conn,
        table_name=table_name,
        watermark_column=watermark_column,
        extract_from=extract_from,
    )

    # nothing came back, so leave S3 and the watermark as they are
    if table_data.empty:
        print(f"{table_name}: no new rows")
        return

    # step 4: write the batch to S3
    write_raw(df=table_data, source="supabase", table=table_name, run_date=run_date)

    # step 5: move the watermark forward. This comes after the write,
    # so a failed write never leaves the watermark ahead of the data
    write_state(
        table_name=table_name,
        watermark=table_data[watermark_column].max().isoformat(),
        previous_watermark=start_watermark,
        run_date=run_date,
    )

    # step 6: save the fingerprint of this batch, also only after the write worked
    write_latest_fingerprint(
        source_name=f"supabase/{table_name}",
        latest_fingerprint=make_fingerprint(table_data=table_data),
    )
    print(f"{table_name}: {len(table_data)} rows loaded")


def extract_postgres(run_date=None):
    # run_date is today (UTC) unless you pass one in to rerun or backfill a day
    run_date = run_date or datetime.now(timezone.utc).date().isoformat()

    credentials = json.loads(get_parameters("/production/supabase/database/credentials"))
    conn = connect_postgres(
        database=credentials["database_name"],
        user=credentials["username"],
        host=credentials["host"],
        password=credentials["password"],
        port=6543,
    )

    # close the connection even if one of the tables fails
    try:
        for table_name in FULL_SNAPSHOT_TABLES:
            load_full_snapshot_table(conn, table_name, run_date)
        for table_name, watermark_column in INCREMENTAL_TABLES.items():
            load_incremental_table(conn, table_name, watermark_column, run_date)
    finally:
        conn.close()


if __name__ == "__main__":
    extract_postgres()
