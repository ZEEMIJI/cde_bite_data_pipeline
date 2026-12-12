import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg2

from ssm_params import get_parameters
from state import read_state, write_state
from write_to_s3 import write_raw

# small tables, just reload the whole thing every run
FULL_SNAPSHOT_TABLES = ["users", "restaurants", "couriers"]

# bigger tables, only pull new rows
# table name -> column used to spot new or changed rows
INCREMENTAL_TABLES = {
    "orders": "updated_at",
    "payments": "updated_at",
    "order_items": "created_at",
}

# start a day before the bookmark so late committed rows don't get missed
# this means some rows come through twice, silver removes the duplicates
#might change this to 0 later
OVERLAP_WINDOW = timedelta(days=1)


def connect_postgres(database, user, host, password,port):
    try:
        conn = psycopg2.connect(database=database, user=user, host=host, password=password, port=6543)
        print("Connected to Postgres")
        return conn
    except psycopg2.OperationalError as error:
        print(f"could not connect to db: {error}")
        raise


def extract_table(conn, table_name, watermark_column=None, extract_from=None):
    # no extract_from means full load
    if extract_from is None:
        query = f"SELECT * FROM cde_capstone_project.{table_name}"
        table_data = pd.read_sql(query, conn)
    else:
        query = f"SELECT * FROM cde_capstone_project.{table_name} WHERE {watermark_column} > %s"
        table_data = pd.read_sql(query, conn, params=(extract_from.to_pydatetime(),))

    # metadata so i can trace every row back to its load
    table_data["_loaded_at"] = datetime.now(timezone.utc)
    table_data["_source_system"] = "supabase_postgres"
    table_data["_source_object"] = table_name
    return table_data


def load_full_snapshot_table(conn, table_name, run_date):
    table_data = extract_table(conn=conn, table_name=table_name)
    # same run_date means same path, so a rerun just replaces today's file
    write_raw(df=table_data, source="supabase", table=table_name, run_date=run_date)


def load_incremental_table(conn, table_name, watermark_column, run_date):
    state = read_state(table_name=table_name)

    if state is None:
        # first time this table is loaded, so take everything
        start_watermark = None
    elif state["run_date"] == run_date:
        # already ran today. go back to where today's first run started
        # so the day's folder is rebuilt in full and replaced
        start_watermark = state["previous_watermark"]
    else:
        start_watermark = state["watermark"]

    if start_watermark is None:
        extract_from = None
    else:
        extract_from = pd.Timestamp(start_watermark) - OVERLAP_WINDOW

    table_data = extract_table(
        conn=conn,
        table_name=table_name,
        watermark_column=watermark_column,
        extract_from=extract_from,
    )

    # nothing new, leave the folder and the bookmark alone
    if table_data.empty:
        print(f"{table_name}: no new rows")
        return

    write_raw(df=table_data, source="supabase", table=table_name, run_date=run_date)

    # only move the bookmark once the write has worked
    write_state(
        table_name=table_name,
        watermark=table_data[watermark_column].max().isoformat(),
        previous_watermark=start_watermark,
        run_date=run_date,
    )
    print(f"{table_name}: {len(table_data)} rows loaded")


def extract_postgres(run_date=None):
    # defaults to today (UTC), can pass a date in to rerun or backfill a day
    run_date = run_date or datetime.now(timezone.utc).date().isoformat()

    credentials = json.loads(get_parameters("/production/supabase/database/credentials"))
    conn = connect_postgres(
        database=credentials["database_name"],
        user=credentials["username"],
        host=credentials["host"],
        password=credentials["password"],
        port=6543
    )

    try:
        for table_name in FULL_SNAPSHOT_TABLES:
            load_full_snapshot_table(conn, table_name, run_date)
        for table_name, watermark_column in INCREMENTAL_TABLES.items():
            load_incremental_table(conn, table_name, watermark_column, run_date)
    finally:
        conn.close()


if __name__ == "__main__":
    extract_postgres()