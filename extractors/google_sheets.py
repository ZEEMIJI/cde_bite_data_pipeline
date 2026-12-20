import os
import re
from datetime import datetime, timezone

import gspread
import pandas as pd
from dotenv import load_dotenv, find_dotenv

from state import write_latest_fingerprint, make_fingerprint
from write_to_s3 import write_raw

environment = os.getenv("ENVIRONMENT", "dev")
load_dotenv(find_dotenv(f".env.{environment}"))

SERVICE_ACCOUNT_FILE = os.environ["GOOGLE_SERVICE_ACCOUNT_FILE"]

# Process for this file:
# 1. log in to Google with the service account key
# 2. for each of the 4 sheets: read every row, tidy the column names
# 3. write the whole sheet to S3 as today's snapshot
# 4. save a fingerprint of the sheet so the pipeline can tell if anyone edited it

# table name -> title of the sheet in Google Drive
SHEETS = {
    "courier_shift_incentives": "Copy of courier_shifts_incentives",
    "marketing_campaigns_promos": "Copy of marketing_campaigns_promos",
    "restaurant_commission_contracts": "Copy of restuarant_commission_contracts",
    "support_refunds_disputes": "Copy of support_refunds_disputes"
}


def clean_column_name(column_name):
    # headers only: lowercase, trim, and turn spaces or symbols into underscores
    # the values in the cells stay exactly as they are in the sheet
    column_name = column_name.strip().lower()
    return re.sub(r"[^a-z0-9]+", "_", column_name).strip("_")


def extract_sheet(client, table_name, sheet_title):
    worksheet = client.open(sheet_title).sheet1

    # first row is the header, everything below it is data
    all_values = worksheet.get_all_values()
    header_row, data_rows = all_values[0], all_values[1:]

    column_names = [clean_column_name(name) for name in header_row]
    sheet_data = pd.DataFrame(data_rows, columns=column_names)

    # these columns tell us where each row came from and when it was loaded
    sheet_data["_loaded_at"] = datetime.now(timezone.utc)
    sheet_data["_source_system"] = "google_sheets"
    sheet_data["_source_object"] = table_name
    return sheet_data


def extract_gsheets(run_date=None):
    # run_date is today (UTC) unless you pass one in to rerun a day
    run_date = run_date or datetime.now(timezone.utc).date().isoformat()

    client = gspread.service_account(filename=SERVICE_ACCOUNT_FILE)

    for table_name, sheet_title in SHEETS.items():
        sheet_data = extract_sheet(client=client, table_name=table_name, sheet_title=sheet_title)

        # full snapshot every time, the same run_date replaces that day's file
        path = write_raw(df=sheet_data, source="gsheets", table=table_name, run_date=run_date)

        # fingerprint saved only after the write worked
        write_latest_fingerprint(
            source_name=f"gsheets/{table_name}",
            latest_fingerprint=make_fingerprint(table_data=sheet_data),
        )
        print(f"{table_name}: {len(sheet_data)} rows -> {path}")


if __name__ == "__main__":
    extract_gsheets()
