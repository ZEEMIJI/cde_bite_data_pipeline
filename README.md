# CDE Bite Data Platform

## Business Scenario and Problem Statement

CDE Bite is an on-demand food delivery platform that connects customers to local restaurants across Lisbon, Porto, Braga and Coimbra in Portugal.

Order volume is growing fast, and the operational data is spread across different tools: Postgres, AWS S3 and Google Sheets. Because of this, the business and leadership have some blind spots:

1. **Unclear order profitability.** It is hard to work out the net contribution margin per order when payment retries, promo discounts, changing restaurant commission rates, courier shift and bonus rates and support refunds sit in separate systems and manual sheets.
2. **Unexplained delivery delays.** Teams cannot tell if late or cancelled orders come from restaurant prep time, courier transit, gaps in shift coverage or peak-hour congestion across cities and cuisines.
3. **Unverified marketing and funnel performance.** There is no view of which promo codes bring repeat orders and which are one-time discount use, or where users drop off between the app and checkout.
4. **Data reliability and reconciliation friction.** Spreadsheet formatting is inconsistent, payment retries and GPS pings are duplicated, event partitions arrive late and partner contract terms change.

## Goal

Build one data platform that brings the three sources into a single warehouse, so the team and leadership can see the business in one place and trust the numbers.

My job as the data engineer is to prepare clean, trusted base tables. The analyst builds the funnels, coverage views and margin reports on top of them.

## Data Sources

| Source | What it holds | Format |
|---|---|---|
| Supabase (Postgres), schema `cde_capstone_project` | users, restaurants, couriers, orders, order_items, payments | Tables |
| AWS S3 (read-only source bucket) | app_events and driver_gps_pings, one file per day (October 2026) | Parquet |
| Google Sheets (4 files) | courier_shift_incentives, marketing_campaigns_promos, restaurant_commission_contracts, support_refunds_disputes | Static sheets |

## Architecture

```
Supabase (Postgres) ─┐
Google Sheets        ├─> Python extractors ─> S3 raw (parquet) ─> Databricks Volume
S3 telemetry         ┘                                                   │
                                                                         ▼
                          dbt Gold <─ dbt Silver <─ Bronze (Delta tables, COPY INTO)

Airflow runs the whole thing on a schedule. Discord gets the success, failure and "nothing new" messages.
```

| Layer | Where | Built by |
|---|---|---|
| Raw | S3 bucket | Python |
| Bronze | Databricks, schema `bronze` | `COPY INTO` from the Volume |
| Silver | Databricks, schema `silver` | dbt staging models |
| Gold | Databricks, schema `gold` | dbt facts and dimensions |

## Data Ingestion / Extraction

I built the extraction in Python. It takes data from the three sources and writes parquet files to S3. The code is in `extractors/`.

S3 layout: `raw/<source>/<table>/load_date=YYYY-MM-DD/part-000.parquet`. The S3 events are copied to `raw/s3_events/<table>/year=/month=/day=/`.

Every row gets metadata columns so I can trace it back: `_loaded_at`, `_source_system`, `_source_object`.

| Data | How it is extracted |
|---|---|
| users, restaurants, couriers | Full snapshot every run |
| orders, payments | Incremental on `updated_at`, with a 1 day overlap |
| order_items | Incremental on `created_at`, with a 1 day overlap |
| The 4 Google Sheets | Full snapshot every run |
| app_events, driver_gps_pings | Files copied from the source bucket, with a 3 day lookback |

How the incremental load works:

- A small state file per table (`state/supabase/<table>.json` in S3) keeps the watermark, the previous watermark and the run date.
- The watermark only moves after the file has been written to S3. If a write fails, the next run starts from the old watermark.
- A rerun on the same day starts from the previous watermark and replaces that day's folder. The raw layer is append-only and safe to rerun.
- The overlap picks up rows that were committed late or edited. The cost is that some rows come through twice, and Silver removes the duplicates.
- The Supabase credentials are kept in AWS SSM Parameter Store.

## Loading into Databricks (Bronze)

The scripts are in `load/`.

1. `upload_to_volume.py` copies the raw parquet files from S3 into a Databricks Volume. I could not give Databricks direct access to the S3 bucket, so the Volume is the workaround.
2. `load_to_bronze.py` creates each Bronze table if it does not exist, then runs `COPY INTO` with `mergeSchema`. `COPY INTO` skips files it has already loaded, so a rerun only picks up new files.

Bronze keeps the data as it arrived, with no cleaning.

## Data Modelling with dbt

The dbt project is in `MODELLING/capstone`. It uses dbt-core with the dbt-databricks adapter.

### Silver (staging)

One `stg_*` model per Bronze table, 12 in total. What they do:

- Pick the latest row per key, which removes the overlap duplicates.
- `trim()` and `lower()` on text and status columns.
- `try_cast` on the Google Sheet columns, because they arrive as text.
- Promo codes: `nullif(upper(trim(promo_code)), '')`.
- Refund order IDs: remove the `#`, trim and lowercase, so they match the order IDs.
- Duplicate GPS pings are removed by `ping_id`.
- `event_properties` in app_events stays as a raw string. I did not parse it.

### Gold (marts)

**Facts**

| Table | One row per |
|---|---|
| fct_orders | order |
| fct_order_items | order item |
| fct_payments | payment attempt |
| fct_refunds | refund ticket |
| fct_app_events | app event |
| fct_driver_gps_pings | GPS ping |

**Dimensions:** dim_users, dim_restaurants, dim_couriers, dim_campaigns, dim_commission_contracts, dim_courier_shift_incentives, dim_date. Phone numbers and emails are left out of the dimensions on purpose.

`fct_orders` is the main table. It has the payment, the approved refund, the commission, the promo campaign, the courier shift and the order timings on one row per order. Payments are summarised to one row per order before the join, so the join cannot multiply orders. Tables that have many rows per order (items, payments, events, GPS pings) carry `order_id` instead.

### How the models answer the four problems

| Problem | Where to look |
|---|---|
| Order profitability | `fct_orders` (discount, refunded amount, commission rate and amount), `dim_courier_shift_incentives`, `fct_payments` for retries |
| Delivery delays | `fct_orders` timings, `fct_driver_gps_pings`, `dim_courier_shift_incentives`, `dim_date` |
| Marketing and funnel | `fct_orders` promo and campaign columns, `fct_app_events`, `dim_campaigns` |
| Data reliability | Staging cleaning rules, the dbt tests and the reconciliation below |



## Data Quality

### What I found in the data

- 220 refund rows did not match any order. The refund `order_id` had a `#` in front and capital letters, while orders are lowercase. Fixed in staging.
- 1,489 orders had promo codes that needed cleaning.
- GPS pings had identical duplicate rows.
- The overlap windows put duplicate rows in Bronze.
- Unpaid orders are exactly the cancelled orders (1,098). Every other status has one succeeded payment.
- The succeeded payment amount equals the order total for every paid order.

### Reconciliation (Bronze to Gold)

| Table | Bronze | Gold |
|---|---|---|
| orders | 15,500 | 15,500 |
| order_items | 38,754 | 38,754 |
| payments | 17,327 | 17,327 |
| support_refunds_disputes | 662 | 662 |
| app_events | 77,490 | 77,490 |
| driver_gps_pings | 80,073 | 79,241 |

The 832 missing GPS pings are the duplicates removed in Silver.

### dbt tests

Tests run as part of `dbt build`.

- **Generic:** `unique` and `not_null` on keys, `accepted_values` on statuses, `relationships` from every fact to its dimensions. For events, refunds and pings linking back to orders, the severity is `warn`.
- **Singular** (in `tests/`):
  - `assert_one_success_per_order`: no order has more than one succeeded payment.
  - `assert_paid_unless_cancelled`: every order that is not cancelled has a payment.
  - `assert_paid_amount_matches_total`: the succeeded payment equals the order total.
  - `assert_refund_not_more_than_total`: a refund is never bigger than the order (warn).

## Orchestration (Airflow)

Airflow 3 runs in Docker with the CeleryExecutor. The DAG is `cdebite_pipeline`, scheduled `@daily`, with `catchup=False`. Each task is a `BashOperator` that runs the same scripts I run by hand.

```
extract_postgres ┐
extract_sheets   ├─> check_for_new_data ─┬─> upload_to_volume -> load_to_bronze -> dbt_build -> mark_as_loaded -> send_summary
copy_s3_events   ┘                       └─> send_nothing_new
```

### Skipping runs when nothing changed

The extractors run every time, but the Databricks steps only run when the data has changed.

- After each extract, I save a fingerprint of the data. It is one number made from every row (without the metadata columns), so it changes if any value in any row changes. For the S3 events the fingerprint is made from the list of file names and sizes.
- Each source has two fingerprints in S3 (`state/fingerprints/`). `latest` is what the extractor just wrote. `loaded` is what the pipeline last finished loading.
- `check_for_new_data` compares them. If any source is different, the pipeline loads. If not, it sends a "nothing new" message and stops.
- `mark_as_loaded` runs at the very end, after dbt has passed. If anything fails before that, `loaded` stays the same, so the next run tries again.

I did it this way because the watermark alone cannot see rows that arrive late or are edited inside the overlap window.

### Alerts

Messages go to Discord. A task is retried once after 5 minutes. If the retry fails, a failure message names the task that failed. A successful run posts the Bronze rows loaded today and the Gold table row counts.

## Environments (dev and prod)

The same code and image are used for both. An env file decides the rest. The switch is two lines in `airflow/docker-compose.yaml`: `env_file` and `ENVIRONMENT`.

| | Dev | Prod |
|---|---|---|
| Env file | `.env.dev` | `.env.prod` |
| Raw S3 bucket | dev bucket | prod bucket |
| Databricks catalog | `cde_bite` | `cde_bite_prod` |
| dbt target | `dev` | `prod` |

Prod here is simulated, using separate configuration on the same machine.

## Docker, CI and CD

The image is built from `apache/airflow:3.4.1`. It adds my Python packages, dbt in its own virtual environment, and copies in the extractors, load scripts, the dbt project, the DAG and the dbt profile. The profile only holds placeholders, so no secrets are inside the image. The image is on Docker Hub as `zeemiji/cde_bite_pipeline`.

GitHub Actions workflows are in `.github/workflows/`:

| Workflow | Runs on | What it does |
|---|---|---|
| CI Python | pull request | Checks the Python files compile |
| CI dbt | pull request | `dbt parse` with dummy credentials |
| CI Docker | pull request | Builds the image without pushing |
| CI Terraform | pull request | `terraform fmt -check` and `terraform validate`, no AWS access |
| CD Docker | merge to `main` | Builds the image and pushes it to Docker Hub |

`main` is protected. Changes go in through a pull request, and the four CI checks must pass before it can be merged. The Docker Hub login uses GitHub secrets. CI and CD never run the pipeline and have no access to the data.

## Infrastructure (Terraform)

Terraform creates the dev and prod raw S3 buckets, with versioning on. The Terraform state is kept in a separate S3 bucket.

## Assumptions

- Commission is worked out on the food subtotal for paid orders only. The rate comes from the contract that was active on the order's `placed_at` date. `commission_pct` is a whole number, so it is divided by 100.
- Only approved refunds are on `fct_orders`. Pending refunds are in `fct_refunds`.
- The refund date in the refunds sheet is the date the ticket was created, not the approval date.
- A courier shift is matched to an order by courier and pickup time inside the shift.
- `fct_orders` has no courier cost or margin column. Analysts work those out from the shift dimension.
- Orders with no courier are left as null.

## Limitations and Future Improvements

- dbt rebuilds every model on each run. For the large tables (app events and GPS pings), the next step is incremental models that merge on the unique ID.
- Bronze keeps a new snapshot of the small tables on each load, so it needs a retention or compaction policy.
- The Volume upload re-uploads every file on each run. Auto Loader would replace both the upload and `COPY INTO`.
- The extractors still run on every schedule. Change data capture (for example Airbyte) for Postgres and Auto Loader for the files would make extraction event-driven.
- A change to a row older than the overlap window is not picked up.
- Airflow only runs while Docker is running on my machine.
- Prod is simulated. In a real setup it would run on managed infrastructure, with secrets in a secrets manager, CD deploying the image, and Terraform applied from CI with an approval step.

## How to Run

You need Docker, Terraform, an AWS login (`~/.aws`), a Databricks workspace and a Discord webhook.

1. Run `terraform apply` in `TERRAFORM/` to create the buckets.
2. In Databricks, create the catalog, schema and volume once:
   ```sql
   create catalog if not exists cde_bite;
   create schema if not exists cde_bite.bronze;
   create volume if not exists cde_bite.bronze.raw_landing;
   ```
3. Create `.env.dev` in the project root with these variable names (do not commit it): `RAW_BUCKET`, `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`, `DATABRICKS_CATALOG`, `DISCORD_WEBHOOK_URL`.
4. Put the Google service account key at `airflow/secrets/google-key.json`, and create `airflow/.env` with the Airflow settings (Fernet key, `AIRFLOW_UID`, the web login).
5. From the `airflow/` folder, run:
   ```
   docker compose up -d
   ```
6. Open `localhost:8080`, unpause `cdebite_pipeline` and trigger it. The first run loads everything. The next run, with no changes, sends the "nothing new" message.

To run prod, make a `.env.prod` and change `env_file` and `ENVIRONMENT` in the compose file, create the prod catalog with the same SQL, and recreate the containers with `docker compose up -d --force-recreate`.

## Project Structure

```
.
├── extractors/       Python extractors, state and fingerprint helpers
├── load/             Volume upload, Bronze load, mark_as_loaded, Discord summary
├── MODELLING/        dbt project (staging, marts, tests)
├── airflow/          Dockerfile, docker-compose, DAG, dbt profile
├── TERRAFORM/        S3 buckets and remote state
└── .github/workflows CI and CD
```