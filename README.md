# CapitalEdge Analytics — GB Energy Market Data Pipeline

A cloud-based, automated data pipeline that ingests, stages, transforms, and
incrementally loads GB (Great Britain) wholesale electricity market data,
built as a capstone adaptation of CapitalEdge Analytics' original brief.

**Brief deviations, both pre-approved:**
- **Azure → Google Cloud Platform (GCP)** — Cloud Storage, BigQuery, Cloud
  Functions, and Cloud Scheduler in place of the brief's Azure stack.
- **Generic global market data → GB wholesale electricity Market Index
  Data** — sourced from Elexon's BMRS Insights API, framed as the kind of
  energy-sector market data an investment/advisory firm like CapitalEdge
  would track for client-facing analysis.

---

## What this pipeline does

Every day, without anyone running a script or watching a terminal, this
system:

1. **Extracts** Market Index Data (settlement price and volume, by
   provider and settlement period) from the live Elexon BMRS API.
2. **Lands it untouched** in Cloud Storage (the **Bronze** layer) — an
   immutable, auditable copy of exactly what the API returned.
3. **Parses, validates, types, and deduplicates** it into BigQuery (the
   **Silver** layer) — `silver_market_index`, one row per
   `(settlement_date, settlement_period, data_provider)`.
4. **Loads it incrementally** via a staging-table + `MERGE` pattern, so
   re-running a day that was already loaded updates existing rows instead
   of duplicating them.
5. **Aggregates it into business-ready views** (the **Gold** layer) —
   `gold_daily_price_summary` (daily VWAP, min/max price, volume) and
   `gold_provider_comparison` (per-period spread between the two market
   data providers).

This is a real implementation of a **medallion architecture**
(Bronze → Silver → Gold), running on a **fully automated daily schedule**
in the cloud, with **zero manual data extraction** — directly addressing
every specific problem named in the original brief (manual extraction,
staging delays, lack of incremental loading, scaling issues, inconsistent
data).

---

## Architecture

Two layers exist side by side, deliberately:

```
┌──────────────────────────────────────────────────────────────────┐
│  LOCAL / REPO — DEMONSTRATION LAYER                               │
│                                                                     │
│  Apache Airflow (Docker, run on demand)                           │
│  DAG: resolve_settlement_date → extract → bronze → silver →       │
│       load → ensure_gold_views                                    │
│                                                                     │
│  Calls the SAME pipeline/ code as production below.               │
│  Exists to demonstrate genuine Airflow orchestration skill         │
│  without paying for an always-on Cloud Composer environment.       │
└──────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────┐
│  GCP — PRODUCTION LAYER (what actually runs daily, unattended)     │
│                                                                     │
│  Cloud Scheduler (cron, 06:00 UTC daily)                           │
│        │ OIDC-authenticated POST                                  │
│        ▼                                                           │
│  Cloud Function: capitaledge-daily-pipeline                       │
│        │  runs pipeline/: extract → bronze → silver → load        │
│        ▼                                                           │
│  ┌─────────────┐      ┌──────────────────────────────────────┐   │
│  │ Cloud        │      │ BigQuery                              │   │
│  │ Storage      │      │                                        │   │
│  │ (Bronze)     │ ───▶ │ silver_market_index  (Silver, typed)  │   │
│  │ raw JSON,    │      │        │                                │   │
│  │ partitioned  │      │        ▼                                │   │
│  │ by date      │      │ gold_daily_price_summary (Gold, view) │   │
│  │              │      │ gold_provider_comparison (Gold, view) │   │
│  └─────────────┘      └──────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────┘
```

### Why Cloud Scheduler + Cloud Functions instead of Cloud Composer

The brief names Airflow as the orchestration tool. **Cloud Composer**
(GCP's managed Airflow) was evaluated and deliberately not used for the
production path: it runs as an always-on GKE cluster, billed continuously
whether or not it's doing anything, which is significant overkill — and a
real cost risk on a free-tier project — for a single linear daily job with
four steps. **Cloud Scheduler + Cloud Functions** is the serverless-native
equivalent: it costs nothing when idle, requires no cluster management,
and provides the same automated, scheduled, hands-off execution the brief
actually needs.

Airflow itself isn't dropped — it runs locally via Docker (see
`airflow_local/`), calling the exact same pipeline code, so the DAG-based
orchestration the brief names is genuinely demonstrated, just not paying
for a cloud-hosted cluster to do it.

### Why Gold is implemented as views, not materialized tables

At this data volume (under 200 rows per day), recomputing the aggregation
on every query costs nothing meaningful, and a view always reflects the
latest Silver data automatically — no separate refresh step to schedule,
monitor, or forget. A materialized table would be the right call at much
higher query volume; noted here as the production-scale alternative, not
needed at this project's scale.

---

## Tech stack

| Brief's stack | This project |
|---|---|
| Azure | **GCP**: Cloud Storage, BigQuery, Cloud Functions, Cloud Scheduler |
| Python | Python 3.12/3.13 |
| API | Elexon BMRS Insights API (`data.elexon.co.uk`) — no API key required |
| Airflow | Apache Airflow 3.0.2, local-only via Docker Compose (see rationale above) |

---

## Repository structure

```
capitaledge-gb-energy-pipeline/
│
├── README.md                          # this file
├── requirements.txt                   # local dev dependencies
├── .env.example                       # template for required env vars
├── .gitignore
│
├── pipeline/                           # core ETL logic — shared by every
│   │                                   # orchestration layer (Cloud
│   │                                   # Function, Airflow, local scripts)
│   ├── config.py                       # bucket/dataset/table names, constants
│   ├── extract.py                      # Elexon API client (Bronze input)
│   ├── bronze.py                       # raw JSON → GCS, untouched
│   ├── silver.py                       # parse, validate, type, dedupe
│   ├── load.py                         # staging table + incremental MERGE
│   └── gold.py                         # creates/refreshes the Gold views
│
├── cloud_function/                     # PRODUCTION orchestration layer
│   ├── main.py                         # HTTP entry point (Cloud Scheduler target)
│   └── requirements.txt                # deployed function's runtime deps
│
├── airflow_local/                      # DEMONSTRATION orchestration layer
│   ├── docker-compose.yaml             # local Airflow (LocalExecutor)
│   ├── README.md                       # Airflow-specific setup + troubleshooting
│   └── dags/
│       └── gb_energy_pipeline_dag.py   # 6-task DAG, calls pipeline/ directly
│
├── sql/
│   ├── silver_schema.sql                # CREATE TABLE silver_market_index
│   ├── silver_merge_incremental.sql     # the incremental MERGE statement
│   ├── gold_daily_summary.sql           # Gold view: daily VWAP/min/max/volume
│   └── gold_provider_comparison.sql     # Gold view: per-period provider spread
│
├── scripts/                             # one-off setup/diagnostic scripts —
│   │                                    # NOT part of the running pipeline
│   ├── verify_gcp_setup.py              # confirms bucket/dataset access work
│   ├── test_live_pull.py                # one real API call, inspect raw shape
│   ├── test_end_to_end.py               # full local run: extract→bronze→silver→load
│   ├── deploy_cloud_function.sh         # packages + deploys the Cloud Function
│   └── setup_scheduler.sh               # grants IAM + creates the Scheduler job
│
├── tests/                               # smoke tests, one per pipeline/ module
│   ├── test_extract_smoke.py
│   ├── test_bronze_smoke.py
│   ├── test_silver_smoke.py
│   ├── test_load_smoke.py
│   ├── test_gold_smoke.py
│   ├── test_cloud_function_smoke.py
│   └── test_airflow_dag_smoke.py
│
└── docs/
    ├── data_dictionary.md               # column definitions, per layer
    ├── medallion_architecture.md        # what each layer's contract is, and why
    └── design_decisions.md              # every non-obvious choice, explained
```

---

## Data source

**Elexon BMRS Insights API** — Market Index Data
(`GET https://data.elexon.co.uk/bmrs/api/v1/balancing/pricing/market-index`)

- No authentication required.
- Two data providers: `APXMIDP` and `N2EXMIDP` (confirmed against a live
  API response — not the shorter `APX`/`N2EX` names found in casual
  documentation).
- A `price`/`volume` of exactly `0.0` is a valid value (the provider
  quoted no trades for that period) — not treated as missing data.
- **Settlement-date rollover**: a settlement period's `startTime` can
  fall on one UTC calendar day while its own `settlementDate` field
  reports the next day (periods near midnight roll over). Every layer of
  this pipeline groups and partitions by the row's *own* `settlementDate`
  field — never by the date that was requested from the API.

---

## Schema (Silver layer: `silver_market_index`)

| Column | Type | Notes |
|---|---|---|
| `settlement_date` | DATE | Partition key |
| `settlement_period` | INTEGER | 1–50 (48 normally; up to 50 on clock-change days) |
| `data_provider` | STRING | `APXMIDP` or `N2EXMIDP`; clustering key |
| `price_gbp_per_mwh` | FLOAT | `0.0` is valid, not missing |
| `volume_mwh` | FLOAT | `0.0` is valid, not missing |
| `period_start_time` | TIMESTAMP | UTC |
| `ingestion_timestamp` | TIMESTAMP | When `extract.py` fetched this data |
| `bronze_source_file` | STRING | `gs://` URI — traces every row back to its exact Bronze file |
| `loaded_at` | TIMESTAMP | When this row was last written by the MERGE |

Natural key / dedup + MERGE key: `(settlement_date, settlement_period, data_provider)`.

---

## Setup — production path (Cloud Function + Scheduler)

1. **GCP project setup** — create a project, enable the Storage, BigQuery,
   Cloud Functions, Cloud Scheduler, Cloud Build, Artifact Registry, and
   Cloud Run APIs; create a GCS bucket and BigQuery dataset; create a
   service account (`capitaledge-pipeline-sa`) with `Storage Object
   Admin`, `Storage Admin`* , `BigQuery Data Editor`, and `BigQuery Job
   User` roles.
   *(\*`Storage Admin` is used in place of a narrower role because `Storage
   Object Admin` alone does not grant `storage.buckets.get` — see
   `docs/design_decisions.md`.)*

2. **Create the BigQuery objects** — run `sql/silver_schema.sql`,
   `sql/gold_daily_summary.sql`, and `sql/gold_provider_comparison.sql`
   directly in BigQuery Studio.

3. **Configure environment variables** — copy `.env.example` to `.env`
   and fill in real values (`GOOGLE_APPLICATION_CREDENTIALS`,
   `GCP_PROJECT_ID`, `BRONZE_BUCKET`, `BQ_DATASET`).

4. **Deploy the Cloud Function:**
   ```bash
   source .env
   ./scripts/deploy_cloud_function.sh
   ```

5. **Set up the daily trigger:**
   ```bash
   ./scripts/setup_scheduler.sh
   ```

6. **Verify it end to end** (optional, but recommended before trusting
   the 6am schedule):
   ```bash
   gcloud scheduler jobs run capitaledge-daily-pipeline-trigger \
     --location=europe-west2 --project=$GCP_PROJECT_ID
   ```
   Then check `silver_market_index` in BigQuery for a row with a fresh
   `loaded_at` timestamp.

---

## Setup — local development & testing

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
source .env
```

Useful local scripts:
```bash
python -m scripts.verify_gcp_setup     # confirm GCS + BigQuery access work
python -m scripts.test_live_pull       # one real API call, inspect the raw shape
python -m scripts.test_end_to_end      # full local run: extract → bronze → silver → load
```

Run the test suite:
```bash
PYTHONPATH=. python tests/test_extract_smoke.py
PYTHONPATH=. python tests/test_bronze_smoke.py
PYTHONPATH=. python tests/test_silver_smoke.py
PYTHONPATH=. python tests/test_load_smoke.py
PYTHONPATH=. python tests/test_gold_smoke.py
PYTHONPATH=. python tests/test_cloud_function_smoke.py
```

## Setup — local Airflow demonstration

See `airflow_local/README.md` for full setup, including the specific
Airflow 3.x configuration issues encountered and fixed during this
project (auth manager module path, execution API server URL, missing
DAG Processor/Triggerer services) — kept there in detail since they're
Airflow-specific, not pipeline-specific.

---

## What's genuinely automated vs. what requires the demo layer running

Worth being explicit about this distinction: the **Cloud Function +
Cloud Scheduler** path is the only piece that satisfies the brief's
"automated, daily, no manual extraction" requirement unattended — it
runs in GCP regardless of whether any laptop is on. The **local Airflow**
layer only executes while its Docker containers are actually running on
someone's machine; it demonstrates the orchestration logic and
incremental-load correctness, but is not itself a substitute for the
cloud-scheduled path.

---

## Further reading

- `docs/medallion_architecture.md` — what each layer's contract is, and why
- `docs/design_decisions.md` — every non-obvious choice made during this
  build, including real debugging encountered along the way (GCP IAM
  propagation delays, Airflow 3.x's split execution-API architecture,
  BigQuery permission scoping)
- `docs/data_dictionary.md` — full column-level definitions