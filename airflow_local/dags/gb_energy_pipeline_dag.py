"""
Local demonstration DAG for the GB energy pipeline.
Production runs via cloud_function/main.py triggered by Cloud Scheduler — this
DAG exists to show Airflow orchestration skills without paying for Cloud Composer.

Each task calls the same pipeline/ functions as the Cloud Function. Small metadata
(row counts, GCS URIs) passes via XCom; the actual row data round-trips through GCS.

Run locally:
    cd airflow_local
    docker compose up airflow-init  # first time only
    docker compose up
    # open http://localhost:8080, trigger the DAG manually
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

from pipeline import bronze, config, gold, load, silver
from pipeline.extract import build_session, fetch_market_index_raw

# Settlement data may not be fully published for yesterday or today yet.
DEFAULT_LOOKBACK_DAYS = 3


def _resolve_settlement_date(**context) -> str:
    """Return the settlement date as an ISO string (XCom requires JSON-serializable values).
    Accepts {"settlement_date": "YYYY-MM-DD"} in the DAG run config for backfills.
    """
    dag_run_conf = context.get("dag_run").conf if context.get("dag_run") else {}
    explicit_date = (dag_run_conf or {}).get("settlement_date")

    if explicit_date:
        settlement_date = date.fromisoformat(explicit_date)
    else:
        settlement_date = date.today() - timedelta(days=DEFAULT_LOOKBACK_DAYS)

    return settlement_date.isoformat()


def _extract_task(**context) -> dict:
    ti = context["ti"]
    settlement_date = date.fromisoformat(ti.xcom_pull(task_ids="resolve_settlement_date"))
    session = build_session()
    return fetch_market_index_raw(session, settlement_date)


def _bronze_task(**context) -> dict:
    from google.cloud import storage

    ti = context["ti"]
    settlement_date = date.fromisoformat(ti.xcom_pull(task_ids="resolve_settlement_date"))
    bronze_payload = ti.xcom_pull(task_ids="extract")

    client = storage.Client(project=config.GCP_PROJECT_ID)
    bronze_uri = bronze.write_bronze_json(client, settlement_date, bronze_payload)

    return {"bronze_uri": bronze_uri, "row_count": bronze_payload["row_count"]}


def _silver_task(**context) -> dict:
    ti = context["ti"]
    bronze_payload = ti.xcom_pull(task_ids="extract")
    bronze_info = ti.xcom_pull(task_ids="bronze")

    silver_rows = silver.parse_bronze_rows(
        bronze_payload,
        bronze_source_file=bronze_info["bronze_uri"],
        on_invalid_row="skip",
    )

    if not silver_rows:
        # Every row failed validation — the API's response shape likely changed.
        raise ValueError(
            f"All {bronze_payload['row_count']} extracted rows failed Silver validation. "
            f"Re-run scripts/test_live_pull.py to inspect the current raw shape."
        )

    bq_rows = silver.silver_rows_to_bq_json(silver_rows)
    return {"bq_rows": bq_rows, "row_count": len(bq_rows)}


def _load_task(**context) -> dict:
    from google.cloud import bigquery

    ti = context["ti"]
    silver_result = ti.xcom_pull(task_ids="silver")

    client = bigquery.Client(project=config.GCP_PROJECT_ID)
    return load.load_silver_rows(client, silver_result["bq_rows"])


def _ensure_gold_views_task(**context) -> list[str]:
    from google.cloud import bigquery

    client = bigquery.Client(project=config.GCP_PROJECT_ID)
    return gold.ensure_gold_views(client)


default_args = {
    "owner": "capitaledge-analytics",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="gb_energy_pipeline",
    description="Daily GB wholesale electricity pipeline: extract -> bronze -> silver -> load -> gold.",
    default_args=default_args,
    schedule="0 6 * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["capitaledge", "medallion"],
) as dag:

    resolve_settlement_date = PythonOperator(
        task_id="resolve_settlement_date",
        python_callable=_resolve_settlement_date,
    )

    extract = PythonOperator(
        task_id="extract",
        python_callable=_extract_task,
    )

    bronze_step = PythonOperator(
        task_id="bronze",
        python_callable=_bronze_task,
    )

    silver_step = PythonOperator(
        task_id="silver",
        python_callable=_silver_task,
    )

    load_step = PythonOperator(
        task_id="load",
        python_callable=_load_task,
    )

    ensure_gold_views = PythonOperator(
        task_id="ensure_gold_views",
        python_callable=_ensure_gold_views_task,
    )

    resolve_settlement_date >> extract >> bronze_step >> silver_step >> load_step >> ensure_gold_views
