"""
HTTP-triggered Cloud Function entry point. Cloud Scheduler calls this once a day.
Runs extract -> bronze -> silver -> load for a given settlement date.

Deploy:
    gcloud functions deploy capitaledge-daily-pipeline \\
        --gen2 --runtime=python313 --region=europe-west2 \\
        --source=. --entry-point=run_pipeline --trigger-http \\
        --no-allow-unauthenticated \\
        --service-account=capitaledge-pipeline-sa@<project-id>.iam.gserviceaccount.com \\
        --memory=256MB --timeout=120s
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

import functions_framework
from flask import Request
from google.cloud import bigquery, storage

from pipeline import bronze, config, load, silver
from pipeline.extract import build_session, fetch_market_index_raw

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

# Settlement data may not be fully published for yesterday or today yet.
DEFAULT_LOOKBACK_DAYS = 3


def _resolve_settlement_date(request: Request) -> date:
    """Return the settlement date to run for.

    Defaults to today - DEFAULT_LOOKBACK_DAYS. Accepts an override via
    ?settlement_date=YYYY-MM-DD or JSON body for manual backfills.
    """
    explicit_date = request.args.get("settlement_date")
    if not explicit_date and request.is_json:
        explicit_date = (request.get_json(silent=True) or {}).get("settlement_date")

    if explicit_date:
        return date.fromisoformat(explicit_date)

    return date.today() - timedelta(days=DEFAULT_LOOKBACK_DAYS)


@functions_framework.http
def run_pipeline(request: Request):
    """HTTP entry point. Returns (body_dict, status_code).
    500 on failure so Cloud Scheduler can alert/retry on non-200.
    """
    settlement_date = _resolve_settlement_date(request)
    logger.info("Pipeline run starting for settlement_date=%s", settlement_date)

    try:
        session = build_session()
        bronze_payload = fetch_market_index_raw(session, settlement_date)
        logger.info("Extracted %d raw rows.", bronze_payload["row_count"])

        if bronze_payload["row_count"] == 0:
            logger.warning("No rows returned for settlement_date=%s.", settlement_date)
            return {
                "status": "ok_no_data",
                "settlement_date": settlement_date.isoformat(),
                "rows_extracted": 0,
            }, 200

        storage_client = storage.Client(project=config.GCP_PROJECT_ID)
        bronze_uri = bronze.write_bronze_json(storage_client, settlement_date, bronze_payload)
        logger.info("Wrote Bronze file: %s", bronze_uri)

        silver_rows = silver.parse_bronze_rows(
            bronze_payload,
            bronze_source_file=bronze_uri,
            on_invalid_row="skip",
        )
        logger.info("Parsed %d valid Silver rows.", len(silver_rows))

        if not silver_rows:
            # Every row failed validation — the API's response shape likely changed.
            logger.error(
                "All %d extracted rows failed Silver validation for settlement_date=%s.",
                bronze_payload["row_count"],
                settlement_date,
            )
            return {
                "status": "error_all_rows_invalid",
                "settlement_date": settlement_date.isoformat(),
                "rows_extracted": bronze_payload["row_count"],
            }, 500

        bq_client = bigquery.Client(project=config.GCP_PROJECT_ID)
        bq_rows = silver.silver_rows_to_bq_json(silver_rows)
        load_result = load.load_silver_rows(bq_client, bq_rows)
        logger.info(
            "Load complete: %d rows submitted, %d affected.",
            load_result["rows_submitted"],
            load_result.get("rows_affected", 0),
        )

        return {
            "status": "ok",
            "settlement_date": settlement_date.isoformat(),
            "rows_extracted": bronze_payload["row_count"],
            "rows_loaded": load_result["rows_submitted"],
            "rows_affected": load_result.get("rows_affected", 0),
            "bronze_uri": bronze_uri,
        }, 200

    except Exception as exc:  # noqa: BLE001
        logger.exception("Pipeline run failed for settlement_date=%s", settlement_date)
        return {
            "status": "error",
            "settlement_date": settlement_date.isoformat(),
            "error": str(exc),
        }, 500
