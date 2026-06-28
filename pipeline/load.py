"""
Load validated Silver rows into silver_market_index via a staging table + MERGE.

Pattern per run:
  1. Load rows into a uniquely-named temporary staging table.
  2. MERGE into silver_market_index — insert new keys, update existing ones.
  3. Drop the staging table (in a finally block, so cleanup runs even on failure).

This handles re-runs for the same date without duplicates, which a direct
streaming insert cannot.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from . import config

logger = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def _read_merge_sql() -> str:
    sql_path = _SQL_DIR / "silver_merge_incremental.sql"
    if not sql_path.exists():
        raise FileNotFoundError(
            f"Expected MERGE SQL at {sql_path}. Did sql/silver_merge_incremental.sql get moved?"
        )
    return sql_path.read_text(encoding="utf-8")


def _staging_table_id(client: bigquery.Client) -> str:
    """Unique staging table name per run — timestamp + short random suffix prevents
    collisions between concurrent or overlapping runs."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    suffix = uuid.uuid4().hex[:6]
    table_name = f"{config.STAGING_TABLE_PREFIX}_{timestamp}_{suffix}"
    return f"{client.project}.{config.BQ_DATASET}.{table_name}"


_STAGING_TABLE_SCHEMA = [
    bigquery.SchemaField("settlement_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("settlement_period", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("data_provider", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("price_gbp_per_mwh", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("volume_mwh", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("period_start_time", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ingestion_timestamp", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("bronze_source_file", "STRING", mode="REQUIRED"),
]


def load_silver_rows(
    client: bigquery.Client,
    bq_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Load Silver rows into silver_market_index via staging table + MERGE.

    Returns a summary dict: rows_submitted, staging_table, merge_job_id, rows_affected.
    Returns early with rows_submitted=0 if bq_rows is empty.
    """
    if not bq_rows:
        logger.info("load_silver_rows called with 0 rows — nothing to load.")
        return {"rows_submitted": 0, "staging_table": None, "merge_job_id": None}

    staging_table_id = _staging_table_id(client)
    logger.info("Loading %d rows into staging table %s", len(bq_rows), staging_table_id)

    load_job_config = bigquery.LoadJobConfig(
        schema=_STAGING_TABLE_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    try:
        load_job = client.load_table_from_json(
            bq_rows,
            staging_table_id,
            job_config=load_job_config,
        )
        load_job.result()
        logger.info("Loaded %d rows into staging table.", load_job.output_rows)

        merge_sql = _read_merge_sql().replace("{staging_table}", staging_table_id)
        merge_job = client.query(merge_sql)
        merge_job.result()
        logger.info("MERGE complete: %d rows affected.", merge_job.num_dml_affected_rows or 0)

        return {
            "rows_submitted": len(bq_rows),
            "staging_table": staging_table_id,
            "merge_job_id": merge_job.job_id,
            "rows_affected": merge_job.num_dml_affected_rows or 0,
        }

    finally:
        try:
            client.delete_table(staging_table_id, not_found_ok=True)
            logger.info("Dropped staging table %s", staging_table_id)
        except Exception:  # noqa: BLE001
            logger.warning(
                "Failed to drop staging table %s — may need manual cleanup.",
                staging_table_id,
                exc_info=True,
            )
