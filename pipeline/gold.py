"""
Create or replace the Gold-layer BigQuery views.

Views are used instead of materialized tables — at this data volume, recomputing
on every query is free, and views never go stale relative to Silver.

ensure_gold_views() only needs to run once (or after any change to the view SQL),
not as part of the daily extract/load cycle.
"""
from __future__ import annotations

import logging
from pathlib import Path

from google.cloud import bigquery

logger = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).resolve().parent.parent / "sql"

_GOLD_VIEW_SQL_FILES = (
    "gold_daily_summary.sql",
    "gold_provider_comparison.sql",
)


def _read_sql_file(filename: str) -> str:
    sql_path = _SQL_DIR / filename
    if not sql_path.exists():
        raise FileNotFoundError(f"Expected Gold view SQL at {sql_path}, but it was not found.")
    return sql_path.read_text(encoding="utf-8")


def ensure_gold_views(client: bigquery.Client) -> list[str]:
    """Create or replace every Gold view from its SQL file.
    Safe to call repeatedly — CREATE OR REPLACE never errors on an existing view.

    Returns the list of filenames successfully applied.
    """
    applied = []
    for filename in _GOLD_VIEW_SQL_FILES:
        sql = _read_sql_file(filename)
        logger.info("Applying Gold view: %s", filename)
        client.query(sql).result()
        applied.append(filename)
        logger.info("Applied: %s", filename)
    return applied
