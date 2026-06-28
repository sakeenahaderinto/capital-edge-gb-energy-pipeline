"""
Parse and validate Bronze rows into typed, deduplicated Silver records.

Three things confirmed against a live API response that aren't obvious from the docs:
  1. dataProvider values are "APXMIDP" / "N2EXMIDP", not "APX" / "N2EX".
  2. A row's settlementDate can differ from the UTC date it was requested under —
     periods near midnight roll onto the next settlement day. Silver always groups
     by the row's own settlementDate.
  3. price/volume of exactly 0.0 is valid (no trades that period), not missing.
"""
from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, NamedTuple

from . import config

logger = logging.getLogger(__name__)


class SilverRow(NamedTuple):
    settlement_date: date
    settlement_period: int
    data_provider: str
    price_gbp_per_mwh: float
    volume_mwh: float
    period_start_time: datetime
    ingestion_timestamp: datetime
    bronze_source_file: str


class RowValidationError(Exception):
    """Raised for a single row that fails validation."""


def _parse_one_row(
    raw_row: dict[str, Any],
    *,
    ingestion_timestamp: datetime,
    bronze_source_file: str,
) -> SilverRow:
    missing = [
        key
        for key in ("settlementDate", "settlementPeriod", "dataProvider", "price", "volume", "startTime")
        if key not in raw_row
    ]
    if missing:
        raise RowValidationError(f"Missing required field(s) {missing} in row: {raw_row}")

    try:
        settlement_date = date.fromisoformat(raw_row["settlementDate"])
    except (TypeError, ValueError) as exc:
        raise RowValidationError(
            f"Could not parse settlementDate={raw_row['settlementDate']!r}: {exc}"
        ) from exc

    try:
        settlement_period = int(raw_row["settlementPeriod"])
    except (TypeError, ValueError) as exc:
        raise RowValidationError(
            f"Could not parse settlementPeriod={raw_row['settlementPeriod']!r}: {exc}"
        ) from exc

    if not (config.MIN_SETTLEMENT_PERIOD <= settlement_period <= config.MAX_SETTLEMENT_PERIOD):
        raise RowValidationError(
            f"settlementPeriod={settlement_period} outside valid range "
            f"[{config.MIN_SETTLEMENT_PERIOD}, {config.MAX_SETTLEMENT_PERIOD}]"
        )

    data_provider = raw_row["dataProvider"]
    if data_provider not in config.VALID_DATA_PROVIDERS:
        raise RowValidationError(
            f"dataProvider={data_provider!r} not in known providers "
            f"{config.VALID_DATA_PROVIDERS}"
        )

    try:
        price = float(raw_row["price"])
        volume = float(raw_row["volume"])
    except (TypeError, ValueError) as exc:
        raise RowValidationError(
            f"Could not parse price/volume as float in row: {raw_row}"
        ) from exc

    try:
        period_start_time = datetime.fromisoformat(
            raw_row["startTime"].replace("Z", "+00:00")
        )
    except (TypeError, ValueError) as exc:
        raise RowValidationError(
            f"Could not parse startTime={raw_row['startTime']!r}: {exc}"
        ) from exc

    return SilverRow(
        settlement_date=settlement_date,
        settlement_period=settlement_period,
        data_provider=data_provider,
        price_gbp_per_mwh=price,
        volume_mwh=volume,
        period_start_time=period_start_time,
        ingestion_timestamp=ingestion_timestamp,
        bronze_source_file=bronze_source_file,
    )


def parse_bronze_rows(
    bronze_payload: dict[str, Any],
    *,
    bronze_source_file: str,
    on_invalid_row: str = "skip",
) -> list[SilverRow]:
    """Parse every row in a Bronze payload into validated SilverRows,
    deduplicated on (settlement_date, settlement_period, data_provider).

    Parameters
    ----------
    on_invalid_row : {"skip", "raise"}
        "skip": log and drop invalid rows, continue processing.
        "raise": stop on the first invalid row.
    """
    if on_invalid_row not in ("skip", "raise"):
        raise ValueError(f"on_invalid_row must be 'skip' or 'raise', got {on_invalid_row!r}")

    ingestion_timestamp = datetime.fromisoformat(bronze_payload["fetched_at_utc"])
    raw_rows = bronze_payload.get("rows", [])

    parsed: dict[tuple[date, int, str], SilverRow] = {}
    skipped_count = 0

    for raw_row in raw_rows:
        try:
            silver_row = _parse_one_row(
                raw_row,
                ingestion_timestamp=ingestion_timestamp,
                bronze_source_file=bronze_source_file,
            )
        except RowValidationError as exc:
            if on_invalid_row == "raise":
                raise
            logger.warning("Skipping invalid row: %s", exc)
            skipped_count += 1
            continue

        key = (silver_row.settlement_date, silver_row.settlement_period, silver_row.data_provider)
        if key in parsed:
            logger.warning("Duplicate key=%s within batch — keeping first.", key)
            continue
        parsed[key] = silver_row

    logger.info(
        "Parsed %d/%d rows successfully (%d skipped) from %s",
        len(parsed),
        len(raw_rows),
        skipped_count,
        bronze_source_file,
    )

    return list(parsed.values())


def silver_rows_to_bq_json(rows: list[SilverRow]) -> list[dict[str, Any]]:
    """Convert SilverRow tuples to BigQuery-ready dicts."""
    return [
        {
            "settlement_date": row.settlement_date.isoformat(),
            "settlement_period": row.settlement_period,
            "data_provider": row.data_provider,
            "price_gbp_per_mwh": row.price_gbp_per_mwh,
            "volume_mwh": row.volume_mwh,
            "period_start_time": row.period_start_time.isoformat(),
            "ingestion_timestamp": row.ingestion_timestamp.isoformat(),
            "bronze_source_file": row.bronze_source_file,
        }
        for row in rows
    ]
