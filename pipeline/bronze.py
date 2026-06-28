"""
Persist the raw extract.py envelope to GCS, exactly as received.
Layout: gs://{BRONZE_BUCKET}/bronze/settlement_date=YYYY-MM-DD/market_index_raw.json
"""
from __future__ import annotations

import json
import logging
from datetime import date

from google.cloud import storage
from google.cloud.exceptions import NotFound

from . import config

logger = logging.getLogger(__name__)


def _blob_path(settlement_date: date) -> str:
    return (
        f"{config.BRONZE_PREFIX}/settlement_date={settlement_date.isoformat()}"
        f"/market_index_raw.json"
    )


def bronze_blob_exists(client: storage.Client, settlement_date: date) -> bool:
    bucket = client.bucket(config.BRONZE_BUCKET)
    blob = bucket.blob(_blob_path(settlement_date))
    return blob.exists()


def write_bronze_json(
    client: storage.Client,
    settlement_date: date,
    payload: dict,
    *,
    overwrite: bool = True,
) -> str:
    """Write the raw extract.py envelope to GCS.

    Parameters
    ----------
    overwrite : bool
        If False, raises FileExistsError rather than clobbering existing history.
        Defaults to True so a re-run after a partial failure works without intervention.

    Returns
    -------
    str
        The gs:// URI written — stored as bronze_source_file on every Silver row.
    """
    blob_path = _blob_path(settlement_date)
    bucket = client.bucket(config.BRONZE_BUCKET)
    blob = bucket.blob(blob_path)

    if not overwrite and blob.exists():
        raise FileExistsError(
            f"Bronze file already exists at gs://{config.BRONZE_BUCKET}/{blob_path} "
            f"and overwrite=False."
        )

    blob.upload_from_string(
        data=json.dumps(payload, ensure_ascii=False, indent=2),
        content_type="application/json",
    )

    gcs_uri = f"gs://{config.BRONZE_BUCKET}/{blob_path}"
    logger.info(
        "Wrote Bronze file for settlement_date=%s -> %s (%d rows)",
        settlement_date,
        gcs_uri,
        payload.get("row_count", -1),
    )
    return gcs_uri


def read_bronze_json(client: storage.Client, settlement_date: date) -> dict:
    blob_path = _blob_path(settlement_date)
    bucket = client.bucket(config.BRONZE_BUCKET)
    blob = bucket.blob(blob_path)

    try:
        raw_text = blob.download_as_text()
    except NotFound as exc:
        raise FileNotFoundError(
            f"No Bronze file found for settlement_date={settlement_date} "
            f"at gs://{config.BRONZE_BUCKET}/{blob_path}"
        ) from exc

    return json.loads(raw_text)
