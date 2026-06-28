"""
Fetch raw Market Index Data from the Elexon BMRS API for a given settlement date.
No parsing or reshaping happens here — that's Silver's job.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, time, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from . import config

logger = logging.getLogger(__name__)


def iso_z(dt: datetime) -> str:
    """Format a datetime as YYYY-MM-DDTHH:MMZ (UTC), as the Elexon API expects."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def build_session() -> requests.Session:
    """Session with automatic retries — the pipeline runs unattended, so a
    transient 5xx at 6am shouldn't require a manual re-run."""
    session = requests.Session()
    retries = Retry(
        total=5,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retries))
    session.headers.update(
        {
            "User-Agent": "capitaledge-gb-energy-pipeline/1.0",
            "Accept": "application/json",
        }
    )
    return session


def _unwrap_json(payload: Any) -> list[dict[str, Any]]:
    """Normalise the Elexon API's response to a plain list.
    The API returns either a bare list or {"data": [...]} (sometimes nested)."""
    if payload is None:
        return []
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("data", "rows", "items", "results"):
            value = payload.get(key)
            if isinstance(value, list):
                return value
            if isinstance(value, dict):
                for inner_key in ("data", "rows", "items", "results"):
                    inner_value = value.get(inner_key)
                    if isinstance(inner_value, list):
                        return inner_value
        return [payload]
    return []


def fetch_market_index_raw(
    session: requests.Session,
    settlement_date: date,
) -> dict[str, Any]:
    """Fetch one day's Market Index Data from Elexon BMRS.

    Returns the raw, unwrapped payload plus request metadata. Raises
    requests.HTTPError on non-2xx after retries — callers decide how to handle it.
    """
    day_start = datetime.combine(settlement_date, time(0, 0), tzinfo=timezone.utc)
    day_end = datetime.combine(settlement_date, time(23, 59), tzinfo=timezone.utc)

    url = f"{config.ELEXON_BASE_URL}/balancing/pricing/market-index"
    params = {
        "from": iso_z(day_start),
        "to": iso_z(day_end),
    }

    logger.info(
        "Fetching Market Index Data for settlement_date=%s (%s to %s)",
        settlement_date,
        params["from"],
        params["to"],
    )

    response = session.get(url, params=params, timeout=60)
    response.raise_for_status()

    rows = _unwrap_json(response.json())

    return {
        "settlement_date": settlement_date.isoformat(),
        "requested_from": params["from"],
        "requested_to": params["to"],
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_url": url,
        "row_count": len(rows),
        "rows": rows,
    }
