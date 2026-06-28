from __future__ import annotations

import os

ELEXON_BASE_URL = "https://data.elexon.co.uk/bmrs/api/v1"

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "capitaledge-gb-energy")

BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "capitaledge-gb-energy-raw")
BRONZE_PREFIX = "bronze"

BQ_DATASET = os.environ.get("BQ_DATASET", "capitaledge_energy")
SILVER_TABLE = "silver_market_index"
GOLD_DAILY_SUMMARY_VIEW = "gold_daily_price_summary"
GOLD_PROVIDER_COMPARISON_VIEW = "gold_provider_comparison"

STAGING_TABLE_PREFIX = "_staging_market_index"

# Confirmed against a live API response — the docs use "APX"/"N2EX" but the
# actual field values are "APXMIDP" and "N2EXMIDP".
VALID_DATA_PROVIDERS = ("APXMIDP", "N2EXMIDP")
MIN_SETTLEMENT_PERIOD = 1
MAX_SETTLEMENT_PERIOD = 50  # up to 50 on clock-change days; 48 normally
