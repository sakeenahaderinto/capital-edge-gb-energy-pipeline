-- Silver layer table. Partitioned by settlement_date, clustered by data_provider.

CREATE TABLE IF NOT EXISTS `capitaledge_energy.silver_market_index` (
  settlement_date       DATE      NOT NULL
    OPTIONS (description = "GB settlement date this row belongs to (the row's OWN settlementDate from the API, not necessarily the UTC calendar date it was requested under — settlement periods near midnight can roll over to the next day)."),
  settlement_period     INT64     NOT NULL
    OPTIONS (description = "Settlement period within the day, 1-50 inclusive (48 on a normal day, up to 50 on a clock-change day)."),
  data_provider         STRING    NOT NULL
    OPTIONS (description = "Market Index Data Provider. Confirmed real values: 'APXMIDP', 'N2EXMIDP'."),
  price_gbp_per_mwh     FLOAT64   NOT NULL
    OPTIONS (description = "Market Index Price in GBP/MWh. 0.0 is a valid value (provider quoted no trades for this period), not a missing value."),
  volume_mwh            FLOAT64   NOT NULL
    OPTIONS (description = "Market Index Volume in MWh. 0.0 is a valid value, not a missing value."),
  period_start_time     TIMESTAMP NOT NULL
    OPTIONS (description = "UTC timestamp the settlement period started (the API's startTime field)."),
  ingestion_timestamp   TIMESTAMP NOT NULL
    OPTIONS (description = "When extract.py fetched this data from the Elexon API."),
  bronze_source_file    STRING    NOT NULL
    OPTIONS (description = "gs:// URI of the exact Bronze file this row was parsed from, for traceability/replay."),
  loaded_at             TIMESTAMP NOT NULL
    OPTIONS (description = "When this row was last inserted/updated by load.py's MERGE. Distinct from ingestion_timestamp, which is about the API fetch, not the BigQuery write.")
)
PARTITION BY settlement_date
CLUSTER BY data_provider
OPTIONS (
  description = "Silver layer: typed, validated, deduplicated GB wholesale electricity Market Index Data. Natural key: (settlement_date, settlement_period, data_provider)."
);