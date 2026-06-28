-- Incremental MERGE from a temporary staging table into silver_market_index.
-- Natural key: (settlement_date, settlement_period, data_provider).
-- {staging_table} is replaced by load.py with the actual fully-qualified table name.

MERGE `capitaledge_energy.silver_market_index` AS target
USING `{staging_table}` AS source
ON  target.settlement_date   = source.settlement_date
AND target.settlement_period = source.settlement_period
AND target.data_provider     = source.data_provider

WHEN MATCHED THEN
  UPDATE SET
    target.price_gbp_per_mwh   = source.price_gbp_per_mwh,
    target.volume_mwh          = source.volume_mwh,
    target.period_start_time   = source.period_start_time,
    target.ingestion_timestamp = source.ingestion_timestamp,
    target.bronze_source_file  = source.bronze_source_file,
    target.loaded_at           = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    settlement_date, settlement_period, data_provider,
    price_gbp_per_mwh, volume_mwh, period_start_time,
    ingestion_timestamp, bronze_source_file, loaded_at
  )
  VALUES (
    source.settlement_date, source.settlement_period, source.data_provider,
    source.price_gbp_per_mwh, source.volume_mwh, source.period_start_time,
    source.ingestion_timestamp, source.bronze_source_file, CURRENT_TIMESTAMP()
  );