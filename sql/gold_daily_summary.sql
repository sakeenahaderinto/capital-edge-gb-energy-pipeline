-- Gold view: daily price summary aggregated across both providers.
-- VWAP weights each period's price by volume, which is the standard
-- measure of effective price for the day.

CREATE OR REPLACE VIEW `capitaledge_energy.gold_daily_price_summary` AS
SELECT
  settlement_date,

  -- SAFE_DIVIDE returns NULL (not an error) when total volume is zero.
  SAFE_DIVIDE(
    SUM(price_gbp_per_mwh * volume_mwh),
    SUM(volume_mwh)
  ) AS vwap_gbp_per_mwh,

  MIN(price_gbp_per_mwh) AS min_price_gbp_per_mwh,
  MAX(price_gbp_per_mwh) AS max_price_gbp_per_mwh,
  SUM(volume_mwh)        AS total_volume_mwh,
  COUNT(*)               AS settlement_period_count,
  COUNT(DISTINCT data_provider) AS provider_count

FROM `capitaledge_energy.silver_market_index`
GROUP BY settlement_date;