-- Gold view: per-period price comparison between APXMIDP and N2EXMIDP.

CREATE OR REPLACE VIEW `capitaledge_energy.gold_provider_comparison` AS
SELECT
  settlement_date,
  settlement_period,

  MAX(IF(data_provider = 'APXMIDP', price_gbp_per_mwh, NULL))  AS apx_price_gbp_per_mwh,
  MAX(IF(data_provider = 'N2EXMIDP', price_gbp_per_mwh, NULL)) AS n2ex_price_gbp_per_mwh,

  -- Plain subtraction returns NULL when either side is NULL (one provider
  -- didn't report), which is correct — no need for SAFE_SUBTRACT.
  MAX(IF(data_provider = 'APXMIDP', price_gbp_per_mwh, NULL))
    - MAX(IF(data_provider = 'N2EXMIDP', price_gbp_per_mwh, NULL))
    AS price_spread_gbp_per_mwh,

  MAX(IF(data_provider = 'APXMIDP', volume_mwh, NULL))  AS apx_volume_mwh,
  MAX(IF(data_provider = 'N2EXMIDP', volume_mwh, NULL)) AS n2ex_volume_mwh

FROM `capitaledge_energy.silver_market_index`
GROUP BY settlement_date, settlement_period;