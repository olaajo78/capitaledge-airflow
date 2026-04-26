-- ========================================================================
-- 04_transform_bronze_to_silver.sql
-- Idempotent: creates or replaces Silver tables from Bronze
-- ========================================================================

-- Silver prices: cleaned, with symbol filled in and daily_change added
CREATE OR REPLACE TABLE `capitaledge-etl.silver.silver_prices` AS
SELECT 
  datetime,
  'AAPL' AS symbol,
  ROUND(open, 2) AS open,
  ROUND(high, 2) AS high,
  ROUND(low, 2) AS low,
  ROUND(close, 2) AS close,
  volume,
  ROUND(close - open, 2) AS daily_change,
  CURRENT_TIMESTAMP() AS ingested_at
FROM `capitaledge-etl.bronze.bronze_prices`;


-- Silver recommendations: snake_case names and total_analysts added
CREATE OR REPLACE TABLE `capitaledge-etl.silver.silver_recommendations` AS
SELECT
  period,
  symbol,
  strongBuy AS strong_buy,
  buy,
  hold,
  sell,
  strongSell AS strong_sell,
  strongBuy + buy + hold + sell + strongSell AS total_analysts,
  CURRENT_TIMESTAMP() AS ingested_at
FROM `capitaledge-etl.bronze.bronze_recommendations`;
