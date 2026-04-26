-- ========================================================================
-- 06_transform_silver_to_gold.sql
-- Idempotent: creates or replaces Gold table from Silver
-- ========================================================================

-- Step 1: Helper table with matching period for each price row
CREATE OR REPLACE TABLE `capitaledge-etl.gold.temp_price_with_period` AS
SELECT
  p.datetime,
  p.symbol,
  p.open,
  p.high,
  p.low,
  p.close,
  p.volume,
  p.daily_change,
  MAX(r.period) AS matching_period
FROM `capitaledge-etl.silver.silver_prices` p
LEFT JOIN `capitaledge-etl.silver.silver_recommendations` r
  ON r.symbol = p.symbol
  AND r.period <= p.datetime
GROUP BY 
  p.datetime, p.symbol, p.open, p.high, p.low, 
  p.close, p.volume, p.daily_change;


-- Step 2: Build Gold fresh (replace, not append)
CREATE OR REPLACE TABLE `capitaledge-etl.gold.gold_enriched_prices` AS
SELECT
  t.datetime,
  t.symbol,
  t.open,
  t.high,
  t.low,
  t.close,
  t.volume,
  t.daily_change,
  r.strong_buy,
  r.buy,
  r.hold,
  r.sell,
  r.strong_sell,
  r.total_analysts,
  r.period AS recommendation_as_of,
  (SELECT close 
   FROM `capitaledge-etl.silver.silver_prices` 
   ORDER BY datetime DESC 
   LIMIT 1) AS latest_close,
  (SELECT AVG(close) 
   FROM `capitaledge-etl.silver.silver_prices`) AS avg_close,
  CASE
    WHEN (SELECT close FROM `capitaledge-etl.silver.silver_prices` ORDER BY datetime DESC LIMIT 1) 
         < (SELECT AVG(close) FROM `capitaledge-etl.silver.silver_prices`) * 0.98
      THEN 'BUY'
    WHEN (SELECT close FROM `capitaledge-etl.silver.silver_prices` ORDER BY datetime DESC LIMIT 1) 
         > (SELECT AVG(close) FROM `capitaledge-etl.silver.silver_prices`) * 1.02
      THEN 'SELL'
    ELSE 'HOLD'
  END AS price_signal,
  CURRENT_TIMESTAMP() AS built_at
FROM `capitaledge-etl.gold.temp_price_with_period` t
LEFT JOIN `capitaledge-etl.silver.silver_recommendations` r
  ON t.symbol = r.symbol
  AND t.matching_period = r.period;


-- Step 3: Clean up the helper table
DROP TABLE `capitaledge-etl.gold.temp_price_with_period`;