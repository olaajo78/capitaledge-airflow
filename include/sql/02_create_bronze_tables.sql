-- Bronze table for daily OHLCV prices from Twelve Data
CREATE TABLE IF NOT EXISTS `capitaledge-etl.bronze.bronze_prices` (
  datetime  DATE        NOT NULL,
  open      FLOAT64,
  high      FLOAT64,
  low       FLOAT64,
  close     FLOAT64,
  volume    INT64,
  symbol    STRING      DEFAULT 'AAPL',
  ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- Bronze table for analyst recommendations from Finnhub
CREATE TABLE IF NOT EXISTS `capitaledge-etl.bronze.bronze_recommendations` (
  period      DATE       NOT NULL,
  symbol      STRING,
  strongBuy   INT64,
  buy         INT64,
  hold        INT64,
  sell        INT64,
  strongSell  INT64,
  ingested_at TIMESTAMP  DEFAULT CURRENT_TIMESTAMP()
);
