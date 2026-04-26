-- Create the three warehouse layers for CapitalEdge ETL

CREATE SCHEMA IF NOT EXISTS `capitaledge-etl.bronze`
OPTIONS(
  location = 'europe-west1',
  description = 'Raw data landed from GCS as-is'
);

CREATE SCHEMA IF NOT EXISTS `capitaledge-etl.silver`
OPTIONS(
  location = 'europe-west1',
  description = 'Cleaned and typed data'
);

CREATE SCHEMA IF NOT EXISTS `capitaledge-etl.gold`
OPTIONS(
  location = 'europe-west1',
  description = 'Enriched business-ready tables for analytics'
);
