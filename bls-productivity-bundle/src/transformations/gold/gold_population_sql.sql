-- Gold: population dimension so population questions answer from the gold layer alone.
CREATE OR REFRESH MATERIALIZED VIEW gold_population
COMMENT 'Gold population dimension (one row per nation-year).'
AS SELECT
  nation_id,
  nation,
  year,
  population
FROM silver_population