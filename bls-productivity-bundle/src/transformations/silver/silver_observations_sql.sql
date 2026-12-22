-- Silver: typed, deduplicated observations.
-- Current file wins over all-data on (series_id, year, period) conflicts; value is null when not numeric.
CREATE OR REFRESH MATERIALIZED VIEW silver_observations (
  CONSTRAINT valid_keys EXPECT (series_id IS NOT NULL AND year IS NOT NULL AND period IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_year EXPECT (year BETWEEN 1947 AND 2100),
  CONSTRAINT value_present EXPECT (`value` IS NOT NULL)
)
COMMENT 'Typed observations unioned from both bronze data files; current release preferred on key conflicts.'
AS
SELECT * FROM (
  SELECT
    trim(series_id) AS series_id,
    cast(trim(year) AS INT) AS year,
    trim(period) AS period,
    CASE WHEN trim(`value`) RLIKE '^-?[0-9]+(\\.[0-9]+)?$' THEN cast(trim(`value`) AS DOUBLE) END AS `value`,
    nullif(trim(footnote_codes), '') AS footnote_codes,
    'current' AS source_file
  FROM bronze_observations_current
  UNION ALL
  SELECT
    trim(series_id) AS series_id,
    cast(trim(year) AS INT) AS year,
    trim(period) AS period,
    CASE WHEN trim(`value`) RLIKE '^-?[0-9]+(\\.[0-9]+)?$' THEN cast(trim(`value`) AS DOUBLE) END AS `value`,
    nullif(trim(footnote_codes), '') AS footnote_codes,
    'all_data' AS source_file
  FROM bronze_observations_alldata
)
QUALIFY row_number() OVER (
  PARTITION BY series_id, year, period
  ORDER BY CASE source_file WHEN 'current' THEN 0 ELSE 1 END
) = 1