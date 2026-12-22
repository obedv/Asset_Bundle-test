-- Silver: typed period lookup, one row per period code.
CREATE OR REFRESH MATERIALIZED VIEW silver_period (
  CONSTRAINT period_code_present EXPECT (period_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed period lookup (code, abbreviation, readable name).'
AS SELECT
  trim(period_code) AS period_code,
  trim(period_abbr) AS period_abbr,
  trim(period_name) AS period_name
FROM bronze_period
QUALIFY row_number() OVER (PARTITION BY period_code ORDER BY period_abbr) = 1