-- Silver: typed series catalog.
-- base_year '-' means no base year and becomes null; empty footnote lists become null.
CREATE OR REFRESH MATERIALIZED VIEW silver_series (
  CONSTRAINT series_id_present EXPECT (series_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT measure_code_present EXPECT (measure_code IS NOT NULL)
)
COMMENT 'Typed series catalog: trimmed strings, int years, null-empty footnote codes.'
AS SELECT
  trim(series_id) AS series_id,
  trim(sector_code) AS sector_code,
  trim(class_code) AS class_code,
  trim(measure_code) AS measure_code,
  trim(duration_code) AS duration_code,
  trim(seasonal) AS seasonal,
  CASE WHEN trim(base_year) IN ('', '-') THEN NULL ELSE cast(trim(base_year) AS INT) END AS base_year,
  nullif(trim(footnote_codes), '') AS footnote_codes,
  trim(series_title) AS series_title,
  cast(trim(begin_year) AS INT) AS begin_year,
  trim(begin_period) AS begin_period,
  cast(trim(end_year) AS INT) AS end_year,
  trim(end_period) AS end_period
FROM bronze_series