-- Silver: typed measure lookup, one row per code (codes keep leading zeros as strings).
CREATE OR REFRESH MATERIALIZED VIEW silver_measure (
  CONSTRAINT measure_code_present EXPECT (measure_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed measure lookup: trimmed strings, int display_level/sort_sequence.'
AS SELECT
  trim(measure_code) AS measure_code,
  trim(measure_text) AS measure_text,
  cast(trim(display_level) AS INT) AS display_level,
  trim(selectable) AS selectable,
  cast(trim(sort_sequence) AS INT) AS sort_sequence
FROM bronze_measure
QUALIFY row_number() OVER (PARTITION BY measure_code ORDER BY sort_sequence) = 1