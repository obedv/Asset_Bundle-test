-- Silver: typed duration lookup, one row per code.
CREATE OR REFRESH MATERIALIZED VIEW silver_duration (
  CONSTRAINT duration_code_present EXPECT (duration_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed duration lookup: trimmed strings, int display_level/sort_sequence.'
AS SELECT
  trim(duration_code) AS duration_code,
  trim(duration_text) AS duration_text,
  cast(trim(display_level) AS INT) AS display_level,
  trim(selectable) AS selectable,
  cast(trim(sort_sequence) AS INT) AS sort_sequence
FROM bronze_duration
QUALIFY row_number() OVER (PARTITION BY duration_code ORDER BY sort_sequence) = 1