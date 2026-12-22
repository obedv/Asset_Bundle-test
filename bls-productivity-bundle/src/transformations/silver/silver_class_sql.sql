-- Silver: typed class lookup, one row per code.
CREATE OR REFRESH MATERIALIZED VIEW silver_class (
  CONSTRAINT class_code_present EXPECT (class_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed class lookup: trimmed strings, int display_level/sort_sequence.'
AS SELECT
  trim(class_code) AS class_code,
  trim(class_text) AS class_text,
  cast(trim(display_level) AS INT) AS display_level,
  trim(selectable) AS selectable,
  cast(trim(sort_sequence) AS INT) AS sort_sequence
FROM bronze_class
QUALIFY row_number() OVER (PARTITION BY class_code ORDER BY sort_sequence) = 1