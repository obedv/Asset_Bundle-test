-- Silver: typed sector lookup, one row per code.
CREATE OR REFRESH MATERIALIZED VIEW silver_sector (
  CONSTRAINT sector_code_present EXPECT (sector_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed sector lookup: trimmed strings, int display_level/sort_sequence.'
AS SELECT
  trim(sector_code) AS sector_code,
  trim(sector_name) AS sector_name,
  cast(trim(display_level) AS INT) AS display_level,
  trim(selectable) AS selectable,
  cast(trim(sort_sequence) AS INT) AS sort_sequence
FROM bronze_sector
QUALIFY row_number() OVER (PARTITION BY sector_code ORDER BY sort_sequence) = 1