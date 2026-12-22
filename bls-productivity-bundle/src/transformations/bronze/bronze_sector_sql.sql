-- Bronze: sector lookup from pr.sector.
CREATE OR REFRESH STREAMING TABLE bronze_sector (
  CONSTRAINT sector_code_present EXPECT (sector_code IS NOT NULL AND trim(sector_code) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw sector lookup (pr.sector).'
AS SELECT
  _c0 AS sector_code,
  _c1 AS sector_name,
  _c2 AS display_level,
  _c3 AS selectable,
  _c4 AS sort_sequence
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.sector',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'sector_code%'