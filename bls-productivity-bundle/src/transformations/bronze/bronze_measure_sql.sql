-- Bronze: measure lookup from pr.measure.
CREATE OR REFRESH STREAMING TABLE bronze_measure (
  CONSTRAINT measure_code_present EXPECT (measure_code IS NOT NULL AND trim(measure_code) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw measure lookup (pr.measure); codes keep leading zeros as strings.'
AS SELECT
  _c0 AS measure_code,
  _c1 AS measure_text,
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
  pathGlobFilter => 'pr.measure',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'measure_code%'