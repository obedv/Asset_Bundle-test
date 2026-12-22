-- Bronze: duration lookup from pr.duration.
CREATE OR REFRESH STREAMING TABLE bronze_duration (
  CONSTRAINT duration_code_present EXPECT (duration_code IS NOT NULL AND trim(duration_code) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw duration lookup (pr.duration).'
AS SELECT
  _c0 AS duration_code,
  _c1 AS duration_text,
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
  pathGlobFilter => 'pr.duration',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'duration_code%'