-- Bronze: worker class lookup from pr.class.
CREATE OR REFRESH STREAMING TABLE bronze_class
COMMENT 'Raw worker-class lookup (pr.class).'
AS SELECT
  _c0 AS class_code,
  _c1 AS class_text,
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
  pathGlobFilter => 'pr.class',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'class_code%'