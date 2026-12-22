-- Bronze: seasonal adjustment lookup from pr.seasonal.
CREATE OR REFRESH STREAMING TABLE bronze_seasonal (
  CONSTRAINT seasonal_code_present EXPECT (seasonal IS NOT NULL AND trim(seasonal) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw seasonal-adjustment lookup (pr.seasonal).'
AS SELECT
  _c0 AS seasonal,
  _c1 AS seasonal_text
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.seasonal',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'Seasonal%'