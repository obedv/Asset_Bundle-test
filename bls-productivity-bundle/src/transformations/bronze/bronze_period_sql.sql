-- Bronze: period lookup from pr.period (code, abbreviation, readable name).
CREATE OR REFRESH STREAMING TABLE bronze_period (
  CONSTRAINT period_code_present EXPECT (period_code IS NOT NULL AND trim(period_code) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw period lookup (pr.period).'
AS SELECT
  _c0 AS period_code,
  _c1 AS period_abbr,
  _c2 AS period_name
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.period',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'period%'