-- Bronze: current-release observations from pr.data.0.Current.
-- Raw strings preserved (space padding, leading zeros in codes); header row excluded positionally.
CREATE OR REFRESH STREAMING TABLE bronze_observations_current (
  CONSTRAINT series_id_present EXPECT (series_id IS NOT NULL AND trim(series_id) != '') ON VIOLATION DROP ROW,
  CONSTRAINT year_is_4_digits EXPECT (year IS NOT NULL AND trim(year) RLIKE '^[0-9]{4}$') ON VIOLATION DROP ROW,
  CONSTRAINT period_present EXPECT (period IS NOT NULL AND trim(period) != '') ON VIOLATION DROP ROW,
  CONSTRAINT series_id_is_prs EXPECT (series_id LIKE 'PRS%')
)
COMMENT 'Raw current-release observations (pr.data.0.Current) with key not-null and format data-quality checks.'
AS SELECT
  _c0 AS series_id,
  _c1 AS year,
  _c2 AS period,
  _c3 AS `value`,
  _c4 AS footnote_codes
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.data.0.Current',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'series_id%'