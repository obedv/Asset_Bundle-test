-- Bronze: series catalog from pr.series (13 positional columns).
CREATE OR REFRESH STREAMING TABLE bronze_series (
  CONSTRAINT series_id_present EXPECT (series_id IS NOT NULL AND trim(series_id) != '') ON VIOLATION DROP ROW,
  CONSTRAINT series_id_is_prs EXPECT (series_id LIKE 'PRS%')
)
COMMENT 'Raw series catalog (pr.series); keys stay raw strings until silver trims them.'
AS SELECT
  _c0 AS series_id,
  _c1 AS sector_code,
  _c2 AS class_code,
  _c3 AS measure_code,
  _c4 AS duration_code,
  _c5 AS seasonal,
  _c6 AS base_year,
  _c7 AS footnote_codes,
  _c8 AS series_title,
  _c9 AS begin_year,
  _c10 AS begin_period,
  _c11 AS end_year,
  _c12 AS end_period
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.series',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'series_id%'