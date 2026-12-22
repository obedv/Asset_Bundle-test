-- Bronze: footnote lookup from pr.footnote.
CREATE OR REFRESH STREAMING TABLE bronze_footnote (
  CONSTRAINT footnote_code_present EXPECT (footnote_code IS NOT NULL AND trim(footnote_code) != '') ON VIOLATION DROP ROW
)
COMMENT 'Raw footnote lookup (pr.footnote).'
AS SELECT
  _c0 AS footnote_code,
  _c1 AS footnote_text
FROM STREAM(read_files(
  '/Volumes/workspace/default/rearc/pr',
  format => 'csv',
  sep => '\t',
  header => false,
  encoding => 'ISO-8859-1',
  inferColumnTypes => false,
  pathGlobFilter => 'pr.footnote',
  allowOverwrites => true
))
WHERE _c0 NOT LIKE 'footnote_code%'