-- Silver: typed footnote lookup, one row per code.
CREATE OR REFRESH MATERIALIZED VIEW silver_footnote (
  CONSTRAINT footnote_code_present EXPECT (footnote_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed footnote lookup.'
AS SELECT
  trim(footnote_code) AS footnote_code,
  trim(footnote_text) AS footnote_text
FROM bronze_footnote
QUALIFY row_number() OVER (PARTITION BY footnote_code ORDER BY footnote_text) = 1