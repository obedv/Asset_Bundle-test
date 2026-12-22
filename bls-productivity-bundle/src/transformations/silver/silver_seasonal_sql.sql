-- Silver: typed seasonal adjustment lookup, one row per code.
CREATE OR REFRESH MATERIALIZED VIEW silver_seasonal (
  CONSTRAINT seasonal_code_present EXPECT (seasonal IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed seasonal-adjustment lookup.'
AS SELECT
  trim(seasonal) AS seasonal,
  trim(seasonal_text) AS seasonal_text
FROM bronze_seasonal
QUALIFY row_number() OVER (PARTITION BY seasonal ORDER BY seasonal_text) = 1