-- Gold: star-schema series dimension with decoded labels and resolved footnote texts.
CREATE OR REFRESH MATERIALIZED VIEW gold_dim_series (
  CONSTRAINT valid_series_id EXPECT (series_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Series dimension: sector/class/measure/duration/seasonal labels plus footnote texts resolved from comma-separated codes.'
AS
SELECT
  s.series_id,
  s.series_title,
  s.sector_code,
  sec.sector_name,
  s.class_code,
  cl.class_text,
  s.measure_code,
  m.measure_text,
  s.duration_code,
  d.duration_text,
  s.seasonal,
  se.seasonal_text,
  s.base_year,
  s.footnote_codes,
  fn.footnote_texts,
  s.begin_year,
  s.begin_period,
  s.end_year,
  s.end_period
FROM silver_series s
LEFT JOIN silver_sector sec ON s.sector_code = sec.sector_code
LEFT JOIN silver_class cl ON s.class_code = cl.class_code
LEFT JOIN silver_measure m ON s.measure_code = m.measure_code
LEFT JOIN silver_duration d ON s.duration_code = d.duration_code
LEFT JOIN silver_seasonal se ON s.seasonal = se.seasonal
LEFT JOIN (
  SELECT e.series_id, collect_set(f.footnote_text) AS footnote_texts
  FROM (
    SELECT series_id, explode(split(footnote_codes, ',')) AS footnote_code
    FROM silver_series
    WHERE footnote_codes IS NOT NULL
  ) e
  JOIN silver_footnote f ON trim(e.footnote_code) = f.footnote_code
  GROUP BY e.series_id
) fn ON s.series_id = fn.series_id