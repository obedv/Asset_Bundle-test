-- Gold: star-schema fact table (series-year-period grain) with calendar metadata.
-- M13/Q05/S03 are BLS annual-average periods. Q05 joins to the annual average here only through period_start_date Dec 31.
CREATE OR REFRESH MATERIALIZED VIEW gold_fact_observations (
  CONSTRAINT valid_series_id EXPECT (series_id IS NOT NULL AND series_id != '') ON VIOLATION DROP ROW,
  CONSTRAINT valid_year EXPECT (year IS NOT NULL AND year BETWEEN 1947 AND 2100) ON VIOLATION DROP ROW,
  CONSTRAINT valid_period EXPECT (period IS NOT NULL AND period != '') ON VIOLATION DROP ROW,
  CONSTRAINT value_not_null EXPECT (`value` IS NOT NULL),
  CONSTRAINT positive_measure_value EXPECT (`value` > 0)
)
COMMENT 'Star-schema fact: one row per series-year-period with period calendar metadata. positive_measure_value is a WARN check: percent-change series legitimately take negative values, while index series are always positive.'
CLUSTER BY (series_id)
AS SELECT
  o.series_id,
  o.year,
  o.period,
  CASE
    WHEN o.period LIKE 'Q%' THEN 'Q'
    WHEN o.period LIKE 'M%' THEN 'M'
    WHEN o.period LIKE 'S%' THEN 'S'
  END AS period_type,
  p.period_name AS period_name,
  CASE
    WHEN o.period IN ('M13', 'Q05', 'S03') THEN make_date(o.year, 12, 31)
    WHEN o.period LIKE 'M%' THEN make_date(o.year, cast(substring(o.period, 2, 2) AS INT), 1)
    WHEN o.period LIKE 'Q%' THEN make_date(o.year, (cast(substring(o.period, 2, 2) AS INT) - 1) * 3 + 1, 1)
    WHEN o.period = 'S01' THEN make_date(o.year, 1, 1)
    WHEN o.period = 'S02' THEN make_date(o.year, 7, 1)
  END AS period_start_date,
  o.period IN ('M13', 'Q05', 'S03') AS is_annual_average,
  o.`value`,
  o.footnote_codes,
  o.source_file
FROM silver_observations o
LEFT JOIN silver_period p ON o.period = p.period_code