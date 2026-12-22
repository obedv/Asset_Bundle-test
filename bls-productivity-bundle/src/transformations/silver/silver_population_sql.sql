-- Silver: US population by year, parsed from the pr.population.txt JSON document.
-- Non-Delta file source, so this MV fully recomputes on each refresh (tiny table).
-- Note: the source file itself is missing 2020.
CREATE OR REFRESH MATERIALIZED VIEW silver_population (
  CONSTRAINT year_present EXPECT (year IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT population_positive EXPECT (population > 0) ON VIOLATION DROP ROW
)
COMMENT 'US population by year from pr.population.txt; year and positivity enforced.'
AS
SELECT
  rec['Nation ID'] AS nation_id,
  rec['Nation'] AS nation,
  cast(rec['Year'] AS INT) AS year,
  cast(rec['Population'] AS BIGINT) AS population
FROM (
  SELECT explode(data) AS rec
  FROM read_files(
    '/Volumes/workspace/default/rearc/pr/pr.population.txt',
    format => 'json',
    multiLine => true
  )
)