# PROCESS — BLS Productivity and Costs Pipeline

How this project was designed, what I would change before production, how AI was used, and what was hardest to get right.

## Architecture

**Why Bronze / Silver / Gold.** Each layer has exactly one job, and each layer is independently re-runnable.

- **Bronze (10 Auto Loader streaming tables, one per REARC file).** Files are read positionally (`_c0`…`_c4`) with `inferColumnTypes => false`, preserving raw strings — space padding, leading zeros in codes, ISO-8859-1 encoding — so bronze is a faithful landing zone, and header-row drift can't break ingestion (the header is filtered positionally). No Expectations defined on Bronze. BLS re-publishes whole files under the same names, so bronze ingests with `cloudFiles.allowOverwrites => true` — re-running ingestion is safe and idempotent.
- **Silver (10 materialized views).** Trimming, casting, and deduplication. The two observation files overlap (`pr.data.0.Current` is a subset of `pr.data.1.AllData`, 46,280 vs 92,449 rows), so silver resolves conflicts explicitly: `QUALIFY row_number() OVER (PARTITION BY series_id, year, period ORDER BY CASE source_file WHEN 'current' THEN 0 ELSE 1 END) = 1` — the current release always wins. Lookup MVs are tiny, so full recompute per refresh is the right trade.
- **Gold (star schema).** `gold_fact_observations` ,. `gold_population` is a small population dimension parsed straight from the Census JSON file by an MV 

**Why SQL as the primary pipeline.** Two builds exist: an initial PySpark SDP pipeline and a later SQL one; the SQL pipeline is canonical. Every transformation is a declarative `CREATE OR REFRESH STREAMING TABLE / MATERIALIZED VIEW` statement in a reviewable `.sql` file ,the workload (joins, window dedup, lookups) is SQL's home turf. PySpark earned its keep only for Auto Loader specifics, which `read_files()` SQL covers adequately at this scale. 

**Safe re-runs, proven.** Idempotent `CREATE OR REFRESH` everywhere + overwrite-tolerant bronze + silver dedup. 

## Trade-offs — what I'd handle differently before production

- **Schema drift:** positional columns make bronze immune to header-name drift but blind to column *reordering*. 
- **Volume / cost:** tiny dataset (~300 series, 92K facts); serverless SDP with on-demand refreshes is cheap. 
- **Access control:** everything publishes to the workspace-default catalog (`workspace.default`). For a client: a dedicated catalog with UC grants, dashboards published under a service principal's credentials.
- **Monitoring:** expectations with drop-row / warn policies exist, but there's no alerting — add a scheduled check on row counts and freshness (e.g., flag a >X% change in gold row count after a BLS republication).
- **Documented, not "fixed":** the population source has no 2020 row (left joins show honest nulls); 3 series have tied best years (latest wins, deterministic); percent-change series legitimately take negative values (a WARN expectation, not a drop).
- **Configuration:** the source volume path (`/Volumes/.../rearc/pr`) is hardcoded in bronze files — parameterize before multi-environment deploys.

## AI usage

I used Databricks' built-in AI agent (Genie Code) as a pair-programmer throughout: building the three analysis dashboards, generating the deployment bundle

How I validated its output :

- Row counts per layer matched the source files (46,280 current / 92,449 all-data).
- Zero orphan facts (every `series_id` joins to the dimension), zero null values where constraints demanded them.
- Spot-checks against the raw BLS files by hand (e.g., PRS30006011, 1995 Q01 = 2.6).
- Row-for-row comparisons after rebuilds and renames; byte-identical checks on every bundle copy.
- Dashboard numbers cross-checked against direct SQL on the gold tables (mean 322,069,808 / sample stddev 4,158,441 / population stddev 3,796,120).

%sql
-- Population statistics (expect 322,069,808 / 4,158,441.04 / 3,796,119.94 / n=6)
SELECT avg(population) AS mean_population,
       stddev(population) AS sample_stddev,
       stddev_pop(population) AS population_stddev,
       COUNT(*) AS n
FROM workspace.default.silver_population
WHERE year BETWEEN 2013 AND 2018;

-- Best-year-per-series (expect 283 rows; ties resolved to latest year)
WITH quarterly AS (
  SELECT series_id, year, SUM(value) AS yearly_total
  FROM workspace.default.gold_fact_observations
  WHERE period IN ('Q01','Q02','Q03','Q04')      -- Q05 = annual average, excluded
  GROUP BY series_id, year
)
SELECT series_id, year AS best_year, yearly_total
FROM quarterly
QUALIFY row_number() OVER (PARTITION BY series_id ORDER BY yearly_total DESC, year DESC) = 1;

-- PRS30006032 Q01 with population (expect 39 rows, 1988-2026; population null
-- outside 2013-2024 and in 2020)
SELECT f.year, f.`value` AS q01_value, p.population
FROM workspace.default.gold_fact_observations f
LEFT JOIN workspace.default.gold_population p ON p.year = f.year
WHERE f.series_id = 'PRS30006032' AND f.period = 'Q01'
ORDER BY f.year;
## Retrospective — hardest to get right

1. **BLS period semantics.** Annual averages masquerade as `Q05`/`M13`/`S03` rows; ignoring this silently double-counts years (the "best year per series" analysis must sum `Q01`–`Q04` only). Quarter start-date math (`(q−1)×3+1` month) needed substring extraction and careful testing.
2. **Overlapping files and dedup precedence.** The current-vs-all-data conflict needed an explicit, documented rule (current wins) rather than an accidental `row_number` ordering.
5. ** nulls.** The missing 2020 population row surfaced as nulls in a left join; I chose to preserve  the NULL gap .
