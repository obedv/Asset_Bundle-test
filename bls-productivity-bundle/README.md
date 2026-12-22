# BLS Productivity and Costs - Deployment Bundle

Packages the BLS Major Sector Productivity pipeline (bronze / silver / gold star schema, 23 SQL files) and three analysis dashboards for deployment to any Databricks workspace.

## Contents
- `databricks.yml` - bundle definition (one SDP pipeline + three dashboards)
- `src/transformations/{bronze,silver,gold}/` - 23 pipeline SQL files
- `src/python/{bronze,silver,gold}/` - 23 PySpark pipeline files (the original implementation, kept for reference). NOT wired into the pipeline libraries: the deployed pipeline uses the SQL variants, and both define the same dataset names (bronze_class, silver_class, ...), so only one implementation can be active at a time. To switch the pipeline to PySpark, change the `libraries.glob.include` in `databricks.yml` from `src/transformations/**` to `src/python/**`.
- `src/dashboards/` - three dashboard definitions (.lvdash.json)

## Prerequisites
1. Source data: the pipeline reads the REARC BLS flat files from UC volume path `/Volumes/workspace/default/rearc/pr/` (pr.data.0.Current, pr.data.1.AllData, pr.series, pr.measure, pr.class, pr.sector, pr.duration, pr.period, pr.seasonal, pr.footnote, pr.population.txt). These files are NOT included in the bundle - copy them to the same volume path in the target workspace, or edit the hardcoded paths in `src/transformations/bronze/*.sql` and `src/transformations/silver/silver_population_sql.sql`.
2. A SQL warehouse for the dashboards (find its ID in the warehouse URL or via `databricks warehouses list`).
3. Databricks CLI 0.283.0 or above.

## Deploy
1. `databricks bundle validate`
2. `databricks bundle deploy -t dev --var warehouse_id=<warehouse-id>`
3. Start a pipeline update (Pipelines UI or Databricks CLI) and let it finish - the dashboards query the gold tables the pipeline publishes.

## Notes
- Tables publish to the catalog/schema set by the `catalog_name` / `schema_name` variables (defaults: the workspace catalog, schema `default`).
- The dashboard datasets' SQL references `workspace.default.*` tables explicitly. Deploying with the default catalog (every workspace has a `workspace` catalog) works as-is; if you change `catalog_name`, also update those table references inside `src/dashboards/*.lvdash.json`.
- Do not run this bundle's pipeline alongside the original BLS pipelines in the same workspace - they write identical table names.
