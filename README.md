# BLS Productivity Bundle - Databricks Asset Bundle Example

A production-ready Databricks Asset Bundle demonstrating best practices for deploying Delta Live Tables pipelines and dashboards.

## 📋 Overview

This bundle packages the BLS (Bureau of Labor Statistics) Major Sector Productivity data pipeline with:
- **23 SQL transformation files** organized in medallion architecture (bronze/silver/gold)
- **1 Delta Live Tables pipeline** with serverless compute
- **3 interactive dashboards** for data analysis

## 🏗️ Architecture

```
bls-productivity-bundle/
├── databricks.yml              # Bundle configuration
├── README.md                   # This file
├── PROCESS.md                  # Development process documentation
└── src/
    ├── transformations/
    │   ├── bronze/            # Raw data ingestion (10 files)
    │   ├── silver/            # Cleaned & validated data (10 files)
    │   └── gold/              # Business-level aggregations (3 files)
    └── dashboards/            # Lakeview dashboard definitions (3 files)
```

## 🚀 Quick Start

### Prerequisites

1. **Databricks CLI** (v0.283.0+)
   ```bash
   curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
   ```

2. **Source Data**: BLS flat files in UC volume path `/Volumes/workspace/default/rearc/pr/`
   - Required files: pr.data.0.Current, pr.data.1.AllData, pr.series, pr.measure, pr.class, pr.sector, pr.duration, pr.period, pr.seasonal, pr.footnote, pr.population.txt

3. **SQL Warehouse**: Note your warehouse ID for dashboard deployment

### Deployment Steps

1. **Validate the bundle**
   ```bash
   databricks bundle validate
   ```

2. **Deploy to development**
   ```bash
   databricks bundle deploy -t dev --var warehouse_id=<your-warehouse-id>
   ```

3. **Deploy to production**
   ```bash
   databricks bundle deploy -t prod --var warehouse_id=<your-warehouse-id>
   ```

4. **Run the pipeline**
   - Navigate to Workflows → Delta Live Tables in Databricks UI
   - Find `bls-productivity-pipeline-dev` (or `-prod`)
   - Click "Start" to run the pipeline

## ⚙️ Configuration

### Variables

Configure these in `databricks.yml` or via CLI:

| Variable | Description | Default |
|----------|-------------|---------|
| `catalog_name` | Target catalog for tables | `workspace` |
| `schema_name` | Target schema for tables | `default` |
| `warehouse_id` | SQL warehouse for dashboards | (required) |

### Targets

- **dev** (default): Development environment
- **prod**: Production environment with additional safeguards

## 📊 Dashboards

1. **US Population Statistics 2013-2018**
   - Population trends and demographics
   
2. **BLS Best Year by Series**
   - Peak performance analysis across data series
   
3. **BLS Manufacturing Weekly Hours Q01 vs US Population**
   - Correlation analysis between manufacturing hours and population

## 🔧 Customization

### Changing Data Source Paths

Edit the volume paths in:
- `src/transformations/bronze/*.sql`
- `src/transformations/silver/silver_population_sql.sql`

### Changing Target Catalog/Schema

If deploying to a catalog other than `workspace`:
1. Update `catalog_name` variable
2. Update table references in `src/dashboards/*.lvdash.json`

## 📝 Development Workflow

See [PROCESS.md](PROCESS.md) for detailed development process documentation.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test with `databricks bundle validate`
5. Submit a pull request

## 📄 License

This is an example project for demonstration purposes.

## 🔗 Resources

- [Databricks Asset Bundles Documentation](https://docs.databricks.com/dev-tools/bundles/)
- [Delta Live Tables](https://docs.databricks.com/delta-live-tables/)
- [BLS Productivity Data](https://www.bls.gov/productivity/)
