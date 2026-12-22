# Contributing to BLS Productivity Bundle

Thank you for your interest in contributing!

## Development Setup

1. Install Databricks CLI (v0.283.0+)
2. Configure authentication: `databricks configure`
3. Clone this repository
4. Validate: `databricks bundle validate`

## Making Changes

1. Create a feature branch: `git checkout -b feature/your-feature-name`
2. Make your changes
3. Test locally: `databricks bundle validate`
4. Deploy to dev: `databricks bundle deploy -t dev`
5. Test the deployment
6. Commit with clear messages
7. Push and create a pull request

## Code Standards

- **SQL**: Use consistent formatting, meaningful table/column names
- **YAML**: Follow Databricks bundle schema
- **Documentation**: Update README.md for user-facing changes

## Testing

Before submitting:
- [ ] Bundle validates without errors
- [ ] Deploys successfully to dev environment
- [ ] Pipeline runs without errors
- [ ] Dashboards render correctly

## Questions?

Open an issue for discussion before major changes.
