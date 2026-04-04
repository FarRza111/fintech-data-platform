# Finance Star Schema Demo

## Purpose
This demo showcases a financial data platform using a medallion architecture (Bronze, Silver, Gold) and a star schema for analytics. It demonstrates how to ingest, cleanse, and model banking data for reporting and advanced analytics.

## Data Sources
- **Raw banking data**: Customers, accounts, transactions, fraud signals, and app events.
- Data is ingested from a source catalog/schema (default: `raw.banking`).

## Schema Overview
The pipeline builds a star schema in the Gold layer, with:
- **Fact Table**: Transactions (with measures like amount, type, timestamp)
- **Dimension Tables**: Customers, Accounts, Time, and other business entities
- **Key Relationships**: Fact table links to dimensions via surrogate keys (e.g., customer_id, account_id)

## Pipeline Structure
- **Bronze Layer**: Raw ingestion of source data
- **Silver Layer**: Cleansing, deduplication, and normalization
- **Gold Layer**: Business domain modeling (star schema, customer 360, fraud intelligence, reporting)

## How to Run the Pipeline
1. **Prerequisites**:
   - Databricks workspace with serverless compute enabled
   - Source data available in the configured catalog/schema
   - Python wheel (`dist/*.whl`) with transformation logic
2. **Configuration**:
   - Edit `resources/fintech_platform.pipeline.yml` to set `catalog`, `schema`, and source details
3. **Deploy**:
   - Use Databricks Asset Bundles or CLI to deploy the pipeline YAML
   - Ensure all referenced transformation scripts and wheel files are present
4. **Run**:
   - Trigger the pipeline from the Databricks UI or CLI
   - Monitor progress and review output tables in the target schema

## References
- See `resources/fintech_platform.pipeline.yml` for pipeline configuration and library references.

---
This demo is for educational purposes and can be extended for real-world financial analytics use cases.
