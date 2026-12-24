# CareSync BigQuery SQL Scripts

- `01_bronze_table_setup.sql` – Bronze raw table definitions.
- `02_silver_schema_and_validation.sql` – Silver `updated_at` columns and schema check.
- `03_gold_analytics.sql` – Gold hospital, lab category and monthly trend summaries.
- `04_data_quality_checks.sql` – Read-only data-quality diagnostics.
- `05_audit_and_watermark_tables.sql` – Batch audit, watermark and batch sequence tables.

Project: `smooth-tesla-513404-i5`  
Dataset location: `us-central1`

These are documentation/reproducibility scripts based on the project schemas discussed. Review against the deployed DAGs before rerunning. The watermark table records processing timestamps but is not currently used to filter source extraction for full CDC.
