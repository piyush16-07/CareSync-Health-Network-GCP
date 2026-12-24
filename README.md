# CareSync Health Network – GCP Data Engineering

An end-to-end healthcare data engineering project built using Google Cloud Platform, BigQuery, Apache Airflow and Power BI.

## Project Overview

CareSync demonstrates healthcare data ingestion, transformation, orchestration, data quality monitoring and analytics using a modern cloud data engineering architecture.

## Architecture

Healthcare CSV Sources → GCS → BigQuery Bronze → Silver → Gold → Power BI

Apache Airflow orchestrates the data pipelines using Cloud Composer.

**[View Detailed Architecture](docs/architecture.md)**

## Technology Stack

- Google Cloud Platform (GCP)
- Google Cloud Storage (GCS)
- BigQuery
- Cloud Composer
- Apache Airflow
- Python
- SQL
- Power BI
- GitHub

## Project Structure

```text
CareSync-Health-Network-GCP/
├── dags/
│   ├── caresync_healthcare_pipeline.py
│   └── caresync_gcs_incremental_pipeline.py
├── sql/
│   ├── 01_bronze_table_setup.sql
│   ├── 02_silver_schema_and_validation.sql
│   ├── 03_gold_analytics.sql
│   ├── 04_data_quality_checks.sql
│   └── 05_audit_and_watermark_tables.sql
├── data/
├── docs/
│   └── architecture.md
├── powerbi/
└── README.md
```

## Key Features

- GCS-based healthcare data ingestion.
- BigQuery Bronze, Silver and Gold layers.
- Full-refresh and incremental MERGE pipelines.
- Airflow orchestration through Cloud Composer.
- Batch audit and duplicate file-version protection.
- Watermark tracking.
- Data quality validation.
- Interactive Power BI dashboard.

## Power BI Dashboard Preview

![CareSync Healthcare Analytics Dashboard](powerbi/caresync-dashboard.png)

## Demonstration Data

| Entity | Records |
|---|---:|
| Hospitals | 5 |
| Doctors | 7 |
| Patients | 61 |
| Lab Results | 121 |

All records are synthetic demonstration data.

## Future Enhancements

- PostgreSQL source integration.
- True Change Data Capture (CDC).
- Cloud Monitoring and automated alerts.
- Automated Power BI refresh.
- CI/CD using GitHub Actions.

## Author

**Piyush Navghare**

GCP | BigQuery | Python | SQL | Apache Airflow | Power BI
