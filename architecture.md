# CareSync Health Network – Architecture

## 1. Project Architecture

CareSync is an end-to-end healthcare data engineering solution built on Google Cloud Platform.

### Data Flow

**Healthcare CSV Sources → Google Cloud Storage → BigQuery Bronze → BigQuery Silver → BigQuery Gold → Power BI**

Apache Airflow, running through Cloud Composer, orchestrates ingestion and transformations.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Cloud Platform | Google Cloud Platform |
| Storage | Google Cloud Storage |
| Data Warehouse | BigQuery |
| Orchestration | Cloud Composer / Apache Airflow |
| Programming | Python |
| Transformation | BigQuery SQL |
| Dashboard | Power BI |
| Version Control | GitHub |

## 3. Data Layers

### Bronze Layer
Stores raw healthcare data loaded from GCS CSV files.

### Silver Layer
Stores structured and transformed healthcare records. MERGE operations handle inserts and updates.

### Gold Layer
Contains aggregated analytical tables for reporting:
- Hospital summary
- Lab test category summary
- Monthly lab test trend
- Data quality summary

## 4. Orchestration

Two Airflow workflows are maintained:

1. Full-refresh pipeline.
2. GCS-based incremental MERGE pipeline.

The incremental workflow includes batch IDs, audit records, GCS object-generation duplicate protection and watermark tracking.

## 5. Monitoring and Data Quality

Control tables maintain batch execution status, processed record counts and watermark timestamps.

Data quality checks cover missing required fields and invalid foreign-key relationships.

## 6. Reporting

Power BI connects to BigQuery Gold tables to display healthcare KPIs, hospital comparisons, lab test categories, monthly trends and data quality indicators.

## 7. Important Limitation

The watermark timestamps are recorded for tracking but are not currently used to filter source extraction. This is a GCS-based incremental MERGE implementation, not a full CDC implementation.

All healthcare records used in this portfolio project are synthetic demonstration data.
