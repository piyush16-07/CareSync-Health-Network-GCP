

from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)

PROJECT = "smooth-tesla-513404-i5"
LOCATION = "us-central1"
BUCKET = "caresync-data"
GCS_FOLDER = "landing"

default_args = {
    "owner": "caresync",
    "retries": 1,
}

with DAG(
    dag_id="caresync_healthcare_pipeline",
    description="CareSync end-to-end healthcare data pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["caresync", "healthcare", "bigquery", "bronze"],
) as dag:

    start = EmptyOperator(task_id="start_pipeline")

    # --------------------------------------------------
    # 1. BRONZE: GCS TO BIGQUERY
    # --------------------------------------------------

    def create_gcs_load_task(task_id, file_name, table_name):
        return BigQueryInsertJobOperator(
            task_id=task_id,
            location=LOCATION,
            configuration={
                "load": {
                    "sourceUris": [
                        f"gs://{BUCKET}/{GCS_FOLDER}/{file_name}"
                    ],
                    "destinationTable": {
                        "projectId": PROJECT,
                        "datasetId": "caresync_bronze",
                        "tableId": table_name,
                    },
                    "sourceFormat": "CSV",
                    "skipLeadingRows": 1,
                    "autodetect": True,
                    "createDisposition": "CREATE_IF_NEEDED",
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
        )

    load_hospitals = create_gcs_load_task(
        "load_hospitals",
        "hospitals.csv",
        "hospitals_raw",
    )

    load_doctors = create_gcs_load_task(
        "load_doctors",
        "doctors.csv",
        "doctors_raw",
    )

    load_patients = create_gcs_load_task(
        "load_patients",
        "patients.csv",
        "patients_raw",
    )

    load_insurance_providers = create_gcs_load_task(
        "load_insurance_providers",
        "insurance_providers.csv",
        "insurance_providers_raw",
    )

    load_lab_results = create_gcs_load_task(
        "load_lab_results",
        "lab_results.csv",
        "lab_results_raw",
    )

    # --------------------------------------------------
    # 2. SILVER: HOSPITALS
    # --------------------------------------------------

    transform_hospitals = BigQueryInsertJobOperator(
        task_id="transform_hospitals",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_silver.hospitals` AS
            SELECT
                SAFE_CAST(hospital_id AS INT64) AS hospital_id,
                NULLIF(TRIM(CAST(hospital_name AS STRING)), '') AS hospital_name,
                NULLIF(TRIM(CAST(city AS STRING)), '') AS city,
                NULLIF(TRIM(CAST(state AS STRING)), '') AS state,
                NULLIF(TRIM(CAST(hospital_type AS STRING)), '') AS hospital_type,
                COALESCE(NULLIF(TRIM(CAST(status AS STRING)), ''), 'Active') AS status
            FROM `smooth-tesla-513404-i5.caresync_bronze.hospitals_raw`
            WHERE SAFE_CAST(hospital_id AS INT64) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SAFE_CAST(hospital_id AS INT64)
                ORDER BY hospital_id
            ) = 1
            """
        }},
    )

    # --------------------------------------------------
    # 3. SILVER: DOCTORS
    # --------------------------------------------------

    transform_doctors = BigQueryInsertJobOperator(
        task_id="transform_doctors",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_silver.doctors` AS
            SELECT
                SAFE_CAST(doctor_id AS INT64) AS doctor_id,
                NULLIF(TRIM(CAST(doctor_name AS STRING)), '') AS doctor_name,
                NULLIF(TRIM(CAST(specialization AS STRING)), '') AS specialization,
                SAFE_CAST(hospital_id AS INT64) AS hospital_id,
                SAFE_CAST(experience_years AS INT64) AS experience_years,
                NULLIF(TRIM(CAST(email AS STRING)), '') AS email,
                NULLIF(TRIM(CAST(phone AS STRING)), '') AS phone,
                COALESCE(NULLIF(TRIM(CAST(status AS STRING)), ''), 'Active') AS status
            FROM `smooth-tesla-513404-i5.caresync_bronze.doctors_raw`
            WHERE SAFE_CAST(doctor_id AS INT64) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SAFE_CAST(doctor_id AS INT64)
                ORDER BY doctor_id
            ) = 1
            """
        }},
    )

    # --------------------------------------------------
    # 4. SILVER: PATIENTS
    # --------------------------------------------------

    transform_patients = BigQueryInsertJobOperator(
        task_id="transform_patients",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_silver.patients` AS
            SELECT
                SAFE_CAST(patient_id AS INT64) AS patient_id,
                NULLIF(TRIM(CAST(patient_name AS STRING)), '') AS patient_name,
                NULLIF(TRIM(CAST(gender AS STRING)), '') AS gender,
                SAFE_CAST(date_of_birth AS DATE) AS date_of_birth,
                NULLIF(TRIM(CAST(city AS STRING)), '') AS city,
                SAFE_CAST(hospital_id AS INT64) AS hospital_id,
                SAFE_CAST(insurance_provider_id AS INT64) AS insurance_provider_id
            FROM `smooth-tesla-513404-i5.caresync_bronze.patients_raw`
            WHERE SAFE_CAST(patient_id AS INT64) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SAFE_CAST(patient_id AS INT64)
                ORDER BY patient_id
            ) = 1
            """
        }},
    )

    # --------------------------------------------------
    # 5. SILVER: INSURANCE PROVIDERS
    # --------------------------------------------------

    transform_insurance_providers = BigQueryInsertJobOperator(
        task_id="transform_insurance_providers",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_silver.insurance_providers` AS
            SELECT
                SAFE_CAST(insurance_provider_id AS INT64) AS insurance_provider_id,
                NULLIF(TRIM(CAST(provider_name AS STRING)), '') AS provider_name,
                NULLIF(TRIM(CAST(provider_code AS STRING)), '') AS provider_code,
                NULLIF(TRIM(CAST(provider_type AS STRING)), '') AS provider_type,
                NULLIF(TRIM(CAST(country AS STRING)), '') AS country,
                COALESCE(NULLIF(TRIM(CAST(status AS STRING)), ''), 'Active') AS status
            FROM `smooth-tesla-513404-i5.caresync_bronze.insurance_providers_raw`
            WHERE SAFE_CAST(insurance_provider_id AS INT64) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SAFE_CAST(insurance_provider_id AS INT64)
                ORDER BY insurance_provider_id
            ) = 1
            """
        }},
    )

    # --------------------------------------------------
    # 6. SILVER: LAB RESULTS
    # --------------------------------------------------

    transform_lab_results = BigQueryInsertJobOperator(
        task_id="transform_lab_results",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_silver.lab_results` AS
            SELECT
                SAFE_CAST(lab_result_id AS INT64) AS lab_result_id,
                SAFE_CAST(patient_id AS INT64) AS patient_id,
                SAFE_CAST(hospital_id AS INT64) AS hospital_id,
                SAFE_CAST(doctor_id AS INT64) AS doctor_id,
                NULLIF(TRIM(CAST(test_name AS STRING)), '') AS test_name,
                NULLIF(TRIM(CAST(test_category AS STRING)), '') AS test_category,
                SAFE_CAST(test_date AS DATE) AS test_date,
                SAFE_CAST(result_value AS NUMERIC) AS result_value,
                NULLIF(TRIM(CAST(result_unit AS STRING)), '') AS result_unit,
                NULLIF(TRIM(CAST(result_status AS STRING)), '') AS result_status,
                SAFE_CAST(insurance_provider_id AS INT64) AS insurance_provider_id,
                SAFE_CAST(updated_at AS TIMESTAMP) AS updated_at
            FROM `smooth-tesla-513404-i5.caresync_bronze.lab_results_raw`
            WHERE SAFE_CAST(lab_result_id AS INT64) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY SAFE_CAST(lab_result_id AS INT64)
                ORDER BY SAFE_CAST(updated_at AS TIMESTAMP) DESC
            ) = 1
            """
        }},
    )

    # --------------------------------------------------
    # 7. QUARANTINE INVALID LAB RECORDS
    # --------------------------------------------------

    create_quarantine_table = BigQueryInsertJobOperator(
        task_id="create_quarantine_table",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_control.lab_results_quarantine`
            AS
            SELECT
                l.*,
                CASE
                    WHEN l.patient_id IS NULL
                        THEN 'Missing patient_id'
                    WHEN l.hospital_id IS NULL
                        THEN 'Missing hospital_id'
                    WHEN l.doctor_id IS NULL
                        THEN 'Missing doctor_id'
                    WHEN l.test_name IS NULL OR TRIM(l.test_name) = ''
                        THEN 'Missing test_name'
                    WHEN p.patient_id IS NULL
                        THEN 'Invalid patient reference'
                    WHEN h.hospital_id IS NULL
                        THEN 'Invalid hospital reference'
                    WHEN d.doctor_id IS NULL
                        THEN 'Invalid doctor reference'
                    WHEN l.insurance_provider_id IS NOT NULL
                         AND i.insurance_provider_id IS NULL
                        THEN 'Invalid insurance reference'
                END AS quarantine_reason,
                CURRENT_TIMESTAMP() AS quarantined_at
            FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
            LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.patients` p
                ON l.patient_id = p.patient_id
            LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.hospitals` h
                ON l.hospital_id = h.hospital_id
            LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.doctors` d
                ON l.doctor_id = d.doctor_id
            LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.insurance_providers` i
                ON l.insurance_provider_id = i.insurance_provider_id
            WHERE
                l.patient_id IS NULL
                OR l.hospital_id IS NULL
                OR l.doctor_id IS NULL
                OR l.test_name IS NULL
                OR TRIM(l.test_name) = ''
                OR p.patient_id IS NULL
                OR h.hospital_id IS NULL
                OR d.doctor_id IS NULL
                OR (
                    l.insurance_provider_id IS NOT NULL
                    AND i.insurance_provider_id IS NULL
                )
            """
        }},
    )

    # --------------------------------------------------
    # 8. DATA QUALITY VALIDATION
    # --------------------------------------------------

    data_quality_check = BigQueryInsertJobOperator(
        task_id="data_quality_check",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            ASSERT (
                SELECT COUNT(*)
                FROM (
                    SELECT lab_result_id
                    FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
                    GROUP BY lab_result_id
                    HAVING COUNT(*) > 1
                )
            ) = 0 AS 'Duplicate lab result IDs found';

            ASSERT (
                SELECT COUNT(*)
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
                WHERE patient_id IS NULL
                   OR hospital_id IS NULL
                   OR doctor_id IS NULL
                   OR test_name IS NULL
            ) = 0 AS 'Missing required fields found';

            ASSERT (
                SELECT COUNT(*)
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
                LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.patients` p
                ON l.patient_id = p.patient_id
                WHERE p.patient_id IS NULL
            ) = 0 AS 'Invalid patient reference';

            ASSERT (
                SELECT COUNT(*)
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
                LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.hospitals` h
                ON l.hospital_id = h.hospital_id
                WHERE h.hospital_id IS NULL
            ) = 0 AS 'Invalid hospital reference';

            ASSERT (
                SELECT COUNT(*)
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
                LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.doctors` d
                ON l.doctor_id = d.doctor_id
                WHERE d.doctor_id IS NULL
            ) = 0 AS 'Invalid doctor reference';

            ASSERT (
                SELECT COUNT(*)
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
                LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.insurance_providers` i
                ON l.insurance_provider_id = i.insurance_provider_id
                WHERE l.insurance_provider_id IS NOT NULL
                  AND i.insurance_provider_id IS NULL
            ) = 0 AS 'Invalid insurance reference';
            """
        }},
    )

    # --------------------------------------------------
    # 9. GOLD: HOSPITAL SUMMARY
    # --------------------------------------------------

    create_gold_hospital_summary = BigQueryInsertJobOperator(
        task_id="create_gold_hospital_summary",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_gold.gold_hospital_summary` AS
            SELECT
                h.hospital_id,
                h.hospital_name,
                h.city,
                h.state,
                h.hospital_type,
                COALESCE(p.total_patients, 0) AS total_patients,
                COALESCE(d.total_doctors, 0) AS total_doctors,
                COALESCE(l.total_lab_tests, 0) AS total_lab_tests,
                l.average_test_value,
                COALESCE(l.critical_tests, 0) AS critical_tests
            FROM `smooth-tesla-513404-i5.caresync_silver.hospitals` h
            LEFT JOIN (
                SELECT hospital_id, COUNT(*) AS total_patients
                FROM `smooth-tesla-513404-i5.caresync_silver.patients`
                GROUP BY hospital_id
            ) p USING (hospital_id)
            LEFT JOIN (
                SELECT hospital_id, COUNT(*) AS total_doctors
                FROM `smooth-tesla-513404-i5.caresync_silver.doctors`
                GROUP BY hospital_id
            ) d USING (hospital_id)
            LEFT JOIN (
                SELECT
                    hospital_id,
                    COUNT(*) AS total_lab_tests,
                    ROUND(AVG(result_value), 2) AS average_test_value,
                    COUNTIF(result_status = 'Critical') AS critical_tests
                FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
                GROUP BY hospital_id
            ) l USING (hospital_id)
            """
        }},
    )

    # --------------------------------------------------
    # 10. GOLD: LAB TEST SUMMARY
    # --------------------------------------------------

    create_gold_lab_test_summary = BigQueryInsertJobOperator(
        task_id="create_gold_lab_test_summary",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_gold.gold_lab_test_summary` AS
            SELECT
                test_category,
                test_name,
                COUNT(*) AS total_tests,
                COUNT(DISTINCT patient_id) AS unique_patients,
                ROUND(AVG(result_value), 2) AS average_result_value,
                COUNTIF(result_status = 'Critical') AS critical_tests,
                MIN(test_date) AS first_test_date,
                MAX(test_date) AS latest_test_date
            FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
            GROUP BY test_category, test_name
            """
        }},
    )

    # --------------------------------------------------
    # 11. GOLD: MONTHLY LAB TREND
    # --------------------------------------------------

    create_gold_monthly_lab_trend = BigQueryInsertJobOperator(
        task_id="create_gold_monthly_lab_trend",
        location=LOCATION,
        configuration={"query": {
            "useLegacySql": False,
            "query": """
            CREATE OR REPLACE TABLE
            `smooth-tesla-513404-i5.caresync_gold.gold_monthly_lab_trend` AS
            SELECT
                FORMAT_DATE('%Y-%m', test_date) AS test_month,
                COUNT(*) AS total_tests,
                COUNT(DISTINCT patient_id) AS unique_patients,
                COUNTIF(result_status = 'Critical') AS critical_tests,
                ROUND(AVG(result_value), 2) AS average_result_value
            FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
            WHERE test_date IS NOT NULL
            GROUP BY test_month
            """
        }},
    )

    pipeline_complete = EmptyOperator(
        task_id="pipeline_complete"
    )

    # --------------------------------------------------
    # 12. TASK DEPENDENCIES
    # --------------------------------------------------

    # Start five Bronze ingestion tasks in parallel
    start >> [
        load_hospitals,
        load_doctors,
        load_patients,
        load_insurance_providers,
        load_lab_results,
    ]

    # Bronze to Silver
    load_hospitals >> transform_hospitals
    load_doctors >> transform_doctors
    load_patients >> transform_patients
    load_insurance_providers >> transform_insurance_providers

    # Lab results wait for all reference tables to be transformed
    [
        transform_hospitals,
        transform_doctors,
        transform_patients,
        transform_insurance_providers,
        load_lab_results,
    ] >> transform_lab_results

    # Quarantine before quality assertions
    transform_lab_results >> create_quarantine_table
    create_quarantine_table >> data_quality_check

    # Silver to Gold
    data_quality_check >> [
        create_gold_hospital_summary,
        create_gold_lab_test_summary,
        create_gold_monthly_lab_trend,
    ]

    [
        create_gold_hospital_summary,
        create_gold_lab_test_summary,
        create_gold_monthly_lab_trend,
    ] >> pipeline_complete
