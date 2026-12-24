
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException, AirflowSkipException
from google.cloud import bigquery, storage

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)

# =====================================================
# CONFIGURATION
# =====================================================

PROJECT_ID = "smooth-tesla-513404-i5"
LOCATION = "us-central1"
BUCKET = "caresync-data"

STAGING = f"{PROJECT_ID}.caresync_staging"
SILVER = f"{PROJECT_ID}.caresync_silver"
GOLD = f"{PROJECT_ID}.caresync_gold"
CONTROL = f"{PROJECT_ID}.caresync_control"

TABLES = [
    "hospitals",
    "insurance_providers",
    "doctors",
    "patients",
    "lab_results",
]


# =====================================================
# 1. LOAD CSV FILES INTO STAGING
# =====================================================

def load_to_staging(table_name):

    return {
        "load": {
            "sourceUris": [
                f"gs://{BUCKET}/landing/incremental/{table_name}.csv"
            ],
            "destinationTable": {
                "projectId": PROJECT_ID,
                "datasetId": "caresync_staging",
                "tableId": f"{table_name}_stage",
            },
            "sourceFormat": "CSV",
            "skipLeadingRows": 1,
            "createDisposition": "CREATE_NEVER",
            "writeDisposition": "WRITE_TRUNCATE",
        }
    }


# =====================================================
# 2. SILVER MERGE QUERIES
# =====================================================

MERGE_SQL = {

    "hospitals": f"""
    MERGE `{SILVER}.hospitals` T
    USING `{STAGING}.hospitals_stage` S
    ON T.hospital_id = S.hospital_id

    WHEN MATCHED THEN UPDATE SET
        hospital_name = S.hospital_name,
        city = S.city,
        state = S.state,
        hospital_type = S.hospital_type,
        status = S.status,
        updated_at = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        hospital_id, hospital_name, city,
        state, hospital_type, status, updated_at
    )
    VALUES (
        S.hospital_id, S.hospital_name, S.city,
        S.state, S.hospital_type, S.status,
        CURRENT_TIMESTAMP()
    )
    """,

    "insurance_providers": f"""
    MERGE `{SILVER}.insurance_providers` T
    USING `{STAGING}.insurance_providers_stage` S
    ON T.insurance_provider_id = S.insurance_provider_id

    WHEN MATCHED THEN UPDATE SET
        provider_name = S.provider_name,
        provider_code = S.provider_code,
        provider_type = S.provider_type,
        country = S.country,
        status = S.status,
        updated_at = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        insurance_provider_id, provider_name,
        provider_code, provider_type,
        country, status, updated_at
    )
    VALUES (
        S.insurance_provider_id, S.provider_name,
        S.provider_code, S.provider_type,
        S.country, S.status, CURRENT_TIMESTAMP()
    )
    """,

    "doctors": f"""
    MERGE `{SILVER}.doctors` T
    USING `{STAGING}.doctors_stage` S
    ON T.doctor_id = S.doctor_id

    WHEN MATCHED THEN UPDATE SET
        doctor_name = S.doctor_name,
        specialization = S.specialization,
        hospital_id = S.hospital_id,
        experience_years = S.experience_years,
        email = S.email,
        phone = S.phone,
        status = S.status,
        updated_at = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        doctor_id, doctor_name, specialization,
        hospital_id, experience_years, email,
        phone, status, updated_at
    )
    VALUES (
        S.doctor_id, S.doctor_name, S.specialization,
        S.hospital_id, S.experience_years, S.email,
        S.phone, S.status, CURRENT_TIMESTAMP()
    )
    """,

    "patients": f"""
    MERGE `{SILVER}.patients` T
    USING `{STAGING}.patients_stage` S
    ON T.patient_id = S.patient_id

    WHEN MATCHED THEN UPDATE SET
        patient_name = S.patient_name,
        gender = S.gender,
        date_of_birth = S.date_of_birth,
        city = S.city,
        hospital_id = S.hospital_id,
        insurance_provider_id = S.insurance_provider_id,
        updated_at = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        patient_id, patient_name, gender,
        date_of_birth, city, hospital_id,
        insurance_provider_id, updated_at
    )
    VALUES (
        S.patient_id, S.patient_name, S.gender,
        S.date_of_birth, S.city, S.hospital_id,
        S.insurance_provider_id, CURRENT_TIMESTAMP()
    )
    """,

    "lab_results": f"""
    MERGE `{SILVER}.lab_results` T
    USING `{STAGING}.lab_results_stage` S
    ON T.lab_result_id = S.lab_result_id

    WHEN MATCHED THEN UPDATE SET
        patient_id = S.patient_id,
        hospital_id = S.hospital_id,
        doctor_id = S.doctor_id,
        test_name = S.test_name,
        test_category = S.test_category,
        test_date = S.test_date,
        result_value = S.result_value,
        result_unit = S.result_unit,
        result_status = S.result_status,
        insurance_provider_id = S.insurance_provider_id,
        updated_at = S.updated_at

    WHEN NOT MATCHED THEN INSERT (
        lab_result_id, patient_id, hospital_id,
        doctor_id, test_name, test_category,
        test_date, result_value, result_unit,
        result_status, insurance_provider_id, updated_at
    )
    VALUES (
        S.lab_result_id, S.patient_id, S.hospital_id,
        S.doctor_id, S.test_name, S.test_category,
        S.test_date, S.result_value, S.result_unit,
        S.result_status, S.insurance_provider_id, S.updated_at
    )
    """,
}


# =====================================================
# 3. WATERMARK UPDATE QUERY
# =====================================================

def watermark_query(table_name):

    return f"""
    UPDATE `{CONTROL}.pipeline_watermarks`

    SET
        last_processed_timestamp = CURRENT_TIMESTAMP(),
        last_run_status = 'SUCCESS',
        last_updated = CURRENT_TIMESTAMP()

    WHERE table_name = '{table_name}'
    """


# =====================================================
# 4. GOLD ANALYTICS QUERIES
# =====================================================

GOLD_HOSPITAL_SQL = f"""

CREATE OR REPLACE TABLE `{GOLD}.gold_hospital_summary` AS

WITH patient_counts AS (
    SELECT hospital_id, COUNT(*) AS total_patients
    FROM `{SILVER}.patients`
    GROUP BY hospital_id
),

doctor_counts AS (
    SELECT hospital_id, COUNT(*) AS total_doctors
    FROM `{SILVER}.doctors`
    GROUP BY hospital_id
),

lab_counts AS (
    SELECT hospital_id, COUNT(*) AS total_lab_tests
    FROM `{SILVER}.lab_results`
    GROUP BY hospital_id
)

SELECT
    h.hospital_id,
    h.hospital_name,
    h.city,
    h.state,
    COALESCE(p.total_patients, 0) AS total_patients,
    COALESCE(d.total_doctors, 0) AS total_doctors,
    COALESCE(l.total_lab_tests, 0) AS total_lab_tests

FROM `{SILVER}.hospitals` h

LEFT JOIN patient_counts p USING (hospital_id)
LEFT JOIN doctor_counts d USING (hospital_id)
LEFT JOIN lab_counts l USING (hospital_id)
"""


GOLD_LAB_SQL = f"""

CREATE OR REPLACE TABLE `{GOLD}.gold_lab_test_summary` AS

SELECT
    test_category,
    COUNT(*) AS total_tests,
    COUNTIF(LOWER(result_status) = 'normal') AS normal_tests,
    COUNTIF(LOWER(result_status) != 'normal') AS other_tests

FROM `{SILVER}.lab_results`

GROUP BY test_category
"""


GOLD_MONTHLY_SQL = f"""

CREATE OR REPLACE TABLE `{GOLD}.gold_monthly_lab_trend` AS

SELECT
    FORMAT_DATE('%Y-%m', test_date) AS test_month,
    COUNT(*) AS total_tests

FROM `{SILVER}.lab_results`

GROUP BY test_month
ORDER BY test_month
"""




# =====================================================
# BATCH ID, DUPLICATE-FILE CHECK AND AUDIT
# =====================================================

AUDIT_TABLE = f"{CONTROL}.pipeline_batch_audit"
SEQUENCE_TABLE = f"{CONTROL}.batch_sequence"


def prepare_batch(**context):
    """Reject previously processed GCS object versions and allocate a batch ID."""
    gcs = storage.Client(project=PROJECT_ID)
    bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)

    file_versions = []
    for table_name in TABLES:
        object_name = f"landing/incremental/{table_name}.csv"
        blob = gcs.bucket(BUCKET).blob(object_name)
        try:
            blob.reload()
        except Exception as exc:
            raise AirflowException(
                f"Cannot access gs://{BUCKET}/{object_name}: {exc}"
            )

        identity = f"gs://{BUCKET}/{object_name}#generation={blob.generation}"
        file_versions.append((table_name, identity))

    source_list = ", ".join("'" + item.replace("'", "\\'") + "'"
                            for _, item in file_versions)
    duplicate_sql = f"""
        SELECT COUNT(DISTINCT source_file)
        FROM `{AUDIT_TABLE}`
        WHERE batch_status = 'SUCCESS'
          AND source_file IN ({source_list})
    """
    duplicate_count = list(bq.query(duplicate_sql).result())[0][0]

    if duplicate_count == len(TABLES):
        raise AirflowSkipException(
            "These exact five GCS file versions were already processed. "
            "Upload a new set of all five CSV files for another batch."
        )
    if duplicate_count:
        raise AirflowException(
            f"{duplicate_count} of the five files were already processed. "
            "Upload a complete new set of all five CSV files together."
        )

    sequence_sql = f"""
        DECLARE v_date DATE DEFAULT CURRENT_DATE('Asia/Kolkata');
        UPDATE `{SEQUENCE_TABLE}`
        SET last_sequence = last_sequence + 1,
            updated_at = CURRENT_TIMESTAMP()
        WHERE batch_date = v_date;
        SELECT last_sequence FROM `{SEQUENCE_TABLE}`
        WHERE batch_date = v_date;
    """
    rows = list(bq.query(sequence_sql).result())
    if not rows or rows[0][0] is None:
        raise AirflowException(
            "Today's batch_sequence row is missing. Initialize it in BigQuery."
        )

    sequence = int(rows[0][0])
    date_text = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y%m%d")
    batch_id = f"CSH-{date_text}-{sequence:03d}"

    now = datetime.now(timezone.utc).isoformat()
    audit_rows = [{
        "batch_id": batch_id,
        "table_name": table,
        "source_file": source_file,
        "batch_status": "STARTED",
        "records_processed": 0,
        "started_at": now,
        "completed_at": None,
        "error_message": None,
    } for table, source_file in file_versions]

    errors = bq.insert_rows_json(AUDIT_TABLE, audit_rows)
    if errors:
        raise AirflowException(f"Could not write batch audit rows: {errors}")
    return batch_id


def mark_batch_success(**context):
    batch_id = context["ti"].xcom_pull(task_ids="prepare_batch")
    if not batch_id:
        raise AirflowException("Batch ID missing from XCom.")

    bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    sql = f"""
        UPDATE `{AUDIT_TABLE}`
        SET batch_status = 'SUCCESS',
            completed_at = CURRENT_TIMESTAMP(),
            records_processed = CASE table_name
              WHEN 'hospitals' THEN (SELECT COUNT(*) FROM `{STAGING}.hospitals_stage`)
              WHEN 'insurance_providers' THEN (SELECT COUNT(*) FROM `{STAGING}.insurance_providers_stage`)
              WHEN 'doctors' THEN (SELECT COUNT(*) FROM `{STAGING}.doctors_stage`)
              WHEN 'patients' THEN (SELECT COUNT(*) FROM `{STAGING}.patients_stage`)
              WHEN 'lab_results' THEN (SELECT COUNT(*) FROM `{STAGING}.lab_results_stage`)
              ELSE 0
            END
        WHERE batch_id = @batch_id AND batch_status = 'STARTED'
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("batch_id", "STRING", batch_id)
    ])
    bq.query(sql, job_config=cfg).result()


def mark_batch_failed(context):
    try:
        batch_id = context["ti"].xcom_pull(task_ids="prepare_batch")
        if not batch_id:
            return
        bq = bigquery.Client(project=PROJECT_ID, location=LOCATION)
        sql = f"""
            UPDATE `{AUDIT_TABLE}`
            SET batch_status = 'FAILED',
                completed_at = CURRENT_TIMESTAMP(),
                error_message = @error_message
            WHERE batch_id = @batch_id AND batch_status = 'STARTED'
        """
        cfg = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("batch_id", "STRING", batch_id),
            bigquery.ScalarQueryParameter(
                "error_message", "STRING",
                str(context.get("exception", "DAG failed"))[:5000]
            ),
        ])
        bq.query(sql, job_config=cfg).result()
    except Exception as exc:
        print(f"Could not update batch failure audit: {exc}")


# =====================================================
# 5. DEFINE AIRFLOW DAG
# =====================================================

with DAG(
    dag_id="caresync_gcs_incremental_pipeline",
    description="CareSync incremental healthcare data pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    on_failure_callback=mark_batch_failed,
    tags=["caresync", "incremental", "bigquery", "gcp"],
) as dag:

    prepare_batch_task = PythonOperator(
        task_id="prepare_batch",
        python_callable=prepare_batch,
    )

    load_tasks = {}
    merge_tasks = {}
    watermark_tasks = {}

    # -------------------------------------------------
    # LOAD TASKS
    # -------------------------------------------------

    for table in TABLES:

        load_tasks[table] = BigQueryInsertJobOperator(
            task_id=f"load_{table}_to_staging",
            configuration=load_to_staging(table),
            location=LOCATION,
        )
        prepare_batch_task >> load_tasks[table]

    # -------------------------------------------------
        # SILVER MERGE TASKS
    # -------------------------------------------------

    for table in TABLES:

        merge_tasks[table] = BigQueryInsertJobOperator(
            task_id=f"merge_{table}_into_silver",
            configuration={
                "query": {
                    "query": MERGE_SQL[table],
                    "useLegacySql": False,
                }
            },
            location=LOCATION,
        )

    # -------------------------------------------------
    # WATERMARK TASKS
    # -------------------------------------------------

    for table in TABLES:

        watermark_tasks[table] = BigQueryInsertJobOperator(
            task_id=f"update_watermark_{table}",
            configuration={
                "query": {
                    "query": watermark_query(table),
                    "useLegacySql": False,
                }
            },
            location=LOCATION,
        )

    # -------------------------------------------------
    # GOLD REFRESH TASKS
    # -------------------------------------------------

    refresh_hospital = BigQueryInsertJobOperator(
        task_id="refresh_gold_hospital_summary",
        configuration={
            "query": {
                "query": GOLD_HOSPITAL_SQL,
                "useLegacySql": False,
            }
        },
        location=LOCATION,
    )

    refresh_lab = BigQueryInsertJobOperator(
        task_id="refresh_gold_lab_test_summary",
        configuration={
            "query": {
                "query": GOLD_LAB_SQL,
                "useLegacySql": False,
            }
        },
        location=LOCATION,
    )

    refresh_monthly = BigQueryInsertJobOperator(
        task_id="refresh_gold_monthly_lab_trend",
        configuration={
            "query": {
                "query": GOLD_MONTHLY_SQL,
                "useLegacySql": False,
            }
        },
        location=LOCATION,
    )

    # =================================================
    # 6. TASK DEPENDENCIES
    # =================================================

    # Load before merge
    for table in TABLES:
        load_tasks[table] >> merge_tasks[table]

    # Parent tables before child tables
    merge_tasks["hospitals"] >> merge_tasks["doctors"]
    merge_tasks["hospitals"] >> merge_tasks["patients"]

    merge_tasks["insurance_providers"] >> merge_tasks["patients"]

    merge_tasks["doctors"] >> merge_tasks["lab_results"]
    merge_tasks["patients"] >> merge_tasks["lab_results"]
    merge_tasks["insurance_providers"] >> merge_tasks["lab_results"]
    merge_tasks["hospitals"] >> merge_tasks["lab_results"]

    # Watermark updates after each successful Silver merge
    for table in TABLES:
        merge_tasks[table] >> watermark_tasks[table]

    # Gold refresh waits until all five watermarks succeed
    for table in TABLES:
        watermark_tasks[table] >> [
            refresh_hospital,
            refresh_lab,
            refresh_monthly,
        ]

    # Mark the batch successful only after all Gold refreshes finish.
    batch_success_task = PythonOperator(
        task_id="mark_batch_success",
        python_callable=mark_batch_success,
        trigger_rule="all_success",
    )
    [refresh_hospital, refresh_lab, refresh_monthly] >> batch_success_task



