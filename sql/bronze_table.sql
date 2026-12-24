-- CareSync Health Network: Bronze raw table definitions
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_bronze.hospitals_raw` (
  hospital_id INT64, hospital_name STRING, city STRING, state STRING,
  hospital_type STRING, status STRING
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_bronze.insurance_providers_raw` (
  insurance_provider_id INT64, provider_name STRING, provider_code STRING,
  provider_type STRING, country STRING, status STRING
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_bronze.doctors_raw` (
  doctor_id INT64, doctor_name STRING, specialization STRING, hospital_id INT64,
  experience_years INT64, email STRING, phone STRING, status STRING
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_bronze.patients_raw` (
  patient_id INT64, patient_name STRING, gender STRING, date_of_birth DATE,
  city STRING, hospital_id INT64, insurance_provider_id INT64
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_bronze.lab_results_raw` (
  lab_result_id INT64, patient_id INT64, hospital_id INT64, doctor_id INT64,
  test_name STRING, test_category STRING, test_date DATE, result_value NUMERIC,
  result_unit STRING, result_status STRING, insurance_provider_id INT64,
  updated_at TIMESTAMP
);
