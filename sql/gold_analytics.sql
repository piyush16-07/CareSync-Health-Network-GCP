-- Gold hospital summary: aggregate each child table before joining to avoid row multiplication.
CREATE OR REPLACE TABLE `smooth-tesla-513404-i5.caresync_gold.gold_hospital_summary` AS
WITH patient_counts AS (
  SELECT hospital_id, COUNT(*) total_patients
  FROM `smooth-tesla-513404-i5.caresync_silver.patients` GROUP BY hospital_id
), doctor_counts AS (
  SELECT hospital_id, COUNT(*) total_doctors
  FROM `smooth-tesla-513404-i5.caresync_silver.doctors` GROUP BY hospital_id
), lab_counts AS (
  SELECT hospital_id, COUNT(*) total_lab_tests
  FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` GROUP BY hospital_id
)
SELECT h.hospital_id, h.hospital_name, h.city, h.state, h.hospital_type, h.status,
       COALESCE(p.total_patients,0) total_patients,
       COALESCE(d.total_doctors,0) total_doctors,
       COALESCE(l.total_lab_tests,0) total_lab_tests
FROM `smooth-tesla-513404-i5.caresync_silver.hospitals` h
LEFT JOIN patient_counts p USING (hospital_id)
LEFT JOIN doctor_counts d USING (hospital_id)
LEFT JOIN lab_counts l USING (hospital_id);

CREATE OR REPLACE TABLE `smooth-tesla-513404-i5.caresync_gold.gold_lab_test_summary` AS
SELECT test_category, COUNT(*) total_tests,
       COUNTIF(result_status='Normal') normal_tests,
       COUNTIF(result_status='Abnormal') abnormal_tests
FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
GROUP BY test_category;

CREATE OR REPLACE TABLE `smooth-tesla-513404-i5.caresync_gold.gold_monthly_lab_trend` AS
SELECT FORMAT_DATE('%Y-%m', test_date) test_month, COUNT(*) total_tests
FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`
GROUP BY test_month;
