-- Diagnostic data-quality queries (read-only).
-- Missing required fields in lab results.
SELECT
  COUNTIF(lab_result_id IS NULL) AS missing_lab_result_id,
  COUNTIF(patient_id IS NULL) AS missing_patient_id,
  COUNTIF(hospital_id IS NULL) AS missing_hospital_id,
  COUNTIF(doctor_id IS NULL) AS missing_doctor_id,
  COUNTIF(test_name IS NULL OR TRIM(test_name) = '') AS missing_test_name
FROM `smooth-tesla-513404-i5.caresync_silver.lab_results`;

-- Lab results with patient IDs not found in Silver patients.
SELECT COUNT(*) AS invalid_patient_keys
FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.patients` p
ON l.patient_id=p.patient_id
WHERE p.patient_id IS NULL;

-- Lab results with hospital IDs not found in Silver hospitals.
SELECT COUNT(*) AS invalid_hospital_keys
FROM `smooth-tesla-513404-i5.caresync_silver.lab_results` l
LEFT JOIN `smooth-tesla-513404-i5.caresync_silver.hospitals` h
ON l.hospital_id=h.hospital_id
WHERE h.hospital_id IS NULL;

-- Duplicate patient primary keys.
SELECT patient_id, COUNT(*) duplicate_count
FROM `smooth-tesla-513404-i5.caresync_silver.patients`
GROUP BY patient_id HAVING COUNT(*) > 1;
