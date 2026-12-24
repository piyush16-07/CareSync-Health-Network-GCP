-- Add updated_at only if it is missing, then verify Silver schemas.
ALTER TABLE `smooth-tesla-513404-i5.caresync_silver.hospitals`
ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP;
ALTER TABLE `smooth-tesla-513404-i5.caresync_silver.doctors`
ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP;
ALTER TABLE `smooth-tesla-513404-i5.caresync_silver.patients`
ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP;
ALTER TABLE `smooth-tesla-513404-i5.caresync_silver.insurance_providers`
ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP;
ALTER TABLE `smooth-tesla-513404-i5.caresync_silver.lab_results`
ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP;

SELECT table_name, column_name, data_type
FROM `smooth-tesla-513404-i5.caresync_silver.INFORMATION_SCHEMA.COLUMNS`
WHERE table_name IN ('hospitals','doctors','patients','insurance_providers','lab_results')
ORDER BY table_name, ordinal_position;
