-- CareSync control tables.
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_control.pipeline_batch_audit` (
  batch_id STRING, table_name STRING, source_file STRING, batch_status STRING,
  records_processed INT64, started_at TIMESTAMP, completed_at TIMESTAMP,
  error_message STRING
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_control.pipeline_watermarks` (
  table_name STRING, last_processed_timestamp TIMESTAMP,
  last_run_status STRING, last_updated TIMESTAMP
);
CREATE TABLE IF NOT EXISTS `smooth-tesla-513404-i5.caresync_control.batch_sequence` (
  batch_date DATE, last_sequence INT64, updated_at TIMESTAMP
);

MERGE `smooth-tesla-513404-i5.caresync_control.batch_sequence` T
USING (SELECT CURRENT_DATE('Asia/Kolkata') batch_date) S
ON T.batch_date=S.batch_date
WHEN NOT MATCHED THEN
INSERT (batch_date,last_sequence,updated_at)
VALUES (S.batch_date,0,CURRENT_TIMESTAMP());

SELECT * FROM `smooth-tesla-513404-i5.caresync_control.pipeline_batch_audit`
ORDER BY started_at DESC;
SELECT * FROM `smooth-tesla-513404-i5.caresync_control.pipeline_watermarks`
ORDER BY table_name;
