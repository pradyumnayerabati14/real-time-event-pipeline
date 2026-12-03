-- One-time migration: the original product_events table was created unpartitioned
-- and without run_id. BigQuery can't partition a table in place, so copy it into a
-- partitioned + clustered table, then swap names. Run with:
--   bash infra/setup_bigquery.sh --migrate
-- The old data is kept as product_events_unpartitioned_backup until you drop it.
CREATE TABLE `${PROJECT}.${DATASET}.product_events_v2`
PARTITION BY DATE(event_timestamp)
CLUSTER BY event_type, product_id
AS
SELECT
  event_id, event_type, user_id, product_id, price, currency,
  event_timestamp, is_purchase, processed_at,
  CAST(NULL AS STRING) AS run_id
FROM `${PROJECT}.${DATASET}.product_events`;

ALTER TABLE `${PROJECT}.${DATASET}.product_events` RENAME TO product_events_unpartitioned_backup;
ALTER TABLE `${PROJECT}.${DATASET}.product_events_v2` RENAME TO product_events;
