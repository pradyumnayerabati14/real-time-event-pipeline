-- Exactly-once view over the at-least-once raw table: one row per event_id (the
-- first one written).
--
-- The window is partitioned by (event_timestamp, event_id) rather than event_id
-- alone. A redelivered event carries the same payload, so its duplicates share an
-- event_timestamp and the result is identical. Including the partitioning column
-- lets BigQuery push `WHERE event_timestamp ...` filters below the window function,
-- so queries on this view still prune partitions.
CREATE OR REPLACE VIEW `${PROJECT}.${DATASET}.product_events_dedup`
OPTIONS (description = 'product_events with redelivery duplicates removed (one row per event_id).')
AS
SELECT * EXCEPT (rn)
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY event_timestamp, event_id ORDER BY processed_at) AS rn
  FROM `${PROJECT}.${DATASET}.product_events`
)
WHERE rn = 1;
