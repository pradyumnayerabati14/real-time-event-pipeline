-- Raw landing table for clean events. ${PROJECT} and ${DATASET} are substituted by
-- infra/setup_bigquery.sh.
--
-- PARTITION BY DATE(event_timestamp): queries filtered on event time scan only the
--   days they need (cheaper, faster), and old days can be expired as a unit.
-- CLUSTER BY event_type, product_id: within a day, rows are sorted by the columns
--   analytics queries filter and group on most.
--
-- At-least-once delivery means this table can hold a duplicate row after a
-- redelivery. Query `product_events_dedup` for exactly-once results.
CREATE TABLE IF NOT EXISTS `${PROJECT}.${DATASET}.product_events` (
  event_id        STRING,
  event_type      STRING,
  user_id         STRING,
  product_id      STRING,
  price           FLOAT64,
  currency        STRING,
  event_timestamp TIMESTAMP,
  is_purchase     BOOL,
  processed_at    TIMESTAMP,
  run_id          STRING    OPTIONS (description = 'Load/failure test run tag; NULL for normal traffic')
)
PARTITION BY DATE(event_timestamp)
CLUSTER BY event_type, product_id
OPTIONS (description = 'Clean product events landed by the streaming processor (at-least-once).');
