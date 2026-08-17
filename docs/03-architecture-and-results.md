# Architecture & Results — Real-Time Event Processing Pipeline

This is the "what we built and why" summary. Read it before an interview — it's the
story of the project in plain terms.

## What the pipeline does

Continuously ingests a live stream of e-commerce events, validates and transforms each
one in real time, lands the clean records in a queryable warehouse, and quarantines any
malformed events for investigation instead of dropping them.

## The flow

```
 Event Generator ──► Pub/Sub topic ──► Processor ──► (buffer) ──► BigQuery
   (publisher)       (message broker)   validate +                 (warehouse,
                                         transform                  analytics-ready)
                            │                │
                            │                └── invalid events ──► Dead-letter topic
                            │                                        (quarantine)
                            └── buffered/durable until acked
```

## Component by component

**Event Generator** (`src/generator/main.py`) — a Python publisher that simulates a
real app. It fabricates realistic JSON events (product views, add-to-cart, purchases),
gives each a unique `event_id`, and publishes them to a Pub/Sub topic. It intentionally
emits ~15% malformed events so the validation path is exercised.

**Pub/Sub** — the managed message broker (GCP's Kafka equivalent). It decouples the
producer from the consumer and durably buffers events, so the consumer can be slow,
restart, or scale independently without losing data. Producers publish to a *topic*;
consumers read from a *subscription*.

**Processor** (`src/processor/main.py`) — a Python subscriber that:
- pulls each event via a continuous streaming pull,
- validates it against a **Pydantic schema** (required fields, correct types,
  `price >= 0`, allowed `event_type` values),
- transforms valid events (normalizes currency, derives an `is_purchase` flag, stamps
  `processed_at`),
- buffers clean rows and **micro-batch loads** them into BigQuery (a free load job every
  20 rows or 5 seconds),
- routes invalid events to a **dead-letter topic** instead of dropping them.

**BigQuery** — the analytics warehouse. Clean events accumulate in the
`events.product_events` table, queryable with standard SQL.

## Key engineering decisions (the interesting parts to talk about)

- **At-least-once delivery + idempotency.** Pub/Sub may deliver the same event more than
  once. Every event carries a unique `event_id`, so re-processing a duplicate is
  harmless. (Verified: earlier runs redelivered events after a failure, and the row
  count stayed correct with no double-counting.)
- **Ack-after-durability.** A valid event is acknowledged only *after* its batch is
  safely written to BigQuery. If a write fails, the events are nacked and Pub/Sub
  redelivers them. Ack timing is the durability guarantee — nothing is marked done
  until it's persisted.
- **Dead-lettering over dropping.** Malformed events are quarantined with their full
  payload for later investigation, so bad data neither corrupts analytics nor crashes
  the consumer.
- **Micro-batch loading.** Instead of per-row streaming inserts, clean rows are grouped
  and written via batch load jobs — a real cost-optimization pattern (and it keeps the
  project within BigQuery's free tier).

## Results (from the test run)

- 53 validated events loaded into BigQuery across multiple runs, deduplicated by
  `event_id`.
- Malformed events (string prices, missing `user_id`, non-conforming JSON) correctly
  quarantined to the dead-letter topic, each with a clear failure reason.
- Example analytics query returned per-`event_type` counts, average price, and purchase
  counts — the exact downstream use case the pipeline serves.

## Resume-ready description

> **Real-Time Event Processing Pipeline (Python, GCP Pub/Sub, BigQuery)** — Built a
> streaming pipeline that ingests continuously generated event data, validates it against
> a schema, and loads analytics-ready records into BigQuery. Implemented dead-letter
> quarantining for malformed events, idempotent processing keyed on event IDs to handle
> at-least-once delivery, and micro-batch loading to optimize warehouse write cost.
> Verified end-to-end with SQL aggregations over the processed data.

## Run it again (cheat sheet)

```bash
# 1. Provision (once)
bash infra/setup_gcp.sh
bash infra/setup_bigquery.sh

# 2. Produce events, then process them
python3 src/generator/main.py --count 30 --rate 5
python3 src/processor/main.py        # Ctrl+C to stop

# 3. Query results
bq query --use_legacy_sql=false \
 'SELECT event_type, COUNT(*) c, ROUND(AVG(price),2) avg_price
  FROM `streaming-data-engineering.events.product_events` GROUP BY event_type'

# 4. Inspect quarantined events
gcloud pubsub subscriptions pull product-events-deadletter-sub --limit=5 --auto-ack
```
