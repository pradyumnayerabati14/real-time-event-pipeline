# Architecture & Results: Real-Time Event Processing Pipeline

What was built, why it's built that way, and what has been measured.

## What the pipeline does

Continuously ingests a live stream of e-commerce events, validates and transforms each
one, lands clean records in BigQuery as they arrive, and quarantines malformed
events for investigation instead of dropping them.

## The flow

```
 Event generator ──► Pub/Sub topic ──► Processor ──────────► BigQuery
   (publisher)       product-events    validate + transform    product_events (raw, at-least-once)
                          │            buffer, micro-batch          │
                          │            write, THEN ack              ▼
                          │                 │                  product_events_dedup (view)
                          │                 └── invalid ──► Dead-letter topic
                          └── after 10 failed deliveries ──► Dead-letter topic
```

The same processing code runs in two modes:

| Mode | Where | How messages arrive | How a message is acked |
|---|---|---|---|
| Push (`src/processor/server.py`) | Cloud Run | Pub/Sub POSTs each message | HTTP 204 after its batch is written |
| Pull (`src/processor/main.py`) | Cloud Shell / laptop | Streaming pull | `message.ack()` after its batch is written |

## Component by component

**Event generator** (`src/generator/main.py`) simulates a real app. It fabricates JSON
events (product views, add-to-cart, purchases), each with a unique `event_id`, and
deliberately makes ~15% of them malformed. For load testing it publishes in batches
(up to 500 messages per request), runs as N parallel processes, tags events with a
`run_id`, and records the ID of every event Pub/Sub confirmed. That record is the
ground truth for "nothing lost, nothing duplicated."

**Pub/Sub** is the managed message broker. It decouples producer from consumer and
holds events durably until they are acknowledged, so the processor can crash,
restart, or scale without losing data. The subscription retries failed deliveries
with exponential backoff (10s to 10 min). After 10 failed deliveries a message goes
to the dead-letter topic.

**Processor** validates each event with a Pydantic schema (required fields, types,
`price >= 0`, allowed `event_type`, parseable timestamp) and transforms it (uppercases
the currency, derives `is_purchase`). It buffers clean rows and writes them to BigQuery
every 500 rows or every 0.1 s on Cloud Run (0.25 s locally), whichever comes first. Invalid events are published to the
dead-letter topic with the validation error attached, and acked only after that
publish is confirmed.

**BigQuery** holds the clean events in `events.product_events`. The table is
partitioned by `DATE(event_timestamp)` and clustered by `event_type, product_id`.
`events.product_events_dedup` is a view that keeps one row per `event_id`.

## Key engineering decisions

- **Ack after durability.** A valid event is acked only after BigQuery has accepted
  its batch. If the write fails the message is nacked (pull) or answered with 503
  (push), and Pub/Sub redelivers it. If the process dies, its unacked messages simply
  time out and are redelivered. Ack timing is the durability guarantee.

- **At-least-once delivery, exactly-once results.** Redelivery means an event can be
  written twice. Example: the process dies after the write succeeds but before the ack
  reaches Pub/Sub. Rather than pay for a transactional write on every batch, the raw
  table accepts duplicates and the dedup view removes them by `event_id`. The view's
  window is partitioned by `(event_timestamp, event_id)`. Duplicates share a
  timestamp, so the result is the same, and filters on event time still prune
  partitions.

- **Storage Write API for the sink.** The first version used BigQuery load jobs. They
  are free, but capped at 1,500 per table per day, which a processor flushing every
  few seconds hits within hours. Legacy streaming inserts are billed per byte. The
  Storage Write API has a 2 TiB/month free tier and makes rows queryable as soon as
  the append returns.

- **Push to Cloud Run, scaling with the backlog.** Cloud Run adds instances as the
  number of in-flight push requests grows, which tracks the subscription backlog, and
  scales to zero when the topic is quiet. Each push request is held open until its
  batch is written, so "HTTP 204" means "durable." On scale-in, Cloud Run sends SIGTERM.
  The server flushes its buffer before exiting, so in-flight requests still succeed.

- **Dead-lettering over dropping.** Malformed events are quarantined with their full
  payload and the reason they failed. Bad data neither corrupts analytics nor crashes
  the consumer.

- **Partitioning and clustering.** Analytics queries filter on event time, so daily
  partitions mean a query for "yesterday" scans one day of data, not the whole table.
  Clustering by `event_type, product_id` sorts each day by the columns most queries
  group on.

## Results

All results were measured on 2026-12-03 on live GCP resources (Pub/Sub, BigQuery,
Cloud Run in us-central1). The full reports are in [04-load-and-failure-testing.md](04-load-and-failure-testing.md).

**Correctness on Cloud Run.** In a 3,000-event run through the deployed service at
100 events/s, all 2,511 valid events landed exactly once, and the 489 malformed ones
were dead-lettered with their validation error attached. p95 end-to-end latency was
2.1 s. Every push request returned 204.

**Failure test** (pull-mode processor). The processor was killed with `kill -9` mid-run at 1,000 events/s,
held down for 20 s, then restarted. Pub/Sub redelivered 4,106 messages, and 215 events
were written twice to the raw table. The dedup view had 0 duplicates, and 0 of 50,973
events were lost.

**Load test on Cloud Run.** The pipeline sustained 500 events/s for 5 minutes (150,000
events) with p95 end-to-end latency of 1.26 s (p50 0.59 s), 0 lost and 0 duplicates. It
drained a 200,000-event backlog at ~670 events/s on 3 instances. A first attempt at
1,000 events/s exposed an HTTP listen-backlog and flush-hold bottleneck. After the fix,
every event from that failed run was still delivered exactly once.

## Run it again (cheat sheet)

```bash
# Provision (once)
bash infra/setup_gcp.sh
bash infra/setup_bigquery.sh          # add --migrate once if upgrading the old table

# Local: process in Cloud Shell
python -m src.processor.main
python -m src.generator.main --count 300 --rate 10

# Deployed: process on Cloud Run
bash deploy/cloudrun.sh

# Query (use the dedup view for exactly-once results)
bq query --use_legacy_sql=false '
  SELECT event_type, COUNT(*) c, ROUND(AVG(price), 2) avg_price
  FROM `events.product_events_dedup`
  WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  GROUP BY event_type'

# Inspect quarantined events
gcloud pubsub subscriptions pull product-events-deadletter-sub --limit=5 --auto-ack
```
