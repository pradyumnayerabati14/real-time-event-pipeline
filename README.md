# Real-Time Event Processing Pipeline (GCP)

A streaming pipeline that ingests a continuous stream of e-commerce events, validates
and transforms each one, and lands clean, analytics-ready rows in BigQuery as they
arrive. Malformed events are quarantined to a dead-letter topic, never
silently dropped. The processor runs on Cloud Run and scales with the Pub/Sub backlog,
down to zero when idle.

**Stack:** Python · Pub/Sub · BigQuery (Storage Write API) · Cloud Run · Pydantic · Docker · GitHub Actions

**Read more:** [Architecture & results](docs/03-architecture-and-results.md) ·
[Load & failure testing](docs/04-load-and-failure-testing.md) ·
[Deploying on Cloud Run (at $0)](docs/05-deploy-cloud-run.md)

## Results (measured on GCP)

| Test | Result |
|---|---|
| Steady load on Cloud Run | **500 events/s** for 5 min, **p95 1.26 s** end-to-end (p50 0.59 s), 0 lost, 0 duplicates |
| Crash test (`kill -9` mid-stream) | 4,106 redeliveries, 215 raw duplicates, **0 duplicates after dedup, 0 of 50,973 lost** |
| Backlog drain | 200k events at ~670 events/s on 3 instances |

Details and method: [load & failure testing](docs/04-load-and-failure-testing.md).

## Architecture

```
 Event generator ──► Pub/Sub topic ──push──► Cloud Run processor ──► BigQuery
 (N processes,        (durable buffer)        validate · transform     product_events (partitioned
  batched publish)                            micro-batch write          by event day, clustered)
                                                    │                         │
                                                    │ invalid                 ▼
                                                    ▼                   product_events_dedup
                                              Dead-letter topic         (exactly-once view)
```

## What it demonstrates

- **Ack after durability.** A message is acknowledged only after its batch is written to
  BigQuery. A crash or failed write means redelivery, never loss.
- **At-least-once in, exactly-once out.** Redelivered events can land twice in the raw
  table; the `product_events_dedup` view keys on `event_id` so queries see each event
  exactly once. The [kill test](docs/04-load-and-failure-testing.md#failure-test-kill-the-processor-mid-run)
  crashes the processor with `kill -9` mid-run, restarts it, and checks every
  published event against BigQuery for losses and double-counting.
- **Dead-lettering over dropping.** Schema violations go to a dead-letter topic with a
  reason attached. Messages that keep failing are parked there by Pub/Sub's
  dead-letter policy, so a poison message can't block the stream.
- **Cost-aware design.** Storage Write API instead of load jobs (capped at 1,500/table/day)
  or legacy streaming inserts (billed per byte). The table is partitioned by event date
  and clustered for cheap scans. Cloud Run scales to zero. The project is sized to run
  inside GCP's free tiers.
- **Graceful shutdown.** On SIGTERM (Cloud Run scale-in, Ctrl+C) the processor stops
  taking messages, flushes its buffer, and acks before exiting.

## Project layout

```
src/
  common/config.py        settings (env vars / .env, with working defaults)
  generator/main.py       multi-process, batched event publisher with run manifests
  processor/schema.py     Pydantic event contract + transform
  processor/batcher.py    micro-batching with ack-after-write
  processor/sink.py       BigQuery Storage Write API writer
  processor/main.py       pull-mode processor (local / Cloud Shell)
  processor/server.py     push-mode processor (Cloud Run)
scripts/
  run_report.py           per-run accounting (lost / duplicated), throughput, latency
  kill_test.sh            automated crash-and-restart failure test
infra/                    Pub/Sub + BigQuery setup (partitioned table, dedup view), teardown
deploy/                   Cloud Run deployment, push/pull switch
tests/                    unit tests (no GCP needed), run in CI
docs/                     fundamentals, setup, architecture, testing, deployment
```

## Quickstart (Cloud Shell)

```bash
pip install -r requirements.txt
bash infra/setup_gcp.sh          # Pub/Sub topic, subscription, dead-letter topic
bash infra/setup_bigquery.sh     # partitioned table + dedup view

python -m src.processor.main                         # terminal 1: consume
python -m src.generator.main --count 200 --rate 20   # terminal 2: produce

bash deploy/cloudrun.sh          # deploy; the subscription switches to push
```

Run the tests (no GCP needed): `pip install -r requirements-dev.txt && pytest`
