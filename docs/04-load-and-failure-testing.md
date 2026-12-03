# Load & Failure Testing

Two experiments turn the pipeline's claims into measurements:

1. **Load test.** What sustained event rate does the deployed pipeline handle, and what
   is the p95 end-to-end latency at a realistic load?
2. **Failure test.** If the processor is killed mid-run, is any event lost or
   double-counted?

Both rely on the same accounting. The generator tags every event with a `run_id` and
writes the ID of every event Pub/Sub confirmed to `runs/<run_id>/`.
`scripts/run_report.py` then compares that manifest with what is in BigQuery.

## Definitions

| Metric | Definition |
|---|---|
| **Sustained throughput** | Rows written to BigQuery per second, by `processed_at`, averaged over the middle 80% of the run (the ramp-up and tail are excluded). |
| **End-to-end latency** | `processed_at − event_timestamp` per event. `event_timestamp` is set when the generator creates the event. `processed_at` is set when the processor sends the event's batch to BigQuery, so it includes publish, Pub/Sub delivery, and time spent in the batch buffer. |
| **Lost** | Event IDs in the generator's manifest (confirmed published) that are not in `product_events`. |
| **Duplicates (raw)** | Rows in `product_events` beyond one per `event_id`, caused by redelivery. Expected to be ≥ 0. |
| **Duplicates (dedup view)** | The same count in `product_events_dedup`. Must be 0. |

Caveats: the recorded runs used a generator on a laptop in Texas, publishing to Pub/Sub
over the public internet. Latency therefore includes that hop, and the laptop's clock
(NTP-synced) is compared with Cloud Run's clock. Running the generator in Cloud Shell
would shave off some of the publish time. `processed_at` is set just
before the append request, so the append itself (typically tens of milliseconds) is not
included.

## Results

<!-- Paste the contents of runs/<run_id>/report.md under each heading after a run. -->

### Steady-state latency (Cloud Run)

_Not recorded yet. Run [Test 1](#test-1-steady-state-latency) and paste the report here._

### Capacity (Cloud Run)

_Not recorded yet. Run [Test 2](#test-2-capacity) and paste the report here._

### Kill / restart

Run on 2026-12-03 with `RATE=1000 COUNT=60000 KILL_AFTER=25 DOWN_FOR=20 bash scripts/kill_test.sh`.
The generator published 60,000 events in 60 s. Processor #1 was killed with SIGKILL 25 s
in, while holding about 1,650 buffered rows plus unacked messages. It stayed down for
20 s, and processor #2 then drained the backlog.

| Accounting | |
|---|---|
| Valid events published (confirmed by Pub/Sub) | 50,973 |
| Invalid events published (dead-lettered) | 9,027 |
| Rows written by processor #1 before the kill / by processor #2 after restart | 16,991 / 34,197 |
| Messages Pub/Sub redelivered to processor #2 (`delivery_attempt > 1`) | 4,106 |
| Rows in raw table | 51,188 |
| Duplicate rows in raw table | **215** |
| Rows in dedup view | 50,973 |
| Duplicates in dedup view | **0** |
| **Lost** (published, not in BigQuery) | **0** |

What this shows:

- **No loss.** Every one of the 50,973 confirmed events is in BigQuery, including the
  4,106 that processor #1 received but never acknowledged. Pub/Sub redelivered them
  once their ack deadlines expired.
- **At-least-once is real.** 215 events were written twice. Processor #1 had already
  written their batch when it was killed, but their acks never reached Pub/Sub, so
  they were redelivered and written again.
- **Exactly-once results anyway.** The dedup view collapses those 215 to one row each:
  50,973 rows for 50,973 events.

Latency in this run (p95 ≈ 30 s) measures the deliberate 20-second outage and the
backlog it caused, not normal operation.

An earlier run at the default rate (`bash scripts/kill_test.sh`: 30,000 events at 300/s)
also lost 0 of 25,428 events. That kill landed between batches, so it produced no raw
duplicates.

---

## Load test

Run from Cloud Shell, with the processor deployed (`bash deploy/cloudrun.sh`, see
[05-deploy-cloud-run.md](05-deploy-cloud-run.md)).

Free-tier budget: every pushed event is one Cloud Run request, and the free tier is 2M
requests a month. The three runs below total about 650k. See the
[cost section](05-deploy-cloud-run.md#staying-at-0).

### Test 1: steady-state latency

Publish at a fixed rate the pipeline can comfortably absorb, for 5 minutes:

```bash
python -m src.generator.main --processes 4 --rate 1000 --count 300000 --run-id lt-steady-1000 --quiet
python scripts/run_report.py --run-id lt-steady-1000 --wait
```

Check two things: the sustained processing rate should match the offered rate
(≈1,000/s), and p95 latency should be flat across the run. If the processing rate is
lower than the offered rate, a backlog is building. Lower `--rate` and repeat; latency
under a growing backlog measures the queue, not the pipeline.

### Test 2: capacity

Build a backlog while nothing consumes it, then let Cloud Run drain it as fast as it
can. The drain rate is the pipeline's maximum sustained throughput.

```bash
bash deploy/use_pull.sh                      # Cloud Run stops receiving; events queue up
python -m src.generator.main --processes 4 --rate 0 --count 150000 --run-id lt-drain-150k --quiet
bash deploy/cloudrun.sh                      # back to push: Cloud Run drains the backlog
python scripts/run_report.py --run-id lt-drain-150k --wait
```

Read **sustained processing rate** from this report. Ignore its latency, which mostly
measures how long events sat in the backlog. Note the configuration alongside the
number: max instances (3), CPU per instance (1 vCPU), concurrency (500), and batch size
(500). Cloud Run's instance count during the drain is visible in the console
(Cloud Run → event-processor → Metrics → Container instance count).

Pub/Sub ramps push delivery up gradually ("slow start"), so the first part of the drain
is slower than the rest. The report's middle-80% window excludes most of it.

### What limits throughput

The generator's achieved publish rate is in the report. If the processor kept up with
everything that was published, the result is a lower bound and the bottleneck was the
generator (Cloud Shell has limited CPU). On Cloud Run the usual ceilings are the
instance cap (`MAX_INSTANCES`, kept at 3 for cost), Python's per-instance HTTP handling,
and Pub/Sub push slow start.

---

## Failure test: kill the processor mid-run

**Claim under test:** a crash loses nothing, because nothing is acked before it is
written; and the dedup view counts every event exactly once, even when the crash
causes redelivery.

```bash
bash deploy/use_pull.sh          # the test uses the pull-mode processor in Cloud Shell
bash scripts/kill_test.sh
```

What the script does (defaults: 30,000 events at 300/s):

1. Starts processor #1 and the generator.
2. After 30s, `kill -9` processor #1. SIGKILL can't be caught: the in-memory buffer is
   gone, and nothing in it was acked.
3. Leaves the processor down for 20s while events pile up in the subscription.
4. Starts processor #2. It receives the backlog plus every message #1 held but never
   acked, once their ack deadlines expire.
5. Waits for the backlog to drain and prints the report.
6. Stops processor #2 with SIGTERM, which exercises the graceful-shutdown path (flush,
   then ack).

**Expected result:** Lost = 0, duplicates in the dedup view = 0. Raw duplicates can be
0 or a few. A row is duplicated only if the kill lands after a batch was written but
before its acks reached Pub/Sub. Either outcome is fine; the raw count shows whether
redelivery actually happened in your run.

To widen the crash window, kill at a higher rate: `RATE=1000 COUNT=60000 bash scripts/kill_test.sh`.

### Optional: the same test on Cloud Run

Force a new revision during a load run. Cloud Run sends SIGTERM to the old instances,
which flush and drain while new instances take over:

```bash
python -m src.generator.main --processes 2 --rate 500 --count 60000 --run-id cr-rollover --quiet &
sleep 40 && gcloud run services update event-processor --region us-central1 --update-env-vars ROLLOVER=$(date +%s)
wait && python scripts/run_report.py --run-id cr-rollover --wait
```
