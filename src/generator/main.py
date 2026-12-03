"""
Event Generator: the "producer" box of the pipeline.

Fabricates realistic e-commerce events (product views, add-to-cart, purchases) and
publishes them as JSON to a Pub/Sub topic. A small fraction are deliberately
MALFORMED so the processor's validation + dead-letter path is exercised.

Built for load testing:
  * batched, non-blocking publishing (many messages per Pub/Sub request);
  * --processes N runs N independent publishers in parallel;
  * every valid event is tagged with a --run-id, and the IDs of events Pub/Sub
    confirmed are written to runs/<run_id>/, so scripts/run_report.py can prove
    exactly what landed in BigQuery (nothing lost, nothing duplicated).

Run:
    python -m src.generator.main                          # 50 events at 2/sec
    python -m src.generator.main --count 200 --rate 5
    python -m src.generator.main --processes 4 --count 100000 --rate 1000 --run-id lt-1000
    python -m src.generator.main --count 0                # forever, until Ctrl+C
"""

import argparse
import json
import multiprocessing as mp
import random
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.common import config

EVENT_TYPES = ["product_viewed", "add_to_cart", "purchase"]
PRODUCT_IDS = [f"p_{n}" for n in range(100, 120)]
CURRENCIES = ["USD", "EUR", "GBP"]


def make_valid_event(run_id=None) -> dict:
    """Build one well-formed event that matches the schema contract."""
    event = {
        "event_id": str(uuid.uuid4()),  # unique id -> dedup key downstream
        "event_type": random.choice(EVENT_TYPES),
        "user_id": f"u_{random.randint(1000, 9999)}",
        "product_id": random.choice(PRODUCT_IDS),
        "price": round(random.uniform(5.0, 500.0), 2),
        "currency": random.choice(CURRENCIES),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),  # when it happened
    }
    if run_id:
        event["run_id"] = run_id
    return event


def make_invalid_event(run_id=None) -> dict:
    """Build one BROKEN event to exercise validation + dead-lettering."""
    event = make_valid_event(run_id)
    corruption = random.choice(["missing_type", "bad_price", "missing_user", "junk"])
    if corruption == "missing_type":
        del event["event_type"]
    elif corruption == "bad_price":
        event["price"] = "free"  # wrong type
    elif corruption == "missing_user":
        del event["user_id"]
    else:
        event = {"lol": "this is not an event"}
    return event


def _publisher():
    from google.cloud import pubsub_v1
    from google.cloud.pubsub_v1 import types

    return pubsub_v1.PublisherClient(
        # Batch up to 500 messages / 1 MB / 50 ms into one publish request.
        batch_settings=types.BatchSettings(max_messages=500, max_bytes=1_000_000, max_latency=0.05),
        # Bound memory: block the producer when too much is in flight.
        publisher_options=types.PublisherOptions(
            flow_control=types.PublishFlowControl(
                message_limit=20_000,
                byte_limit=20_000_000,
                limit_exceeded_behavior=types.LimitExceededBehavior.BLOCK,
            )
        ),
    )


def run_worker(worker: int, count: int, rate: float, invalid_rate: float, run_id: str,
               out_dir: str, verbose: bool, stop_flag=None) -> dict:
    """Publish `count` events (0 = until stopped) at `rate` events/sec (0 = max)."""
    publisher = _publisher()
    topic_path = publisher.topic_path(config.PROJECT_ID, config.PUBSUB_TOPIC)

    cond = threading.Condition()
    confirmed_ids: list = []
    counts = {"valid": 0, "invalid": 0, "failed": 0, "in_flight": 0}

    def on_done(future, event_id, valid):
        with cond:
            if future.exception() is not None:
                counts["failed"] += 1
            elif valid:
                counts["valid"] += 1
                confirmed_ids.append(event_id)
            else:
                counts["invalid"] += 1
            counts["in_flight"] -= 1
            cond.notify_all()

    started = time.time()
    started_iso = datetime.now(timezone.utc).isoformat()
    sent = 0
    try:
        while count == 0 or sent < count:
            # The stop flag is a cross-process proxy (an IPC call), so check it sparingly.
            if stop_flag is not None and sent % 500 == 0 and stop_flag.is_set():
                break
            valid = random.random() >= invalid_rate
            event = make_valid_event(run_id) if valid else make_invalid_event(run_id)
            with cond:
                counts["in_flight"] += 1
            future = publisher.publish(topic_path, json.dumps(event).encode("utf-8"))
            future.add_done_callback(
                lambda f, eid=event.get("event_id"), v=valid: on_done(f, eid, v)
            )
            sent += 1
            if verbose:
                print(f"[w{worker} {sent:>6}] {'ok ' if valid else 'BAD'} type={event.get('event_type', '<none>')}")
            if rate > 0 and sent % 20 == 0:  # pace: sleep if ahead of schedule
                ahead = started + sent / rate - time.time()
                if ahead > 0:
                    time.sleep(ahead)
    except KeyboardInterrupt:
        pass

    with cond:  # wait for every publish to be confirmed (or fail)
        cond.wait_for(lambda: counts["in_flight"] == 0, timeout=120)
        unconfirmed = counts["in_flight"]
    finished = time.time()

    summary = {
        "worker": worker,
        "attempted": sent,
        "published_valid": counts["valid"],
        "published_invalid": counts["invalid"],
        "failed": counts["failed"],
        "unconfirmed": unconfirmed,
        "started_at": started_iso,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "seconds": round(finished - started, 3),
    }
    run_dir = Path(out_dir) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / f"published-{worker}.txt").write_text("\n".join(confirmed_ids) + ("\n" if confirmed_ids else ""))
    (run_dir / f"summary-{worker}.json").write_text(json.dumps(summary, indent=2))
    return summary


def _worker_entry(args_tuple):
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # parent coordinates shutdown
    worker, count, rate, invalid_rate, run_id, out_dir, verbose, stop_flag = args_tuple
    return run_worker(worker, count, rate, invalid_rate, run_id, out_dir, verbose, stop_flag)


def split(total: int, parts: int) -> list:
    base, extra = divmod(total, parts)
    return [base + (1 if i < extra else 0) for i in range(parts)]


def main() -> None:
    p = argparse.ArgumentParser(description="Publish fake events to Pub/Sub.")
    p.add_argument("--count", type=int, default=50, help="Total events to send. 0 = until Ctrl+C.")
    p.add_argument("--rate", type=float, default=2.0, help="Total events/sec across all processes. 0 = as fast as possible.")
    p.add_argument("--processes", type=int, default=1, help="Parallel publisher processes.")
    p.add_argument("--invalid-rate", type=float, default=0.15, help="Fraction of events intentionally malformed.")
    p.add_argument("--run-id", default=None, help="Tag for this run (default: run-<timestamp>).")
    p.add_argument("--out-dir", default="runs", help="Where per-run manifests are written.")
    p.add_argument("--quiet", action="store_true", help="Don't print every event.")
    args = p.parse_args()

    run_id = args.run_id or datetime.now(timezone.utc).strftime("run-%Y%m%d-%H%M%S")
    n = max(1, args.processes)
    verbose = not args.quiet and n == 1
    counts = split(args.count, n) if args.count else [0] * n
    rate = args.rate / n
    print(f"run_id={run_id}  topic={config.PUBSUB_TOPIC}  processes={n}  "
          f"count={args.count or 'forever'}  rate={args.rate or 'max'}/s")

    if n == 1:
        summaries = [run_worker(0, counts[0], rate, args.invalid_rate, run_id, args.out_dir, verbose)]
    else:
        with mp.Manager() as manager:
            stop_flag = manager.Event()
            jobs = [(i, counts[i], rate, args.invalid_rate, run_id, args.out_dir, False, stop_flag) for i in range(n)]
            with mp.Pool(n) as pool:
                result = pool.map_async(_worker_entry, jobs)
                try:
                    while not result.ready():
                        result.wait(0.5)
                except KeyboardInterrupt:
                    print("\nStopping workers...")
                    stop_flag.set()
                summaries = result.get()

    total = {
        "run_id": run_id,
        "processes": n,
        "attempted": sum(s["attempted"] for s in summaries),
        "published_valid": sum(s["published_valid"] for s in summaries),
        "published_invalid": sum(s["published_invalid"] for s in summaries),
        "failed": sum(s["failed"] for s in summaries),
        "unconfirmed": sum(s["unconfirmed"] for s in summaries),
        "started_at": min(s["started_at"] for s in summaries),
        "finished_at": max(s["finished_at"] for s in summaries),
        "seconds": max(s["seconds"] for s in summaries),
    }
    total["publish_rate_per_s"] = round(total["attempted"] / total["seconds"], 1) if total["seconds"] else None
    (Path(args.out_dir) / run_id / "summary.json").write_text(json.dumps(total, indent=2))
    print(json.dumps(total, indent=2))


if __name__ == "__main__":
    main()
