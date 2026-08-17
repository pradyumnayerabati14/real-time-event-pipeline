"""
Processor — the "consumer" box of our pipeline (micro-batch version).

It subscribes to product-events and for each event:
  1. Decodes JSON and VALIDATES against the schema.
  2. Invalid -> publish to the DEAD-LETTER topic and ack immediately.
  3. Valid   -> transform and add to an in-memory BUFFER.
The buffer is FLUSHED to BigQuery (via a free batch load job) when it reaches
BATCH_SIZE rows or every FLUSH_SECONDS, whichever comes first.

Key rule: we only ACK a valid event AFTER its batch is safely written to BigQuery.
If a flush fails we nack, and Pub/Sub redelivers. Ack timing = durability guarantee.

Run:
    python src/processor/main.py
"""

import json
import os
import threading
import time
from datetime import datetime, timezone

from google.cloud import pubsub_v1, bigquery
from pydantic import BaseModel, field_validator, ValidationError

# --- Configuration ------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "streaming-data-engineering")
SUBSCRIPTION_ID = os.environ.get("PUBSUB_SUBSCRIPTION", "product-events-sub")
DEADLETTER_TOPIC_ID = os.environ.get("PUBSUB_DEADLETTER_TOPIC", "product-events-deadletter")
BQ_DATASET = os.environ.get("BQ_DATASET", "events")
BQ_TABLE = os.environ.get("BQ_TABLE", "product_events")

BATCH_SIZE = 20       # flush when this many rows are buffered
FLUSH_SECONDS = 5     # ...or at least this often

ALLOWED_EVENT_TYPES = {"product_viewed", "add_to_cart", "purchase"}


class ProductEvent(BaseModel):
    event_id: str
    event_type: str
    user_id: str
    product_id: str
    price: float
    currency: str
    event_timestamp: str

    @field_validator("event_type")
    @classmethod
    def event_type_allowed(cls, v: str) -> str:
        if v not in ALLOWED_EVENT_TYPES:
            raise ValueError(f"event_type '{v}' not allowed")
        return v

    @field_validator("price")
    @classmethod
    def price_non_negative(cls, v: float) -> float:
        if v < 0:
            raise ValueError("price must be >= 0")
        return v


def transform(event: ProductEvent) -> dict:
    row = event.model_dump()
    row["currency"] = row["currency"].upper()
    row["is_purchase"] = event.event_type == "purchase"
    row["processed_at"] = datetime.now(timezone.utc).isoformat()
    return row


def main():
    subscriber = pubsub_v1.SubscriberClient()
    publisher = pubsub_v1.PublisherClient()
    bq = bigquery.Client(project=PROJECT_ID)

    subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)
    deadletter_path = publisher.topic_path(PROJECT_ID, DEADLETTER_TOPIC_ID)
    table_id = f"{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")

    buffer: list = []                 # list of (message, clean_row)
    buffer_lock = threading.Lock()
    stats = {"loaded": 0, "bad": 0}

    def flush():
        """Write all buffered rows to BigQuery in one load job, then ack them."""
        with buffer_lock:
            if not buffer:
                return
            batch = buffer[:]         # take a snapshot
            buffer.clear()

        rows = [row for (_, row) in batch]
        try:
            job = bq.load_table_from_json(rows, table_id, job_config=job_config)
            job.result()              # wait until the load actually completes
        except Exception as e:        # flush failed -> don't lose data, redeliver
            print(f"flush FAILED ({e}); nacking {len(batch)} messages")
            for (msg, _) in batch:
                msg.nack()
            return

        for (msg, _) in batch:        # data is durable -> now safe to ack
            msg.ack()
        stats["loaded"] += len(batch)
        print(f"  flushed {len(batch):>3} rows -> BigQuery "
              f"(total loaded: {stats['loaded']})")

    def callback(message: pubsub_v1.subscriber.message.Message) -> None:
        try:
            raw = json.loads(message.data.decode("utf-8"))
            event = ProductEvent(**raw)
        except (json.JSONDecodeError, ValidationError, TypeError) as e:
            publisher.publish(deadletter_path, message.data)
            stats["bad"] += 1
            print(f"BAD  -> dead-letter | {str(e).splitlines()[0]}")
            message.ack()             # bad events are handled -> ack now
            return

        clean = transform(event)
        with buffer_lock:
            buffer.append((message, clean))  # hold the message; don't ack yet
            n = len(buffer)
        if n >= BATCH_SIZE:
            flush()

    # Background timer: flush small trailing batches even when traffic is slow.
    stop = threading.Event()

    def periodic_flush():
        while not stop.is_set():
            time.sleep(FLUSH_SECONDS)
            flush()

    threading.Thread(target=periodic_flush, daemon=True).start()

    streaming_pull = subscriber.subscribe(subscription_path, callback=callback)
    print(f"Listening on {subscription_path}\nPress Ctrl+C to stop.\n")

    with subscriber:
        try:
            streaming_pull.result()
        except KeyboardInterrupt:
            streaming_pull.cancel()
            streaming_pull.result()

    stop.set()
    flush()  # final flush of anything left in the buffer
    print(f"\nStopped. Loaded {stats['loaded']} good rows, {stats['bad']} bad.")


if __name__ == "__main__":
    main()
