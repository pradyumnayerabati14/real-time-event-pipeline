"""
Processor, pull mode: run it in a terminal or Cloud Shell. Used for local runs and
for the kill/restart failure test. (On Cloud Run the same logic runs in push mode;
see server.py.)

For each message on the subscription:
  1. Decode + VALIDATE against the schema.
  2. Invalid -> publish to the DEAD-LETTER topic; ack once that publish is confirmed.
  3. Valid   -> transform and hand to the Batcher, holding the message unacked.
The Batcher writes rows to BigQuery (Storage Write API) every BATCH_SIZE rows or
FLUSH_SECONDS, then acks those messages. A failed write nacks them -> redelivery.

On SIGTERM/Ctrl+C it shuts down gracefully: stops taking new messages, flushes the
buffer, then exits. On a hard crash (kill -9) nothing buffered was acked, so
Pub/Sub redelivers it to the next processor: no loss.

Run:
    python -m src.processor.main
"""

import logging
import signal
import sys
import threading
import time

from google.cloud import pubsub_v1

from src.common import config
from src.processor.batcher import Batcher, BatcherStopped
from src.processor.schema import InvalidEvent, parse_event, transform
from src.processor.sink import StorageWriteSink

log = logging.getLogger("processor")


def make_callback(batcher: Batcher, publisher, deadletter_path: str, draining: threading.Event, stats: dict):
    lock = threading.Lock()

    def count(key: str) -> None:
        with lock:
            stats[key] += 1

    def callback(message) -> None:
        # delivery_attempt is set because the subscription has a dead-letter policy;
        # > 1 means Pub/Sub is redelivering (e.g. a previous processor died holding it).
        if (message.delivery_attempt or 0) > 1:
            count("redelivered")
        if draining.is_set():
            message.nack()  # shutting down: let another processor take it
            return
        try:
            event = parse_event(message.data)
        except InvalidEvent as e:
            count("bad")
            log.info("BAD -> dead-letter | %s", e)
            future = publisher.publish(deadletter_path, message.data, reason=str(e)[:500])
            # Ack only once the dead-letter copy is safely published.
            future.add_done_callback(
                lambda f: message.ack() if f.exception() is None else message.nack()
            )
            return
        try:
            batcher.add(transform(event), message.ack, lambda _e: message.nack())
        except BatcherStopped:
            message.nack()

    return callback


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    subscriber = pubsub_v1.SubscriberClient()
    publisher = pubsub_v1.PublisherClient()
    subscription_path = subscriber.subscription_path(config.PROJECT_ID, config.PUBSUB_SUBSCRIPTION)
    deadletter_path = publisher.topic_path(config.PROJECT_ID, config.PUBSUB_DEADLETTER_TOPIC)

    sub = subscriber.get_subscription(subscription=subscription_path)
    if sub.push_config.push_endpoint:
        log.error(
            "%s is in PUSH mode (delivering to %s), so the deployed Cloud Run service is "
            "consuming it. Run `bash deploy/use_pull.sh` first to process locally.",
            subscription_path, sub.push_config.push_endpoint,
        )
        return 2

    sink = StorageWriteSink(config.PROJECT_ID, config.BQ_DATASET, config.BQ_TABLE)
    batcher = Batcher(
        sink,
        batch_size=config.BATCH_SIZE,
        flush_seconds=config.FLUSH_SECONDS,
        max_rows_per_append=config.MAX_ROWS_PER_APPEND,
    ).start()

    draining = threading.Event()
    shutdown = threading.Event()
    stats = {"bad": 0, "redelivered": 0}
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: shutdown.set())

    flow = pubsub_v1.types.FlowControl(
        max_messages=config.MAX_OUTSTANDING_MESSAGES, max_bytes=100 * 1024 * 1024
    )
    streaming_pull = subscriber.subscribe(
        subscription_path,
        callback=make_callback(batcher, publisher, deadletter_path, draining, stats),
        flow_control=flow,
    )
    log.info("Listening on %s (batch=%d rows / %.1fs). Ctrl+C to stop.",
             subscription_path, config.BATCH_SIZE, config.FLUSH_SECONDS)

    exit_code = 0
    while not shutdown.is_set():
        if streaming_pull.done():  # the pull stream died on its own
            log.error("streaming pull stopped: %s", streaming_pull.exception())
            exit_code = 1
            break
        shutdown.wait(0.5)

    log.info("Shutting down: draining buffer (%d rows)...", batcher.buffered())
    draining.set()
    batcher.stop()   # final flush; acks everything that was written
    time.sleep(1.0)  # give the client a moment to send those acks
    streaming_pull.cancel()
    try:
        streaming_pull.result(timeout=10)
    except Exception:  # noqa: BLE001
        pass
    subscriber.close()
    sink.close()
    log.info("Stopped. Written %d rows, %d failed writes, %d bad events, %d redelivered messages received.",
             batcher.written, batcher.failed, stats["bad"], stats["redelivered"])
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
