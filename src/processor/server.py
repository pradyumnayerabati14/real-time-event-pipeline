"""
Processor, push mode: the HTTP service that runs on Cloud Run.

Pub/Sub POSTs each message to `/`. The HTTP response is the ack:
  * 2xx -> Pub/Sub considers the message done;
  * anything else (or a timeout) -> Pub/Sub redelivers it later.

So the handler holds each valid message's request open until the Batcher has
written its batch to BigQuery, then returns 204. Invalid events are published to
the dead-letter topic first, then answered with 204. Same rule as pull mode:
nothing is acknowledged before it is durable.

Cloud Run scales the number of instances with the number of in-flight push
requests, which rises and falls with the subscription backlog, down to zero.

Run locally:  PORT=8080 python -m src.processor.server
"""

import base64
import json
import logging
import os
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from src.common import config
from src.processor.batcher import Batcher, BatcherStopped
from src.processor.schema import InvalidEvent, parse_event, transform

log = logging.getLogger("processor.server")

# How long a request waits for its batch to be written before giving up (Pub/Sub
# then redelivers). Keep it below the subscription's ack deadline.
WRITE_WAIT_SECONDS = float(os.environ.get("WRITE_WAIT_SECONDS", 45))


class PushApp:
    """Transport-independent push handling, so it can be tested without HTTP."""

    def __init__(self, batcher: Batcher, publisher, deadletter_path: str):
        self.batcher = batcher
        self.publisher = publisher
        self.deadletter_path = deadletter_path
        self.bad = 0

    def handle(self, body: bytes) -> int:
        """Process one push request body. Returns the HTTP status to send."""
        try:
            envelope = json.loads(body)
            message = envelope["message"]
            data = base64.b64decode(message.get("data", ""))
        except (ValueError, KeyError, TypeError, AttributeError):
            log.warning("malformed push envelope")
            return 400  # not a Pub/Sub push; redelivery goes to the subscription's DLQ policy

        try:
            event = parse_event(data)
        except InvalidEvent as e:
            self.bad += 1
            log.info("BAD -> dead-letter | %s", e)
            try:
                self.publisher.publish(self.deadletter_path, data, reason=str(e)[:500]).result(timeout=30)
            except Exception as pub_err:  # noqa: BLE001
                log.error("dead-letter publish failed: %s", pub_err)
                return 503
            return 204

        done = threading.Event()
        outcome = {"ok": False}

        def ok():
            outcome["ok"] = True
            done.set()

        def failed(_e):
            done.set()

        try:
            self.batcher.add(transform(event), ok, failed)
        except BatcherStopped:
            return 503
        if not done.wait(WRITE_WAIT_SECONDS):
            return 503
        return 204 if outcome["ok"] else 503


class PushServer(ThreadingHTTPServer):
    # Cloud Run's proxy opens hundreds of connections at once. The stdlib default
    # listen backlog of 5 drops the rest, and TCP retries them after 1s, 3s, 7s...,
    # which showed up as 429s/504s and ~50 req/s per instance under load.
    request_queue_size = 1024
    daemon_threads = True


def make_handler(app: PushApp):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _reply(self, status: int, body: bytes = b"") -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self):  # health check
            self._reply(200, b"ok")

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            self._reply(app.handle(self.rfile.read(length)))

        def log_message(self, *args):  # Cloud Run already logs every request
            pass

    return Handler


def main() -> int:
    from google.cloud import pubsub_v1

    from src.processor.sink import StorageWriteSink

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    publisher = pubsub_v1.PublisherClient()
    deadletter_path = publisher.topic_path(config.PROJECT_ID, config.PUBSUB_DEADLETTER_TOPIC)
    sink = StorageWriteSink(config.PROJECT_ID, config.BQ_DATASET, config.BQ_TABLE)
    batcher = Batcher(
        sink,
        batch_size=config.BATCH_SIZE,
        flush_seconds=config.FLUSH_SECONDS,
        max_rows_per_append=config.MAX_ROWS_PER_APPEND,
    ).start()
    app = PushApp(batcher, publisher, deadletter_path)

    server = PushServer(("0.0.0.0", int(os.environ.get("PORT", 8080))), make_handler(app))

    def on_sigterm(*_):
        # Cloud Run sends SIGTERM before stopping an instance (10s grace period).
        # Flush first so waiting requests get their 204, then stop the server.
        log.info("SIGTERM: flushing %d buffered rows", batcher.buffered())
        batcher.stop(timeout=8)
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, on_sigterm)
    signal.signal(signal.SIGINT, on_sigterm)
    log.info("Serving push endpoint on :%s", server.server_address[1])
    server.serve_forever()
    sink.close()
    log.info("Stopped. Written %d rows, %d failed, %d bad events.", batcher.written, batcher.failed, app.bad)
    return 0


if __name__ == "__main__":
    sys.exit(main())
