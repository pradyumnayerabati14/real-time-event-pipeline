"""Micro-batcher: buffers clean rows and writes them to the sink in batches.

Each row arrives with two callbacks. `on_success` runs only after the row's batch is
durably written (that's where the caller acks the Pub/Sub message); `on_failure`
runs if the write fails (the caller nacks, so Pub/Sub redelivers). Ack timing is
the durability guarantee: nothing is acked before it is in BigQuery.

A single background thread does all flushing, so writes never run concurrently and
the order of operations is easy to reason about.
"""

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Optional

log = logging.getLogger(__name__)


@dataclass
class _Item:
    row: dict
    on_success: Callable[[], None]
    on_failure: Callable[[Exception], None]


class BatcherStopped(RuntimeError):
    """Raised by add() once the batcher is shutting down."""


class Batcher:
    def __init__(
        self,
        sink,
        batch_size: int = 500,
        flush_seconds: float = 1.0,
        max_rows_per_append: int = 500,
        stats_every_seconds: Optional[float] = 10.0,
    ):
        self._sink = sink
        self.batch_size = batch_size
        self.flush_seconds = flush_seconds
        self.max_rows_per_append = max_rows_per_append
        self._stats_every = stats_every_seconds

        self._items: list = []
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stopping = False
        self._thread = threading.Thread(target=self._run, name="batcher", daemon=True)

        self.written = 0
        self.failed = 0
        self._window_written = 0
        self._window_started = time.monotonic()

    # -- producer side ------------------------------------------------------
    def start(self) -> "Batcher":
        self._thread.start()
        return self

    def add(self, row: dict, on_success, on_failure) -> None:
        with self._lock:
            if self._stopping:
                raise BatcherStopped("batcher is stopping")
            self._items.append(_Item(row, on_success, on_failure))
            full = len(self._items) >= self.batch_size
        if full:
            self._wake.set()

    def buffered(self) -> int:
        with self._lock:
            return len(self._items)

    def stop(self, timeout: Optional[float] = 30.0) -> None:
        """Stop accepting rows, flush everything buffered, and wait for the thread."""
        with self._lock:
            self._stopping = True
        self._wake.set()
        if self._thread.is_alive():
            self._thread.join(timeout)

    # -- flusher thread -----------------------------------------------------
    def _run(self) -> None:
        while True:
            self._wake.wait(self.flush_seconds)
            self._wake.clear()
            self.flush()
            with self._lock:
                done = self._stopping and not self._items
            if done:
                return
            self._maybe_log_stats()

    def flush(self) -> int:
        """Write everything currently buffered. Returns the number of rows written."""
        with self._lock:
            batch, self._items = self._items, []
        written = 0
        for start in range(0, len(batch), self.max_rows_per_append):
            chunk = batch[start : start + self.max_rows_per_append]
            # Stamp processed_at at write time, so latency includes time spent buffered.
            processed_at = datetime.now(timezone.utc)
            rows = [{**item.row, "processed_at": processed_at} for item in chunk]
            t0 = time.monotonic()
            try:
                self._sink.write(rows)
            except Exception as e:  # noqa: BLE001
                log.error("write FAILED for %d rows (%s); they will be redelivered", len(chunk), e)
                self.failed += len(chunk)
                for item in chunk:
                    _safe(item.on_failure, e)
                continue
            log.debug("wrote %d rows in %.0f ms", len(chunk), (time.monotonic() - t0) * 1000)
            for item in chunk:
                _safe(item.on_success)
            written += len(chunk)
        self.written += written
        self._window_written += written
        return written

    def _maybe_log_stats(self) -> None:
        if not self._stats_every:
            return
        elapsed = time.monotonic() - self._window_started
        if elapsed < self._stats_every:
            return
        if self._window_written or self.buffered():
            log.info(
                "written %d rows in last %.0fs (%.0f rows/s) | total written=%d failed=%d buffered=%d",
                self._window_written, elapsed, self._window_written / elapsed,
                self.written, self.failed, self.buffered(),
            )
        self._window_written = 0
        self._window_started = time.monotonic()


def _safe(fn, *args) -> None:
    try:
        fn(*args)
    except Exception:  # noqa: BLE001 - a callback must never kill the flusher
        log.exception("batcher callback raised")
