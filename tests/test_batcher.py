import threading
import time

import pytest

from src.processor.batcher import Batcher, BatcherStopped
from tests.fakes import FakeSink


class Recorder:
    def __init__(self):
        self.acked, self.nacked = [], []

    def item(self, i):
        return (lambda: self.acked.append(i)), (lambda _e: self.nacked.append(i))


def test_flushes_when_batch_is_full():
    sink, rec = FakeSink(), Recorder()
    b = Batcher(sink, batch_size=5, flush_seconds=60, stats_every_seconds=None).start()
    for i in range(5):
        b.add({"event_id": str(i)}, *rec.item(i))
    deadline = time.time() + 2
    while len(rec.acked) < 5 and time.time() < deadline:
        time.sleep(0.01)
    assert sorted(rec.acked) == list(range(5))
    assert len(sink.rows) == 5
    b.stop()


def test_flushes_on_timer_when_traffic_is_slow():
    sink, rec = FakeSink(), Recorder()
    b = Batcher(sink, batch_size=1000, flush_seconds=0.05, stats_every_seconds=None).start()
    b.add({"event_id": "x"}, *rec.item("x"))
    time.sleep(0.3)
    assert rec.acked == ["x"]
    b.stop()


def test_nothing_is_acked_before_it_is_written_and_failures_nack():
    sink, rec = FakeSink(fail=True), Recorder()
    b = Batcher(sink, batch_size=1000, flush_seconds=60, stats_every_seconds=None)
    for i in range(3):
        b.add({"event_id": str(i)}, *rec.item(i))
    assert rec.acked == [] and rec.nacked == []  # buffered: neither acked nor nacked
    b.flush()
    assert rec.acked == [] and sorted(rec.nacked) == [0, 1, 2]
    assert b.failed == 3


def test_processed_at_is_stamped_at_write_time_and_chunks_respect_limit():
    sink, rec = FakeSink(), Recorder()
    b = Batcher(sink, batch_size=1000, flush_seconds=60, max_rows_per_append=4, stats_every_seconds=None)
    for i in range(10):
        b.add({"event_id": str(i)}, *rec.item(i))
    assert b.flush() == 10
    assert [len(batch) for batch in sink.batches] == [4, 4, 2]
    assert all("processed_at" in r for r in sink.rows)


def test_stop_flushes_remaining_rows_and_rejects_new_ones():
    sink, rec = FakeSink(), Recorder()
    b = Batcher(sink, batch_size=1000, flush_seconds=60, stats_every_seconds=None).start()
    b.add({"event_id": "last"}, *rec.item("last"))
    b.stop(timeout=2)
    assert rec.acked == ["last"]
    with pytest.raises(BatcherStopped):
        b.add({"event_id": "late"}, *rec.item("late"))


def test_concurrent_producers_lose_nothing():
    sink, rec = FakeSink(), Recorder()
    b = Batcher(sink, batch_size=50, flush_seconds=0.01, stats_every_seconds=None).start()

    def produce(base):
        for i in range(500):
            b.add({"event_id": f"{base}-{i}"}, *rec.item(f"{base}-{i}"))

    threads = [threading.Thread(target=produce, args=(t,)) for t in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    b.stop(timeout=5)
    assert len(rec.acked) == 4000 == len(set(rec.acked))
    assert len(sink.rows) == 4000
