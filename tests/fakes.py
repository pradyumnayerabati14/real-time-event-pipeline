import threading
from concurrent.futures import Future


class FakeSink:
    """Records written batches; can be told to fail."""

    def __init__(self, fail: bool = False):
        self.fail = fail
        self.batches: list = []
        self.lock = threading.Lock()

    def write(self, rows):
        if self.fail:
            raise RuntimeError("bigquery unavailable")
        with self.lock:
            self.batches.append(list(rows))

    @property
    def rows(self):
        return [r for b in self.batches for r in b]


class FakePublisher:
    def __init__(self, fail: bool = False):
        self.fail = fail
        self.published: list = []

    def publish(self, topic, data, **attrs):
        f = Future()
        if self.fail:
            f.set_exception(RuntimeError("pubsub unavailable"))
        else:
            self.published.append((topic, data, attrs))
            f.set_result("msg-id")
        return f
