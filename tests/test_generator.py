import json
import time

from src.generator import main as gen
from tests.fakes import FakePublisher


class FakeBatchingPublisher(FakePublisher):
    def topic_path(self, project, topic):
        return f"projects/{project}/topics/{topic}"


def test_worker_writes_manifest_of_confirmed_valid_events(tmp_path, monkeypatch):
    pub = FakeBatchingPublisher()
    monkeypatch.setattr(gen, "_publisher", lambda: pub)
    s = gen.run_worker(0, count=200, rate=0, invalid_rate=0.2, run_id="r1", out_dir=str(tmp_path), verbose=False)

    assert s["attempted"] == 200 == s["published_valid"] + s["published_invalid"]
    assert s["failed"] == 0 and s["unconfirmed"] == 0
    ids = (tmp_path / "r1" / "published-0.txt").read_text().split()
    assert len(ids) == s["published_valid"] == len(set(ids))
    published_valid = [json.loads(d) for _, d, _ in pub.published if b"event_id" in d]
    assert all(e.get("run_id") == "r1" for e in published_valid)
    assert json.loads((tmp_path / "r1" / "summary-0.json").read_text())["attempted"] == 200


def test_failed_publishes_are_not_in_the_manifest(tmp_path, monkeypatch):
    pub = FakeBatchingPublisher(fail=True)
    monkeypatch.setattr(gen, "_publisher", lambda: pub)
    s = gen.run_worker(0, count=50, rate=0, invalid_rate=0, run_id="r2", out_dir=str(tmp_path), verbose=False)
    assert s["failed"] == 50 and s["published_valid"] == 0
    assert (tmp_path / "r2" / "published-0.txt").read_text() == ""


def test_rate_limit_paces_publishing(tmp_path, monkeypatch):
    monkeypatch.setattr(gen, "_publisher", lambda: FakeBatchingPublisher())
    t0 = time.time()
    gen.run_worker(0, count=100, rate=400, invalid_rate=0, run_id="r3", out_dir=str(tmp_path), verbose=False)
    assert time.time() - t0 >= 0.2  # 100 events at 400/s should take ~0.25s


def test_split_distributes_remainder():
    assert gen.split(10, 3) == [4, 3, 3]
    assert sum(gen.split(100_001, 4)) == 100_001
