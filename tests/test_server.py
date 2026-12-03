import base64
import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import pytest

from src.generator.main import make_valid_event
from src.processor.batcher import Batcher
from src.processor.server import PushApp, make_handler
from tests.fakes import FakePublisher, FakeSink


def envelope(payload: bytes) -> bytes:
    return json.dumps(
        {"message": {"data": base64.b64encode(payload).decode(), "messageId": "1"}, "subscription": "s"}
    ).encode()


def make_app(sink_fail=False, pub_fail=False):
    sink, pub = FakeSink(fail=sink_fail), FakePublisher(fail=pub_fail)
    batcher = Batcher(sink, batch_size=1000, flush_seconds=0.05, stats_every_seconds=None).start()
    return PushApp(batcher, pub, "projects/p/topics/dlq"), sink, pub


def test_valid_event_returns_204_only_after_it_is_written():
    app, sink, pub = make_app()
    status = app.handle(envelope(json.dumps(make_valid_event("r1")).encode()))
    assert status == 204
    assert len(sink.rows) == 1 and sink.rows[0]["run_id"] == "r1"
    assert pub.published == []
    app.batcher.stop()


def test_write_failure_returns_503_so_pubsub_redelivers():
    app, sink, _ = make_app(sink_fail=True)
    assert app.handle(envelope(json.dumps(make_valid_event()).encode())) == 503
    app.batcher.stop()


def test_invalid_event_is_dead_lettered_then_acked():
    app, sink, pub = make_app()
    assert app.handle(envelope(b'{"lol": "nope"}')) == 204
    assert len(pub.published) == 1 and pub.published[0][1] == b'{"lol": "nope"}'
    assert "reason" in pub.published[0][2]
    assert sink.rows == []
    app.batcher.stop()


def test_invalid_event_is_not_acked_if_dead_letter_publish_fails():
    app, _, _ = make_app(pub_fail=True)
    assert app.handle(envelope(b"garbage")) == 503
    app.batcher.stop()


@pytest.mark.parametrize("body", [b"not json", b"{}", b'{"message": "x"}'])
def test_malformed_envelope_is_400(body):
    app, _, _ = make_app()
    assert app.handle(body) == 400
    app.batcher.stop()


def test_http_round_trip():
    app, sink, _ = make_app()
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}/"
    try:
        assert urllib.request.urlopen(url).status == 200  # health check
        req = urllib.request.Request(url, data=envelope(json.dumps(make_valid_event()).encode()), method="POST")
        assert urllib.request.urlopen(req).status == 204
        assert len(sink.rows) == 1
        bad = urllib.request.Request(url, data=b"nope", method="POST")
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(bad)
        assert e.value.code == 400
    finally:
        server.shutdown()
        app.batcher.stop()


def test_listen_backlog_is_large_enough_for_cloud_run():
    # The stdlib default (5) caused 429/504s under load on Cloud Run.
    from src.processor.server import PushServer

    assert PushServer.request_queue_size >= 1024
