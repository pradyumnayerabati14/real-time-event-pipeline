from datetime import datetime, timezone

from src.processor.sink import ROW_FIELDS, RowMessage, row_to_proto


def test_row_serializes_with_timestamps_as_epoch_micros():
    ts = datetime(2026, 1, 1, 0, 0, 1, 250000, tzinfo=timezone.utc)
    row = {
        "event_id": "e1", "event_type": "purchase", "user_id": "u", "product_id": "p",
        "price": 1.5, "currency": "USD", "event_timestamp": ts, "is_purchase": True,
        "processed_at": ts, "run_id": None,
    }
    msg = RowMessage.FromString(row_to_proto(row))
    assert msg.event_id == "e1" and msg.price == 1.5 and msg.is_purchase is True
    assert msg.event_timestamp == int(ts.timestamp() * 1_000_000)
    assert not msg.HasField("run_id")  # NULL stays NULL


def test_descriptor_matches_table_columns():
    names = [f.name for f in RowMessage.DESCRIPTOR.fields]
    assert names == [name for name, _ in ROW_FIELDS]
    sql = open("infra/bigquery/product_events.sql").read()
    for name in names:
        assert f"  {name} " in sql, f"column {name} missing from table DDL"


class _StubClient:
    def table_path(self, project, dataset, table):
        return f"projects/{project}/datasets/{dataset}/tables/{table}"


class _StubFuture:
    def __init__(self, error=None):
        self.error = error

    def result(self, timeout=None):
        if self.error:
            raise self.error


class _StubStream:
    def __init__(self, errors):
        self.errors, self.sent, self.closed = errors, [], False

    def send(self, request):
        self.sent.append(request)
        return _StubFuture(self.errors.pop(0) if self.errors else None)

    def close(self):
        self.closed = True


def _rows():
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [{"event_id": "e", "event_type": "purchase", "user_id": "u", "product_id": "p", "price": 1.0,
             "currency": "USD", "event_timestamp": ts, "is_purchase": True, "processed_at": ts}]


def test_sink_builds_requests_for_the_default_stream():
    from src.processor.sink import StorageWriteSink

    sink = StorageWriteSink("proj", "events", "product_events", client=_StubClient())
    template = sink._template()
    assert template.write_stream == "projects/proj/datasets/events/tables/product_events/streams/_default"
    assert [f.name for f in template.proto_rows.writer_schema.proto_descriptor.field][0] == "event_id"
    assert len(sink._request(_rows()).proto_rows.rows.serialized_rows) == 1


def test_sink_reconnects_and_retries_once_then_gives_up():
    import pytest

    from src.processor.sink import StorageWriteSink

    sink = StorageWriteSink("proj", "events", "product_events", client=_StubClient())
    streams = [_StubStream([RuntimeError("stream broke")]), _StubStream([])]
    sink._open = lambda: streams.pop(0)
    sink.write(_rows())  # first stream fails, second succeeds
    assert streams == []

    always_failing = [_StubStream([RuntimeError("down")]), _StubStream([RuntimeError("down")])]
    sink._stream = None
    sink._open = lambda: always_failing.pop(0)
    with pytest.raises(RuntimeError):
        sink.write(_rows())
