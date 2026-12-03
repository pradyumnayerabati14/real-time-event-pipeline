"""BigQuery sink using the Storage Write API (default stream).

Why the Storage Write API rather than load jobs or legacy streaming inserts:
  * load jobs are free but capped at 1,500 per table per day, which a streaming
    processor flushing every second would exhaust in under an hour;
  * legacy streaming inserts (insertAll) are billed from the first byte;
  * the Storage Write API's first 2 TiB per month are free, and rows are queryable
    as soon as the append returns.

The default stream is at-least-once: a retried append can write a row twice. That
is fine here because duplicates are removed by the `product_events_dedup` view.
"""

import logging
import threading
import time
from datetime import datetime
from typing import Optional

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

log = logging.getLogger(__name__)

# (column name, protobuf type). TIMESTAMP columns are sent as int64 microseconds.
_F = descriptor_pb2.FieldDescriptorProto
ROW_FIELDS = [
    ("event_id", _F.TYPE_STRING),
    ("event_type", _F.TYPE_STRING),
    ("user_id", _F.TYPE_STRING),
    ("product_id", _F.TYPE_STRING),
    ("price", _F.TYPE_DOUBLE),
    ("currency", _F.TYPE_STRING),
    ("event_timestamp", _F.TYPE_INT64),
    ("is_purchase", _F.TYPE_BOOL),
    ("processed_at", _F.TYPE_INT64),
    ("run_id", _F.TYPE_STRING),
]
_TIMESTAMP_FIELDS = {"event_timestamp", "processed_at"}


def _build_row_class():
    """Build a protobuf message class matching the table schema at runtime (no protoc)."""
    file_proto = descriptor_pb2.FileDescriptorProto(
        name="product_event_row.proto", package="pipeline", syntax="proto2"
    )
    msg = file_proto.message_type.add(name="ProductEventRow")
    for number, (name, ftype) in enumerate(ROW_FIELDS, start=1):
        msg.field.add(name=name, number=number, type=ftype, label=_F.LABEL_OPTIONAL)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(file_proto)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("pipeline.ProductEventRow"))


RowMessage = _build_row_class()


def _micros(ts: datetime) -> int:
    return int(ts.timestamp() * 1_000_000)


def row_to_proto(row: dict) -> bytes:
    """Serialize one clean row (as produced by schema.transform + processed_at)."""
    msg = RowMessage()
    for name, _ in ROW_FIELDS:
        value = row.get(name)
        if value is None:
            continue
        setattr(msg, name, _micros(value) if name in _TIMESTAMP_FIELDS else value)
    return msg.SerializeToString()


class StorageWriteSink:
    """Appends batches of rows to a table's default write stream. Thread-safe."""

    def __init__(self, project: str, dataset: str, table: str, client=None):
        # Imported lazily so unit tests don't need GCP credentials.
        from google.cloud import bigquery_storage_v1
        from google.cloud.bigquery_storage_v1 import types

        self._types = types
        self._client = client or bigquery_storage_v1.BigQueryWriteClient()
        self._stream_name = f"{self._client.table_path(project, dataset, table)}/streams/_default"
        self._stream = None
        self._lock = threading.Lock()

    def _template(self):
        types = self._types
        schema = types.ProtoSchema()
        descriptor = descriptor_pb2.DescriptorProto()
        RowMessage.DESCRIPTOR.CopyToProto(descriptor)
        schema.proto_descriptor = descriptor
        proto_data = types.AppendRowsRequest.ProtoData()
        proto_data.writer_schema = schema
        request = types.AppendRowsRequest()
        request.write_stream = self._stream_name
        request.proto_rows = proto_data
        return request

    def _open(self):
        from google.cloud.bigquery_storage_v1 import writer

        return writer.AppendRowsStream(self._client, self._template())

    def _request(self, rows: list):
        types = self._types
        proto_rows = types.ProtoRows()
        proto_rows.serialized_rows.extend(row_to_proto(r) for r in rows)
        proto_data = types.AppendRowsRequest.ProtoData()
        proto_data.rows = proto_rows
        request = types.AppendRowsRequest()
        request.write_stream = self._stream_name
        request.proto_rows = proto_data
        return request

    def write(self, rows: list, timeout: float = 60.0) -> None:
        """Append rows; returns once BigQuery has accepted them, raises otherwise.

        On failure the connection is reopened and the append retried once. A retry
        after a lost response can duplicate rows (at-least-once); the dedup view
        handles that.
        """
        if not rows:
            return
        request = self._request(rows)
        last_error: Optional[Exception] = None
        for attempt in (1, 2):
            t0 = time.monotonic()
            with self._lock:
                opened = self._stream is None
                if opened:
                    self._stream = self._open()
                stream = self._stream
            try:
                future = stream.send(request)  # the first send on a new stream opens the RPC
                t_sent = time.monotonic()
                future.result(timeout=timeout)
                t_done = time.monotonic()
                if t_done - t0 > 2:
                    log.warning("slow append: %d rows, %.1fs total (send/open %.1fs, response %.1fs, new stream=%s)",
                                len(rows), t_done - t0, t_sent - t0, t_done - t_sent, opened)
                return
            except Exception as e:  # noqa: BLE001 - any failure -> reconnect and retry once
                last_error = e
                log.warning("append of %d rows failed (attempt %d): %s", len(rows), attempt, e)
                with self._lock:
                    if self._stream is stream:
                        try:
                            stream.close()
                        except Exception:  # noqa: BLE001
                            pass
                        self._stream = None
        raise last_error  # type: ignore[misc]

    def close(self) -> None:
        with self._lock:
            if self._stream is not None:
                self._stream.close()
                self._stream = None
