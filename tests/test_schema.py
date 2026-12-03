import json
from datetime import datetime, timezone

import pytest

from src.generator.main import make_invalid_event, make_valid_event
from src.processor.schema import InvalidEvent, parse_event, transform


def enc(obj) -> bytes:
    return json.dumps(obj).encode()


def valid(**overrides) -> dict:
    event = {
        "event_id": "e1",
        "event_type": "purchase",
        "user_id": "u_1",
        "product_id": "p_100",
        "price": 9.99,
        "currency": "usd",
        "event_timestamp": "2026-01-01T12:00:00+00:00",
    }
    event.update(overrides)
    return event


def test_valid_event_parses_and_transforms():
    row = transform(parse_event(enc(valid(run_id="r1"))))
    assert row["currency"] == "USD"
    assert row["is_purchase"] is True
    assert row["run_id"] == "r1"
    assert row["event_timestamp"] == datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    assert "processed_at" not in row  # stamped by the batcher at write time


def test_naive_timestamp_is_treated_as_utc():
    row = transform(parse_event(enc(valid(event_timestamp="2026-01-01T12:00:00"))))
    assert row["event_timestamp"].tzinfo == timezone.utc


@pytest.mark.parametrize(
    "payload",
    [
        enc({k: v for k, v in valid().items() if k != "event_type"}),
        enc({k: v for k, v in valid().items() if k != "user_id"}),
        enc(valid(price="free")),
        enc(valid(price=-1)),
        enc(valid(event_type="refund")),
        enc(valid(event_timestamp="yesterday")),
        enc({"lol": "this is not an event"}),
        enc([1, 2, 3]),
        b"{not json",
        b"\xff\xfe",
    ],
)
def test_invalid_payloads_are_rejected(payload):
    with pytest.raises(InvalidEvent):
        parse_event(payload)


def test_generator_and_processor_agree_on_the_contract():
    for _ in range(200):
        parse_event(enc(make_valid_event("r")))  # never raises
        with pytest.raises(InvalidEvent):
            parse_event(enc(make_invalid_event("r")))
