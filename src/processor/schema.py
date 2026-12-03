"""Event contract: validation (Pydantic) and the transform to a BigQuery row."""

import json
from datetime import datetime, timezone
from typing import Optional

from pydantic import BaseModel, ValidationError, field_validator

ALLOWED_EVENT_TYPES = {"product_viewed", "add_to_cart", "purchase"}


class InvalidEvent(Exception):
    """Raised when a message can't be parsed into a valid ProductEvent."""


class ProductEvent(BaseModel):
    event_id: str
    event_type: str
    user_id: str
    product_id: str
    price: float
    currency: str
    event_timestamp: datetime
    # Optional tag the load/failure tests use to find "their" events in BigQuery.
    run_id: Optional[str] = None

    @field_validator("event_type")
    @classmethod
    def event_type_allowed(cls, v: str) -> str:
        if v not in ALLOWED_EVENT_TYPES:
            raise ValueError(f"event_type '{v}' not allowed")
        return v

    @field_validator("price")
    @classmethod
    def price_non_negative(cls, v: float) -> float:
        if v < 0:
            raise ValueError("price must be >= 0")
        return v

    @field_validator("event_timestamp")
    @classmethod
    def assume_utc(cls, v: datetime) -> datetime:
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)


def parse_event(data: bytes) -> ProductEvent:
    """Decode a Pub/Sub payload and validate it. Raises InvalidEvent on any problem."""
    try:
        raw = json.loads(data.decode("utf-8"))
        if not isinstance(raw, dict):
            raise InvalidEvent("payload is not a JSON object")
        return ProductEvent(**raw)
    except InvalidEvent:
        raise
    except ValidationError as e:
        first = e.errors()[0]
        loc = ".".join(str(p) for p in first["loc"]) or "<root>"
        raise InvalidEvent(f"{loc}: {first['msg']}") from e
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as e:
        raise InvalidEvent(f"undecodable payload: {e}") from e


def transform(event: ProductEvent) -> dict:
    """Build the clean row. `processed_at` is stamped later, when the row is written."""
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "user_id": event.user_id,
        "product_id": event.product_id,
        "price": event.price,
        "currency": event.currency.upper(),
        "event_timestamp": event.event_timestamp,
        "is_purchase": event.event_type == "purchase",
        "run_id": event.run_id,
    }
