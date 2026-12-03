"""Shared configuration, read from environment variables (and `.env` if present).

Every setting has a default that matches the resource names created by `infra/`,
so the pipeline runs without any configuration in the standard setup.
"""

import os

try:  # Optional: load a local .env file (not used on Cloud Run).
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _default_project() -> str:
    """The project gcloud / Application Default Credentials point at, if any."""
    try:
        import google.auth

        return google.auth.default()[1] or ""
    except Exception:  # noqa: BLE001 - no credentials (e.g. unit tests)
        return ""


PROJECT_ID = os.environ.get("GCP_PROJECT_ID") or _default_project()

PUBSUB_TOPIC = os.environ.get("PUBSUB_TOPIC", "product-events")
PUBSUB_SUBSCRIPTION = os.environ.get("PUBSUB_SUBSCRIPTION", "product-events-sub")
PUBSUB_DEADLETTER_TOPIC = os.environ.get("PUBSUB_DEADLETTER_TOPIC", "product-events-deadletter")

BQ_DATASET = os.environ.get("BQ_DATASET", "events")
BQ_TABLE = os.environ.get("BQ_TABLE", "product_events")
BQ_DEDUP_VIEW = os.environ.get("BQ_DEDUP_VIEW", "product_events_dedup")

# Micro-batching: flush when BATCH_SIZE rows are buffered, or every FLUSH_SECONDS.
BATCH_SIZE = _int("BATCH_SIZE", 500)
FLUSH_SECONDS = _float("FLUSH_SECONDS", 0.25)
# Max rows per Storage Write API append request (request limit is 10 MB).
MAX_ROWS_PER_APPEND = _int("MAX_ROWS_PER_APPEND", 500)
# Pull mode: how many unacked messages one processor may hold at once.
MAX_OUTSTANDING_MESSAGES = _int("MAX_OUTSTANDING_MESSAGES", 5000)


def table_id() -> str:
    return f"{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"


def dedup_view_id() -> str:
    return f"{PROJECT_ID}.{BQ_DATASET}.{BQ_DEDUP_VIEW}"
