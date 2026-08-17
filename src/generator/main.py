"""
Event Generator — the "producer" box of our pipeline.

It fabricates realistic e-commerce events (product views, add-to-cart, purchases)
and PUBLISHES each one as JSON to a Pub/Sub topic. This simulates a real app emitting
a live stream of user activity.

On purpose, a small fraction of events are generated MALFORMED (missing fields, wrong
types, negative prices). That lets us later watch the processor catch them and route
them to the dead-letter topic instead of poisoning our warehouse.

Run (in an authenticated gcloud/Cloud Shell session):
    python src/generator/main.py                # 50 events at 2/sec
    python src/generator/main.py --count 200 --rate 5
    python src/generator/main.py --count 0      # 0 = run forever until Ctrl+C
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

# --- Configuration (env vars override the defaults) ---------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "streaming-data-engineering")
TOPIC_ID = os.environ.get("PUBSUB_TOPIC", "product-events")

# Some fixed "reference data" to make events look real.
EVENT_TYPES = ["product_viewed", "add_to_cart", "purchase"]
PRODUCT_IDS = [f"p_{n}" for n in range(100, 120)]
CURRENCIES = ["USD", "EUR", "GBP"]


def make_valid_event() -> dict:
    """Build one well-formed event that matches our schema contract."""
    return {
        "event_id": str(uuid.uuid4()),          # unique id -> lets us dedupe later
        "event_type": random.choice(EVENT_TYPES),
        "user_id": f"u_{random.randint(1000, 9999)}",
        "product_id": random.choice(PRODUCT_IDS),
        "price": round(random.uniform(5.0, 500.0), 2),
        "currency": random.choice(CURRENCIES),
        # Events carry the time the thing happened, in UTC ISO-8601 format.
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def make_invalid_event() -> dict:
    """Build one BROKEN event to test the pipeline's validation + dead-letter path."""
    event = make_valid_event()
    # Randomly corrupt it in one of several realistic ways.
    corruption = random.choice(["missing_type", "bad_price", "missing_user", "junk"])
    if corruption == "missing_type":
        del event["event_type"]
    elif corruption == "bad_price":
        event["price"] = "free"                 # wrong type: string, not a number
    elif corruption == "missing_user":
        del event["user_id"]
    elif corruption == "junk":
        event = {"lol": "this is not an event"}  # totally malformed
    return event


def main():
    parser = argparse.ArgumentParser(description="Publish fake events to Pub/Sub.")
    parser.add_argument("--count", type=int, default=50,
                        help="How many events to send. 0 = forever until Ctrl+C.")
    parser.add_argument("--rate", type=float, default=2.0,
                        help="Events per second.")
    parser.add_argument("--invalid-rate", type=float, default=0.15,
                        help="Fraction of events that are intentionally malformed.")
    args = parser.parse_args()

    # A publisher client + the full path to our topic.
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
    print(f"Publishing to {topic_path}\n")

    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            # Decide if this one is valid or an intentional bad apple.
            if random.random() < args.invalid_rate:
                event = make_invalid_event()
                tag = "BAD "
            else:
                event = make_valid_event()
                tag = "ok  "

            # Pub/Sub messages are raw bytes, so we JSON-encode then UTF-8 encode.
            data = json.dumps(event).encode("utf-8")

            # publish() returns a "future"; .result() waits for GCP to confirm and
            # returns the message id. This is our proof the event was accepted.
            future = publisher.publish(topic_path, data)
            message_id = future.result()

            sent += 1
            print(f"[{sent:>4}] {tag} msg_id={message_id} "
                  f"type={event.get('event_type', '<none>')}")

            time.sleep(1.0 / args.rate)
    except KeyboardInterrupt:
        print("\nStopped by user.")

    print(f"\nDone. Published {sent} events to '{TOPIC_ID}'.")


if __name__ == "__main__":
    main()
