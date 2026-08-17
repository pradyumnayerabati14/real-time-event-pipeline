#!/usr/bin/env bash
# Provisions the Pub/Sub resources for the Real-Time Event Pipeline.
# Run this in Cloud Shell (or any authenticated gcloud session).
# Safe to re-run: each command errors harmlessly if the resource already exists.
set -uo pipefail

PROJECT="streaming-data-engineering"
TOPIC="product-events"
DEADLETTER_TOPIC="product-events-deadletter"
SUBSCRIPTION="product-events-sub"
DEADLETTER_SUB="product-events-deadletter-sub"

gcloud config set project "$PROJECT"

# 1. Main topic — the channel our generator publishes events to.
gcloud pubsub topics create "$TOPIC"

# 2. Dead-letter topic — where the processor sends events that fail validation.
gcloud pubsub topics create "$DEADLETTER_TOPIC"

# 3. Subscription — the cursor our processor reads good events from.
#    ack-deadline: how long the processor has to ack before Pub/Sub redelivers.
gcloud pubsub subscriptions create "$SUBSCRIPTION" \
  --topic="$TOPIC" \
  --ack-deadline=30

# 4. A subscription on the dead-letter topic so we can inspect bad events later.
gcloud pubsub subscriptions create "$DEADLETTER_SUB" \
  --topic="$DEADLETTER_TOPIC" \
  --ack-deadline=30

echo "---- Done. Current topics: ----"
gcloud pubsub topics list --format="value(name)"
echo "---- Current subscriptions: ----"
gcloud pubsub subscriptions list --format="value(name)"
