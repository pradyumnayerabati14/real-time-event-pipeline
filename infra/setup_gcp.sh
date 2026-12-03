#!/usr/bin/env bash
# Provisions the Pub/Sub resources for the Real-Time Event Pipeline.
# Run in Cloud Shell (or any authenticated gcloud session). Safe to re-run: "create"
# steps skip resources that exist, and "update" steps re-apply settings.
# Cost: Pub/Sub topics and subscriptions are free; you pay only for throughput
# beyond the 10 GiB/month free tier (this project uses well under that).
set -euo pipefail

PROJECT="${GCP_PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
TOPIC="product-events"
DEADLETTER_TOPIC="product-events-deadletter"
SUBSCRIPTION="product-events-sub"
DEADLETTER_SUB="product-events-deadletter-sub"

gcloud config set project "$PROJECT"
gcloud services enable pubsub.googleapis.com bigquery.googleapis.com bigquerystorage.googleapis.com

exists() { gcloud pubsub "$1" describe "$2" >/dev/null 2>&1; }

# 1. Main topic: the channel the generator publishes events to.
exists topics "$TOPIC" || gcloud pubsub topics create "$TOPIC"

# 2. Dead-letter topic: invalid events (from the processor) and messages that keep
#    failing (from Pub/Sub's dead-letter policy below) end up here.
exists topics "$DEADLETTER_TOPIC" || gcloud pubsub topics create "$DEADLETTER_TOPIC"

# 3. Subscription the processor reads from. Starts in pull mode; deploy/cloudrun.sh
#    switches it to push (Cloud Run), deploy/use_pull.sh switches it back.
exists subscriptions "$SUBSCRIPTION" || gcloud pubsub subscriptions create "$SUBSCRIPTION" --topic="$TOPIC"

#    ack-deadline 60s: longer than a push request waits for its batch to be written.
#    retry delay 10s..600s: back off instead of hammering BigQuery during an outage.
#    dead-letter policy: after 10 failed deliveries a message is parked in the DLQ
#    instead of retrying forever (a "poison message" can't block the pipeline).
gcloud pubsub subscriptions update "$SUBSCRIPTION" \
  --ack-deadline=60 \
  --min-retry-delay=10s --max-retry-delay=600s \
  --dead-letter-topic="$DEADLETTER_TOPIC" --max-delivery-attempts=10

# 4. A subscription on the dead-letter topic so quarantined events can be inspected.
exists subscriptions "$DEADLETTER_SUB" || gcloud pubsub subscriptions create "$DEADLETTER_SUB" \
  --topic="$DEADLETTER_TOPIC" --ack-deadline=30

# 5. Pub/Sub's own service agent needs permission to move messages to the DLQ.
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"
PUBSUB_AGENT="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"
gcloud pubsub topics add-iam-policy-binding "$DEADLETTER_TOPIC" \
  --member="$PUBSUB_AGENT" --role=roles/pubsub.publisher --quiet >/dev/null
gcloud pubsub subscriptions add-iam-policy-binding "$SUBSCRIPTION" \
  --member="$PUBSUB_AGENT" --role=roles/pubsub.subscriber --quiet >/dev/null

echo "---- Done. Topics: ----"
gcloud pubsub topics list --format="value(name)"
echo "---- Subscriptions: ----"
gcloud pubsub subscriptions list --format="value(name)"
