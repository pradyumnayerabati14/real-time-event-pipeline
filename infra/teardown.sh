#!/usr/bin/env bash
# Removes what this project created, so nothing can accrue cost.
#
#   bash infra/teardown.sh          # remove the deployment (Cloud Run, images, SAs); keep data
#   bash infra/teardown.sh --all    # also delete Pub/Sub topics/subscriptions and the BigQuery dataset
#
# Nothing here is reversible except by re-running the setup scripts.
set -uo pipefail

PROJECT="${GCP_PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
gcloud config set project "$PROJECT" >/dev/null

echo "== Switching subscription back to pull (stops deliveries to Cloud Run)"
gcloud pubsub subscriptions modify-push-config product-events-sub --push-endpoint="" 2>/dev/null

echo "== Deleting Cloud Run service"
gcloud run services delete event-processor --region="$REGION" --quiet

echo "== Deleting Artifact Registry repository (container images)"
gcloud artifacts repositories delete pipeline --location="$REGION" --quiet

echo "== Deleting service accounts"
gcloud iam service-accounts delete "event-processor@${PROJECT}.iam.gserviceaccount.com" --quiet
gcloud iam service-accounts delete "pubsub-push@${PROJECT}.iam.gserviceaccount.com" --quiet

if [[ "${1:-}" == "--all" ]]; then
  echo "== Deleting Pub/Sub subscriptions and topics"
  gcloud pubsub subscriptions delete product-events-sub product-events-deadletter-sub --quiet
  gcloud pubsub topics delete product-events product-events-deadletter --quiet
  echo "== Deleting BigQuery dataset 'events' (all tables and views)"
  bq --project_id="$PROJECT" rm -r -f -d "${PROJECT}:events"
fi

echo "Done."
