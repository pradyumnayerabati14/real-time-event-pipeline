#!/usr/bin/env bash
# Switches the subscription back to PULL mode, so `python -m src.processor.main`
# (local / Cloud Shell) consumes events instead of the Cloud Run service.
# The Cloud Run service stays deployed but idle (scaled to zero, costs nothing).
# Re-run deploy/cloudrun.sh to switch back to push.
set -euo pipefail
PROJECT="${GCP_PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
gcloud pubsub subscriptions modify-push-config product-events-sub --push-endpoint="" --project="$PROJECT"
echo "product-events-sub is now in PULL mode."
