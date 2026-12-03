#!/usr/bin/env bash
# Deploys the processor to Cloud Run and switches the subscription to PUSH, so
# Pub/Sub delivers events to the service and Cloud Run scales with the backlog.
# Run in Cloud Shell from the repo root, after infra/setup_gcp.sh and
# infra/setup_bigquery.sh. Safe to re-run (each run deploys a new revision).
#
# Cost guardrails (see docs/05-deploy-cloud-run.md):
#   * region us-central1: inside Cloud Run's always-free tier;
#   * min-instances 0: nothing runs, and nothing is billed, when there are no events;
#   * max-instances 6: caps how much CPU a runaway load test can burn
#     (6 instances flat out for an hour = 21,600 vCPU-s of the 180,000 free);
#   * image built with Docker in Cloud Shell (free) rather than Cloud Build;
#   * Artifact Registry keeps only the 2 newest images (free tier is 0.5 GB).
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT="${GCP_PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
SERVICE="event-processor"
REPO="pipeline"
SUBSCRIPTION="product-events-sub"
DEADLETTER_TOPIC="product-events-deadletter"
RUNTIME_SA="event-processor@${PROJECT}.iam.gserviceaccount.com"
PUSH_SA="pubsub-push@${PROJECT}.iam.gserviceaccount.com"
MAX_INSTANCES="${MAX_INSTANCES:-6}"

gcloud config set project "$PROJECT"
gcloud services enable run.googleapis.com artifactregistry.googleapis.com iam.googleapis.com
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"

# Newly enabled APIs take a minute or two to start working; retry until they do.
retry() { for i in 1 2 3 4 5 6 7 8 9 10; do "$@" && return 0; echo "  (API not ready yet, retrying in 20s)"; sleep 20; done; return 1; }

# --- 0. Push identity first: IAM grants take a minute or two to take effect, so
#        granting it before the build means it's live by the time Pub/Sub pushes.
gcloud iam service-accounts describe "$PUSH_SA" >/dev/null 2>&1 \
  || gcloud iam service-accounts create pubsub-push --display-name="Pub/Sub push to Cloud Run"
retry gcloud projects add-iam-policy-binding "$PROJECT" --condition=None --quiet >/dev/null \
  --member="serviceAccount:${PUSH_SA}" --role=roles/run.invoker

# --- 1. Container image -------------------------------------------------------
if ! gcloud artifacts repositories describe "$REPO" --location="$REGION" >/dev/null 2>&1; then
  retry gcloud artifacts repositories create "$REPO" --repository-format=docker --location="$REGION" \
    --description="Event pipeline images" --quiet
fi
gcloud artifacts repositories set-cleanup-policies "$REPO" --location="$REGION" \
  --policy=deploy/ar-cleanup-policy.json --no-dry-run --quiet >/dev/null

TAG="$(git rev-parse --short HEAD 2>/dev/null || date +%s)-$(date +%H%M%S)"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT}/${REPO}/${SERVICE}:${TAG}"
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
docker build --platform linux/amd64 -t "$IMAGE" .
docker push "$IMAGE"

# --- 2. Service accounts (least privilege) ------------------------------------
gcloud iam service-accounts describe "$RUNTIME_SA" >/dev/null 2>&1 \
  || gcloud iam service-accounts create event-processor --display-name="Event processor (Cloud Run)"

# Runtime identity: write rows to BigQuery, publish invalid events to the DLQ.
retry gcloud projects add-iam-policy-binding "$PROJECT" --condition=None --quiet >/dev/null \
  --member="serviceAccount:${RUNTIME_SA}" --role=roles/bigquery.dataEditor
retry gcloud pubsub topics add-iam-policy-binding "$DEADLETTER_TOPIC" --quiet >/dev/null \
  --member="serviceAccount:${RUNTIME_SA}" --role=roles/pubsub.publisher
# Pub/Sub must be able to mint OIDC tokens for the push identity.
retry gcloud iam service-accounts add-iam-policy-binding "$PUSH_SA" --quiet >/dev/null \
  --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com" \
  --role=roles/iam.serviceAccountTokenCreator

# --- 3. Deploy ------------------------------------------------------------------
# FLUSH_SECONDS=0.1: in push mode every buffered event holds an open request, so
# per-instance throughput is roughly concurrency / flush interval. 0.1s lets one
# instance absorb ~2,500 req/s in local benchmarks (1s capped it at ~300-500).
gcloud run deploy "$SERVICE" \
  --image="$IMAGE" \
  --region="$REGION" \
  --service-account="$RUNTIME_SA" \
  --no-allow-unauthenticated \
  --cpu=1 --memory=512Mi \
  --concurrency=500 \
  --min-instances=0 --max-instances="$MAX_INSTANCES" \
  --timeout=60 \
  --set-env-vars="GCP_PROJECT_ID=${PROJECT},BATCH_SIZE=${BATCH_SIZE:-500},FLUSH_SECONDS=${FLUSH_SECONDS:-0.1}"

URL="$(gcloud run services describe "$SERVICE" --region="$REGION" --format='value(status.url)')"

# Only the push identity (granted run.invoker in step 0) may call the service;
# requests without its token get 403.

# --- 4. Switch the subscription to push ---------------------------------------
gcloud pubsub subscriptions modify-push-config "$SUBSCRIPTION" \
  --push-endpoint="${URL}/" \
  --push-auth-service-account="$PUSH_SA"

echo
echo "Deployed ${SERVICE} at ${URL}"
echo "${SUBSCRIPTION} now PUSHES to it. To process locally again: bash deploy/use_pull.sh"
