#!/usr/bin/env bash
# Creates the BigQuery dataset, the partitioned + clustered events table, and the
# dedup view. Run in Cloud Shell (bq is preinstalled). Safe to re-run.
#
#   bash infra/setup_bigquery.sh            # create anything missing, refresh the view
#   bash infra/setup_bigquery.sh --migrate  # also convert an old unpartitioned table
#
# Cost: DDL statements are free; the migration scans the old table once (tiny).
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT="${GCP_PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
DATASET="${BQ_DATASET:-events}"
TABLE="product_events"

run_sql() {  # substitute ${PROJECT}/${DATASET} into a .sql file and run it
  sed -e "s/\${PROJECT}/${PROJECT}/g" -e "s/\${DATASET}/${DATASET}/g" "$1" \
    | bq query --project_id="$PROJECT" --use_legacy_sql=false --quiet
}

# 1. Dataset (a namespace for tables). US multi-region, alongside the free tier.
bq --project_id="$PROJECT" show --dataset "${PROJECT}:${DATASET}" >/dev/null 2>&1 \
  || bq --project_id="$PROJECT" --location=US mk --dataset "${PROJECT}:${DATASET}"

# 2. If an old unpartitioned table exists, it must be migrated first.
if bq --project_id="$PROJECT" show "${PROJECT}:${DATASET}.${TABLE}" >/dev/null 2>&1; then
  if ! bq --project_id="$PROJECT" show --format=json "${PROJECT}:${DATASET}.${TABLE}" | grep -q '"timePartitioning"'; then
    if [[ "${1:-}" == "--migrate" ]]; then
      echo "Migrating ${TABLE} to a partitioned + clustered table..."
      run_sql infra/bigquery/migrate_to_partitioned.sql
    else
      echo "ERROR: ${DATASET}.${TABLE} exists but is not partitioned."
      echo "       Re-run with --migrate to copy it into a partitioned table (old one kept as a backup)."
      exit 1
    fi
  fi
fi

# 3. Table (no-op if it exists) and dedup view (always refreshed).
run_sql infra/bigquery/product_events.sql
run_sql infra/bigquery/product_events_dedup.sql

echo "---- Table: ----"
bq --project_id="$PROJECT" show "${PROJECT}:${DATASET}.${TABLE}"
