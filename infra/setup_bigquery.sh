#!/usr/bin/env bash
# Creates the BigQuery dataset + table that the processor loads clean events into.
# Run in Cloud Shell (bq is preinstalled). Safe to re-run; errors if it already exists.
set -uo pipefail

PROJECT="streaming-data-engineering"
DATASET="events"
TABLE="product_events"

# A dataset is a namespace/folder that groups related tables.
bq --location=US mk --dataset "${PROJECT}:${DATASET}"

# The table's columns and types must match the clean rows our processor produces.
bq mk --table "${PROJECT}:${DATASET}.${TABLE}" \
  event_id:STRING,event_type:STRING,user_id:STRING,product_id:STRING,\
price:FLOAT,currency:STRING,event_timestamp:TIMESTAMP,\
is_purchase:BOOLEAN,processed_at:TIMESTAMP

echo "---- Table schema: ----"
bq show "${PROJECT}:${DATASET}.${TABLE}"
