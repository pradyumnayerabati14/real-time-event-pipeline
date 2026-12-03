# Deploying on Cloud Run (at $0)

The processor runs as a Cloud Run service. Pub/Sub pushes each event to it over HTTPS
(authenticated with an OIDC token), and Cloud Run adds or removes instances as the
number of in-flight pushes changes. In-flight pushes track the subscription backlog,
so the service scales with the backlog and drops to zero instances when the topic is
quiet.

```
Pub/Sub subscription ──push (OIDC)──► Cloud Run: event-processor (0..6 instances)
                                          │  holds each request until its batch is written
                                          ├──► BigQuery (Storage Write API)
                                          └──► dead-letter topic (invalid events)
```

## Deploy

From Cloud Shell, in the repo root, after `infra/setup_gcp.sh` and
`infra/setup_bigquery.sh`:

```bash
bash deploy/cloudrun.sh
```

The script:

1. Builds the image with Docker in Cloud Shell and pushes it to Artifact Registry. No
   Cloud Build involved. A cleanup policy keeps only the two newest images.
2. Creates two service accounts. `event-processor` runs the service and can write to
   BigQuery and publish to the dead-letter topic. `pubsub-push` is the only identity
   allowed to invoke the service.
3. Deploys the service: private (`--no-allow-unauthenticated`), 1 vCPU / 512 MiB,
   concurrency 500, 0 to 6 instances, flushing a batch every 0.1 s.
4. Switches `product-events-sub` from pull to push, pointed at the service URL.

To check it's working, publish a few events and watch the logs:

```bash
python -m src.generator.main --count 100 --rate 20
gcloud run services logs read event-processor --region us-central1 --limit 20
```

Switch between deployed and local processing at any time:

```bash
bash deploy/use_pull.sh     # local pull processor consumes; Cloud Run idles at 0 instances
bash deploy/cloudrun.sh     # back to push (also redeploys the current code)
```

Settings can be changed per deploy: `MAX_INSTANCES=5 BATCH_SIZE=1000 bash deploy/cloudrun.sh`.

## Staying at $0

Two independent safety nets:

1. **Free Trial billing account.** While the billing account is still on the Free
   Trial (you have not clicked **Activate full account / Upgrade**), Google does not
   charge your card. When the trial credit runs out or the trial ends, resources are
   paused instead. Check under Console → Billing → Overview. Don't upgrade unless you
   mean to.
2. **The project stays inside always-free tiers.** All usage below is free with or
   without the trial.

| Service | Free every month (us-central1 / US) | This project's use |
|---|---|---|
| Cloud Run (request-based billing) | 2M requests, 180,000 vCPU-s, 360,000 GiB-s | 1 request per event; ~400k for all load tests; 0 when idle |
| Pub/Sub | 10 GiB of throughput | < 2 GiB for all tests (events are ~300 bytes) |
| BigQuery Storage Write API | 2 TiB ingested | < 1 GiB |
| BigQuery queries / storage | 1 TiB queried / 10 GiB stored | a few GB / < 1 GiB |
| Artifact Registry | 0.5 GB storage | one ~150 MB image (cleanup policy keeps 2) |
| Cloud Logging | 50 GiB ingested | Cloud Run request logs, < 2 GiB |
| Cloud Shell | free | generator, kill test, scripts |

Limits are as published on Google Cloud's pricing pages when this was written. Check
them before running very large tests.

Rules that keep it that way:

- **Don't leave the generator running forever** (`--count 0`) while the subscription is
  in push mode. Each event is a Cloud Run request. Every test command in
  [04-load-and-failure-testing.md](04-load-and-failure-testing.md) has a fixed `--count`.
- **Keep `MAX_INSTANCES` small** (default 6). It caps the vCPU-seconds any runaway load
  can consume.
- **Set a budget alert** as an early warning. It notifies, it doesn't cap. Console →
  Billing → Budgets & alerts → Create budget → amount $1, alerts at 50% and 100%. Or:

  ```bash
  gcloud billing accounts list                     # copy the ACCOUNT_ID
  gcloud billing budgets create --billing-account=ACCOUNT_ID \
    --display-name="event-pipeline guard" --budget-amount=1USD \
    --threshold-rule=percent=0.5 --threshold-rule=percent=1.0
  ```

- **Tear down when you're done demoing:**

  ```bash
  bash infra/teardown.sh          # Cloud Run, images, service accounts (keeps data)
  bash infra/teardown.sh --all    # also Pub/Sub and the BigQuery dataset
  ```

  Or delete the whole project: `gcloud projects delete YOUR_PROJECT_ID`.

## Troubleshooting

- **Push requests get 403.** The push subscription must use the `pubsub-push` service
  account, and that account needs `roles/run.invoker` on the service. Re-run
  `deploy/cloudrun.sh`.
- **`python -m src.processor.main` refuses to start.** The subscription is in push
  mode. Run `bash deploy/use_pull.sh` first.
- **Rows aren't arriving.** Check `gcloud run services logs read event-processor
  --region us-central1`. If writes fail with permission errors, the `event-processor`
  service account is missing `roles/bigquery.dataEditor`.
