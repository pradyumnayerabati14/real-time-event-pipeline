# GCP Setup — one-time prerequisites

Before any code can run, you need a Google Cloud project and the tools to talk to it.
Do these steps once. Estimated time: ~20 minutes.

> **Cost note:** New Google Cloud accounts get a free trial credit, and both Pub/Sub
> and BigQuery have monthly free tiers. This project's volume is tiny and is designed
> to stay within the free tier. Still, billing must be *enabled* on the project (Google
> requires a card on file even for free-tier usage). We'll keep usage minimal and you
> can delete all resources when done (see the teardown section).

## Step 1 — Create a Google Cloud account & project

1. Go to https://console.cloud.google.com and sign in with a Google account.
2. Accept the free trial if offered (adds credit to your account).
3. Top of the page, click the project dropdown → **New Project**.
   - Name it something like `rt-event-pipeline`.
   - Note the **Project ID** it generates (e.g. `rt-event-pipeline-431052`) — this is
     what goes in your `.env` as `GCP_PROJECT_ID`. It's different from the display name.
4. Make sure **billing is enabled** for the project (Console → Billing → link a billing
   account). Free-tier usage won't charge you, but the account must exist.

## Easiest path: use Cloud Shell (no install needed)

Instead of installing anything, use **Cloud Shell** — a browser terminal built into the
console, already authenticated with `gcloud` pre-installed.

1. Open https://console.cloud.google.com and select the **Streaming Data Engineering**
   project in the top dropdown.
2. Click the terminal icon `>_` ("Activate Cloud Shell") at the top-right. Authorize if
   prompted.
3. In that terminal, run:
   ```bash
   gcloud config set project YOUR_PROJECT_ID
   gcloud services enable pubsub.googleapis.com bigquery.googleapis.com
   gcloud config list
   ```

If you use Cloud Shell, you can skip Steps 2–4 below (those are the local-install route).

---

## Step 2 — Install the gcloud CLI (local route, optional)

The `gcloud` command-line tool lets us create and manage GCP resources from your
terminal (and from our `infra/setup_gcp.sh` script).

- **macOS (you're on Mac):**
  ```bash
  brew install --cask google-cloud-sdk
  ```
  If you don't have Homebrew, follow: https://cloud.google.com/sdk/docs/install

Verify it installed:
```bash
gcloud --version
```

## Step 3 — Authenticate & select your project

```bash
# Log in (opens a browser to approve)
gcloud auth login

# Point gcloud at your project (use YOUR project id)
gcloud config set project YOUR_PROJECT_ID

# Set up credentials that our Python code will use automatically
gcloud auth application-default login
```

That last command creates "Application Default Credentials" — the Python client
libraries pick these up automatically, so our code doesn't need a hardcoded key file
during local development. (For deployed/production apps you'd use a service account
key instead; we'll note that later.)

## Step 4 — Enable the APIs we need

GCP services are off by default. Turn on the ones we use (`infra/setup_gcp.sh` also
does this, and `deploy/cloudrun.sh` enables Cloud Run and Artifact Registry):

```bash
gcloud services enable pubsub.googleapis.com bigquery.googleapis.com bigquerystorage.googleapis.com
```

## Step 5 — Confirm it works

```bash
# Should list your project without error
gcloud config list

# Should return (empty is fine — just no error)
gcloud pubsub topics list
```

If `gcloud pubsub topics list` runs without an auth error, you're ready.

---

## When you're done with the whole project (teardown)

To avoid any lingering charges, delete the resources:

```bash
bash infra/teardown.sh --all
```

or simply delete the entire project:

```bash
gcloud projects delete YOUR_PROJECT_ID
```

See [05-deploy-cloud-run.md](05-deploy-cloud-run.md#staying-at-0) for how the project
stays inside the free tiers.

---

## What to tell me when you're done

Come back and paste:
1. Your **Project ID**.
2. The output of `gcloud config list`.

Then we'll provision the Pub/Sub topic + BigQuery table and start writing the generator.
