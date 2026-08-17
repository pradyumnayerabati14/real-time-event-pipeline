# Real-Time Event Processing Pipeline (GCP)

A streaming data pipeline that ingests continuously generated events, validates and
transforms them in real time, and lands clean, analytics-ready records in BigQuery.
Bad events are quarantined to a dead-letter topic instead of being dropped.

**Stack:** Python · Google Cloud Pub/Sub · BigQuery · Pydantic (validation)

## Architecture

```
Event Generator ──► Pub/Sub Topic ──► Processor (validate + transform) ──► BigQuery
                                              │
                                              └── bad events ──► Dead-letter topic
```

## Project layout

```
real-time-event-pipeline/
├── docs/
│   └── 01-streaming-fundamentals.md   # concepts — read this first
├── schemas/                           # event schema definitions
├── src/
│   ├── common/                        # shared config & helpers
│   ├── generator/                     # publishes fake events to Pub/Sub
│   └── processor/                     # validates, transforms, loads to BigQuery
├── infra/
│   └── setup_gcp.sh                   # gcloud commands to provision resources
├── config.example.env                # copy to .env and fill in your values
└── requirements.txt
```

## Status

Being built step by step. See the task list. Current stage: scaffold + concepts done;
next is GCP account setup (`docs/02-gcp-setup.md`).

## Quickstart (once built)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp config.example.env .env   # then edit .env
bash infra/setup_gcp.sh      # provisions Pub/Sub + BigQuery
python -m src.processor.main # terminal 1: start the consumer
python -m src.generator.main # terminal 2: start producing events
```
