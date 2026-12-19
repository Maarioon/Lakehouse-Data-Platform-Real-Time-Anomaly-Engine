# Lakehouse Data Platform & Real-Time Anomaly Engine

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

Streaming and batch lakehouse without Lambda: Kinesis and Firehose into a bronze/silver/gold S3 lake, with a rolling z-score anomaly detector.

![Architecture](docs/architecture.svg)

## Problem

Analytics platforms must serve continuous event streams and large historical batches without duplicating storage or choking queries.

## Architecture

- Kinesis Data Streams ingest events; Firehose lands raw JSON in the Bronze layer of S3.
- Silver deduplicates and types the data (Iceberg/Parquet); Gold holds query-ready aggregates. Glue Data Catalog and Athena provide SQL; OpenSearch serves hot dashboards.
- The anomaly engine keeps a rolling baseline per key and flags readings beyond a z-score threshold.

| Component | Role |
|---|---|
| `lake/silver.py` | Dedup by event id keeping the latest, schema coercion with reject reasons |
| `lake/anomaly.py` | Rolling mean/stddev per key and z-score flagging |
| `terraform/` | Stream, lake buckets, Glue database, Athena workgroup |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Duplicate and late events | Silver keeps the highest `event_time` per `event_id` |
| Schema evolution | Unknown fields are preserved; type errors become rejects with a reason |
| Noisy alerts | Baseline needs a minimum sample count before flagging |

## Getting started

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/Lakehouse-Data-Platform-Real-Time-Anomaly-Engine.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
cd terraform && terraform init -backend=false && terraform validate
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers dedup, coercion, and anomaly detection on synthetic series.
- `terraform validate`.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `lake/anomaly.py` | Rolling z-score anomaly detection per key. |
| `lake/silver.py` | Bronze -> Silver: dedupe and coerce. |
| `requirements-dev.txt` | Python dependencies |
| `terraform/main.tf` | Terraform configuration (5 resources) |
| `terraform/versions.tf` | Terraform and provider version pins |
| `tests/test_core.py` | Unit tests (3 test functions) |

## License

MIT
