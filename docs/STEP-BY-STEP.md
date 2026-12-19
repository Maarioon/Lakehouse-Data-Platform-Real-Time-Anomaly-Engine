# Lakehouse Data Platform & Real-Time Anomaly Engine: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Deploy the infrastructure](#deploy-the-infrastructure)
8. [Verify it works](#verify-it-works)
9. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
10. [Make it your own](#make-it-your-own)
11. [Troubleshooting](#troubleshooting)
12. [Clean up](#clean-up)
13. [Further reading](#further-reading)

## What you are building

Streaming and batch lakehouse without Lambda: Kinesis and Firehose into a bronze/silver/gold S3 lake, with a rolling z-score anomaly detector.

**The problem it solves.** Analytics platforms must serve continuous event streams and large historical batches without duplicating storage or choking queries.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 3 to 5 hours including cloud deployment |
| What you need | Git, Python 3.11+, Terraform 1.5+, AWS CLI v2 |
| Cloud cost | Deploying the Terraform creates billable AWS resources; see [Clean up](#clean-up). Running the tests costs nothing. |

**How much has been verified.** The unit tests pass (3 tests on the last run). `terraform validate` passes for the Terraform in this repo, but it has **not** been applied to a real AWS account by the author, so read the plan carefully before you apply. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Terraform 1.6.0+ | `winget install --id Hashicorp.Terraform -e` | `brew install hashicorp/tap/terraform` | `terraform version` |
| AWS CLI v2 | `winget install --id Amazon.AWSCLI -e` | `brew install awscli` | `aws --version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

**An AWS account** is also required for the deployment steps. Create one at <https://aws.amazon.com>, then create an IAM user or SSO profile for yourself (do not use the root user for daily work), and configure it:

```bash
aws configure sso        # recommended: short-lived credentials
# or: aws configure         # access key + secret for an IAM user
aws sts get-caller-identity   # prints the account you are about to change
```
Always run that last command before `terraform apply`. It prints the account ID and ARN that Terraform will act on. **Never paste that account ID into a public repository, issue or screenshot.**

## Get the code

```bash
git clone https://github.com/Maarioon/Lakehouse-Data-Platform-Real-Time-Anomaly-Engine.git
cd Lakehouse-Data-Platform-Real-Time-Anomaly-Engine
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `lake/__init__.py` | Package marker |
| `lake/anomaly.py` | Rolling z-score anomaly detection per key. |
| `lake/silver.py` | Bronze -> Silver: dedupe and coerce. |
| `requirements-dev.txt` | Python dependencies |
| `terraform/.terraform.lock.hcl` | Pinned provider checksums (commit this file) |
| `terraform/main.tf` | Terraform configuration (5 resources) |
| `terraform/versions.tf` | Terraform and provider version pins |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (3 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
3 passed, 1 warning in 0.04s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. Kinesis Data Streams ingest events; Firehose lands raw JSON in the Bronze layer of S3.

**What and why.** Kinesis Data Streams ingest events; Firehose lands raw JSON in the Bronze layer of S3.

**Implemented in Terraform.** This step is infrastructure, so it is built by these resources (see the full variable and resource tables in [Deploy the infrastructure](#deploy-the-infrastructure)):

| Resource | Name | Purpose |
|---|---|---|
| `aws_s3_bucket` | `lake` | S3 bucket |
| `aws_s3_bucket_public_access_block` | `lake` | Blocks all public access to a bucket |
| `aws_kinesis_stream` | `events` | Kinesis data stream |

To build this step yourself: copy the resource blocks into your own `.tf` file, change the names, run `terraform validate`, then `terraform plan` and read the plan before applying.

**Checkpoint 1.** Re-read the files above and confirm you can explain what each one does before moving on. If a test fails, the failure message names the exact function and the expected value.

### Step 2. Silver deduplicates and types the data (Iceberg/Parquet); Gold holds query-ready...

**What and why.** Silver deduplicates and types the data (Iceberg/Parquet); Gold holds query-ready aggregates. Glue Data Catalog and Athena provide SQL; OpenSearch serves hot dashboards.

**Implemented in Terraform.** This step is infrastructure, so it is built by these resources (see the full variable and resource tables in [Deploy the infrastructure](#deploy-the-infrastructure)):

| Resource | Name | Purpose |
|---|---|---|
| `aws_glue_catalog_database` | `lake` | Glue Data Catalog database |
| `aws_athena_workgroup` | `analytics` | Athena workgroup (query settings and cost limits) |

To build this step yourself: copy the resource blocks into your own `.tf` file, change the names, run `terraform validate`, then `terraform plan` and read the plan before applying.

**Checkpoint 2.** Re-read the files above and confirm you can explain what each one does before moving on. If a test fails, the failure message names the exact function and the expected value.

### Step 3. The anomaly engine keeps a rolling baseline per key and flags readings beyond a...

**What and why.** The anomaly engine keeps a rolling baseline per key and flags readings beyond a z-score threshold.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `lake/anomaly.py`, `lake/silver.py`

`lake/anomaly.py` explained: Rolling z-score anomaly detection per key.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `Detector` | class | `` | Methods: `observe` |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `Detector.__init__` (line 9)
  - **Takes** `window` (`int`), `min_samples` (`int`), `threshold` (`float`)
  - **Calls** `defaultdict`, `deque`
  - **Updates state** `self.hist`
- `Detector.observe` (line 13)
  - **Takes** `key` (`str`), `value` (`float`)
  - **Decides on** `len(h) >= self.min_samples`; `not flagged`
  - **Calls** `sqrt`, `abs`
  - **Returns** `flagged`

<details>
<summary><code>lake/anomaly.py</code> (22 lines) &mdash; click to read the full file</summary>

```python
"""Rolling z-score anomaly detection per key."""
from __future__ import annotations

import math
from collections import defaultdict, deque


class Detector:
    def __init__(self, window: int = 50, min_samples: int = 10, threshold: float = 3.0):
        self.window, self.min_samples, self.threshold = window, min_samples, threshold
        self.hist = defaultdict(lambda: deque(maxlen=window))

    def observe(self, key: str, value: float) -> bool:
        h = self.hist[key]
        flagged = False
        if len(h) >= self.min_samples:
            mean = sum(h) / len(h)
            sd = math.sqrt(sum((x - mean) ** 2 for x in h) / len(h))
            flagged = (abs(value - mean) / sd > self.threshold) if sd > 0 else value != mean
        if not flagged:          # anomalies do not pollute the baseline
            h.append(value)
        return flagged
```

</details>

`lake/silver.py` explained: Bronze -> Silver: dedupe and coerce.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `coerce` | def | `(rec: dict)` | see source |
| `to_silver` | def | `(bronze: list[dict])` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `coerce` (line 7)
  - **Takes** `rec` (`dict`)
  - **Decides on** `k not in rec`
  - **Calls** `t`
  - **Returns** `(out, None)`; `(None, f'missing field {k}')`; `(None, f'bad type for {k}')`
- `to_silver` (line 19)
  - **Takes** `bronze` (`list[dict]`)
  - **Decides on** `row is None`; `cur is None or row['event_time'] > cur['event_time']`
  - **Calls** `coerce`
  - **Returns** `(sorted(best.values(), key=lambda r: r['event_time']), rejects)`

<details>
<summary><code>lake/silver.py</code> (29 lines) &mdash; click to read the full file</summary>

```python
"""Bronze -> Silver: dedupe and coerce."""
from __future__ import annotations

SCHEMA = {"event_id": str, "device": str, "value": float, "event_time": int}


def coerce(rec: dict):
    out = dict(rec)
    for k, t in SCHEMA.items():
        if k not in rec:
            return None, f"missing field {k}"
        try:
            out[k] = t(rec[k])
        except (TypeError, ValueError):
            return None, f"bad type for {k}"
    return out, None


def to_silver(bronze: list[dict]):
    best, rejects = {}, []
    for rec in bronze:
        row, why = coerce(rec)
        if row is None:
            rejects.append({"record": rec, "reason": why})
            continue
        cur = best.get(row["event_id"])
        if cur is None or row["event_time"] > cur["event_time"]:
            best[row["event_id"]] = row
    return sorted(best.values(), key=lambda r: r["event_time"]), rejects
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

## Deploy the infrastructure

> **Read this first.** The commands below create real AWS resources in your account, and some of them cost money while they exist. `terraform plan` is free and changes nothing, so always run it and read it before `apply`. When you finish experimenting run `terraform destroy` (see [Clean up](#clean-up)).

### Terraform root: `terraform`

Files: `main.tf`, `versions.tf`. Providers: aws.

**Resources it creates and why each exists**

| Resource | Name | Purpose |
|---|---|---|
| `aws_s3_bucket` | `lake` | S3 bucket |
| `aws_s3_bucket_public_access_block` | `lake` | Blocks all public access to a bucket |
| `aws_kinesis_stream` | `events` | Kinesis data stream |
| `aws_glue_catalog_database` | `lake` | Glue Data Catalog database |
| `aws_athena_workgroup` | `analytics` | Athena workgroup (query settings and cost limits) |

**Step 1. Move into the folder and download the providers**

```bash
cd terraform
terraform init
```
`init` downloads the provider plugins and prepares the working directory. It is safe to run repeatedly.

**Step 2. Format and validate** (catches typos and wrong argument names without touching AWS)

```bash
terraform fmt -check
terraform validate
```
You should see `Success! The configuration is valid.`

**Step 3. (Optional) override variables.** Create `terraform.tfvars` next to the `.tf` files. It is git-ignored, so values stay private:

```hcl
# no variables to set
```
**Step 4. Preview the changes**

```bash
terraform plan -out tfplan
```
Read the list. `+` means create, `~` update in place, `-` destroy. On a first run you should see only `+` lines. If you see anything you do not understand, stop and ask before continuing.

**Step 5. Apply exactly the plan you reviewed**

```bash
terraform apply tfplan
```
**Step 6. Confirm the result**

```bash
terraform output
terraform state list
```
<details>
<summary><code>terraform/main.tf</code> (45 lines) &mdash; click to read the full file</summary>

```hcl
provider "aws" {
  region = "us-east-1"
}

data "aws_caller_identity" "me" {}

locals {
  layers = toset(["bronze", "silver", "gold"])
}

resource "aws_s3_bucket" "lake" {
  for_each = local.layers
  bucket   = "lakehouse-${each.key}-${data.aws_caller_identity.me.account_id}"
}

resource "aws_s3_bucket_public_access_block" "lake" {
  for_each                = local.layers
  bucket                  = aws_s3_bucket.lake[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_kinesis_stream" "events" {
  name             = "events"
  retention_period = 24
  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
}

resource "aws_glue_catalog_database" "lake" {
  name = "lakehouse"
}

resource "aws_athena_workgroup" "analytics" {
  name = "analytics"
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake["gold"].bucket}/athena-results/"
    }
  }
}
```

</details>

<details>
<summary><code>terraform/versions.tf</code> (9 lines) &mdash; click to read the full file</summary>

```hcl
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}
```

</details>

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_dedup_keeps_latest_and_rejects_bad_rows` | Dedup keeps latest and rejects bad rows. |
| `tests/test_core.py` | `test_detector_flags_spike_not_normal_noise` | Detector flags spike not normal noise. |
| `tests/test_core.py` | `test_no_flag_before_min_samples` | No flag before min samples. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers dedup, coercion, and anomaly detection on synthetic series.
- `terraform validate`.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (28 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q

  terraform:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with: { terraform_version: 1.9.8 }
      - run: terraform -chdir=terraform fmt -check -recursive
      - run: terraform -chdir=terraform init -backend=false -input=false
      - run: terraform -chdir=terraform validate
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Set your own values.** Put your region, domain names and sizing in `terraform.tfvars`; nothing account-specific is committed. Never commit state files or credentials.
4. **Change one resource at a time.** Edit a `.tf` file, run `terraform plan`, read the diff, apply, and commit. Small steps are easy to roll back.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Duplicate and late events | Silver keeps the highest `event_time` per `event_id` |
| Schema evolution | Unknown fields are preserved; type errors become rejects with a reason |
| Noisy alerts | Baseline needs a minimum sample count before flagging |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Error: No valid credential sources found` | AWS credentials missing or expired | `aws sso login` or `aws configure`, then `aws sts get-caller-identity` |
| `AccessDenied` during apply | The IAM identity lacks permission | Attach the permissions the failing service needs; the message names the action |
| `BucketAlreadyExists` / name taken | S3 and some other names are global | Add a unique suffix variable to the name |
| `Error acquiring the state lock` | A previous run was interrupted | Confirm nobody else is running, then `terraform force-unlock <ID>` |
| Plan wants to destroy something unexpectedly | Resource renamed or moved | Use `terraform state mv` or a `moved` block instead of recreating |
| Provider download fails (`PROTOCOL_ERROR`, timeout) | Flaky network | Re-run `terraform init`; set `TF_PLUGIN_CACHE_DIR` to cache providers |

## Clean up

Destroy cloud resources as soon as you finish so they stop costing money:

```bash
terraform destroy
```
Review the list, type `yes`, and wait. Afterwards check the AWS console (or `terraform state list`, which should be empty). Some resources such as KMS keys are scheduled for deletion after a waiting period; that is normal.

Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Terraform AWS provider docs](https://registry.terraform.io/providers/hashicorp/aws/latest/docs)
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [pytest documentation](https://docs.pytest.org/)
- [AWS documentation](https://docs.aws.amazon.com/)
- [OpenSearch documentation](https://opensearch.org/docs/latest/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

