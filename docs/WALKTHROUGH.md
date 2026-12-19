# Hands-on walkthrough: bronze/silver/gold lakehouse with a streaming anomaly detector

A **lakehouse** keeps raw data cheaply in object storage and refines it in layers: **bronze** (raw, as received), **silver** (cleaned, de-duplicated, typed) and **gold** (business-ready). This project implements the bronze-to-silver cleaning step and a real-time **anomaly detector** as small tested Python modules, plus the AWS storage, streaming and query layer.

Time: about 90 minutes. Python 3.11+ for the local part; Terraform 1.6+ and a lab AWS account for the cloud part.

---

## The architecture

```
devices -> Kinesis stream "events" -> (consumer) -> bronze S3 (raw)
bronze -> to_silver()  dedupe + coerce types + reject bad rows -> silver S3
silver -> aggregates -> gold S3 -> Athena (workgroup "analytics") over the Glue catalog
stream -> Detector.observe()  rolling z-score per device -> alert
```

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/Lakehouse-Data-Platform-Real-Time-Anomaly-Engine.git
cd Lakehouse-Data-Platform-Real-Time-Anomaly-Engine
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. Bronze to silver (`lake/silver.py`)

Raw data is messy: duplicates from at-least-once delivery, numbers sent as strings, missing fields. `to_silver(bronze)` returns `(clean_rows, rejects)`:

1. **Coerce** each record to the schema `event_id: str, device: str, value: float, event_time: int`. A missing field or an unconvertible value sends the record to **rejects** with a reason. Nothing is silently dropped.
2. **De-duplicate** by `event_id`, keeping the version with the **latest `event_time`** (late corrections win).
3. Sort by `event_time`.

Real run with four messy records:

```python
bronze = [
 {"event_id":"a","device":"d","value":"1.5","event_time":1},   # string number, older duplicate of "a"
 {"event_id":"a","device":"d","value":2,"event_time":5},       # newer version of "a"
 {"event_id":"b","device":"d","value":"x","event_time":2},     # not a number
 {"event_id":"c","device":"d","event_time":3},                 # no value
]
```

```text
silver  -> [{'event_id': 'a', 'device': 'd', 'value': 2.0, 'event_time': 5}]
rejects -> b: 'bad type for value'    c: 'missing field value'
```

Keep the rejects: they go to a quarantine location with the original record and reason, which is how you debug upstream producers (the Data-Quality-Quarantine project in this series builds that idea out).

## Step 3. The anomaly detector (`lake/anomaly.py`)

`Detector(window=50, min_samples=10, threshold=3.0)` keeps the last 50 readings **per key** (per device). For each new value it computes the window's mean and standard deviation and flags the value if it is more than 3 standard deviations from the mean (a **z-score** test). Design choices worth understanding:

- **No flags until `min_samples`** readings exist, because a mean of two numbers means nothing. Real run: values `1, 100, 1, 100` on a fresh detector gave `[False, False, False, False]`.
- **Anomalies do not enter the baseline**, so one spike cannot teach the detector that spikes are normal. Real run: 30 normal readings around 20 gave no flags; then `95.0` flagged `True`; the next normal `20.1` was `False` (baseline unharmed); and a second `95.0` was flagged again.
- **Zero variance** (a perfectly flat signal) falls back to "flag anything different": after five readings of `5`, a `6` is flagged and another `5` is not.

Limits to know: a z-score assumes roughly bell-shaped data and no trend or seasonality; it needs a time-of-day aware model for strongly cyclical signals. State is in memory, so a restart loses the baseline (in production, rebuild it from silver on start-up or keep it in a store).

## Step 4. The infrastructure (`terraform/main.tf`)

| Resource | Purpose |
|---|---|
| `aws_s3_bucket.lake` for `bronze`, `silver`, `gold` | One bucket per layer, named `lakehouse-<layer>-<account id>` so names are unique |
| `aws_s3_bucket_public_access_block.lake` | All four public-access blocks on, for every layer |
| `aws_kinesis_stream.events` | On-demand capacity stream, 24 h retention: the real-time ingest |
| `aws_glue_catalog_database.lake` | The `lakehouse` database in the Glue Data Catalog (table definitions go here) |
| `aws_athena_workgroup.analytics` | Athena workgroup that **enforces** its settings and writes query results to the gold bucket under `athena-results/` |

Not included (add them for production): bucket encryption with KMS, lifecycle rules to move bronze to cheaper storage, Glue crawlers or table definitions, the stream consumer that writes bronze, and the Lambda or Flink job that calls `Detector`.

```powershell
aws sso login
cd terraform
terraform init
terraform validate
terraform plan -out tfplan
terraform apply tfplan
```

## Step 5. Push data through it by hand

```powershell
aws kinesis put-record --stream-name events --partition-key d1 --cli-binary-format raw-in-base64-out `
  --data '{"event_id":"a","device":"d1","value":"21.5","event_time":1}'
aws s3 cp sample.json s3://lakehouse-bronze-<account id>/events/sample.json
```

Then run `to_silver` on the JSON you stored, write the clean rows to the silver bucket, create an Athena table over them in database `lakehouse`, and query:

```sql
SELECT device, avg(value) FROM lakehouse.silver_events GROUP BY device;
```

## Exercises

1. Make `Detector` use an exponentially weighted mean so it adapts to slow drift.
2. Add a `min_std` floor so near-flat signals do not flag tiny changes.
3. Add a Parquet writer for silver and partition by `date(event_time)`.
4. Write the consumer: a Lambda triggered by Kinesis that writes bronze and calls `Detector.observe`.
5. Add an SNS topic and publish when `observe` returns `True`.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Bucket name already exists | Name is global | Change the prefix (the account ID suffix normally makes it unique) |
| Athena `HIVE_` errors | Table schema does not match files | Recreate the table with the silver schema |
| Too many alerts | Threshold or window too tight | Raise `threshold`, raise `min_samples`, or use a seasonal model |
| `terraform destroy` fails | Buckets not empty | Empty the buckets, then destroy |

## Clean up

Empty all three buckets, then `terraform destroy`.
