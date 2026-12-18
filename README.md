# Lakehouse Data Platform & Real-Time Anomaly Engine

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

```bash
pip install -r requirements-dev.txt && python -m pytest
cd terraform && terraform init -backend=false && terraform validate
```

## How to prove it works

- `pytest` covers dedup, coercion, and anomaly detection on synthetic series.
- `terraform validate`.

## Layout

```
src dirs   lake
terraform/  infrastructure
tests/      unit tests
```

## License

MIT
