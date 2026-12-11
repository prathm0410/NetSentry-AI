# Phase 5 — PySpark Data Processing

## Objective

Integrate Apache Spark with the NetSentry AI Kafka pipeline to process
normalized Zeek connection events, validate incoming records, engineer
network traffic features, and persist valid and rejected events.

## Technology

- Apache Spark 4.0.1
- PySpark
- Spark Structured Streaming
- Kafka 4.4.0
- Spark SQL Kafka connector 4.0.1
- Python 3.12

## Implementation

### 1. Spark environment

Created and verified a local Spark session.

The Spark session test demonstrates:
- DataFrame creation and schema inspection.
- Filtering TCP connections.
- Aggregating traffic by source IP.
- Counting network events.

### 2. Batch processing

Implemented `zeek_batch_processing.py` to read normalized Zeek
JSONL records using an explicit PySpark schema.

The batch workflow:
- Reads normalized connection records.
- Displays records and their schema.
- Counts input events.
- Identifies records with missing required fields.
- Aggregates connection counts and original bytes by protocol.
- Filters connections with at least 1,000 original bytes.

### 3. Kafka Structured Streaming

Implemented `kafka_streaming.py` to consume events from:

- Kafka topic: `zeek-conn`
- Bootstrap server: `localhost:9092`
- Processing trigger: 5 seconds
- Processing method: `foreachBatch`

Kafka message keys, values, topic, partition, and offset are retained
for processing and traceability.

The pipeline uses a persistent checkpoint at:

`data/processed/spark-checkpoints/kafka-zeek-validation-v1`

The checkpoint allows Spark to resume from previously committed
streaming progress. `startingOffsets=earliest` applies when a new
checkpoint is initialized; an existing checkpoint controls resumption.

### 4. Transformations and validation

Implemented reusable transformations in `transformations.py`.

The processing workflow:
- Parses Kafka JSON messages using an explicit schema.
- Detects malformed JSON using Spark's corrupt-record handling.
- Validates required fields:
  - `ts_epoch`
  - `uid`
  - `source_ip`
  - `destination_ip`
  - `protocol`
- Rejects negative values in configured numeric fields.
- Separates valid and rejected records.
- Normalizes protocol names to lowercase.
- Calculates total bytes from original and response bytes.
- Derives event timestamps from epoch timestamps in UTC.
- Calculates bytes per second when duration is positive and byte
  information is available.

Validation errors are retained in `validation_errors`, with multiple
errors separated by `|`.

### 5. Persistent output

Each processed micro-batch writes two JSON output datasets:

Valid records:

`data/processed/spark/valid/batch_id=<batch_id>/`

Rejected records:

`data/processed/spark/rejected/batch_id=<batch_id>/`

Each output record includes its `batch_id`. Kafka metadata, including
partition and offset, is also retained.

Spark writes output directories containing part files and completion
metadata; these are not single JSON files.

## Verification

The following behaviors were tested:

| Test | Result |
|---|---|
| Spark session initialization | Passed |
| Normalized Zeek batch processing | Passed |
| Kafka Structured Streaming ingestion | Passed |
| Live Kafka event processing | Passed |
| Protocol normalization | Passed |
| Total-byte calculation | Passed |
| Bytes-per-second calculation | Passed |
| Valid event persistence | Passed |
| Rejected event persistence | Passed |
| Missing required field detection | Passed |
| Malformed JSON detection | Passed |
| Batch ID and Kafka offset traceability | Passed |

Representative validation tests:

- `PERSIST-TEST-001`: valid event persisted with 5,000 total bytes
  and 1,250 bytes per second.
- `BAD-JSON-003`: rejected with `malformed_json`.
- `BAD-MISSING-IP-003`: rejected with `missing_or_empty_source_ip`.

## Known limitations

- The current Kafka deployment is a single-broker development setup.
- Output is currently persisted as local JSON, not MinIO or Parquet.
- The valid and rejected output writes are sequential and are not
  atomic as a pair.
- A failure during output persistence requires careful recovery and
  reconciliation.
- Validation currently focuses on required fields and configured
  negative numeric values; it is not exhaustive IP or schema validation.
- Duplicate Kafka messages are not deduplicated by event UID.
- A dead-letter topic and production-grade failure recovery are
  future hardening tasks.

## Completion

Phase 5 implementation and the documented functional tests are
complete.

The next phase is Phase 6 — Data Lake and Warehouse, which will
introduce MinIO, Parquet storage, and PostgreSQL.
