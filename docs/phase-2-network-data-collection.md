# Phase 2 — Network Data Collection

## Objective
Collect network traffic data and convert Zeek connection logs
into a normalized JSONL format suitable for downstream processing.

## Technology

- Zeek 9.0.1
- Docker
- PCAP
- Python
- JSON Lines (JSONL)

## Input Data

A sample PCAP file was acquired from Wireshark SampleCaptures.

Location:
data/raw/pcap/sample.pcap

## Network Analysis

Zeek was executed inside Docker to analyze the PCAP file.

The pipeline generated connection logs containing fields such as:

- Timestamp
- Connection UID
- Source and destination IP
- Source and destination port or ICMP type/code
- Protocol
- Duration
- Original and response bytes
- Connection state

## JSON Log Generation

Zeek JSON logging was enabled to generate machine-readable
connection events.

Output:
data/processed/zeek-json/conn.log

## Normalization

Script:
ingestion/zeek/parse_conn_json.py

The parser performs:

1. JSONL input reading.
2. JSON parsing.
3. Required-field validation.
4. IP address validation.
5. Timestamp conversion to UTC ISO 8601.
6. Field renaming into a consistent schema.
7. Valid and rejected event separation.

## Output

Normalized events:
data/processed/zeek-normalized/conn_normalized.jsonl

Rejected events:
data/rejected/conn_rejected.jsonl

## Smoke Test Results

- Total records: 1
- Valid records: 1
- Rejected records: 0

## Important Considerations

The initial validation used one sample event.
It demonstrates that the parsing pipeline works for the sample,
but does not establish high-volume processing reliability.

The normalized schema preserves ICMP type/code separately
from conventional transport-layer port semantics.

## Outcome

A working PCAP-to-Zeek-to-normalized-JSONL ingestion pipeline
was established.
