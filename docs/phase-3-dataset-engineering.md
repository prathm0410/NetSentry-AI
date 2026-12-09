# Phase 3 — CIC-IDS2017 Dataset Engineering

## Objective

Acquire, inspect, clean, validate and split the CIC-IDS2017 dataset
to prepare reliable data for machine learning.

## Dataset

CIC-IDS2017 MachineLearningCSV.zip

Source files: 8 CSV files
Original columns: 79
Total records: 2,830,743

## Dataset Inspection

All eight CSV files were inspected.

- Consistent column names and ordering after trimming whitespace.
- Original label column identified.
- Class distribution inspected.
- Missing and infinite values audited.
- Duplicate records investigated.

## Data Cleaning

Script:
processing/transformations/clean_cic_ids2017.py

Operations:

1. Process CSV files in chunks.
2. Normalize column names.
3. Preserve original labels as source_label.
4. Create canonical normalized labels.
5. Convert feature columns to numeric values.
6. Replace positive and negative infinity with NaN.
7. Preserve source filename and original row number.
8. Preserve duplicate records and rare classes.
9. Generate a cleaning report.

Cleaned dataset:
data/processed/cic-ids2017/cleaned/

## Cleaning Validation

- Total rows: 2,830,743
- Consistent columns: 82
- Normalized classes: 15
- Missing feature values: 5,734
- Infinite feature values: 0
- Missing normalized labels: 0
- Missing original labels: 0

The 5,734 missing feature values consist of:
- 1,358 originally missing Flow Bytes/s values.
- 1,509 Flow Bytes/s infinite values converted to NaN.
- 2,867 Flow Packets/s infinite values converted to NaN.

No imputation was performed during cleaning.
Imputation must be fitted using training data only.

## Duplicate and Feature Conflict Audits

Duplicate audits identified:

- 256,479 repeated full-row occurrences within source files.
- 33,563 full-row hashes appearing across multiple files.
- 51,902 additional file appearances of those hashes.

Feature-level label conflict audit:

- Unique feature hashes: 2,521,664
- Conflicting feature groups: 698
- Exact feature tuple verification found no multiple tuples
  within the examined candidate hash buckets.

Conflicting groups were preserved rather than arbitrarily relabeled.

Hash-based audits use 64-bit fingerprints; theoretical hash
collisions remain a limitation.

## Leakage-Aware Dataset Splitting

Script:
processing/transformations/create_dataset_splits.py

Feature-identical records were assigned to the same partition
to reduce train/validation/test leakage.

Split strategy:
deterministic_greedy_by_descending_group_size

Target ratio:
- Training: 80%
- Validation: 10%
- Testing: 10%

## Final Split Results

Total rows: 2,830,743
Total feature groups: 2,521,664

Training:
- Rows: 2,264,588
- Groups: 2,020,297

Validation:
- Rows: 283,078
- Groups: 250,502

Testing:
- Rows: 283,077
- Groups: 250,865

Groups assigned across multiple partitions: 0

All 15 classes are present in all three partitions.

## Independent Validation

Script:
processing/validation/validate_dataset_splits.py

Checks passed:

- Total row count
- Schema consistency
- All expected classes present
- No cross-partition feature-group overlap
- All partitions nonempty

Independent validation confirmed:
Cross-partition overlapping feature groups: 0

## Important Limitations

Several classes are extremely rare.
For example, HEARTBLEED contains only 11 records in the
entire dataset. Evaluation metrics for rare classes must
therefore be interpreted cautiously.

Feature-group separation does not prove generalization to
unseen days, networks or attack campaigns.

## Outputs

- Cleaned CSV files
- Cleaning report
- Compressed train, validation and test datasets
- Group split manifest
- Split report
- Independent validation database

## Git Commit

90a852c — Complete Phase 3 dataset engineering and validation

## Outcome

The CIC-IDS2017 dataset has been cleaned, audited, split
and independently validated for downstream ML development.
