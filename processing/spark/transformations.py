from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import (
    col,
    coalesce,
    concat_ws,
    from_json,
    lit,
    lower,
    timestamp_seconds,
    trim,
    when
)


REQUIRED_FIELDS = [
    "ts_epoch",
    "uid",
    "source_ip",
    "destination_ip",
    "protocol"
]


def parse_kafka_events(raw_df: DataFrame, schema) -> DataFrame:
    """Convert Kafka JSON messages into structured Zeek events."""

    # Add a field to capture malformed JSON records.
    schema_with_corrupt_record = StructType(
        schema.fields + [
            StructField("_corrupt_record", StringType(), True)
        ]
    )

    parsed_df = raw_df.withColumn(
        "event",
        from_json(
            col("json_value"),
            schema_with_corrupt_record,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    )

    return (
        parsed_df.select(
            "message_key",
            "topic",
            "partition",
            "offset",
            "json_value",
            (
                col("json_value").isNull() |
                col("event._corrupt_record").isNotNull()
            ).alias("json_parse_failed"),
            "event.*"
        )
        .drop("_corrupt_record")
    )


def validate_and_transform(events_df: DataFrame):
    """Separate valid and rejected events and transform valid records."""

    errors = []

    # 1. Detect malformed JSON.
    errors.append(
        when(
            col("json_parse_failed"),
            lit("malformed_json")
        )
    )

    # 2. Check required fields only when JSON parsing succeeded.
    for field in REQUIRED_FIELDS:
        errors.append(
            when(
                (~col("json_parse_failed")) &
                (
                    col(field).isNull() |
                    (trim(col(field).cast("string")) == "")
                ),
                lit(f"missing_or_empty_{field}")
            )
        )

    # 3. Reject negative numeric values when present.
    numeric_fields = [
        "duration_seconds",
        "original_bytes",
        "response_bytes",
        "source_port_or_type",
        "destination_port_or_code"
    ]

    for field in numeric_fields:
        errors.append(
            when(
                col(field) < 0,
                lit(f"negative_{field}")
            )
        )

    # 4. Build validation error string.
    checked_df = events_df.withColumn(
        "validation_errors",
        concat_ws("|", *errors)
    )

    valid_df = checked_df.filter(
        col("validation_errors") == ""
    )

    rejected_df = checked_df.filter(
        col("validation_errors") != ""
    )

    # 5. Normalize and engineer features.
    valid_df = (
        valid_df
        .withColumn(
            "protocol",
            lower(trim(col("protocol")))
        )
        .withColumn(
            "total_bytes",
            when(
                col("original_bytes").isNull() &
                col("response_bytes").isNull(),
                lit(None).cast("long")
            ).otherwise(
                coalesce(col("original_bytes"), lit(0).cast("long")) +
                coalesce(col("response_bytes"), lit(0).cast("long"))
            )
        )
        .withColumn(
            "event_timestamp",
            timestamp_seconds(col("ts_epoch"))
        )
        .withColumn(
            "bytes_per_second",
            when(
                (col("duration_seconds") > 0) &
                col("total_bytes").isNotNull(),
                col("total_bytes") / col("duration_seconds")
            )
        )
    )

    return valid_df, rejected_df
