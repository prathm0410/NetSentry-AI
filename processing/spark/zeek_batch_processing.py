
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType
)
from pyspark.sql.functions import col, count, sum as spark_sum


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "zeek-normalized"
    / "conn_normalized.jsonl"
)


def main():

    if not INPUT_FILE.exists():
        raise FileNotFoundError(INPUT_FILE)

    spark = (
        SparkSession.builder
        .appName("NetSentry-Zeek-Batch-Processing")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # Define an explicit schema for Zeek events.
    schema = StructType([
        StructField("ts_epoch", DoubleType(), True),
        StructField("ts_datetime_utc", StringType(), True),
        StructField("uid", StringType(), True),
        StructField("source_ip", StringType(), True),
        StructField("source_port_or_type", IntegerType(), True),
        StructField("destination_ip", StringType(), True),
        StructField("destination_port_or_code", IntegerType(), True),
        StructField("protocol", StringType(), True),
        StructField("service", StringType(), True),
        StructField("duration_seconds", DoubleType(), True),
        StructField("original_bytes", LongType(), True),
        StructField("response_bytes", LongType(), True),
        StructField("connection_state", StringType(), True)
    ])

    try:
        # Read normalized JSONL using Spark.
        df = (
            spark.read
            .schema(schema)
            .json(str(INPUT_FILE))
        )

        print("\nREAL ZEEK EVENTS")
        print("----------------")
        df.show(truncate=False)

        print("\nDATAFRAME SCHEMA")
        print("----------------")
        df.printSchema()

        # Basic record statistics.
        print("\nRECORD COUNT")
        print("------------")
        print("Total events:", df.count())

        # Find incomplete records.
        required_columns = [
            "uid",
            "source_ip",
            "destination_ip",
            "protocol"
        ]

        invalid_df = df.filter(
            sum(
                col(column).isNull().cast("int")
                for column in required_columns
            ) > 0
        )

        print("Records missing required fields:", invalid_df.count())

        # Traffic summary by protocol.
        protocol_summary = (
            df.groupBy("protocol")
            .agg(
                count("*").alias("total_connections"),
                spark_sum("original_bytes").alias("total_original_bytes")
            )
        )

        print("\nPROTOCOL SUMMARY")
        print("----------------")
        protocol_summary.show()

        # Identify higher-volume connections.
        print("\nCONNECTIONS WITH AT LEAST 1000 ORIGINAL BYTES")
        print("---------------------------------------------")

        df.filter(
            col("original_bytes") >= 1000
        ).select(
            "source_ip",
            "destination_ip",
            "protocol",
            "original_bytes"
        ).show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
