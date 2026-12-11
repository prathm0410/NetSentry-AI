
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col,lit
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType
)

from transformations import (
    parse_kafka_events,
    validate_and_transform
)


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "zeek-conn"

CHECKPOINT_LOCATION = os.path.abspath(
    "data/processed/spark-checkpoints/kafka-zeek-validation-v1"
)
PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../..")
)

VALID_OUTPUT_DIR = os.path.join(
    PROJECT_ROOT,
    "data/processed/spark/valid"
)

REJECTED_OUTPUT_DIR = os.path.join(
    PROJECT_ROOT,
    "data/processed/spark/rejected"
)


def main():

    spark = (
        SparkSession.builder
        .appName("NetSentry-Kafka-Validation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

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

    # Process each Kafka micro-batch.
    def process_batch(batch_df, batch_id):

        print("\n" + "=" * 65)
        print(f"NETSENTRY PROCESSING BATCH: {batch_id}")
        print("=" * 65)

        # Parse Kafka messages.
        events_df = parse_kafka_events(batch_df, schema)

        # Validate and transform.
        valid_df, rejected_df = validate_and_transform(events_df)

        # Add batch ID for traceability.
        valid_output = valid_df.withColumn(
        "batch_id",
        lit(batch_id)
        )

        rejected_output = rejected_df.withColumn(
        "batch_id",
        lit(batch_id)
        )

        # Create a separate output directory for this batch.
        valid_batch_path = os.path.join(
            VALID_OUTPUT_DIR,
            f"batch_id={batch_id}"
        )

        rejected_batch_path = os.path.join(
            REJECTED_OUTPUT_DIR,
            f"batch_id={batch_id}"
        )

        # Persist valid events.
        valid_output.write \
            .mode("overwrite") \
            .json(valid_batch_path)

        # Persist rejected events.
        rejected_output.write \
            .mode("overwrite") \
            .json(rejected_batch_path)

        print("\nBATCH PERSISTENCE SUMMARY")
        print("-" * 65)
        print("Batch ID:", batch_id)
        print("Valid output:", valid_batch_path)
        print("Rejected output:", rejected_batch_path)
        print("Persistence status: SUCCESS")

    try:

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS
            )
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load()
        )

        raw_df = kafka_df.select(
            col("key").cast("string").alias("message_key"),
            col("value").cast("string").alias("json_value"),
            col("topic"),
            col("partition"),
            col("offset")
        )

        print("\nNETSENTRY KAFKA VALIDATION PIPELINE STARTED")
        print("--------------------------------------------")
        print("Topic:", KAFKA_TOPIC)
        print("Bootstrap server:", KAFKA_BOOTSTRAP_SERVERS)
        print("Checkpoint:", CHECKPOINT_LOCATION)

        query = (
            raw_df.writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", CHECKPOINT_LOCATION)
            .trigger(processingTime="5 seconds")
            .start()
        )

        query.awaitTermination()

    except KeyboardInterrupt:
        print("\nStreaming stopped by user.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
