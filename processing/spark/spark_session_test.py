
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum


def main():
    # 1. Start Spark
    spark = (
        SparkSession.builder
        .appName("NetSentry-AI")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("\nSPARK SESSION STARTED")
    print("---------------------")
    print("Spark version:", spark.version)
    print("Application:", spark.sparkContext.appName)

    # 2. Sample network events
    events = [
        ("192.168.1.5", "8.8.8.8", "tcp", 1200),
        ("192.168.1.8", "8.8.4.4", "udp", 800),
        ("10.0.0.5", "172.16.0.4", "tcp", 95000),
        ("10.0.0.9", "192.168.1.2", "tcp", 2000),
    ]

    columns = [
        "source_ip",
        "destination_ip",
        "protocol",
        "original_bytes"
    ]

    # 3. Create DataFrame
    df = spark.createDataFrame(events, columns)

    print("\nNETWORK EVENTS")
    print("--------------")
    df.show()

    # 4. Inspect schema
    print("\nDATAFRAME SCHEMA")
    print("----------------")
    df.printSchema()

    # 5. Filter TCP events
    tcp_df = df.filter(col("protocol") == "tcp")

    print("\nTCP CONNECTIONS")
    print("---------------")
    tcp_df.show()

    # 6. Aggregate traffic by source IP
    traffic_df = (
        df.groupBy("source_ip")
        .agg(
            spark_sum("original_bytes").alias("total_bytes")
        )
    )

    print("\nTOTAL TRAFFIC BY SOURCE IP")
    print("--------------------------")
    traffic_df.show()

    # 7. Count records
    print("Total events:", df.count())
    print("TCP events:", tcp_df.count())

    spark.stop()
    print("\nSPARK SESSION STOPPED")


if __name__ == "__main__":
    main()
