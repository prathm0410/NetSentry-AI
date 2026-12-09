

import json

from kafka import KafkaConsumer


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "zeek-conn"
CONSUMER_GROUP = "netsentry-debug-consumer-v1"


def process_event(event):
    """Validate and process one Zeek event."""

    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")

    required_fields = [
        "uid",
        "source_ip",
        "destination_ip",
        "protocol"
    ]

    missing_fields = [
        field for field in required_fields
        if field not in event
    ]

    if missing_fields:
        raise ValueError(
            f"Missing required fields: {missing_fields}"
        )

    print("Event data:")
    print(json.dumps(event, indent=4))


def consume_events():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )

    total_received = 0

    try:
        print(f"Listening to topic: {KAFKA_TOPIC}")
        print("Consumer is running. Press Ctrl+C to stop.\n")

        for message in consumer:

            try:
                event = json.loads(
                    message.value.decode("utf-8")
                )

                message_key = (
                    message.key.decode("utf-8")
                    if message.key
                    else None
                )

                process_event(event)

                # Commit only after successful processing.
                consumer.commit()

                total_received += 1

                print(f"\nSuccessfully processed event: {total_received}")
                print(f"Topic: {message.topic}")
                print(f"Partition: {message.partition}")
                print(f"Offset: {message.offset}")
                print(f"Message key: {message_key}")
                print("Offset committed.")
                print("-" * 60)

            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
                print(f"Message processing failed: {error}")
                print("Offset NOT committed.")

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")

    finally:
        consumer.close()

        print("\nCONSUMER SUMMARY")
        print("----------------")
        print(f"Total events processed: {total_received}")


if __name__ == "__main__":
    consume_events()
