
import json
from pathlib import Path

from kafka import KafkaProducer
from kafka.serializer import Serializer


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "zeek-normalized"
    / "conn_normalized.jsonl"
)

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "zeek-conn"


class JSONSerializer(Serializer):
    """Serialize Python dictionaries into JSON bytes."""

    def serialize(self, topic, headers, value):
        if value is None:
            return None

        return json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8")

class UTF8Serializer(Serializer):
    """Serialize message keys into UTF-8 bytes."""

    def serialize(self, topic, headers, value):
        if value is None:
            return None
        return str(value).encode("utf-8")


def create_producer():
    """Create a connection to the Kafka broker."""

    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=JSONSerializer(),
        key_serializer=UTF8Serializer(),
        acks="all",
        retries=5
    )


def publish_events():
    """Read normalized Zeek events and publish them to Kafka."""

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Normalized input file not found: {INPUT_FILE}"
        )

    producer = create_producer()
    total_sent = 0

    try:
        with INPUT_FILE.open("r", encoding="utf-8") as file:

            for line_number, line in enumerate(file, start=1):

                if not line.strip():
                    continue

                event = json.loads(line)

                if not isinstance(event, dict):
                    raise ValueError(
                        f"Expected JSON object at line {line_number}"
                    )

                event_key = event.get("uid")

                future = producer.send(
                    KAFKA_TOPIC,
                    key=event_key,
                    value=event
                )

                metadata = future.get(timeout=10)
                total_sent += 1

                print(
                    f"Published event {total_sent} | "
                    f"Topic: {metadata.topic} | "
                    f"Partition: {metadata.partition} | "
                    f"Offset: {metadata.offset}"
                )

        producer.flush()

        print("\nPRODUCER SUMMARY")
        print("----------------")
        print(f"Total events published: {total_sent}")
        print(f"Kafka topic: {KAFKA_TOPIC}")

    finally:
        producer.close()


if __name__ == "__main__":
    publish_events()
