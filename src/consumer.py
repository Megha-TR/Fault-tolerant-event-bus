import json
import signal
import sys
from typing import List

from confluent_kafka import Consumer, KafkaException

from common.config import get_env


def main() -> None:
    bootstrap = get_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = get_env("KAFKA_TOPIC", "events")
    group_id = get_env("KAFKA_CONSUMER_GROUP", "havells-consumer-group")
    security_protocol = get_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "security.protocol": security_protocol,
            "client.id": "havells-consumer",
        }
    )

    running = True

    def handle_sigint(_sig, _frame):
        nonlocal running
        running = False
        print("Stopping consumer...")

    signal.signal(signal.SIGINT, handle_sigint)
    signal.signal(signal.SIGTERM, handle_sigint)

    topics: List[str] = [topic]
    consumer.subscribe(topics)
    print(f"Subscribed to {topics}")

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            try:
                value = json.loads(msg.value().decode("utf-8"))
            except Exception:
                value = msg.value().decode("utf-8")
            print(
                f"Consumed from {msg.topic()}[{msg.partition()}]@{msg.offset()}: {value}"
            )
    finally:
        consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)


