import json
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict

from confluent_kafka import Producer

from common.config import get_env


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


def build_event(counter: int) -> Dict[str, Any]:
    return {
        "event_id": counter,
        "event_type": "demo_event",
        "payload": {"message": f"hello-{counter}"},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    bootstrap = get_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = get_env("KAFKA_TOPIC", "events")
    security_protocol = get_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "security.protocol": security_protocol,
            "client.id": "havells-producer",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 10,
            "batch.num.messages": 10000,
        }
    )

    running = True

    def handle_sigint(_sig, _frame):
        nonlocal running
        running = False
        print("Stopping producer...")

    signal.signal(signal.SIGINT, handle_sigint)
    signal.signal(signal.SIGTERM, handle_sigint)

    counter = 0
    try:
        while running:
            event = build_event(counter)
            payload = json.dumps(event)
            producer.produce(topic, value=payload, callback=delivery_report)
            producer.poll(0)
            counter += 1
            time.sleep(0.5)
    finally:
        producer.flush(10)
        print("Producer flushed and exited.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)


