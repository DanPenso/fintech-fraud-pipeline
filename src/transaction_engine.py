from __future__ import annotations

import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from confluent_kafka import Producer
from faker import Faker


TOPIC_NAME = "transactions"
BROKER_ADDRESS = "localhost:9092"
FRAUD_PROBABILITY = 0.05
NORMAL_MIN_AMOUNT = 10.0
NORMAL_MAX_AMOUNT = 1_000.0
FRAUD_MIN_AMOUNT = 50_000.01
LOG_INTERVAL_SECONDS = 0.5

faker = Faker()


def delivery_report(err: Any, msg: Any) -> None:
    """Kafka callback fired upon delivery success/failure."""
    if err is not None:
        print(f"[ERROR] Delivery failed for {msg.key()}: {err}", file=sys.stderr)


def create_producer() -> Producer:
    """Instantiate a Kafka producer with sane defaults."""
    return Producer(
        {
            "bootstrap.servers": BROKER_ADDRESS,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "batch.num.messages": 10_000,
        }
    )


def build_transaction() -> Dict[str, Any]:
    """Create a single fake transaction payload."""
    is_fraud = random.random() < FRAUD_PROBABILITY
    if is_fraud:
        amount = random.uniform(FRAUD_MIN_AMOUNT, FRAUD_MIN_AMOUNT * 1.25)
    else:
        amount = random.uniform(NORMAL_MIN_AMOUNT, NORMAL_MAX_AMOUNT)

    payload = {
        "transaction_id": str(uuid.uuid4()),
        "account_id": f"user_{faker.random_int(min=1, max=100)}",
        "amount": round(amount, 2),
        "currency": random.choice(["USD", "GBP", "EUR"]),
        "timestamp": datetime.now(tz=timezone.utc).isoformat(),
    }
    return payload


def main() -> None:
    producer = create_producer()

    def _shutdown(signum: int, frame: Any) -> None:  # type: ignore[unused-argument]
        print("\nShutting down transaction engine...")
        producer.flush(5.0)
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    while True:
        payload = build_transaction()
        producer.produce(
            topic=TOPIC_NAME,
            key=payload["account_id"],
            value=json.dumps(payload),
            callback=delivery_report,
        )
        producer.poll(0)

        amount_display = f"${payload['amount']:.2f}"
        print(f"Sent {amount_display} to {payload['account_id']} ({payload['currency']})")
        time.sleep(LOG_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()

