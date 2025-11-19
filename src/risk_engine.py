from __future__ import annotations

import json
import signal
import sys
import uuid
from datetime import datetime
from typing import Any, Dict

from confluent_kafka import Consumer, KafkaError, KafkaException
from sqlalchemy import Column, DateTime, Numeric, String, create_engine
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase, Session

BROKER_ADDRESS = "localhost:9092"
TOPIC_NAME = "transactions"
GROUP_ID = "risk-group"

DB_USER = "ledger_admin"
DB_PASSWORD = "ledger_admin_password"
DB_HOST = "localhost"
DB_PORT = 5433
DB_NAME = "financial_ledger"

FRAUD_THRESHOLD = 3_000.0
SEVERE_FRAUD_THRESHOLD = 50_000.0


class Base(DeclarativeBase):
    """Base declarative class for SQLAlchemy models."""


class SuspiciousTransaction(Base):
    """ORM model for the suspicious_transactions table."""

    __tablename__ = "suspicious_transactions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, nullable=False)
    account_id = Column(String, nullable=False)
    amount = Column(Numeric(precision=18, scale=4), nullable=False)
    currency = Column(String(length=3), nullable=False)
    reason = Column(String, nullable=False)
    timestamp = Column(DateTime, nullable=False)


def create_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": BROKER_ADDRESS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )


def create_session() -> Session:
    engine = create_engine(
        f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
        echo=False,
        future=True,
    )
    Base.metadata.create_all(engine)
    return Session(engine)


def is_fraudulent(amount: float) -> bool:
    return amount > FRAUD_THRESHOLD or amount > SEVERE_FRAUD_THRESHOLD


def process_message(payload: Dict[str, Any], session: Session) -> None:
    amount = float(payload.get("amount", 0))
    if not is_fraudulent(amount):
        return

    account_id = payload.get("account_id", "unknown")
    reason = "amount_over_threshold"

    print(f"🚨 FRAUD DETECTED: User {account_id} sent ${amount:.2f}")

    try:
        record_id = uuid.UUID(str(payload.get("transaction_id")))
    except (ValueError, TypeError):
        record_id = uuid.uuid4()

    timestamp_raw = payload.get("timestamp")
    try:
        event_ts = datetime.fromisoformat(timestamp_raw)
    except (TypeError, ValueError):
        event_ts = datetime.utcnow()

    record = SuspiciousTransaction(
        id=record_id,
        account_id=account_id,
        amount=amount,
        currency=payload.get("currency", "USD"),
        reason=reason,
        timestamp=event_ts,
    )
    session.merge(record)
    session.commit()


def main() -> None:
    consumer = create_consumer()
    session = create_session()
    consumer.subscribe([TOPIC_NAME])

    def _shutdown(signum: int, frame: Any) -> None:  # type: ignore[unused-argument]
        print("\nShutting down risk engine...")
        consumer.close()
        session.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())

        try:
            payload = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            print(f"[WARN] Failed to parse message: {exc}", file=sys.stderr)
            continue

        try:
            process_message(payload, session)
        except Exception as exc:  # pylint: disable=broad-except
            session.rollback()
            print(f"[ERROR] Processing failed: {exc}", file=sys.stderr)


if __name__ == "__main__":
    main()

