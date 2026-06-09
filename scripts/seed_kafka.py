#!/usr/bin/env python3
"""Seed Kafka with 1M synthetic events for testing."""
import os
import random
import time
import uuid

import structlog
from confluent_kafka import Producer

from ingestion.arrow_serializer import serialize_batch

structlog.configure(
    processors=[
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.dev.ConsoleRenderer(),
    ]
)
log = structlog.get_logger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "event-logs")
TOTAL_EVENTS = 1_000_000
BATCH_SIZE = 1000
ACTIONS = ["click", "view", "purchase", "search", "logout", "login", "scroll"]


def make_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": int(time.time() * 1000) - random.randint(0, 86_400_000),
        "user_id": f"user_{random.randint(1, 10_000)}",
        "action": random.choice(ACTIONS),
        "payload": os.urandom(random.randint(64, 512)),
        "session_id": str(uuid.uuid4()),
        "metadata": {
            "platform": random.choice(["ios", "android", "web"]),
            "version": f"1.{random.randint(0, 9)}.{random.randint(0, 9)}",
        },
    }


def main() -> None:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    log.info("seeding_start", total=TOTAL_EVENTS, batch_size=BATCH_SIZE)

    t0 = time.perf_counter()
    sent = 0
    errors = 0

    def ack(err, msg):
        nonlocal errors
        if err:
            errors += 1
            log.warning("produce_error", error=str(err))

    for batch_start in range(0, TOTAL_EVENTS, BATCH_SIZE):
        batch = [make_event() for _ in range(min(BATCH_SIZE, TOTAL_EVENTS - batch_start))]
        serialized = serialize_batch(batch)
        producer.produce(topic=KAFKA_TOPIC, value=serialized, callback=ack)
        sent += len(batch)

        if sent % 100_000 == 0:
            producer.flush()
            elapsed = time.perf_counter() - t0
            log.info("seed_progress", sent=sent, elapsed_s=round(elapsed, 1), errors=errors)

    producer.flush()
    elapsed = time.perf_counter() - t0
    log.info("seed_complete", sent=sent, elapsed_s=round(elapsed, 1), errors=errors, rate=round(sent / elapsed))


if __name__ == "__main__":
    main()
