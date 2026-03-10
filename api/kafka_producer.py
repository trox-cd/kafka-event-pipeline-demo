import json
import logging
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import config

logger = logging.getLogger("api.kafka_producer")


def create_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    """Create a KafkaProducer with retry logic for startup resilience."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",           # wait for all in-sync replicas
                retries=5,            # internal kafka-python retries
                retry_backoff_ms=500,
            )
            logger.info("Connected to Kafka at %s", config.KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            logger.warning(
                "Kafka not available (attempt %d/%d). Retrying in %ds...",
                attempt, retries, delay,
            )
            time.sleep(delay)

    raise RuntimeError("Could not connect to Kafka after multiple retries.")


# Module-level singleton — initialised once at import time.
producer: KafkaProducer = create_producer()
