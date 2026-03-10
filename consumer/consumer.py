import json
import logging
import os
import time

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("consumer")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "vehicle_sales"
KAFKA_GROUP_ID = "sales_consumer_group"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "salesdb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sales_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sales_pass")

# ---------------------------------------------------------------------------
# PostgreSQL connection (with retry)
# ---------------------------------------------------------------------------

INSERT_SQL = """
INSERT INTO vehicle_sales (sale_id, dealership_id, vin, sale_price, sale_timestamp)
VALUES (%(sale_id)s, %(dealership_id)s, %(vin)s, %(sale_price)s, %(sale_timestamp)s)
ON CONFLICT (sale_id) DO NOTHING;
"""


def create_db_connection(retries: int = 10, delay: int = 5) -> psycopg2.extensions.connection:
    """Open a PostgreSQL connection with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                dbname=POSTGRES_DB,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
            )
            conn.autocommit = False
            logger.info("Connected to PostgreSQL at %s:%s/%s", POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB)
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning(
                "PostgreSQL not available (attempt %d/%d): %s. Retrying in %ds...",
                attempt, retries, exc, delay,
            )
            time.sleep(delay)

    raise RuntimeError("Could not connect to PostgreSQL after multiple retries.")


# ---------------------------------------------------------------------------
# Kafka consumer (with retry)
# ---------------------------------------------------------------------------

def create_kafka_consumer(retries: int = 10, delay: int = 5) -> KafkaConsumer:
    """Create a KafkaConsumer with retry logic for startup resilience."""
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            logger.info(
                "Kafka consumer connected. Subscribed to topic '%s' (group: %s)",
                KAFKA_TOPIC, KAFKA_GROUP_ID,
            )
            return consumer
        except NoBrokersAvailable:
            logger.warning(
                "Kafka not available (attempt %d/%d). Retrying in %ds...",
                attempt, retries, delay,
            )
            time.sleep(delay)

    raise RuntimeError("Could not connect to Kafka after multiple retries.")


# ---------------------------------------------------------------------------
# Event processing
# ---------------------------------------------------------------------------

def insert_sale(cursor, event: dict) -> bool:
    """
    Insert a sale record into PostgreSQL.
    Returns True if a row was inserted, False if it was a duplicate (skipped).
    """
    cursor.execute(INSERT_SQL, {
        "sale_id": event["sale_id"],
        "dealership_id": event["dealership_id"],
        "vin": event["vin"],
        "sale_price": event["sale_price"],
        "sale_timestamp": event["sale_timestamp"],
    })
    return cursor.rowcount > 0


def process_message(conn, message) -> None:
    """Process a single Kafka message: deserialize, validate, and persist."""
    event = message.value
    logger.info(
        "Received message: topic=%s partition=%d offset=%d sale_id=%s",
        message.topic, message.partition, message.offset,
        event.get("sale_id", "UNKNOWN"),
    )

    required_fields = {"sale_id", "dealership_id", "vin", "sale_price", "sale_timestamp"}
    missing = required_fields - event.keys()
    if missing:
        logger.error("Skipping malformed event (missing fields: %s): %s", missing, event)
        return

    try:
        with conn.cursor() as cursor:
            inserted = insert_sale(cursor, event)
            conn.commit()

        if inserted:
            logger.info(
                "Inserted sale into DB: sale_id=%s vin=%s dealership_id=%s price=%.2f",
                event["sale_id"], event["vin"], event["dealership_id"], event["sale_price"],
            )
        else:
            logger.info("Duplicate event skipped: sale_id=%s", event["sale_id"])

    except psycopg2.Error as exc:
        conn.rollback()
        logger.error(
            "Database error for sale_id=%s: %s",
            event.get("sale_id"), exc,
        )


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def run() -> None:
    db_conn = create_db_connection()
    kafka_consumer = create_kafka_consumer()

    logger.info("Consumer is running. Waiting for messages...")

    try:
        for message in kafka_consumer:
            try:
                process_message(db_conn, message)
            except Exception as exc:  # noqa: BLE001
                logger.error("Unexpected error processing message: %s", exc, exc_info=True)
                # Attempt to reset the connection if it was lost
                try:
                    db_conn.close()
                except Exception:
                    pass
                db_conn = create_db_connection()
    except KeyboardInterrupt:
        logger.info("Consumer shutdown requested.")
    finally:
        kafka_consumer.close()
        db_conn.close()
        logger.info("Consumer stopped cleanly.")


if __name__ == "__main__":
    run()
