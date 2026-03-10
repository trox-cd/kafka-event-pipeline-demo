import logging

from fastapi import APIRouter, HTTPException
from kafka.errors import KafkaError

import config
import kafka_producer
from models import SaleEvent

logger = logging.getLogger("api.sales")
router = APIRouter()


@router.post("/sales", status_code=202)
def ingest_sale(event: SaleEvent):
    """
    Accept a vehicle sale event, validate it, and publish it to the
    'vehicle_sales' Kafka topic.
    """
    logger.info(
        "Received sale event: sale_id=%s dealership_id=%s vin=%s",
        event.sale_id, event.dealership_id, event.vin,
    )

    payload = event.model_dump()
    payload["sale_timestamp"] = event.sale_timestamp.isoformat()

    try:
        future = kafka_producer.producer.send(config.KAFKA_TOPIC, value=payload)
        record_metadata = future.get(timeout=10)
        logger.info(
            "Published to Kafka: topic=%s partition=%d offset=%d sale_id=%s",
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
            event.sale_id,
        )
    except KafkaError as exc:
        logger.error("Failed to publish sale_id=%s to Kafka: %s", event.sale_id, exc)
        raise HTTPException(
            status_code=503,
            detail="Failed to publish event to Kafka. Please try again.",
        ) from exc

    return {
        "status": "accepted",
        "sale_id": event.sale_id,
        "topic": config.KAFKA_TOPIC,
    }
