"""
ingestion/kafka_producer.py

Kafka producer for streaming ingested events into pipeline topics.
Supports serialization, partitioning strategy, and delivery guarantees.
"""

import json
import logging
import hashlib
from datetime import datetime, timezone
from typing import Any, Callable

from kafka import KafkaProducer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


class PipelineKafkaProducer:
    """
    Wraps KafkaProducer with:
    - JSON serialization with schema envelope
    - Custom partitioning by entity key
    - Delivery callbacks with dead-letter routing
    - Graceful shutdown
    """

    TOPIC_MAP = {
        "orders": "pipeline.orders.raw",
        "users": "pipeline.users.raw",
        "events": "pipeline.events.raw",
        "products": "pipeline.products.raw",
    }

    def __init__(
        self,
        bootstrap_servers: list[str],
        client_id: str = "data-pipeline-producer",
        compression: str = "gzip",
        acks: str = "all",
    ):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            compression_type=compression,
            acks=acks,
            retries=5,
            max_in_flight_requests_per_connection=1,  # Preserve ordering
            enable_idempotence=True,
        )
        self._failed_records: list[dict] = []

    def _build_envelope(self, dataset: str, record: dict) -> dict:
        """Wrap record in a schema-versioned envelope."""
        return {
            "schema_version": "1.0",
            "dataset": dataset,
            "produced_at": datetime.now(timezone.utc).isoformat(),
            "payload": record,
        }

    def _partition_key(self, record: dict, key_field: str | None) -> str | None:
        """Derive a partition key from a record field."""
        if not key_field:
            return None
        val = record.get(key_field)
        return str(val) if val is not None else None

    def _on_send_success(self, metadata, record_id: str):
        logger.debug(
            "Delivered record %s → topic=%s partition=%d offset=%d",
            record_id, metadata.topic, metadata.partition, metadata.offset,
        )

    def _on_send_error(self, exc, record: dict, topic: str):
        logger.error("Failed to deliver record to %s: %s", topic, exc)
        self._failed_records.append({"topic": topic, "record": record, "error": str(exc)})

    def publish(
        self,
        dataset: str,
        records: list[dict],
        key_field: str | None = "id",
        on_success: Callable | None = None,
    ) -> int:
        """
        Publish a batch of records to the appropriate Kafka topic.

        Args:
            dataset: Logical dataset name (maps to a Kafka topic).
            records: List of record dicts.
            key_field: Field to use as the Kafka partition key.
            on_success: Optional callback per successful delivery.

        Returns:
            Number of records successfully queued.
        """
        topic = self.TOPIC_MAP.get(dataset)
        if not topic:
            raise ValueError(
                f"Unknown dataset '{dataset}'. "
                f"Available: {list(self.TOPIC_MAP.keys())}"
            )

        queued = 0
        for record in records:
            envelope = self._build_envelope(dataset, record)
            key = self._partition_key(record, key_field)
            record_id = hashlib.md5(
                json.dumps(record, sort_keys=True, default=str).encode()
            ).hexdigest()[:8]

            (
                self.producer.send(topic, value=envelope, key=key)
                .add_callback(self._on_send_success, record_id=record_id)
                .add_errback(self._on_send_error, record=record, topic=topic)
            )
            queued += 1

        self.producer.flush()
        logger.info("Published %d records to topic=%s", queued, topic)
        return queued

    def failed_count(self) -> int:
        return len(self._failed_records)

    def close(self):
        self.producer.flush()
        self.producer.close()
        logger.info("Kafka producer closed.")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
