from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any

from sqlalchemy.engine import Engine

from app.common.broker import RabbitMQBroker
from app.common.config import Settings
from app.common.database import fetch_dead_letters, insert_dead_letter, insert_processed_event, initialize_schema

logger = logging.getLogger(__name__)


@dataclass
class MessageRepository:
    engine: Engine

    def initialize(self) -> None:
        initialize_schema(self.engine)

    def save_processed_event(self, message_id: str, event_type: str, payload: dict[str, Any]) -> bool:
        return insert_processed_event(self.engine, message_id, event_type, payload)

    def save_dead_letter(self, message_id: str | None, payload: Any, error_message: str) -> None:
        insert_dead_letter(self.engine, message_id, payload, error_message)

    def list_dead_letters(self) -> list[dict[str, Any]]:
        return fetch_dead_letters(self.engine)


@dataclass
class MessageProcessor:
    repository: MessageRepository
    retry_count: int = 3
    retry_backoff_base_seconds: int = 1
    sleep_fn: Any = time.sleep

    def process(self, envelope: dict[str, Any]) -> str:
        message_id = envelope.get("message_id")
        payload = envelope.get("data")

        if not isinstance(payload, dict):
            raise ValueError("Envelope data must be an object")

        event_type = payload.get("event_type")
        if not message_id or not isinstance(event_type, str):
            raise ValueError("Envelope is missing message_id or event_type")

        last_error: Exception | None = None
        for attempt in range(self.retry_count + 1):
            try:
                inserted = self.repository.save_processed_event(message_id, event_type, payload)
                if inserted:
                    logger.info(
                        "db_inserted",
                        extra={"event_name": "db_inserted", "message_id": message_id},
                    )
                    return "processed"

                logger.info(
                    "duplicate_ignored",
                    extra={"event_name": "duplicate_ignored", "message_id": message_id},
                )
                return "duplicate"
            except Exception as exc:
                last_error = exc
                if attempt < self.retry_count:
                    wait_seconds = self.retry_backoff_base_seconds * (2**attempt)
                    logger.warning(
                        "retrying_message",
                        extra={"event_name": "retrying_message", "message_id": message_id, "attempt": attempt + 1},
                    )
                    self.sleep_fn(wait_seconds)
                    continue
                break

        assert last_error is not None
        self.repository.save_dead_letter(message_id, envelope, str(last_error))
        logger.error(
            "dead_lettered",
            extra={"event_name": "dead_lettered", "message_id": message_id, "error": str(last_error)},
        )
        return "dead_lettered"


@dataclass
class ConsumerWorker:
    settings: Settings
    repository: MessageRepository
    broker: RabbitMQBroker
    processor: MessageProcessor
    stop_event: threading.Event

    def start(self) -> None:
        self.repository.initialize()

        def callback(channel: Any, method: Any, body: bytes) -> None:
            envelope: dict[str, Any] | None = None
            try:
                envelope = json.loads(body.decode("utf-8"))
                result = self.processor.process(envelope)
                if result in {"processed", "duplicate", "dead_lettered"}:
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                else:
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception as exc:
                raw_payload = body.decode("utf-8", errors="replace")
                message_id = None
                if isinstance(envelope, dict):
                    message_id = envelope.get("message_id")
                try:
                    self.repository.save_dead_letter(message_id, raw_payload, str(exc))
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                except Exception:
                    logger.exception(
                        "dead_letter_persistence_failed",
                        extra={"event_name": "dead_letter_persistence_failed", "message_id": message_id},
                    )
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                logger.error(
                    "processing_failed",
                    extra={"event_name": "processing_failed", "message_id": message_id, "error": str(exc)},
                )

        while not self.stop_event.is_set():
            try:
                self.broker.consume(self.settings.ingestion_queue_name, callback)
            except Exception:
                logger.exception(
                    "consumer_loop_error",
                    extra={"event_name": "consumer_loop_error", "queue_name": self.settings.ingestion_queue_name},
                )
                if self.stop_event.is_set():
                    break
                time.sleep(2)
