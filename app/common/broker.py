from __future__ import annotations

import contextlib
import json
import logging
from dataclasses import dataclass
from typing import Any, Callable

import pika

from app.common.config import Settings

logger = logging.getLogger(__name__)


@dataclass
class RabbitMQBroker:
    settings: Settings

    def _connect(self) -> pika.BlockingConnection:
        credentials = pika.PlainCredentials(self.settings.rabbitmq_username, self.settings.rabbitmq_password)
        parameters = pika.ConnectionParameters(
            host=self.settings.rabbitmq_host,
            port=self.settings.rabbitmq_port,
            virtual_host=self.settings.rabbitmq_vhost,
            credentials=credentials,
            heartbeat=30,
            blocked_connection_timeout=30,
        )
        return pika.BlockingConnection(parameters)

    def publish_event(self, queue_name: str, envelope: dict[str, Any]) -> None:
        body = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
        with contextlib.closing(self._connect()) as connection:
            channel = connection.channel()
            channel.queue_declare(queue=queue_name, durable=True)
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="",
                routing_key=queue_name,
                body=body,
                properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
                mandatory=True,
            )

    def consume(self, queue_name: str, callback: Callable[[bytes], None]) -> None:
        while True:
            try:
                with contextlib.closing(self._connect()) as connection:
                    channel = connection.channel()
                    channel.queue_declare(queue=queue_name, durable=True)
                    channel.basic_qos(prefetch_count=1)

                    def on_message(channel, method, properties, body):
                        callback(channel, method, body)

                    channel.basic_consume(queue=queue_name, on_message_callback=on_message)
                    logger.info("consumer_started", extra={"event_name": "consumer_started", "queue_name": queue_name})
                    channel.start_consuming()
            except Exception:
                logger.exception("consumer_connection_error", extra={"event_name": "consumer_connection_error", "queue_name": queue_name})
                continue
