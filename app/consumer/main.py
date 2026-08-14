from __future__ import annotations

import logging
import threading
from typing import Any

from fastapi import FastAPI

from app.common.broker import RabbitMQBroker
from app.common.config import Settings, get_settings
from app.common.database import create_engine_from_url
from app.common.logging import setup_logging
from app.consumer.worker import ConsumerWorker, MessageProcessor, MessageRepository


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="Consumer Service", version="0.1.0")
    resolved_settings = settings or get_settings()
    setup_logging(resolved_settings.log_level)
    logger = logging.getLogger(__name__)

    engine = create_engine_from_url(resolved_settings.database_url)
    repository = MessageRepository(engine)
    broker = RabbitMQBroker(resolved_settings)
    processor = MessageProcessor(
        repository=repository,
        retry_count=resolved_settings.retry_count,
        retry_backoff_base_seconds=resolved_settings.retry_backoff_base_seconds,
    )
    stop_event = threading.Event()
    worker = ConsumerWorker(
        settings=resolved_settings,
        repository=repository,
        broker=broker,
        processor=processor,
        stop_event=stop_event,
    )

    app.state.settings = resolved_settings
    app.state.engine = engine
    app.state.repository = repository
    app.state.worker = worker
    app.state.stop_event = stop_event

    @app.on_event("startup")
    def startup() -> None:
        repository.initialize()
        if resolved_settings.consumer_auto_start:
            thread = threading.Thread(target=worker.start, daemon=True)
            app.state.worker_thread = thread
            thread.start()
            logger.info("consumer_service_started", extra={"event_name": "consumer_service_started"})

    @app.on_event("shutdown")
    def shutdown() -> None:
        stop_event.set()

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "service": "consumer_service"}

    @app.get("/api/dead-letters")
    def dead_letters() -> list[dict[str, Any]]:
        return repository.list_dead_letters()

    return app


app = create_app()
