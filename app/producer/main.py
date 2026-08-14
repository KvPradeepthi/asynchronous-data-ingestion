from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from app.common.broker import RabbitMQBroker
from app.common.config import Settings, get_settings
from app.common.logging import setup_logging
from app.common.schemas import IngestPayload, build_event_envelope


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="Producer API", version="0.1.0")
    resolved_settings = settings or get_settings()
    setup_logging(resolved_settings.log_level)
    logger = logging.getLogger(__name__)
    broker = RabbitMQBroker(resolved_settings)

    app.state.settings = resolved_settings
    app.state.broker = broker

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "service": "producer_api"}

    @app.post("/api/data/ingest")
    async def ingest(request: Request) -> JSONResponse:
        try:
            payload_data = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Malformed JSON payload") from exc

        if not isinstance(payload_data, dict):
            raise HTTPException(status_code=400, detail="JSON body must be an object")

        try:
            validated = IngestPayload.model_validate(payload_data)
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail="Payload must include string user_id and event_type") from exc

        envelope = build_event_envelope(payload_data)

        try:
            await run_in_threadpool(
                request.app.state.broker.publish_event,
                request.app.state.settings.ingestion_queue_name,
                envelope.model_dump(),
            )
        except Exception as exc:
            logger.exception(
                "publication_failed",
                extra={"event_name": "publication_failed", "message_id": envelope.message_id},
            )
            raise HTTPException(status_code=503, detail="Message broker unavailable") from exc

        logger.info(
            "message_ingested",
            extra={
                "event_name": "message_ingested",
                "message_id": envelope.message_id,
                "queue_name": resolved_settings.ingestion_queue_name,
            },
        )
        logger.info(
            "message_published",
            extra={
                "event_name": "message_published",
                "message_id": envelope.message_id,
                "queue_name": request.app.state.settings.ingestion_queue_name,
            },
        )
        return JSONResponse(status_code=202, content={"message_id": envelope.message_id, "timestamp": envelope.timestamp, "data": payload_data})

    return app


app = create_app()
