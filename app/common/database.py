from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Text, UniqueConstraint, create_engine, desc, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError


metadata = MetaData()

processed_events = Table(
    "processed_events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("message_id", String(64), nullable=False, unique=True, index=True),
    Column("event_type", String(255), nullable=False),
    Column("payload_json", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc)),
)

dead_letter_queue = Table(
    "dead_letter_queue",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("message_id", String(64), nullable=True, index=True),
    Column("payload_json", Text, nullable=False),
    Column("error_message", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc)),
)


def create_engine_from_url(database_url: str) -> Engine:
    return create_engine(database_url, pool_pre_ping=True, future=True)


def initialize_schema(engine: Engine) -> None:
    metadata.create_all(engine)


def serialize_payload(payload: Any) -> str:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def insert_processed_event(engine: Engine, message_id: str, event_type: str, payload: dict[str, Any]) -> bool:
    statement = processed_events.insert().values(
        message_id=message_id,
        event_type=event_type,
        payload_json=serialize_payload(payload),
    )
    try:
        with engine.begin() as connection:
            connection.execute(statement)
        return True
    except IntegrityError:
        return False


def insert_dead_letter(engine: Engine, message_id: str | None, payload: Any, error_message: str) -> None:
    statement = dead_letter_queue.insert().values(
        message_id=message_id,
        payload_json=serialize_payload(payload),
        error_message=error_message,
    )
    with engine.begin() as connection:
        connection.execute(statement)


def fetch_dead_letters(engine: Engine) -> list[dict[str, Any]]:
    statement = select(dead_letter_queue).order_by(desc(dead_letter_queue.c.id))
    with engine.begin() as connection:
        result = connection.execute(statement)
        return [dict(row._mapping) for row in result]
