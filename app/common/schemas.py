from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, StrictStr


class IngestPayload(BaseModel):
    model_config = ConfigDict(extra="allow")

    user_id: StrictStr = Field(min_length=1)
    event_type: StrictStr = Field(min_length=1)


class EventEnvelope(BaseModel):
    message_id: StrictStr
    timestamp: StrictStr
    data: dict[str, Any]


def build_event_envelope(payload: dict[str, Any]) -> EventEnvelope:
    return EventEnvelope(
        message_id=str(uuid4()),
        timestamp=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        data=payload,
    )
