from __future__ import annotations

import os
import time

import pytest
from sqlalchemy import create_engine, text

import httpx


pytestmark = pytest.mark.integration


def test_end_to_end_flow_when_services_are_running():
    if os.getenv("RUN_INTEGRATION_TESTS") != "1":
        pytest.skip("Integration run disabled")

    producer_url = os.getenv("PRODUCER_URL", "http://localhost:8000")
    consumer_url = os.getenv("CONSUMER_URL", "http://localhost:8001")
    database_url = os.getenv("DATABASE_URL", "postgresql+psycopg://ingestion:ingestion@localhost:5432/ingestion")
    engine = create_engine(database_url, future=True)

    with httpx.Client(timeout=15) as client:
        response = client.post(
            f"{producer_url}/api/data/ingest",
            json={"user_id": "integration-user", "event_type": "purchase"},
        )
        assert response.status_code == 202
        message_id = response.json()["message_id"]

        for _ in range(30):
            with engine.begin() as connection:
                rows = connection.execute(
                    text("SELECT message_id, event_type, payload_json FROM processed_events WHERE message_id = :message_id"),
                    {"message_id": message_id},
                ).fetchall()
            if rows:
                row = rows[0]
                assert row[0] == message_id
                assert row[1] == "purchase"
                break
            time.sleep(1)
        else:
            pytest.fail("Processed event was not written to the database")

        dead_letters = client.get(f"{consumer_url}/api/dead-letters").json()
        assert all(entry.get("message_id") != message_id for entry in dead_letters)
