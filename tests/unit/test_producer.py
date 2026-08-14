from __future__ import annotations


def test_ingest_accepts_valid_payload(producer_client, fake_broker):
    response = producer_client.post("/api/data/ingest", json={"user_id": "u-1", "event_type": "created"})

    assert response.status_code == 202
    body = response.json()
    assert body["data"] == {"user_id": "u-1", "event_type": "created"}
    assert len(fake_broker.published) == 1
    queue_name, envelope = fake_broker.published[0]
    assert queue_name == "ingestion_events"
    assert envelope["data"]["user_id"] == "u-1"
    assert envelope["message_id"]


def test_ingest_rejects_invalid_payload(producer_client):
    response = producer_client.post("/api/data/ingest", json={"user_id": 10, "event_type": "created"})
    assert response.status_code == 400
