from __future__ import annotations

from collections.abc import Generator

import pytest
from fastapi.testclient import TestClient

from app.common.config import Settings
from app.consumer.main import create_app as create_consumer_app
from app.producer.main import create_app as create_producer_app


class FakeBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict]] = []

    def publish_event(self, queue_name: str, envelope: dict) -> None:
        self.published.append((queue_name, envelope))


@pytest.fixture()
def settings() -> Settings:
    return Settings(
        database_url="sqlite+pysqlite:///:memory:",
        rabbitmq_host="localhost",
        consumer_auto_start=False,
    )


@pytest.fixture()
def fake_broker() -> FakeBroker:
    return FakeBroker()


@pytest.fixture()
def producer_client(settings: Settings, fake_broker: FakeBroker) -> Generator[TestClient, None, None]:
    app = create_producer_app(settings)
    app.state.broker = fake_broker
    with TestClient(app) as client:
        yield client


@pytest.fixture()
def consumer_app(settings: Settings):
    return create_consumer_app(settings)
