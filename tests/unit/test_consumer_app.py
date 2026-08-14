from __future__ import annotations

import threading
from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.consumer.main import create_app
from app.consumer.worker import ConsumerWorker, MessageProcessor


def test_consumer_health_and_dead_letters_endpoint(settings):
    app = create_app(settings)
    app.state.repository.list_dead_letters = lambda: []
    client = TestClient(app)

    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["service"] == "consumer_service"

    response = client.get("/api/dead-letters")
    assert response.status_code == 200
    assert response.json() == []


def test_consumer_startup_initializes_repository_and_starts_worker(settings, monkeypatch):
    settings.consumer_auto_start = True
    app = create_app(settings)

    initialized = {"count": 0}
    started = {"count": 0}

    def fake_initialize():
        initialized["count"] += 1

    class FakeThread:
        def __init__(self, *args, **kwargs):
            started["count"] += 1

        def start(self):
            return None

    monkeypatch.setattr(app.state.repository, "initialize", fake_initialize)
    monkeypatch.setattr("app.consumer.main.threading", SimpleNamespace(Thread=FakeThread))

    with TestClient(app):
        assert initialized["count"] == 1
        assert started["count"] == 1


def test_consumer_worker_start_processes_messages(settings):
    class FakeRepository:
        def __init__(self):
            self.initialized = 0
            self.dead_letters = []

        def initialize(self):
            self.initialized += 1

        def save_processed_event(self, message_id, event_type, payload):
            return True

        def save_dead_letter(self, message_id, payload, error_message):
            self.dead_letters.append((message_id, payload, error_message))

    class FakeBroker:
        def __init__(self):
            self.queue_name = None
            self.ack_count = 0
            self.nack_count = 0

        class FakeMethod:
            delivery_tag = 1

        class FakeChannel:
            def __init__(self, outer):
                self.outer = outer

            def basic_ack(self, delivery_tag):
                self.outer.ack_count += 1

            def basic_nack(self, delivery_tag, requeue=False):
                self.outer.nack_count += 1

        def consume(self, queue_name, callback):
            self.queue_name = queue_name
            callback(
                self.FakeChannel(self),
                self.FakeMethod(),
                b'{"message_id":"m-1","timestamp":"now","data":{"user_id":"u-1","event_type":"created"}}',
            )
            worker.stop_event.set()
            raise RuntimeError("stop loop")

    repository = FakeRepository()
    broker = FakeBroker()
    processor = MessageProcessor(repository=repository, sleep_fn=lambda *_: None)
    worker = ConsumerWorker(settings=settings, repository=repository, broker=broker, processor=processor, stop_event=threading.Event())

    try:
        worker.start()
    except RuntimeError:
        pass

    assert repository.initialized == 1
    assert broker.queue_name == settings.ingestion_queue_name
    assert broker.ack_count == 1
    assert broker.nack_count == 0


def test_consumer_worker_acknowledges_dead_lettered_message(settings):
    class FailingRepository:
        def initialize(self):
            return None

        def save_processed_event(self, message_id, event_type, payload):
            raise RuntimeError("transient db failure")

        def save_dead_letter(self, message_id, payload, error_message):
            return None

    class FakeBroker:
        def __init__(self):
            self.ack_count = 0

        class FakeMethod:
            delivery_tag = 1

        class FakeChannel:
            def __init__(self, outer):
                self.outer = outer

            def basic_ack(self, delivery_tag):
                self.outer.ack_count += 1

            def basic_nack(self, delivery_tag, requeue=False):
                raise AssertionError("should not nack dead-lettered message")

        def consume(self, queue_name, callback):
            callback(
                self.FakeChannel(self),
                self.FakeMethod(),
                b'{"message_id":"m-9","timestamp":"now","data":{"user_id":"u-9","event_type":"created"}}',
            )
            worker.stop_event.set()
            raise RuntimeError("stop loop")

    repository = FailingRepository()
    broker = FakeBroker()
    processor = MessageProcessor(repository=repository, sleep_fn=lambda *_: None)
    worker = ConsumerWorker(settings=settings, repository=repository, broker=broker, processor=processor, stop_event=threading.Event())

    try:
        worker.start()
    except RuntimeError:
        pass

    assert broker.ack_count == 1
