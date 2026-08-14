from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace

from sqlalchemy.exc import IntegrityError

from app.common import database
from app.common.broker import RabbitMQBroker
from app.common.config import Settings


def test_serialize_payload_preserves_json():
    assert database.serialize_payload({"a": 1, "b": [1, 2]}) == '{"a":1,"b":[1,2]}'


def test_create_engine_from_url_returns_engine():
    engine = database.create_engine_from_url("sqlite+pysqlite:///:memory:")
    assert str(engine.url).startswith("sqlite")


def test_initialize_schema_calls_create_all(monkeypatch):
    calls: list[object] = []

    class FakeMetadata:
        def create_all(self, engine):
            calls.append(engine)

    monkeypatch.setattr(database, "metadata", FakeMetadata())
    sentinel = object()

    database.initialize_schema(sentinel)

    assert calls == [sentinel]


def test_insert_processed_event_handles_duplicates(monkeypatch):
    class FakeConnection:
        def execute(self, statement):
            raise IntegrityError("stmt", "params", Exception("duplicate"))

    class FakeEngine:
        def begin(self):
            return self

        def __enter__(self):
            return FakeConnection()

        def __exit__(self, exc_type, exc, tb):
            return False

    assert database.insert_processed_event(FakeEngine(), "m-1", "created", {"user_id": "u-1", "event_type": "created"}) is False


def test_insert_dead_letter_and_fetch_dead_letters(monkeypatch):
    executed: list[object] = []

    class FakeResult:
        def __iter__(self):
            row = SimpleNamespace(_mapping={"id": 1, "message_id": "m-1", "payload_json": "{}", "error_message": "boom"})
            return iter([row])

    class FakeConnection:
        def execute(self, statement):
            executed.append(statement)
            return FakeResult()

    class FakeEngine:
        def begin(self):
            return self

        def __enter__(self):
            return FakeConnection()

        def __exit__(self, exc_type, exc, tb):
            return False

    database.insert_dead_letter(FakeEngine(), "m-1", {"raw": True}, "boom")
    rows = database.fetch_dead_letters(FakeEngine())

    assert executed
    assert rows[0]["message_id"] == "m-1"


@dataclass
class FakeChannel:
    declared: list[tuple] = None
    published: list[dict] = None
    consumed_queue: str | None = None
    callback: object = None

    def __post_init__(self):
        self.declared = []
        self.published = []

    def queue_declare(self, **kwargs):
        self.declared.append(("queue_declare", kwargs))

    def confirm_delivery(self):
        self.declared.append(("confirm_delivery", {}))

    def basic_publish(self, **kwargs):
        self.published.append(kwargs)

    def basic_qos(self, **kwargs):
        self.declared.append(("basic_qos", kwargs))

    def basic_consume(self, **kwargs):
        self.consumed_queue = kwargs["queue"]
        self.callback = kwargs["on_message_callback"]

    def start_consuming(self):
        raise RuntimeError("stop after registration")

    def basic_ack(self, **kwargs):
        self.declared.append(("basic_ack", kwargs))


class FakeConnection:
    def __init__(self, channel: FakeChannel):
        self._channel = channel

    def channel(self):
        return self._channel

    def close(self):
        return None


def test_broker_publish_event(monkeypatch):
    channel = FakeChannel()
    connection = FakeConnection(channel)

    broker = RabbitMQBroker(Settings())
    monkeypatch.setattr(broker, "_connect", lambda: connection)

    broker.publish_event("events", {"message_id": "m-1", "timestamp": "now", "data": {}})

    assert channel.declared[0][0] == "queue_declare"
    assert channel.published[0]["routing_key"] == "events"
