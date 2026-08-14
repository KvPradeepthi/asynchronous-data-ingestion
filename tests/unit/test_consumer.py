from __future__ import annotations

from dataclasses import dataclass

from app.consumer.worker import MessageProcessor


@dataclass
class InMemoryRepository:
    fail_times: int = 0
    processed: list[tuple[str, str, dict]] = None
    dead_letters: list[tuple[str | None, dict, str]] = None

    def __post_init__(self) -> None:
        self.processed = []
        self.dead_letters = []

    def save_processed_event(self, message_id: str, event_type: str, payload: dict) -> bool:
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RuntimeError("transient db failure")
        if any(existing[0] == message_id for existing in self.processed):
            return False
        self.processed.append((message_id, event_type, payload))
        return True

    def save_dead_letter(self, message_id, payload, error_message: str) -> None:
        self.dead_letters.append((message_id, payload, error_message))


def test_processor_retries_then_succeeds():
    repository = InMemoryRepository(fail_times=2)
    waits: list[int] = []
    processor = MessageProcessor(repository=repository, retry_count=3, retry_backoff_base_seconds=1, sleep_fn=waits.append)

    result = processor.process({"message_id": "m-1", "data": {"user_id": "u-1", "event_type": "created"}})

    assert result == "processed"
    assert waits == [1, 2]
    assert len(repository.processed) == 1
    assert repository.dead_letters == []


def test_processor_routes_poison_message_to_dead_letter():
    repository = InMemoryRepository(fail_times=10)
    waits: list[int] = []
    processor = MessageProcessor(repository=repository, retry_count=3, retry_backoff_base_seconds=1, sleep_fn=waits.append)

    result = processor.process({"message_id": "m-2", "data": {"user_id": "u-2", "event_type": "created"}})

    assert result == "dead_lettered"
    assert waits == [1, 2, 4]
    assert len(repository.dead_letters) == 1


def test_processor_ignores_duplicates():
    repository = InMemoryRepository()
    processor = MessageProcessor(repository=repository, retry_count=3, retry_backoff_base_seconds=1, sleep_fn=lambda _: None)

    first = processor.process({"message_id": "m-3", "data": {"user_id": "u-3", "event_type": "created"}})
    second = processor.process({"message_id": "m-3", "data": {"user_id": "u-3", "event_type": "created"}})

    assert first == "processed"
    assert second == "duplicate"
    assert len(repository.processed) == 1
