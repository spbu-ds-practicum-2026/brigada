import pytest

import app.consumer as consumer
import app.processor as processor
from app.broker import DLQ, DLX, QUEUE, declare_topology
from app.consumer import handle_message
from tests.conftest import FakeChannel, FakeMethod, body, like, stats, view


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(consumer, "RETRY_DELAY", 0)


def deliver(event_or_bytes, tag=1):
    ch = FakeChannel()
    raw = event_or_bytes if isinstance(event_or_bytes, bytes) else body(event_or_bytes)
    result = handle_message(ch, FakeMethod(tag), raw)
    return result, ch.calls


def test_ack_after_successful_processing(db_path):
    result, calls = deliver(view("e1"), tag=7)
    assert result == "applied" and calls == [("ack", 7)]
    assert stats() == (0, 1)


def test_duplicate_is_acked_without_changing_state(db_path):
    deliver(view("e1"))
    result, calls = deliver(view("e1"), tag=2)
    assert result == "duplicate" and calls == [("ack", 2)]
    assert stats() == (0, 1)


def test_crash_after_commit_before_ack_redelivery_counts_once(db_path):
    """Результат уже зафиксирован, ACK не дошёл -> брокер доставит снова -> счётчик не растёт."""

    class DyingChannel(FakeChannel):
        def basic_ack(self, delivery_tag):
            raise ConnectionError("процесс убит до ACK")

    with pytest.raises(ConnectionError):
        handle_message(DyingChannel(), FakeMethod(1), body(view("e1")))
    assert stats() == (0, 1)                       # изменение уже в БД
    result, calls = deliver(view("e1"))            # повторная доставка
    assert result == "duplicate" and calls == [("ack", 1)]
    assert stats() == (0, 1)


def test_db_failure_requeues_and_no_ack(db_path, monkeypatch):
    monkeypatch.setattr(processor, "_now", lambda: (_ for _ in ()).throw(RuntimeError("db down")))
    result, calls = deliver(view("e1"), tag=3)
    assert result == "requeued" and calls == [("nack", 3, True)]
    assert stats() == (0, 0)


def test_message_is_processed_after_db_recovers(db_path, monkeypatch):
    monkeypatch.setattr(processor, "_now", lambda: (_ for _ in ()).throw(RuntimeError("db down")))
    deliver(view("e1"))
    monkeypatch.undo()
    monkeypatch.setattr(consumer, "RETRY_DELAY", 0)
    import app.database as database
    monkeypatch.setattr(database, "DB_PATH", db_path)
    result, calls = deliver(view("e1"))
    assert result == "applied" and calls == [("ack", 1)]
    assert stats() == (0, 1)


@pytest.mark.parametrize("raw", [
    b"not json at all",
    b"",
    b'{"eventId":"e1","type":"Unknown","postId":"p1"}',
    b'{"type":"PostViewed","postId":"p1"}',                               # нет eventId
    b'{"eventId":"e1","type":"PostViewed"}',                              # нет postId
    b'{"eventId":"e1","type":"LikeChanged","postId":"p1","userId":"u","liked":true,"version":0}',
    b'{"eventId":"e1","type":"LikeChanged","postId":"p1","userId":"u","liked":"yes","version":1}',
    b'{"eventId":"e1","type":"LikeChanged","postId":"p1","liked":true,"version":1}',   # нет userId
    b"\xff\xfe\x00",
])
def test_poison_messages_are_rejected_to_dlq(db_path, raw):
    result, calls = deliver(raw, tag=5)
    assert result == "rejected" and calls == [("reject", 5, False)]
    assert stats() == (0, 0)


def test_extra_fields_are_ignored(db_path):
    e = view("e1")
    e["somethingNew"] = 123
    assert deliver(e)[0] == "applied"


def test_like_events_in_reverse_order_through_consumer(db_path):
    deliver(like("e2", 2, False))
    deliver(like("e1", 1, True))
    assert stats() == (0, 0)


def test_topology_is_durable_with_dead_letter_queue():
    class Rec:
        def __init__(self):
            self.log = []

        def exchange_declare(self, **kw):
            self.log.append(("exchange", kw))

        def queue_declare(self, **kw):
            self.log.append(("queue", kw))

        def queue_bind(self, **kw):
            self.log.append(("bind", kw))

    ch = Rec()
    declare_topology(ch)
    queues = {kw["queue"]: kw for kind, kw in ch.log if kind == "queue"}
    assert queues[QUEUE]["durable"] and queues[DLQ]["durable"]
    assert queues[QUEUE]["arguments"]["x-dead-letter-exchange"] == DLX
    assert ("bind", {"queue": DLQ, "exchange": DLX, "routing_key": QUEUE}) in ch.log
