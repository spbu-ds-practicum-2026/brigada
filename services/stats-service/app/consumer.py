"""Потребитель RabbitMQ: manual ACK после фиксации результата в Stats DB."""
import logging
import threading
import time

from app.broker import QUEUE, declare_topology
from app.database import get_db
from app.processor import process_event
from app.schemas import parse_event

log = logging.getLogger("stats.consumer")

RETRY_DELAY = 1.0       # пауза перед возвратом сообщения в очередь при сбое БД
RECONNECT_DELAY = 3.0   # пауза между попытками подключиться к брокеру


def handle_message(channel, method, body) -> str:
    """Обрабатывает одну доставку. Возвращает: applied | stale | duplicate | rejected | requeued.

    ACK отправляется только после COMMIT. Дубль подтверждаем, не меняя состояние.
    Битое сообщение отклоняем без возврата в очередь (уйдёт в DLQ) — иначе оно
    будет бесконечно крутиться. Временный сбой БД -> nack с возвратом в очередь.
    """
    try:
        event = parse_event(body)
    except ValueError as exc:  # включает pydantic.ValidationError и битый JSON
        log.warning("Битое сообщение отправлено в DLQ: %s", str(exc)[:200])
        channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        return "rejected"

    try:
        with get_db() as db:
            result = process_event(db, event)
    except Exception:
        log.exception("Не удалось обработать %s, сообщение вернётся в очередь", event.eventId)
        time.sleep(RETRY_DELAY)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        return "requeued"

    channel.basic_ack(delivery_tag=method.delivery_tag)
    log.info("event %s (%s): %s", event.eventId, event.type, result)
    return result


class StatsConsumer(threading.Thread):
    """Фоновый поток: подключается к RabbitMQ, при обрыве переподключается."""

    def __init__(self, url: str, prefetch: int = 10):
        super().__init__(name="stats-consumer", daemon=True)
        self.url = url
        self.prefetch = prefetch
        self.connected = False
        self._halt = threading.Event()

    def stop(self):
        self._halt.set()

    def run(self):
        import pika  # импорт здесь: ядро обработки и тесты не требуют pika

        while not self._halt.is_set():
            conn = None
            try:
                conn = pika.BlockingConnection(pika.URLParameters(self.url))
                ch = conn.channel()
                declare_topology(ch)
                ch.basic_qos(prefetch_count=self.prefetch)
                ch.basic_consume(
                    queue=QUEUE,
                    on_message_callback=lambda c, m, p, b: handle_message(c, m, b),
                    auto_ack=False,
                )
                self.connected = True
                log.info("Подключено к RabbitMQ, очередь %s", QUEUE)
                while not self._halt.is_set():
                    conn.process_data_events(time_limit=1)
            except Exception as exc:
                log.warning("RabbitMQ недоступен или соединение потеряно: %s", exc)
            finally:
                self.connected = False
                try:
                    if conn is not None and conn.is_open:
                        conn.close()
                except Exception:
                    pass
            self._halt.wait(RECONNECT_DELAY)
