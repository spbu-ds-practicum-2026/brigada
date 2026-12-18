"""Один фоновый отправитель: publish -> confirm -> отметка sent.
При сбое запись остаётся в БД, повтор использует прежний eventId.
"""
import logging
import os
import threading
from pathlib import Path

log = logging.getLogger(__name__)


def declare_topology(channel):
    channel.exchange_declare(exchange="minifeed.dlx", exchange_type="direct", durable=True)
    channel.queue_declare(queue="stats.events.dlq", durable=True)
    channel.queue_bind(queue="stats.events.dlq", exchange="minifeed.dlx", routing_key="stats.events")
    channel.queue_declare(queue="stats.events", durable=True, arguments={
        "x-dead-letter-exchange": "minifeed.dlx",
        "x-dead-letter-routing-key": "stats.events",
    })


class Sender:
    def __init__(self, db, url, *, failpoint=None, interval=0.25):
        self.db, self.url = db, url
        self.failpoint = Path(failpoint) if failpoint else None
        self.interval = interval
        self.stop_event = threading.Event()
        self.thread = None

    def start(self):
        self.thread = threading.Thread(target=self.run, name="outbox", daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=8)

    def send_one(self, publish, after_confirm=None):
        row = self.db.pending()
        if not row:
            return False
        # publish must return only after confirm; exception keeps row pending.
        publish(row)
        log.info("Publisher confirm eventId=%s", row["event_id"])
        if after_confirm:
            after_confirm(row)
        self.db.mark_sent(row["event_id"])
        log.info("Outbox SENT eventId=%s", row["event_id"])
        return True

    def crash_if_enabled(self, row):
        # Только для тестового стенда, одноразовый локальный файл-триггер.
        if self.failpoint and self.failpoint.exists():
            self.failpoint.unlink()
            log.warning("FAILPOINT after confirm before SENT eventId=%s", row["event_id"])
            os._exit(75)

    def run(self):
        import pika
        while not self.stop_event.is_set():
            connection = None
            try:
                params = pika.URLParameters(self.url)
                params.connection_attempts = 1
                params.socket_timeout = 3
                params.stack_timeout = 5
                params.blocked_connection_timeout = 5
                params.heartbeat = 15
                connection = pika.BlockingConnection(params)
                channel = connection.channel()
                declare_topology(channel)
                channel.confirm_delivery()

                def publish(row):
                    channel.basic_publish(
                        exchange="", routing_key="stats.events",
                        body=row["payload"].encode(),
                        properties=pika.BasicProperties(
                            content_type="application/json", delivery_mode=2,
                            message_id=row["event_id"],
                        ), mandatory=True
                    )

                while not self.stop_event.is_set():
                    if not self.send_one(publish, self.crash_if_enabled):
                        connection.process_data_events(time_limit=self.interval)
                        self.stop_event.wait(self.interval)
            except Exception as exc:
                log.warning("Outbox retry: %s", type(exc).__name__)
                self.stop_event.wait(1)
            finally:
                if connection and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        pass
