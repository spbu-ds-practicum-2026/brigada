"""Публикация тестовых событий в RabbitMQ для демонстрации и ручной проверки.

Запуск внутри Docker Compose (брокер доступен по имени rabbitmq):
    docker compose run --rm stats python scripts/publish_events.py duplicate

Запуск с компьютера (нужен `pip install pika`):
    RABBITMQ_URL=amqp://minifeed:minifeed@localhost:5672/%2F python scripts/publish_events.py duplicate

Сценарии:
    duplicate  — одно и то же PostViewed (один eventId) дважды + ещё одно открытие  -> views = 2
    reorder    — LikeChanged version=2 (снять) раньше version=1 (поставить)         -> likes = 0
    like       — LikeChanged version=1 (поставить)                                  -> likes = 1
    poison     — битое сообщение, уходит в stats.events.dlq
    raw JSON   — отправить произвольное сообщение
Публикация идёт с publisher confirms, сообщения persistent — как у отправителя outbox в Gateway.
"""
import json
import os
import sys
import uuid

import pika

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.broker import QUEUE, declare_topology  # noqa: E402

URL = os.getenv("RABBITMQ_URL", "amqp://minifeed:minifeed@localhost:5672/%2F")
POST = os.getenv("POST_ID", "demo-post")


def publish(ch, payload, message_id=None):
    body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    ch.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=body,
        properties=pika.BasicProperties(
            content_type="application/json", delivery_mode=2, message_id=message_id
        ),
        mandatory=True,
    )  # с confirm_delivery() вернётся только после подтверждения брокера


def main():
    scenario = sys.argv[1] if len(sys.argv) > 1 else "duplicate"
    conn = pika.BlockingConnection(pika.URLParameters(URL))
    ch = conn.channel()
    declare_topology(ch)
    ch.confirm_delivery()

    if scenario == "duplicate":
        e = {"eventId": str(uuid.uuid4()), "type": "PostViewed", "postId": POST}
        publish(ch, e, e["eventId"])
        publish(ch, e, e["eventId"])          # тот же eventId — повторная доставка
        e2 = {"eventId": str(uuid.uuid4()), "type": "PostViewed", "postId": POST}
        publish(ch, e2, e2["eventId"])        # новое открытие — отдельный просмотр
    elif scenario == "reorder":
        user = f"user-{uuid.uuid4().hex[:6]}"
        base = {"type": "LikeChanged", "postId": POST, "userId": user}
        publish(ch, {**base, "eventId": str(uuid.uuid4()), "liked": False, "version": 2})
        publish(ch, {**base, "eventId": str(uuid.uuid4()), "liked": True, "version": 1})
    elif scenario == "like":
        user = f"user-{uuid.uuid4().hex[:6]}"
        publish(ch, {"eventId": str(uuid.uuid4()), "type": "LikeChanged", "postId": POST,
                     "userId": user, "liked": True, "version": 1})
    elif scenario == "poison":
        publish(ch, b"{ this is not json")
    elif scenario == "raw":
        publish(ch, sys.argv[2].encode())
    else:
        sys.exit(__doc__)
    conn.close()
    print(f"Опубликовано (сценарий {scenario}). Проверь: curl http://localhost:8010/stats/{POST}")


if __name__ == "__main__":
    main()
