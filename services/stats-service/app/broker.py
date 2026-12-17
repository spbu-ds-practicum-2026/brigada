"""Топология RabbitMQ и контракт публикации.

Этот модуль не импортирует pika: он принимает уже открытый канал.
API Gateway (отправитель outbox) должен объявлять очередь через declare_topology
либо использовать passive-объявление, иначе RabbitMQ вернёт PRECONDITION_FAILED
из-за разных аргументов очереди.

Схема:
    Gateway --(default exchange, routing_key=QUEUE)--> QUEUE --> Stats Service
    QUEUE --(reject без requeue)--> DLX --> DLQ   (битые сообщения, «ядовитые»)
"""

QUEUE = "stats.events"          # основная durable-очередь событий
DLX = "minifeed.dlx"            # обменник «мёртвых» сообщений
DLQ = "stats.events.dlq"        # очередь для сообщений, которые нельзя обработать


def declare_topology(channel) -> None:
    """Идемпотентно создаёт обменник, очередь и DLQ. Безопасно вызывать при каждом старте."""
    channel.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DLQ, durable=True)
    channel.queue_bind(queue=DLQ, exchange=DLX, routing_key=QUEUE)
    channel.queue_declare(
        queue=QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": QUEUE,
        },
    )
