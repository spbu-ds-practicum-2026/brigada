# MiniFeed — RabbitMQ и Stats Service (часть Егора)

## Что это
- **RabbitMQ** — брокер: принимает события лайков и просмотров от API Gateway и хранит их, пока Stats Service не обработает.
- **Stats Service** — читает события из очереди, убирает дубли, учитывает порядок лайков и отдаёт счётчики (`likes`, `views`) по HTTP.

Адреса при запуске через `compose.yaml`:
- Stats Service: http://localhost:8010/docs
- Веб-интерфейс RabbitMQ: http://localhost:15672 (логин `minifeed`, пароль `minifeed`)

## Запуск
В папке `services/stats-service`:

    docker compose up --build

Тесты (без Docker, нужен Python 3.12+ и `pip install -r requirements.txt`):

    python -m pytest

## Как это устроено
    Gateway (outbox) → RabbitMQ: очередь stats.events → Stats Service → Stats DB (SQLite)
                                   └ reject → minifeed.dlx → stats.events.dlq

1. Очередь `stats.events` — **durable**, сообщения должны отправляться **persistent** (`delivery_mode=2`).
2. Stats Service использует **manual ACK**: подтверждение уходит только после COMMIT в Stats DB (`synchronous=FULL`, чтобы COMMIT был на диске).
3. Одна транзакция (`BEGIN IMMEDIATE`) делает три вещи: проверяет `eventId`, меняет статистику, записывает `eventId` в `processed_events`. Если что-то упало — откатывается всё.
4. Дубль (`eventId` уже известен): состояние не меняется, доставка подтверждается.
5. Битое сообщение (не JSON, неизвестный `type`, нет обязательного поля, `version < 1`) отклоняется без возврата в очередь и попадает в `stats.events.dlq`. Иначе оно крутилось бы бесконечно.
6. Временный сбой БД: сообщение возвращается в очередь (`nack requeue`) и обрабатывается позже.
7. RabbitMQ недоступен: Stats Service сам переподключается каждые 3 секунды, чтение счётчиков при этом работает.

### Правила подсчёта
- `PostViewed`: `views + 1` только для нового `eventId`. Два разных открытия = два просмотра, повторная доставка одного = один.
- `LikeChanged`: применяется, только если `version` **больше** сохранённой для пары `(userId, postId)`. `likes` меняется на ±1 только при реальном переходе состояния. Событие с меньшей или равной версией игнорируется (но `eventId` всё равно помечается обработанным).
- Пример: пришло `version=2 (liked=false)`, потом `version=1 (liked=true)` → итог: лайка нет, `likes` не меняется.

## Контракт для API Gateway (Наталья)
Очередь: `stats.events`, публикация через обменник по умолчанию (`exchange=""`, `routing_key="stats.events"`).

    PostViewed:
    {"eventId":"<uuid>","type":"PostViewed","postId":"<id>","userId":"<id, необязательно>","occurredAt":"<ISO-время, необязательно>"}

    LikeChanged:
    {"eventId":"<uuid>","type":"LikeChanged","postId":"<id>","userId":"<id>","liked":true,"version":1,"occurredAt":"..."}

Вместо `liked` принимается и `state` (так поле названо в ТР). Если пришли оба, используется `liked`.

Требования к отправителю outbox:
- `eventId` создаётся один раз при записи в outbox и **не меняется** при повторной отправке;
- `version` — это likeVersion пары `userId–postId`, начинается с 1 (`liked` — булево значение, не строка);
- публиковать с `delivery_mode=2` и включёнными publisher confirms (`confirm_delivery()`), помечать запись в outbox отправленной только после подтверждения;
- очередь объявлять через `declare_topology(channel)` из `app/broker.py` (или `passive=True`): у очереди есть аргументы dead-letter, и объявление с другими аргументами RabbitMQ отклонит;
- адрес брокера в Compose: `amqp://minifeed:minifeed@rabbitmq:5672/%2F`.

## HTTP API (для API Gateway)
- `GET /health` — состояние БД и брокера (`connected` / `disconnected`). Недоступный брокер не делает сервис нерабочим: счётчики по-прежнему читаются.
- `GET /stats/{postId}` → `{"postId":"...","likes":0,"views":0}` (для неизвестного поста нули).
- `POST /stats/batch` с телом `{"postIds":["a","b"]}` (до 100) → `{"items":[{"postId":"a","likes":..,"views":..}, ...]}`, порядок сохраняется. Для ленты: 20 постов одним запросом.
- `GET /internal/like-state?userId=..&postId=..` — состояние лайка (для проверок).
- `GET /internal/events/{eventId}` — обработано ли событие (404, если нет).
- `POST /internal/events` — **только для тестов/демо**: прогоняет событие через тот же код, что и consumer, минуя брокер. По умолчанию выключен (404); включается переменной окружения `ENABLE_TEST_ENDPOINTS=1`.

Дедлайн ответа (300–500 мс) и `statsAvailable=false` — задача шлюза, Stats Service их не реализует.

## Демонстрация (пункты 7, 8, 9 Definition of Done)
Все команды в папке `services/stats-service`, после `docker compose up --build`.

**Повторная доставка одного события:**

    docker compose run --rm stats python scripts/publish_events.py duplicate
    curl http://localhost:8010/stats/demo-post

Ожидается `"views": 2` (одно открытие доставлено дважды + одно отдельное).

**Перестановка лайков (версия 2 раньше версии 1):**

    docker compose run --rm stats python scripts/publish_events.py reorder
    curl http://localhost:8010/stats/demo-post

Лайк не должен прибавиться.

**Остановка Stats Service — события накапливаются:**

    docker compose stop stats
    docker compose run --rm --no-deps stats python scripts/publish_events.py like
    # в веб-интерфейсе RabbitMQ (вкладка Queues) в stats.events будет 1 сообщение
    docker compose start stats
    curl http://localhost:8010/stats/demo-post

После запуска сообщение обрабатывается, очередь пустеет, `likes` растёт на 1.

**Остановка RabbitMQ:** `docker compose stop rabbitmq` — `GET /stats/...` продолжает работать, `/health` показывает `broker: disconnected`. После `docker compose start rabbitmq` Stats Service подключается сам.

**Битое сообщение:** `python scripts/publish_events.py poison` — в очереди `stats.events.dlq` появится сообщение, `stats.events` остаётся пустой.

## Тесты (`tests/`)
- `test_processor.py`: дубли просмотров, два открытия = два просмотра, версии 1/2/3 в любом порядке с дублями, «поставить–снять–поставить» = один лайк, `likes` никогда не отрицательный, случайные перестановки, откат транзакции при сбое, 12 одновременных доставок одного `eventId`.
- `test_consumer.py`: ACK только после обработки, дубль подтверждается без изменений, **падение после COMMIT, но до ACK** (повторная доставка не увеличивает счётчик), возврат в очередь при сбое БД, 9 видов «ядовитых» сообщений → reject в DLQ, объявление топологии (durable + DLQ).
- `test_api.py`: HTTP-маршруты (запускается при установленных `fastapi` и `httpx`, иначе пропускается).

## Границы гарантий
- At-least-once: дубли возможны, поэтому нужна дедупликация по `eventId`.
- Таблица `processed_events` растёт без ограничения (для учебного прототипа это допустимо; очистку можно добавить позже).
- Потеря тома RabbitMQ или `stats_data` гарантиями не покрывается.
- `hostname: rabbitmq` в `compose.yaml` обязателен: без него после пересоздания контейнера RabbitMQ не увидит прежние durable-очереди.
