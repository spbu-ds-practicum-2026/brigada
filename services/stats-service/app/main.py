import logging
import os
from contextlib import asynccontextmanager

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import JSONResponse

from app.database import get_db, init_db
from app.processor import process_event
from app.schemas import BatchIn, parse_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app):
    init_db()
    app.state.consumer = None
    url = os.getenv("RABBITMQ_URL", "")
    if url:  # без RABBITMQ_URL (например, в тестах) потребитель не запускается
        from app.consumer import StatsConsumer

        app.state.consumer = StatsConsumer(url)
        app.state.consumer.start()
    yield
    if app.state.consumer:
        app.state.consumer.stop()


app = FastAPI(title="MiniFeed Stats Service", version="1.0.0", lifespan=lifespan)


def _stats(rows, ids):
    found = {r["post_id"]: r for r in rows}
    return [
        {
            "postId": i,
            "likes": found[i]["likes"] if i in found else 0,
            "views": found[i]["views"] if i in found else 0,
        }
        for i in ids
    ]


@app.get("/health")
def health():
    try:
        with get_db() as db:
            db.execute("SELECT 1")
    except Exception:
        raise HTTPException(503, "Database unavailable")
    c = getattr(app.state, "consumer", None)
    broker = "disabled" if c is None else ("connected" if c.connected else "disconnected")
    # Чтение счётчиков не зависит от брокера, поэтому недоступный RabbitMQ — не ошибка сервиса.
    return {"status": "ok", "broker": broker}


@app.get("/stats/{post_id}")
def get_stats(post_id: str):
    with get_db() as db:
        rows = db.execute("SELECT * FROM post_stats WHERE post_id=?", (post_id,)).fetchall()
    return _stats(rows, [post_id])[0]


@app.post("/stats/batch")
def get_stats_batch(body: BatchIn):
    """Счётчики сразу для нескольких постов (лента: 20 постов одним запросом)."""
    ids = list(dict.fromkeys(body.postIds))  # без дублей, порядок сохраняется
    if not ids:
        return {"items": []}
    with get_db() as db:
        marks = ",".join("?" * len(ids))
        rows = db.execute(f"SELECT * FROM post_stats WHERE post_id IN ({marks})", ids).fetchall()
    return {"items": _stats(rows, ids)}


@app.get("/internal/like-state")
def like_state(userId: str, postId: str):
    with get_db() as db:
        row = db.execute(
            "SELECT liked,version FROM like_state WHERE user_id=? AND post_id=?", (userId, postId)
        ).fetchone()
    if not row:
        return {"userId": userId, "postId": postId, "liked": False, "version": 0}
    return {"userId": userId, "postId": postId, "liked": bool(row["liked"]), "version": row["version"]}


@app.get("/internal/events/{event_id}")
def event_status(event_id: str):
    with get_db() as db:
        row = db.execute("SELECT * FROM processed_events WHERE event_id=?", (event_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Event not processed")
    return dict(row)


@app.post("/internal/events")
def ingest_event(payload: dict = Body(...)):
    """Только для тестов и демонстрации: обрабатывает событие тем же кодом, что и consumer, минуя брокер.

    Работает только при ENABLE_TEST_ENDPOINTS=1, иначе отвечает 404.
    """
    if os.getenv("ENABLE_TEST_ENDPOINTS", "0") != "1":
        raise HTTPException(404, "Not found")  # по умолчанию тестовый вход выключен
    try:
        event = parse_event(payload)
    except ValueError as exc:
        return JSONResponse(status_code=422, content={"detail": str(exc)})
    with get_db() as db:
        return {"eventId": event.eventId, "result": process_event(db, event)}
