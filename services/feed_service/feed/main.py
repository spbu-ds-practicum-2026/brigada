import asyncio
import json
import logging
import sqlite3
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import httpx
from fastapi import FastAPI, Header, Query, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .config import Settings
from .db import Database
from .models import CommentInput, FeedError, PostInput, encode_cursor
from .replication import Replication
from .saga import Saga
from .storage import Storage

log = logging.getLogger(__name__)
Author = Annotated[
    str, Header(alias="X-User-Id", min_length=1, max_length=100, pattern=r"^\S+$")
]
Key = Annotated[UUID, Header(alias="Idempotency-Key")]


async def periodic(action, interval):
    while True:
        try:
            await action()
        except Exception:
            log.exception("Worker %s failed", action.__name__)
        await asyncio.sleep(interval)


def operation(row):
    return {k: row[k] for k in ("clientOpId", "postId", "status")}


def create_app(settings: Settings | None = None, *, transport=None, workers=True):
    settings = settings or Settings.from_env()
    db = Database(settings.db)
    client = httpx.AsyncClient(timeout=settings.timeout, transport=transport)
    storage = Storage(client, settings)
    saga = Saga(db, storage)
    replicas = Replication(db, storage)

    @asynccontextmanager
    async def lifespan(app):
        async with client:
            tasks = []
            if workers:
                tasks = [
                    asyncio.create_task(
                        periodic(saga.recover, settings.recovery_interval)
                    ),
                    asyncio.create_task(
                        periodic(replicas.synchronize, settings.sync_interval)
                    ),
                ]
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    app = FastAPI(title="MiniFeed • Feed Service", lifespan=lifespan)
    app.state.saga = saga
    app.state.replicas = replicas

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        # Не возвращаем input: NaN и некорректный Unicode могут вызвать
        # вторичную ошибку сериализации при формировании ответа 422.
        detail = [{k: err[k] for k in ("type", "loc", "msg")} for err in exc.errors()]
        return Response(
            json.dumps({"detail": detail}),
            status_code=422,
            media_type="application/json",
        )

    @app.exception_handler(FeedError)
    async def error(request, exc):
        return JSONResponse({"error": exc.error}, status_code=exc.code)

    @app.exception_handler(sqlite3.Error)
    async def database_error(request, exc):
        log.exception("Feed DB error")
        return JSONResponse({"error": "database_unavailable"}, status_code=503)

    @app.get("/health")
    async def health():
        db.rows("SELECT 1 FROM post_publication LIMIT 1")
        return {"status": "ok"}

    @app.post("/posts", status_code=201)
    async def create_post(
        body: PostInput, author: Author, key: Key, response: Response
    ):
        row = saga.begin(author, str(key), body.text)
        if row["status"] == "PENDING":
            if await saga.run(row["postId"], "PENDING"):
                return {**operation(row), "status": "PUBLISHED"}
            row = db.publication(row["postId"])
        response.status_code = (
            202 if row["status"] in ("PENDING", "COMPENSATING") else 200
        )
        result = operation(row)
        if row["status"] == "PUBLISHED":
            result["message"] = "пост уже создан и опубликован"
        return result

    @app.post("/posts/cancel", status_code=202)
    async def cancel(author: Author, key: Key, response: Response):
        row = saga.cancel(author, str(key))
        response.status_code = {
            "COMPENSATING": 202,
            "CANCELLED": 200,
            "PUBLISHED": 409,
        }[row["status"]]
        return operation(row)

    @app.get("/internal/posts/{post_id}/status")
    async def publication_status(post_id: str):
        # Gateway проверяет видимость без чтения контента и без события просмотра.
        row = db.publication(post_id, published=True)
        return {"postId": row["postId"], "status": row["status"]}

    @app.get("/posts/{post_id}")
    async def post(post_id: str):
        return (await replicas.post(post_id)).model_dump()

    @app.post("/posts/{post_id}/comments", status_code=201)
    async def add_comment(
        post_id: str, body: CommentInput, author: Author, key: Key, response: Response
    ):
        response.status_code, obj = await replicas.create_comment(
            author, str(key), post_id, body.text
        )
        return obj.model_dump()

    @app.get("/posts/{post_id}/comments")
    async def comments(post_id: str):
        return {"items": [obj.model_dump() for obj in await replicas.comments(post_id)]}

    @app.get("/feed")
    async def feed(
        limit: Annotated[int, Query(ge=1, le=20)] = 20, cursor: str | None = None
    ):
        rows = db.page(cursor, limit)
        items = await asyncio.gather(
            *(replicas.post(row["postId"]) for row in rows[:limit])
        )
        next_cursor = encode_cursor(*rows[limit - 1]) if len(rows) > limit else None
        return {"items": [obj.model_dump() for obj in items], "nextCursor": next_cursor}

    return app
