"""Публичный HTTP API. Внутренние сервисы доступны только в сети Compose."""
import asyncio
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated
from uuid import UUID

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, StrictBool
from starlette.concurrency import run_in_threadpool

from .db import Database, GUEST, OperationConflict, request_hash
from .outbox import Sender

log = logging.getLogger(__name__)
STATIC = Path(__file__).parent / "static"
Key = Annotated[UUID, Header(alias="Idempotency-Key")]


@dataclass(frozen=True)
class Settings:
    db: str = "./data/gateway.db"
    feed: str = "http://feed:8100"
    stats: str = "http://stats:8000"
    rabbitmq: str = ""
    session_ttl: int = 86400
    feed_timeout: float = 25
    stats_deadline: float = 0.4
    failpoint: str = ""

    @classmethod
    def from_env(cls):
        return cls(os.getenv("GATEWAY_DB", "./data/gateway.db"),
                   os.getenv("FEED_URL", "http://feed:8100"),
                   os.getenv("STATS_URL", "http://stats:8000"),
                   os.getenv("RABBITMQ_URL", ""), int(os.getenv("SESSION_TTL", "86400")),
                   float(os.getenv("FEED_TIMEOUT", "25")), float(os.getenv("STATS_DEADLINE","0.4")),
                   os.getenv("OUTBOX_FAILPOINT_FILE",""))


class Credentials(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=3, max_length=15)
    password: str = Field(min_length=6, max_length=20)


class PostInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    text: str = Field(min_length=1,max_length=500)


class CommentInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    text: str = Field(min_length=1,max_length=300)


class LikeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    liked: StrictBool


def create_app(settings=None, *, transport=None, workers=True):
    cfg = settings or Settings.from_env()
    @asynccontextmanager
    async def lifespan(app):
        app.state.db = Database(cfg.db)
        app.state.client = httpx.AsyncClient(transport=transport, timeout=cfg.feed_timeout, trust_env=False)
        sender = Sender(app.state.db,cfg.rabbitmq,failpoint=cfg.failpoint) if workers and cfg.rabbitmq else None
        if sender:
            sender.start()
        try:
            yield
        finally:
            if sender:
                await run_in_threadpool(sender.stop)
            await app.state.client.aclose()

    app = FastAPI(title="MiniFeed API Gateway", lifespan=lifespan)

    @app.middleware("http")
    async def no_cache(request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse({"error":"invalid_input","detail":[{k:e[k] for k in ("type","loc","msg")} for e in exc.errors()]},422)

    @app.exception_handler(OperationConflict)
    async def conflict(request,exc):
        return JSONResponse({"error":"idempotency_conflict"},409)

    @app.exception_handler(sqlite3.Error)
    async def db_error(request,exc):
        log.exception("Gateway DB unavailable")
        return JSONResponse({"error":"gateway_database_unavailable"},503)

    @app.exception_handler(HTTPException)
    async def http_error(request,exc):
        return JSONResponse({"error":exc.detail},exc.status_code,headers=exc.headers)

    def user(request, *, required=False):
        auth = request.headers.get("Authorization")
        if not auth:
            if required:
                raise HTTPException(401,"login_required")
            return None
        scheme,_,token = auth.partition(" ")
        result = app.state.db.session(token) if scheme.lower()=="bearer" and token else None
        if not result:
            raise HTTPException(401,"invalid_or_expired_session")
        return result

    def auth_headers(u,key):
        return {"X-User-Id":u["user_id"],"Idempotency-Key":str(key)}

    async def feed_call(method,path,**kwargs):
        try:
            async with asyncio.timeout(cfg.feed_timeout):
                r = await app.state.client.request(method,cfg.feed+path,**kwargs)
            data = r.json()
        except (TimeoutError,httpx.HTTPError):
            raise HTTPException(503,"feed_unavailable")
        except ValueError:
            raise HTTPException(502,"invalid_feed_response")
        return r.status_code,data

    async def visible(post_id):
        status,body = await feed_call("GET",f"/internal/posts/{post_id}/status")
        if status != 200:
            return JSONResponse(body,status)
        if not isinstance(body,dict) or body.get("status") != "PUBLISHED" or body.get("postId") != str(post_id):
            raise HTTPException(502,"invalid_feed_response")
        return None

    async def enrich(items,u):
        ids = [p["postId"] for p in items]
        authors = app.state.db.username_map([p["authorId"] for p in items])
        likes = app.state.db.likes(u["user_id"] if u else None,ids)
        mapping,available = {},True
        if ids:
            try:
                async with asyncio.timeout(cfg.stats_deadline):
                    response = await app.state.client.post(cfg.stats+"/stats/batch",json={"postIds":ids},timeout=cfg.stats_deadline)
                    response.raise_for_status()
                    mapping = {p["postId"]:p for p in response.json()["items"]}
                    if not all(i in mapping and all(type(mapping[i][k]) is int and mapping[i][k]>=0 for k in ("likes","views")) for i in ids):
                        raise ValueError("invalid stats")
            except (TimeoutError,httpx.HTTPError,ValueError,TypeError,KeyError):
                available = False
        return [{**p,"authorName":authors.get(p["authorId"],p["authorId"]),
                 "likedByMe":likes.get(p["postId"],False),
                 "likes":mapping[p["postId"]]["likes"] if available else None,
                 "views":mapping[p["postId"]]["views"] if available else None,
                 "statsAvailable":available} for p in items],available

    @app.get("/health")
    def health():
        with app.state.db.connect() as db:
            db.execute("SELECT 1").fetchone()
        return {"status":"ok"}

    @app.post("/register",status_code=201)
    def register(body: Credentials):
        try:
            return app.state.db.register(body.username,body.password)
        except sqlite3.IntegrityError:
            raise HTTPException(409,"username_taken")

    @app.post("/login")
    def login(body: Credentials):
        result = app.state.db.login(body.username,body.password,cfg.session_ttl)
        if not result:
            raise HTTPException(401,"invalid_credentials")
        return result

    @app.get("/me")
    def me(request: Request):
        u=user(request,required=True)
        return {"userId":u["user_id"],"username":u["username"]}

    @app.post("/logout")
    def logout(request: Request):
        user(request,required=True)
        app.state.db.logout(request.headers["Authorization"].partition(" ")[2])
        return {"status":"ok"}

    @app.get("/feed")
    async def feed(request: Request,limit: Annotated[int,Query(ge=1,le=20)]=20,cursor: str|None=None):
        u=user(request)
        params={"limit":limit}
        if cursor is not None: params["cursor"]=cursor
        status,data=await feed_call("GET","/feed",params=params)
        if status != 200: return JSONResponse(data,status)
        items,available=await enrich(data["items"],u)
        return {"items":items,"nextCursor":data["nextCursor"],"statsAvailable":available}

    @app.post("/posts")
    async def create_post(request: Request,body: PostInput,key: Key):
        u=user(request,required=True)
        status,data=await feed_call("POST","/posts",headers=auth_headers(u,key),json=body.model_dump())
        return JSONResponse(data,status)

    @app.post("/posts/cancel")
    async def cancel(request: Request,key: Key):
        u=user(request,required=True)
        status,data=await feed_call("POST","/posts/cancel",headers=auth_headers(u,key))
        return JSONResponse(data,status)

    @app.get("/posts/{post_id}")
    async def open_post(request: Request,post_id: UUID,key: Key):
        u=user(request)
        actor=u["user_id"] if u else GUEST
        pid=str(post_id)
        previous=app.state.db.previous(actor,str(key),request_hash("view",pid))
        if previous is None:
            status,data=await feed_call("GET",f"/posts/{pid}")
            if status != 200: return JSONResponse(data,status)
            if not isinstance(data,dict) or data.get("postId") != pid or not all(isinstance(data.get(k),str) for k in ("authorId","text","createdAt")):
                raise HTTPException(502,"invalid_feed_response")
            result=app.state.db.accept_view(actor,str(key),pid,data)
        else:
            result=previous
        # Сохранённое содержимое и eventId неизменны, счётчики — актуальный снимок.
        items,_=await enrich([result["post"]],u)
        return {**items[0],"eventId":result["eventId"],"clientOpId":result["clientOpId"]}

    @app.get("/posts/{post_id}/comments")
    async def comments(request: Request,post_id: UUID):
        user(request)
        status,data=await feed_call("GET",f"/posts/{post_id}/comments")
        if status != 200: return JSONResponse(data,status)
        authors=app.state.db.username_map([c["authorId"] for c in data["items"]])
        return {"items":[{**c,"authorName":authors.get(c["authorId"],c["authorId"])} for c in data["items"]]}

    @app.post("/posts/{post_id}/comments")
    async def comment(request: Request,post_id: UUID,body: CommentInput,key: Key):
        u=user(request,required=True)
        status,data=await feed_call("POST",f"/posts/{post_id}/comments",headers=auth_headers(u,key),json=body.model_dump())
        if status in (200,201):
            data={**data,"authorName":u["username"]}
        return JSONResponse(data,status)

    @app.post("/posts/{post_id}/like")
    async def like(request: Request,post_id: UUID,body: LikeInput,key: Key):
        u=user(request,required=True)
        actor,pid=u["user_id"],str(post_id)
        previous=app.state.db.previous(actor,str(key),request_hash("like",pid,body.liked))
        if previous is not None: return previous
        error=await visible(pid)
        if error is not None: return error
        return app.state.db.accept_like(actor,str(key),pid,body.liked)

    @app.get("/")
    def index():
        # До этапа реализации клиента доступно интерактивное описание API.
        if (STATIC/"index.html").is_file():
            return FileResponse(STATIC/"index.html")
        return RedirectResponse("/docs")
    if STATIC.is_dir():
        app.mount("/static",StaticFiles(directory=STATIC),name="static")
    return app


app=create_app()
