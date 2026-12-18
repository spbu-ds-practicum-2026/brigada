import asyncio
import json
from contextlib import asynccontextmanager
from uuid import UUID

import httpx
import pytest
from pydantic.alias_generators import to_snake

from feed.config import Settings
from feed.main import create_app


def uid(n):
    return str(UUID(int=n))


class Nodes:
    """Только HTTP-дубль. Состояние трёх узлов переживает пересоздание Feed."""

    def __init__(self):
        self.posts = [{}, {}, {}]
        self.comments = [{}, {}, {}]
        self.cancelled = [set(), set(), set()]
        self.offline = set()
        self.fail_put = {}
        self.lost = set()
        self.calls = []

    async def __call__(self, req):
        await asyncio.sleep(0)
        n = int(req.url.host[-1])
        path = req.url.path
        self.calls.append((n, req.method, path))
        if n in self.offline:
            raise httpx.ConnectError("offline")
        posts, comments, deleted = self.posts[n], self.comments[n], self.cancelled[n]
        if req.method == "PUT":
            if n in self.fail_put:
                return httpx.Response(self.fail_put[n])
            data = json.loads(req.content)
            pid = data["postId"]
            key = data.get("commentId", pid)
            post = key == pid
            assert path == f"/internal/posts/{pid}" + (
                "" if post else f"/comments/{key}"
            )
            if pid in deleted:
                return httpx.Response(409)
            if not post and pid not in posts:
                return httpx.Response(404)
            objects = posts if post else comments
            status = 201 if key not in objects else 200
            if objects.setdefault(key, data) != data:
                return httpx.Response(409)
            if n in self.lost:
                raise httpx.ReadTimeout("stored but response lost")
            return httpx.Response(status)
        if req.method == "DELETE":
            pid = path.split("/")[-1]
            assert path == f"/internal/posts/{pid}"
            deleted.add(pid)
            posts.pop(pid, None)
            for key, comment in list(comments.items()):
                if comment["postId"] == pid:
                    del comments[key]
            if n in self.lost:
                raise httpx.ReadTimeout("deleted but response lost")
            return httpx.Response(204)
        assert req.method == "GET"

        def wire(obj):
            return {to_snake(k): v for k, v in obj.items()}

        if path in ("/internal/posts", "/internal/comments"):
            objects = posts if path.endswith("posts") else comments
            return httpx.Response(
                200, json={"items": [wire(x) for x in objects.values()]}
            )
        pid = path.split("/")[2]
        if pid not in posts:
            return httpx.Response(404)
        if path == f"/posts/{pid}":
            return httpx.Response(200, json=wire(posts[pid]))
        assert path == f"/posts/{pid}/comments"
        return httpx.Response(
            200,
            json={"items": [wire(x) for x in comments.values() if x["postId"] == pid]},
        )

    def count(self, method, node=None):
        return sum(
            m == method and (node is None or n == node) for n, m, _ in self.calls
        )


class Stand:
    def __init__(self, path):
        self.nodes = Nodes()
        self.settings = Settings(
            path,
            tuple(f"http://node{n}" for n in range(3)),
            recovery_interval=0.03,
            sync_interval=0.03,
        )

    @asynccontextmanager
    async def start(self, workers=False):
        app = create_app(
            self.settings, transport=httpx.MockTransport(self.nodes), workers=workers
        )
        self.saga = app.state.saga
        self.db = self.saga.db
        self.replicas = app.state.replicas
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://feed"
            ) as self.client,
        ):
            yield self

    async def write(self, key=1, text="пост", pid=None, author="A", cancel=False):
        headers = {"X-User-Id": author, "Idempotency-Key": uid(key)}
        if cancel:
            return await self.client.post("/posts/cancel", headers=headers)
        path = f"/posts/{pid}/comments" if pid else "/posts"
        return await self.client.post(path, headers=headers, json={"text": text})

    def journal(self):
        return self.db.rows("SELECT * FROM replication_log")

    def first(self):
        return self.db.rows("SELECT * FROM post_publication")[0]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def stand(tmp_path, monkeypatch):
    # Первые два UUID имеют одну пару (0,1).
    ids = iter(UUID(int=i) for i in range(1, 100))
    monkeypatch.setattr("feed.saga.uuid4", lambda: next(ids))
    return Stand(tmp_path / "feed.db")


@pytest.fixture
async def api(stand, anyio_backend):
    async with stand.start():
        yield stand


async def eventually(condition):
    async with asyncio.timeout(4):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.fixture
def db_clock(monkeypatch):
    """Двигаем часы только внутри SQLite теста. Предикат lease остаётся настоящим."""
    from contextlib import contextmanager

    from feed.db import Database

    connect = Database.connect
    seconds = 0

    def advance(delta):
        nonlocal seconds
        seconds += delta

    @contextmanager
    def controlled(self, **kwargs):
        with connect(self, **kwargs) as db:
            db.create_function("julianday", 1, lambda _: 2461000.5 + seconds / 86400)
            yield db

    monkeypatch.setattr(Database, "connect", controlled)
    return advance
