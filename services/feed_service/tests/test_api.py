import asyncio
import base64

import pytest

from .conftest import uid

pytestmark = pytest.mark.anyio


async def test_pages_and_visibility(api, monkeypatch):
    a = api
    with monkeypatch.context() as m:
        m.setattr("feed.saga.created_at", lambda: "2020-01-01T00:00:00.000000Z")
        for i in range(1, 42):
            assert (await a.write(i)).status_code == 201
    with monkeypatch.context() as m:

        def stop(lease):
            raise InterruptedError

        m.setattr(a.saga, "finish", stop)
        with pytest.raises(InterruptedError):
            await a.write(42)
    pid = uid(42)
    assert a.db.publication(pid)["feedIndexed"]
    assert sum(pid in posts for posts in a.nodes.posts) == 2
    for suffix in ("", "/comments"):
        assert (
            await a.client.get(f"/posts/{pid}{suffix}", headers={"X-User-Id": "B"})
        ).status_code == 404
    assert (await a.write(99, "до", pid, author="B")).status_code == 404
    page = (await a.client.get("/feed?limit=20")).json()
    seen = []
    for count in (20, 20, 1):
        assert len(page["items"]) == count
        seen.extend(x["postId"] for x in page["items"])
        if len(seen) == 20:
            assert (await a.write(43)).status_code == 201
        if page["nextCursor"] is not None:
            page = (
                await a.client.get("/feed", params={"cursor": page["nextCursor"]})
            ).json()
    assert page["nextCursor"] is None
    assert seen == [uid(i) for i in range(41, 0, -1)]
    a.saga.finish(a.db.publication(pid))
    assert [x["postId"] for x in (await a.client.get("/feed")).json()["items"]].count(
        pid
    ) == 1
    assert (await a.write(99, "после", pid, author="B")).status_code == 201


@pytest.mark.parametrize(
    "cursor", ["", "!!!", "e30=", base64.urlsafe_b64encode(b"bad|id").decode(), "☃"]
)
async def test_bad_cursor(api, cursor):
    assert (await api.client.get("/feed", params={"cursor": cursor})).status_code == 400


async def test_validation(api):
    for limit in (0, 21):
        assert (await api.client.get(f"/feed?limit={limit}")).status_code == 422
    for text in ("", "  ", "я" * 501):
        assert (await api.write(text=text)).status_code == 422
    assert (await api.client.post("/posts", json={"text": "x"})).status_code == 422
    pid = (await api.write(text="я" * 500)).json()["postId"]
    assert (await api.write(2, "я" * 301, pid)).status_code == 422
    assert (await api.write(2, "я" * 300, pid)).status_code == 201


async def test_concurrent_requests(api):
    posts = await asyncio.gather(*(api.write() for _ in range(12)))
    assert sum(r.status_code == 201 for r in posts) == 1
    assert {r.status_code for r in posts} <= {200, 201, 202}
    assert {r.json()["postId"] for r in posts} == {uid(1)}
    comments = await asyncio.gather(*(api.write(2, "c", uid(1)) for _ in range(12)))
    assert sum(r.status_code == 201 for r in comments) == 1
    assert len({r.json()["commentId"] for r in comments}) == 1
    assert all(len(node) == 1 for node in api.nodes.comments[:2])
    assert api.nodes.count("PUT") == 4  # два для поста, два для комментария
    assert len(api.db.rows("SELECT * FROM feed_index")) == 1


async def test_atomic_claim_threads(api):
    row = api.saga.begin("A", uid(1), "пост")
    claims = await asyncio.gather(
        *(
            asyncio.to_thread(api.saga.claim, row["postId"], "PENDING")
            for _ in range(10)
        )
    )
    assert sum(c is not None for c in claims) == 1
