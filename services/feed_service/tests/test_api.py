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


async def test_gateway_status(api, monkeypatch):
    def pause(lease):
        raise InterruptedError

    with monkeypatch.context() as m:
        m.setattr(api.saga, "finish", pause)
        with pytest.raises(InterruptedError):
            await api.write()
    pid = api.first()["postId"]
    path = f"/internal/posts/{pid}/status"
    calls = api.nodes.calls.copy()
    hidden = await api.client.get(path)
    assert hidden.status_code == 404 and hidden.json() == {"error": "not_found"}
    api.saga.finish(api.first())
    api.nodes.offline = {0, 1}
    status = await api.client.get(path)
    assert status.status_code == 200 and status.json() == {
        "postId": pid,
        "status": "PUBLISHED",
    }
    assert calls == api.nodes.calls
    for url in (f"/posts/{pid}", "/feed"):
        assert (await api.client.get(url)).status_code == 503
    api.nodes.offline.clear()
    api.nodes.posts[0].clear()
    api.nodes.posts[1].clear()
    assert (await api.client.get(f"/posts/{pid}")).status_code == 503


async def test_invalid_requests_do_not_reserve_key(api):
    headers = {
        "Idempotency-Key": uid(1),
        "X-User-Id": "A",
        "content-type": "application/json",
    }
    for payload in [
        b"{}",
        b'{"text":null}',
        b'{"text":"x","authorId":"B"}',
        b'{"text":NaN}',
        b'{"text":"\\ud800"}',
        b"[",
    ]:
        result = await api.client.post("/posts", content=payload, headers=headers)
        assert result.status_code == 422 and result.json()["detail"]
    for change in (
        {"Idempotency-Key": "invalid"},
        {"X-User-Id": " "},
        {"X-User-Id": "a" * 101},
    ):
        result = await api.client.post(
            "/posts", json={"text": "x"}, headers={**headers, **change}
        )
        assert result.status_code == 422
    assert not api.nodes.calls and not api.db.rows("SELECT * FROM post_publication")
    pid = (await api.write(text="й")).json()["postId"]
    for text in ("", " \t ", "x" * 301):
        assert (await api.write(2, text, pid)).status_code == 422
    assert not api.db.rows("SELECT * FROM comment_operations")
    assert (await api.write(2, "я", pid)).status_code == 201


async def test_keys_scoped_by_author_and_operation(api):
    post = await api.write(text="  abc  ")
    pid = post.json()["postId"]
    assert (await api.write(text="abc")).status_code == 200
    assert (await api.write(1, "abc", pid)).status_code == 409
    replies = await asyncio.gather(
        *(api.write(2, "abc", pid, author=user) for user in ("A", "B"))
    )
    assert {r.status_code for r in replies} == {201}
    assert len({r.json()["commentId"] for r in replies}) == 2
    assert (await api.write(2, "abc")).status_code == 409
    assert len(api.db.rows("SELECT * FROM comment_operations")) == 2
    assert len(api.db.rows("SELECT * FROM post_publication")) == 1
