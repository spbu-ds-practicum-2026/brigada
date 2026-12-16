import asyncio
from dataclasses import replace

import pytest

from feed.models import placement
from feed.replication import Replication

from .conftest import eventually, uid

pytestmark = pytest.mark.anyio


async def test_two_copies_and_replays(stand):
    async with stand.start() as a:
        r = await a.write()
        pid = r.json()["postId"]
        assert r.status_code == 201
        comment = await a.write(2, "комментарий", pid)
        assert comment.status_code == 201
    async with stand.start() as a:
        r = await a.write()
        assert r.status_code == 200 and r.json() == {
            "clientOpId": uid(1),
            "postId": pid,
            "status": "PUBLISHED",
            "message": "пост уже создан и опубликован",
        }
        replay = await a.write(2, "комментарий", pid)
        assert replay.status_code == 200 and replay.json() == comment.json()
        assert a.nodes.count("PUT") == 4
        assert (await a.write(text="изменено")).status_code == 409
        assert (await a.write(2, "другой", pid)).status_code == 409
        assert (await a.write(1, "пост", pid)).status_code == 409
        assert (await a.write(2, "комментарий", uid(8))).status_code == 409
        assert (await a.client.get(f"/posts/{pid}")).json()["text"] == "пост"
        assert (await a.client.get(f"/posts/{pid}/comments")).json()["items"] == [
            comment.json()
        ]
        assert not a.journal()
        for objects in (a.nodes.posts, a.nodes.comments):
            assert objects[0] == objects[1] and len(objects[0]) == 1 and not objects[2]
        assert (await a.write(author="B")).json()["postId"] != pid


@pytest.mark.parametrize("down", [0, 1], ids=["primary", "replica"])
async def test_outage_and_background_sync(stand, down, monkeypatch):
    # Открываем проход только после возврата узла. Цикл запускает сам Feed.
    ready = asyncio.Event()
    synchronize = Replication.synchronize

    async def gated_sync(replicas):
        await ready.wait()
        await synchronize(replicas)

    monkeypatch.setattr(Replication, "synchronize", gated_sync)
    async with stand.start(workers=True) as a:
        nodes = a.nodes
        old = (await a.write()).json()["postId"]
        assert placement(old) == (0, 1)
        assert (await a.write(2, "старый", old)).status_code == 201
        nodes.offline.add(down)
        assert (await a.client.get(f"/posts/{old}")).json()["text"] == "пост"
        assert (await a.client.get(f"/posts/{old}/comments")).json()["items"][0][
            "text"
        ] == "старый"
        c1 = await a.write(3, "на старом", old)
        post = await a.write(4, "новый")
        pid = post.json()["postId"]
        c2 = await a.write(5, "на новом", pid)
        assert c1.status_code == post.status_code == c2.status_code == 201
        assert (await a.write(4, cancel=True)).status_code == 409
        row = a.db.publication(pid)
        assert (row["primarySaved"], row["replicaSaved"], row["missingNode"]) == (
            down,
            1 - down,
            down,
        )
        ids = {c1.json()["commentId"], c2.json()["commentId"], pid}
        assert {r["objectId"] for r in a.journal()} == ids
        assert all(
            r["status"] == "MISSING" and r["targetNode"] == down for r in a.journal()
        )
        before = len(nodes.calls)
        nodes.offline.clear()
        ready.set()
        await eventually(lambda: all(r["status"] == "REPAIRED" for r in a.journal()))
        assert len(a.journal()) == 3
        assert {r["objectId"] for r in a.journal()} == ids
        writes = [
            path
            for n, method, path in nodes.calls[before:]
            if method == "PUT" and n == down
        ]
        assert writes[0] == f"/internal/posts/{pid}"
        assert set(writes[1:]) == {
            f"/internal/posts/{old}/comments/{c1.json()['commentId']}",
            f"/internal/posts/{pid}/comments/{c2.json()['commentId']}",
        }
        assert not nodes.posts[2] and not nodes.comments[2]
        assert nodes.comments[down][c1.json()["commentId"]] == c1.json()
        assert nodes.comments[down][c2.json()["commentId"]] == c2.json()
        assert nodes.posts[down][pid] == {
            k: row[k] for k in ("authorId", "postId", "createdAt", "text")
        }
        assert nodes.posts[0] == nodes.posts[1] and len(nodes.posts[0]) == 2
        assert nodes.comments[0] == nodes.comments[1] and len(nodes.comments[0]) == 3
        nodes.offline.add(1 - down)
        assert (await a.client.get(f"/posts/{pid}")).json()["text"] == "новый"
        assert (await a.client.get(f"/posts/{pid}/comments")).json()["items"] == [
            c2.json()
        ]


async def test_both_down(api):
    a = api
    a.nodes.offline = {0, 1}
    assert (await a.write()).status_code == 503
    assert a.first()["status"] == "PENDING" and not a.journal()
    assert not (await a.client.get("/feed")).json()["items"]
    a.nodes.offline.clear()
    pid = (await a.write()).json()["postId"]
    assert pid == a.first()["postId"]
    a.nodes.offline = {0, 1}
    assert (await a.write(2, "x", pid)).status_code == 503
    op = a.db.rows("SELECT * FROM comment_operations")[0]
    assert op["status"] == "PENDING"
    assert (await a.client.get(f"/posts/{pid}")).status_code == 503
    a.nodes.offline.clear()
    assert (await a.write(2, "x", pid)).json()["commentId"] == op["objectId"]


@pytest.mark.parametrize("code", [409, 422, 500, 202])
async def test_contract_is_not_outage(api, code):
    a = api
    a.nodes.fail_put[0] = code
    assert (await a.write()).status_code == 503
    assert a.nodes.count("PUT") == 2 and a.first()["replicaSaved"]
    a.nodes.fail_put.clear()
    a.nodes.offline.add(0)
    await a.saga.recover()
    assert a.first()["status"] == "PENDING" and not a.journal()
    a.nodes.offline.clear()
    pid = (await a.write()).json()["postId"]
    a.nodes.fail_put[1] = code
    assert (await a.write(2, "c", pid)).status_code == 503
    assert not (await a.client.get(f"/posts/{pid}/comments")).json()["items"]
    a.nodes.fail_put.clear()
    assert (await a.write(2, "c", pid)).status_code == 201


async def test_lost_response_and_failed_repair(api):
    a = api
    a.nodes.lost.add(1)
    pid = (await a.write()).json()["postId"]
    assert (await a.write(2, "c", pid)).status_code == 201
    assert a.nodes.posts[0] == a.nodes.posts[1]
    a.nodes.lost.clear()
    a.nodes.fail_put[1] = 409
    await a.replicas.synchronize()
    assert [r["status"] for r in a.journal()] == ["MISSING", "MISSING"]
    a.nodes.fail_put.clear()
    await a.replicas.synchronize()
    assert [r["status"] for r in a.journal()] == ["REPAIRED", "REPAIRED"]


async def test_repair_without_log(api):
    a = api
    pid = (await a.write()).json()["postId"]
    await a.write(2, "c", pid)
    a.nodes.posts[0].clear()
    a.nodes.comments[0].clear()
    assert not a.journal()
    await a.replicas.synchronize()
    assert (
        a.nodes.posts[0] == a.nodes.posts[1]
        and a.nodes.comments[0] == a.nodes.comments[1]
    )
    writes = [path for _, method, path in a.nodes.calls if method == "PUT"]
    assert writes[-2:] == [writes[0], writes[2]]


async def test_read_repair_and_union(api, monkeypatch):
    a = api
    a.nodes.offline.add(0)
    pid = (await a.write()).json()["postId"]
    a.nodes.offline.clear()
    path = f"/posts/{pid}"
    assert (await a.client.get(path)).status_code == 200
    assert pid in a.nodes.posts[0]
    monkeypatch.setattr(
        "feed.replication.created_at", lambda: "2026-01-01T00:00:00.000000Z"
    )
    comments = [(await a.write(i, str(i), pid)).json() for i in (2, 3, 4)]
    for node in (0, 1):
        del a.nodes.comments[node][comments[node]["commentId"]]
    result = (await a.client.get(path + "/comments")).json()["items"]
    assert result == sorted(comments, key=lambda c: c["commentId"])
    assert a.nodes.comments[0] == a.nodes.comments[1]


async def test_comment_before_parent_sync(api):
    api.nodes.offline.add(1)
    pid = (await api.write()).json()["postId"]
    api.nodes.offline.clear()
    assert (await api.write(2, "c", pid)).status_code == 201
    assert api.nodes.comments[1] == api.nodes.comments[0]


async def test_deadline(stand, monkeypatch):
    stand.settings = replace(stand.settings, timeout=0.05)
    original = type(stand.nodes).__call__

    async def hang(self, req):
        if req.url.host == "node0":
            await asyncio.Event().wait()
        return await original(self, req)

    monkeypatch.setattr(type(stand.nodes), "__call__", hang)
    async with stand.start() as a, asyncio.timeout(2):
        pid = (await a.write()).json()["postId"]
        assert a.first()["missingNode"] == 0
        assert (await a.client.get(f"/posts/{pid}")).status_code == 200


async def test_read_overlaps_new_comment(api, monkeypatch):
    pid = (await api.write()).json()["postId"]
    original = api.replicas.read_copy
    calls = 0

    async def pause_after_reads(*args):
        nonlocal calls
        result = await original(*args)
        calls += 1
        if calls == 2:
            assert (await api.write(2, "новый", pid)).status_code == 201
        return result

    monkeypatch.setattr(api.replicas, "read_copy", pause_after_reads)
    path = f"/posts/{pid}/comments"
    assert (await api.client.get(path)).json() == {"items": []}
    assert (await api.client.get(path)).json()["items"][0]["text"] == "новый"


async def test_pending_comment_after_restart(stand):
    async with stand.start() as a:
        pid = (await a.write()).json()["postId"]
        a.nodes.lost = {0, 1}
        assert (await a.write(2, "x", pid)).status_code == 503
        expected = next(iter(a.nodes.comments[0].values()))
    async with stand.start() as a:
        a.nodes.lost.clear()
        assert (await a.write(2, "x", pid)).json() == expected
        assert (await a.write(2, "x", pid)).status_code == 200


async def test_partial_comment_not_silently_lost(api):
    pid = (await api.write()).json()["postId"]
    api.nodes.offline.add(1)
    assert (await api.write(2, "x", pid)).status_code == 201
    api.nodes.offline = {0}
    assert (await api.client.get(f"/posts/{pid}/comments")).status_code == 503


async def test_corrupt_source_never_replicated(api):
    pid = (await api.write()).json()["postId"]
    path = f"/posts/{pid}"
    comment = (await api.write(2, "reply", pid)).json()
    cid = comment["commentId"]
    nodes = api.nodes
    original = nodes.posts[1].pop(pid)
    nodes.posts[0][pid] = {**original, "text": "corrupt"}
    nodes.comments[1].clear()
    nodes.comments[0][cid] = {**comment, "authorId": "unexpected"}
    await api.replicas.synchronize()
    assert not nodes.posts[1]
    assert (await api.client.get(path)).status_code == 502
    nodes.posts[0][pid] = original
    await api.replicas.synchronize()
    assert nodes.posts[1][pid] == original and not nodes.comments[1]
    assert (await api.client.get(path + "/comments")).status_code == 502
    assert not nodes.comments[1]
    nodes.comments[0][cid] = comment
    await api.replicas.synchronize()
    assert nodes.comments[1] == {cid: comment}


async def test_untracked_comment_is_not_a_source(api):
    pid = (await api.write()).json()["postId"]
    obj = (await api.write(2, "reply", pid)).json()
    api.nodes.comments[0]["extra"] = {**obj, "commentId": "extra"}
    await api.replicas.synchronize()
    assert (await api.client.get(f"/posts/{pid}/comments")).json() == {"items": [obj]}
    assert "extra" not in api.nodes.comments[1]
    assert not api.journal()


async def test_alternating_comment_conflicts(api):
    pid = (await api.write()).json()["postId"]
    api.nodes.fail_put = {0: 409, 1: 409}
    assert (await api.write(2, "c", pid)).status_code == 503
    # Узел 0 уже подтвердил повтор, узел 1 ещё отвечает 409.
    del api.nodes.fail_put[0]
    assert (await api.write(2, "c", pid)).status_code == 503
    api.nodes.offline.add(0)
    api.nodes.fail_put.clear()
    r = await api.write(2, "c", pid)
    assert r.status_code == 201
    assert api.nodes.comments[0] == api.nodes.comments[1]
    assert not api.db.rows("SELECT * FROM write_errors")
