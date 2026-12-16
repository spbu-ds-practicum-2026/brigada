import asyncio
import json
import logging
import subprocess
import sys
from pathlib import Path

import pytest

from feed.db import Database
from feed.models import Post
from feed.saga import LeaseLost
from feed.storage import ContractError

from .conftest import eventually, uid

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    "point,saved,copies",
    [
        ("pending", (0, 0), 0),
        ("primary_ack", (0, 0), 1),
        ("primary_saved", (1, 0), 1),
        ("replica_ack", (1, 0), 2),
        ("before_index", (1, 1), 2),
        ("indexed", (1, 1), 2),
        ("delete_ack", (1, 1), 1),
    ],
)
async def test_crash_and_restart(stand, point, saved, copies):
    path = stand.settings.db
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-m", "tests.crash", str(path), point],
        cwd=Path(__file__).parents[1],
        timeout=10,
        check=False,
    )
    assert result.returncode == 73
    snapshot = json.loads(path.with_suffix(".json").read_text())
    nodes = stand.nodes
    nodes.posts = snapshot["posts"]
    nodes.cancelled = list(map(set, snapshot["cancelled"]))
    db = Database(path)
    (row,) = db.rows("SELECT * FROM post_publication")
    pid = row["postId"]
    assert row["status"] == ("COMPENSATING" if point == "delete_ack" else "PENDING")
    assert (row["primarySaved"], row["replicaSaved"]) == saved
    assert row["feedIndexed"] == (point == "indexed")
    assert sum(pid in x for x in nodes.posts) == copies
    primary, replica = row["primaryNode"], row["replicaNode"]
    route = f"/internal/posts/{pid}"
    expected = [[n, "PUT", route] for n in (primary, replica)][:copies]
    if point == "delete_ack":
        expected = [
            [primary, "PUT", route],
            [replica, "PUT", route],
            [primary, "DELETE", route],
        ]
    assert snapshot["calls"] == expected
    assert len(db.rows("SELECT * FROM feed_index")) == int(point == "indexed")
    print(
        point,
        {
            "postId": pid,
            "clientOpId": row["clientOpId"],
            "saved": saved,
            "copies": copies,
        },
    )
    async with stand.start(workers=True) as a:
        if point == "delete_ack":
            assert pid in nodes.cancelled[row["primaryNode"]]
            await eventually(lambda: a.first()["status"] == "CANCELLED")
            assert [call for call in nodes.calls if call[1] == "DELETE"] == [
                (primary, "DELETE", route),
                (replica, "DELETE", route),
            ]
            assert all(pid in nodes.cancelled[n] for n in (primary, replica))
            assert not any(nodes.posts) and a.first()["text"] is None
            assert not db.rows("SELECT * FROM feed_index")
            return
        await eventually(lambda: a.first()["status"] == "PUBLISHED")
        assert [call for call in nodes.calls if call[1] == "PUT"] == [
            (n, "PUT", route) for n, flag in zip((primary, replica), saved) if not flag
        ]
        assert len(db.rows("SELECT * FROM feed_index")) == 1
        assert sum(len(x) for x in nodes.posts) == 2
        for node in (row["primaryNode"], row["replicaNode"]):
            assert nodes.posts[node] == {
                pid: Post.model_validate(dict(row)).model_dump()
            }
        assert [x["postId"] for x in (await a.client.get("/feed")).json()["items"]] == [
            pid
        ]
        assert (await a.write()).status_code == 200


def pause_indexed(a, monkeypatch):
    def stop(lease):
        raise InterruptedError

    monkeypatch.setattr(a.saga, "finish", stop)


async def test_cancel_contract_and_tombstone(api, monkeypatch):
    a = api
    a.nodes.offline.add(1)
    pause_indexed(a, monkeypatch)
    with pytest.raises(InterruptedError):
        await a.write()
    row = a.first()
    pid = row["postId"]
    for key, author in [(1, "B"), (8, "A")]:
        r = await a.write(key, author=author, cancel=True)
        assert r.status_code == 404 and r.json() == {"error": "not_found"}
    a.nodes.offline.clear()
    for cancel in (True, True, False):
        r = await a.write(cancel=cancel)
        assert r.status_code == 202 and r.json() == {
            "clientOpId": uid(1),
            "postId": pid,
            "status": "COMPENSATING",
        }
    assert not a.db.rows("SELECT * FROM feed_index")
    assert a.journal()[0]["status"] == "CANCELLED"
    assert (
        a.first()["leaseVersion"] == row["leaseVersion"] + 1
        and a.first()["leaseUntil"] is None
    )
    with pytest.raises(LeaseLost):
        a.saga.index(row)
    a.nodes.offline.add(0)
    await a.saga.recover()
    assert a.first()["status"] == "COMPENSATING"
    assert pid in a.nodes.cancelled[1]  # replicaSaved=false
    a.nodes.offline.clear()
    a.nodes.lost.add(0)
    await a.saga.recover()
    assert not any(a.nodes.posts) and a.first()["status"] == "COMPENSATING"
    a.nodes.lost.clear()
    await a.saga.recover()
    for cancel in (True, False):
        r = await a.write(cancel=cancel)
        assert r.status_code == 200 and r.json() == {
            "clientOpId": uid(1),
            "postId": pid,
            "status": "CANCELLED",
        }
    assert (await a.write(text="изменено")).status_code == 409
    assert {k for k, v in dict(a.first()).items() if v is not None} == {
        "authorId",
        "clientOpId",
        "requestHash",
        "postId",
        "status",
    }
    assert (await a.client.get(f"/posts/{pid}")).status_code == 404
    assert a.journal()[0]["status"] == "CANCELLED"


async def test_published_cancel(api):
    post = await api.write()
    r = await api.write(cancel=True)
    assert r.status_code == 409 and r.json() == post.json()
    assert len((await api.client.get("/feed")).json()["items"]) == 1
    assert api.nodes.count("DELETE") == 0


async def test_compensation_during_sync(api, monkeypatch, caplog):
    a = api
    with monkeypatch.context() as m:
        pause_indexed(a, m)
        with pytest.raises(InterruptedError):
            await a.write()
    pid = a.first()["postId"]
    await a.write(cancel=True)
    a.nodes.offline.add(1)
    await a.saga.recover()
    assert pid in a.nodes.posts[1] and pid not in a.nodes.posts[0]
    assert a.first()["status"] == "COMPENSATING"
    a.nodes.offline.clear()
    with caplog.at_level(logging.INFO):
        await a.replicas.synchronize()
        assert "status=COMPENSATING" in caplog.text
        assert not await a.replicas.repair(Post(**a.nodes.posts[1][pid]), 0)
    assert a.nodes.count("PUT") == 2
    await a.saga.recover()
    assert a.first()["status"] == "CANCELLED" and not any(a.nodes.posts)


async def test_worker_and_request(api, monkeypatch, caplog):
    a = api
    row = a.saga.begin("A", uid(1), "пост")
    entered, resume = asyncio.Event(), asyncio.Event()
    put = a.saga.storage.put

    async def hold_replica(node, obj):
        if node == 1:
            entered.set()
            await resume.wait()
        await put(node, obj)

    monkeypatch.setattr(a.saga.storage, "put", hold_replica)
    task = asyncio.create_task(a.saga.recover())
    await asyncio.wait_for(entered.wait(), 2)
    with caplog.at_level(logging.INFO):
        await a.replicas.synchronize()
        assert "status=PENDING" in caplog.text
    r = await a.write()
    assert r.status_code == 202 and r.json()["postId"] == row["postId"]
    assert (await a.write(text="другое")).status_code == 409
    assert a.first()["leaseVersion"] == 1 and a.nodes.count("PUT") == 1
    resume.set()
    await task
    assert a.first()["status"] == "PUBLISHED" and a.nodes.count("PUT") == 2


@pytest.mark.parametrize("new_owner", [False, True])
async def test_late_response(stand, monkeypatch, new_owner, db_clock):
    async with stand.start() as a:
        reply, resume = asyncio.Event(), asyncio.Event()
        put = a.saga.storage.put

        async def late(node, obj):
            await put(node, obj)
            reply.set()
            await resume.wait()

        monkeypatch.setattr(a.saga.storage, "put", late)
        task = asyncio.create_task(a.write())
        await asyncio.wait_for(reply.wait(), 2)
        old = a.first()
        pid = old["postId"]
        db_clock(stand.settings.lease + 1)
        if new_owner:
            owner = a.saga.claim(pid, "PENDING")
            assert owner["leaseVersion"] == old["leaseVersion"] + 1
        before = dict(a.first())
        resume.set()
        assert (await task).status_code == 202
        assert dict(a.first()) == before and not a.first()["primarySaved"]
        assert a.nodes.count("PUT") == 1
        for action in (a.saga.index, a.saga.finish):
            with pytest.raises(LeaseLost):
                action(old)
        monkeypatch.setattr(a.saga.storage, "put", put)
        if new_owner:
            await a.saga.publish(owner)
        else:
            await a.saga.recover()
        assert a.first()["status"] == "PUBLISHED" and a.nodes.count("PUT") == 3


async def test_delayed_put_after_cancel(api, monkeypatch, db_clock):
    a = api
    hold, resume = asyncio.Event(), asyncio.Event()
    put = a.saga.storage.put
    rejected = []

    async def delay(node, obj):
        hold.set()
        await resume.wait()
        try:
            await put(node, obj)
        except ContractError as exc:
            rejected.append(exc.args[0])
            raise

    monkeypatch.setattr(a.saga.storage, "put", delay)
    task = asyncio.create_task(a.write())
    await asyncio.wait_for(hold.wait(), 2)
    pid = a.first()["postId"]
    await a.write(cancel=True)
    await a.saga.recover()
    tombstone = dict(a.first())
    assert tombstone["status"] == "CANCELLED"
    assert all(pid in a.nodes.cancelled[n] for n in (0, 1))
    await a.saga.storage.delete(0, pid)
    db_clock(a.settings.lease + a.settings.timeout + 1)
    resume.set()
    assert (await task).json()["status"] == "CANCELLED"
    assert rejected == [409] and dict(a.first()) == tombstone
    assert a.nodes.count("PUT") == 1 and not any(a.nodes.posts)
    assert not a.db.rows("SELECT * FROM feed_index")


async def test_expiry_rolls_back_index(stand, db_clock):
    async with stand.start() as a:
        row = a.saga.begin("A", uid(1), "пост")
        pid = row["postId"]
        lease = a.saga.claim(pid, "PENDING")

        def late_transaction():
            with a.saga.step(lease, "feedIndexed=1") as db:
                db.execute(
                    "INSERT INTO feed_index VALUES(?,?)", (pid, row["createdAt"])
                )
                db_clock(stand.settings.lease + 1)

        with pytest.raises(LeaseLost):
            await asyncio.to_thread(late_transaction)
        assert not a.first()["feedIndexed"] and not a.db.rows(
            "SELECT * FROM feed_index"
        )


async def test_lease_cannot_authorize_wrong_operation(api):
    row = api.saga.begin("A", uid(1), "пост")
    pid = row["postId"]
    owner = api.saga.claim(pid, "PENDING")
    with pytest.raises(LeaseLost):
        await api.saga.compensate(owner)
    assert api.first()["status"] == "PENDING" and not api.nodes.calls
    await api.write(cancel=True)
    cleanup = api.saga.claim(pid, "COMPENSATING")
    for action in (api.saga.index, api.saga.finish):
        with pytest.raises(LeaseLost):
            action(cleanup)
    with pytest.raises(LeaseLost):
        await api.saga.publish(cleanup)
    assert not api.nodes.calls
    assert api.first()["status"] == "COMPENSATING"


@pytest.mark.parametrize("expire_after", [0, 1])
async def test_expired_delete_handler(api, monkeypatch, db_clock, expire_after):
    row = api.saga.begin("A", uid(1), "пост")
    await api.write(cancel=True)
    pid = row["postId"]
    original = api.saga.storage.delete

    async def expire(node, pid):
        await original(node, pid)
        if node == expire_after:
            db_clock(api.settings.lease + 1)

    monkeypatch.setattr(api.saga.storage, "delete", expire)
    await api.saga.recover()
    assert api.first()["status"] == "COMPENSATING" and api.first()["text"] == "пост"
    assert api.nodes.count("DELETE") == expire_after + 1
    monkeypatch.setattr(api.saga.storage, "delete", original)
    await api.saga.recover()
    assert api.first()["status"] == "CANCELLED" and api.first()["text"] is None
    assert [n for n, method, path in api.nodes.calls if method == "DELETE"] == [0, 1][
        : expire_after + 1
    ] + [0, 1]
    assert all(pid in api.nodes.cancelled[n] for n in (0, 1))


async def test_compensation_paused_before_second_delete(api, monkeypatch, caplog):
    with monkeypatch.context() as m:
        pause_indexed(api, m)
        with pytest.raises(InterruptedError):
            await api.write()
    pid = api.first()["postId"]
    await api.write(cancel=True)
    api.nodes.offline.add(1)
    waiting, resume = asyncio.Event(), asyncio.Event()
    delete = api.saga.storage.delete

    async def pause(node, pid):
        if node == 1:
            waiting.set()
            await resume.wait()
        await delete(node, pid)

    monkeypatch.setattr(api.saga.storage, "delete", pause)
    task = asyncio.create_task(api.saga.recover())
    try:
        await asyncio.wait_for(waiting.wait(), 2)
        assert not api.nodes.posts[0] and pid in api.nodes.posts[1]
        api.nodes.offline.clear()
        source = Post(**api.nodes.posts[1][pid])
        with caplog.at_level(logging.INFO):
            await api.replicas.synchronize()
            assert f"postId={pid} status=COMPENSATING" in caplog.text
            assert not await api.replicas.repair(source, 0)
        assert api.nodes.count("PUT") == 2 and api.nodes.count("DELETE") == 1
        assert api.first()["status"] == "COMPENSATING"
    finally:
        resume.set()
        await task
    assert api.first()["status"] == "CANCELLED" and not any(api.nodes.posts)
    # Даже если сверка увидит старый снимок после удаления, PUT запрещён.
    api.nodes.posts[1][pid] = source.model_dump()
    await api.replicas.synchronize()
    assert not await api.replicas.repair(source, 0)
    assert api.nodes.count("PUT") == 2 and not api.journal()


async def test_tombstone_persists_on_restart(stand):
    async with stand.start() as a:
        row = a.saga.begin("A", uid(1), "пост")
        await a.write(cancel=True)
        await a.saga.recover()
    async with stand.start(workers=True) as a:
        for cancel in (False, True):
            response = await a.write(cancel=cancel)
            assert response.status_code == 200 and response.json() == {
                "postId": row["postId"],
                "clientOpId": uid(1),
                "status": "CANCELLED",
            }
        assert (await a.write(text="изменено")).status_code == 409
        assert a.nodes.count("PUT") == 0 and a.first()["text"] is None


async def test_missing_is_durable_before_publication(api, monkeypatch):
    api.nodes.offline.add(0)
    original = api.saga.finish

    def verify(lease):
        reopened = Database(api.settings.db)
        pending = reopened.publication(lease["postId"])
        assert pending["feedIndexed"] == 1 and pending["status"] == "PENDING"
        assert not reopened.page(None, 20)
        (entry,) = reopened.rows("SELECT * FROM replication_log")
        assert dict(entry) == {
            "objectType": "post",
            "postId": lease["postId"],
            "objectId": lease["postId"],
            "targetNode": 0,
            "status": "MISSING",
        }
        original(lease)

    monkeypatch.setattr(api.saga, "finish", verify)
    assert (await api.write()).status_code == 201
    assert api.first()["status"] == "PUBLISHED" and api.first()["missingNode"] == 0


async def test_false_delete_ack_is_not_success(api, monkeypatch):
    import httpx

    row = api.saga.begin("A", uid(1), "пост")
    await api.write(cancel=True)
    original = type(api.nodes).__call__

    async def bad_delete(nodes, req):
        if req.method == "DELETE" and req.url.host == "node0":
            return httpx.Response(200)
        return await original(nodes, req)

    with monkeypatch.context() as m:
        m.setattr(type(api.nodes), "__call__", bad_delete)
        await api.saga.recover()
    assert api.first()["status"] == "COMPENSATING"
    assert row["postId"] in api.nodes.cancelled[1]
    await api.saga.recover()
    assert api.first()["status"] == "CANCELLED"
