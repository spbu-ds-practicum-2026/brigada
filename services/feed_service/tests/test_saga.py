import asyncio
import json
import logging
import subprocess
import sys
from dataclasses import replace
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
            assert nodes.count("DELETE") == 2
            assert not any(nodes.posts) and a.first()["text"] is None
            assert not db.rows("SELECT * FROM feed_index")
            return
        await eventually(lambda: a.first()["status"] == "PUBLISHED")
        assert nodes.count("PUT") == 2 - sum(saved)
        assert sum(len(x) for x in nodes.posts) == 2
        for node in (row["primaryNode"], row["replicaNode"]):
            assert list(nodes.posts[node]) == [pid]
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
async def test_late_response(stand, monkeypatch, new_owner):
    stand.settings = replace(stand.settings, lease=0.15)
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
        await asyncio.sleep(0.18)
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


async def test_delayed_put_after_cancel(api, monkeypatch):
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
    resume.set()
    assert (await task).json()["status"] == "CANCELLED"
    assert rejected == [409] and dict(a.first()) == tombstone
    assert a.nodes.count("PUT") == 1 and not any(a.nodes.posts)
    assert not a.db.rows("SELECT * FROM feed_index")


async def test_expiry_rolls_back_index(stand):
    import time

    stand.settings = replace(stand.settings, lease=0.1)
    async with stand.start() as a:
        row = a.saga.begin("A", uid(1), "пост")
        pid = row["postId"]
        lease = a.saga.claim(pid, "PENDING")

        def late_transaction():
            with a.saga.step(lease, "feedIndexed=1") as db:
                db.execute(
                    "INSERT INTO feed_index VALUES(?,?)", (pid, row["createdAt"])
                )
                time.sleep(0.15)

        with pytest.raises(LeaseLost):
            await asyncio.to_thread(late_transaction)
        assert not a.first()["feedIndexed"] and not a.db.rows(
            "SELECT * FROM feed_index"
        )
