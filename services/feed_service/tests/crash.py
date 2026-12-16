"""Дочерний процесс тестов. Аварийный выход без shutdown и освобождения lease."""

import asyncio
import json
import os
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from .conftest import Stand, uid


async def run(path, point):
    stand = Stand(path)
    stand.settings = replace(stand.settings, lease=0.5)
    async with stand.start() as a:
        saga = a.saga

        def crash(*args):
            # Снимок имитации внешнего хранилища для родительского процесса.
            path.with_suffix(".json").write_text(
                json.dumps(
                    {
                        "posts": a.nodes.posts,
                        "calls": a.nodes.calls,
                        "cancelled": [list(x) for x in a.nodes.cancelled],
                    }
                )
            )
            os._exit(73)

        row = saga.begin("A", uid(1), "пост")
        pid = row["postId"]
        if point == "pending":
            crash()
        if point == "delete_ack":
            with patch.object(saga, "finish", lambda lease: None):
                await saga.run(pid, "PENDING")
            saga.cancel("A", uid(1))
            delete = saga.storage.delete

            async def after_delete(node, pid):
                await delete(node, pid)
                crash()

            saga.storage.delete = after_delete
            await saga.recover()
        if point == "before_index":
            saga.index = crash
        if point == "indexed":
            saga.finish = crash
        put = saga.storage.put

        async def stop_put(node, obj):
            primary = node == row["primaryNode"]
            if not primary and point == "primary_saved":
                crash()
            await put(node, obj)
            if point == ("primary_ack" if primary else "replica_ack"):
                crash()

        saga.storage.put = stop_put
        await saga.run(pid, "PENDING")
        raise AssertionError("failpoint missed")


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]), sys.argv[2]))
