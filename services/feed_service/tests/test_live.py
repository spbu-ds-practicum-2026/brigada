"""Явный запуск на трёх изолированных настоящих узлах. Создаёт tombstone."""

import os
from uuid import uuid4

import httpx
import pytest

from feed.config import Settings
from feed.models import Comment, Post, created_at
from feed.storage import decode_object


@pytest.mark.skipif(
    os.getenv("FEED_LIVE_TEST") != "1",
    reason="requires isolated upgraded Storage Nodes",
)
def test_live_node_contract():
    for url in Settings.from_env().nodes:
        pid, cid = str(uuid4()), str(uuid4())
        print(url, pid, cid)
        path = f"/internal/posts/{pid}"
        post = Post(postId=pid, authorId="test", text="post", createdAt=created_at())
        comment = Comment(
            postId=pid,
            commentId=cid,
            authorId="test",
            text="reply",
            createdAt=created_at(),
        )
        with httpx.Client(base_url=url, timeout=3) as client:
            for obj, route in [(post, path), (comment, f"{path}/comments/{cid}")]:
                data = obj.model_dump()
                assert client.put(route, json=data).status_code == 201
                assert client.put(route, json=data).status_code == 200
                assert (
                    client.put(route, json={**data, "text": "changed"}).status_code
                    == 409
                )
            assert decode_object(Post, client.get(f"/posts/{pid}").json()) == post
            assert [
                decode_object(Comment, item)
                for item in client.get(f"/posts/{pid}/comments").json()["items"]
            ] == [comment]
            for obj, route in [
                (post, "/internal/posts"),
                (comment, "/internal/comments"),
            ]:
                assert obj in [
                    decode_object(type(obj), item)
                    for item in client.get(route).json()["items"]
                ]
            assert client.delete(path).status_code == 204
            assert client.delete(path).status_code == 204
            assert client.get(f"/posts/{pid}").status_code == 404
            assert client.put(path, json=post.model_dump()).status_code == 409
            assert (
                client.put(
                    f"{path}/comments/{cid}", json=comment.model_dump()
                ).status_code
                == 409
            )
            absent = str(uuid4())
            assert client.delete(f"/internal/posts/{absent}").status_code == 204
            assert (
                client.put(
                    f"/internal/posts/{absent}",
                    json={**post.model_dump(), "postId": absent},
                ).status_code
                == 409
            )
