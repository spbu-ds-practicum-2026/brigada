from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest
from fastapi.testclient import TestClient

from app import database
from app.main import app


POST = "/internal/posts/p1"
COMMENT = POST + "/comments/c1"


def concurrently(first, second):
    barrier = Barrier(2, timeout=5)

    def send(action):
        barrier.wait()
        return action().status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        a = pool.submit(send, first)
        b = pool.submit(send, second)
        return a.result(), b.result()


def test_parallel_put_and_retry(client, post):
    def put():
        return client.put(POST, json=post)

    assert sorted(concurrently(put, put)) == [200, 201]
    assert put().status_code == 200
    assert len(client.get("/internal/posts").json()["items"]) == 1


@pytest.mark.parametrize("with_parent", [False, True])
def test_delete_wins_against_concurrent_put(client, post, comment, with_parent):
    if with_parent:
        assert client.put(POST, json=post).status_code == 201
        path, body = COMMENT, comment
    else:
        path, body = POST, post

    put, delete = concurrently(
        lambda: client.put(path, json=body),
        lambda: client.delete(POST),
    )
    assert put in (201, 409)
    assert delete == 204
    assert client.get("/internal/posts").json()["items"] == []
    assert client.get("/internal/comments").json()["items"] == []
    assert client.put(POST, json=post).status_code == 409
    assert client.put(COMMENT, json=comment).status_code == 409


def test_delete_before_creation_survives_restart(tmp_path, monkeypatch, post, comment):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "cancelled.db"))
    with TestClient(app) as client:
        for _ in range(2):
            result = client.delete(POST)
            assert result.status_code == 204
            assert result.content == b""

    with TestClient(app) as client:
        assert client.put(POST, json=post).status_code == 409
        assert client.put(COMMENT, json=comment).status_code == 409
        assert client.post("/posts", json=post).status_code == 409
        assert client.post("/posts/p1/comments", json=comment).status_code == 409


def test_failed_delete_rolls_back_every_change(tmp_path, monkeypatch, post, comment):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "rollback.db"))
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.put(POST, json=post).status_code == 201
        assert client.put(COMMENT, json=comment).status_code == 201
        with closing(database.connect()) as db:
            db.execute("""
                CREATE TRIGGER fail_delete BEFORE DELETE ON posts
                BEGIN SELECT RAISE(ABORT, 'test failure'); END
            """)
        assert client.delete(POST).status_code == 500
        assert client.get("/posts/p1").status_code == 200
        assert client.get("/comments/c1").status_code == 200
        assert client.put(POST, json=post).status_code == 200
        with closing(database.connect()) as db:
            assert db.execute("SELECT COUNT(*) FROM cancelled_posts").fetchone()[0] == 0


def test_upgrade_preserves_existing_data(tmp_path, monkeypatch, post, comment):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "legacy.db"))
    # В старой схеме нет cancelled_posts и ON DELETE CASCADE.
    with closing(database.connect()) as db:
        db.executescript("""
            CREATE TABLE posts (
                post_id TEXT PRIMARY KEY, author_id TEXT NOT NULL,
                text TEXT NOT NULL, created_at TEXT NOT NULL
            );
            CREATE TABLE comments (
                comment_id TEXT PRIMARY KEY, post_id TEXT NOT NULL,
                author_id TEXT NOT NULL, text TEXT NOT NULL, created_at TEXT NOT NULL,
                FOREIGN KEY(post_id) REFERENCES posts(post_id)
            );
        """)
        db.execute("INSERT INTO posts VALUES (:postId, :authorId, :text, :createdAt)", post)
        db.execute(
            "INSERT INTO comments VALUES (:commentId, :postId, :authorId, :text, :createdAt)",
            comment,
        )

    with TestClient(app) as client:
        assert client.get("/posts/p1").json()["text"] == post["text"]
        assert client.get("/comments/c1").json()["text"] == comment["text"]
        assert client.delete(POST).status_code == 204
        assert client.get("/comments/c1").status_code == 404
        assert client.put(POST, json=post).status_code == 409
