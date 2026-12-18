from fastapi.testclient import TestClient

from app import database
from app.main import app


POST = "/internal/posts/p1"
COMMENT = POST + "/comments/c1"


def test_basic_flow(client, post, comment):
    assert client.post("/posts", json=post).status_code == 201
    assert client.post("/posts", json=post).status_code == 200
    changed = {**post, "text": "Другой текст"}
    assert client.post("/posts", json=changed).status_code == 409
    assert client.get("/posts/p1").json()["text"] == post["text"]

    path = "/posts/p1/comments"
    assert client.post(path, json=comment).status_code == 201
    assert client.post(path, json=comment).status_code == 200
    assert len(client.get(path).json()["items"]) == 1


def test_internal_put_and_cancel_tombstone(tmp_path, monkeypatch, post, comment):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "internal.db"))
    with TestClient(app) as client:
        for path, data in ((POST, post), (COMMENT, comment)):
            assert client.put(path, json=data).status_code == 201
            assert client.put(path, json=data).status_code == 200
            for field, value in (
                ("text", "Изменение"),
                ("authorId", "other"),
                ("createdAt", "2024-03-01T00:00:00.000000Z"),
            ):
                assert client.put(path, json={**data, field: value}).status_code == 409

        assert client.delete(POST).status_code == 204
        assert client.delete(POST).status_code == 204
        assert client.get("/posts/p1").status_code == 404
        assert client.get("/comments/c1").status_code == 404
        assert client.put(POST, json=post).status_code == 409
        assert client.post("/posts", json=post).status_code == 409

    with TestClient(app) as client:
        assert client.put(POST, json=post).status_code == 409
        assert client.put(COMMENT, json=comment).status_code == 409


def test_three_independent_storage_databases(tmp_path, monkeypatch, post):
    files = [str(tmp_path / f"node{n}.db") for n in range(3)]
    for n, file in enumerate(files):
        monkeypatch.setattr(database, "DB_PATH", file)
        with TestClient(app) as client:
            assert client.get("/posts/p1").status_code == 404
            if n < 2:
                assert client.put(POST, json=post).status_code == 201
            if n == 0:
                assert client.delete(POST).status_code == 204

    for file, expected in zip(files, (409, 200, 201)):
        monkeypatch.setattr(database, "DB_PATH", file)
        with TestClient(app) as client:
            assert client.put(POST, json=post).status_code == expected


def test_internal_contract_validation_and_missing_parent(client, post, comment):
    assert client.put(COMMENT, json=comment).status_code == 404
    assert client.put(POST + "x", json=post).status_code == 400
    assert client.put(COMMENT + "x", json=comment).status_code == 400
    wrong_parent = {**comment, "postId": "p2"}
    assert client.put(COMMENT, json=wrong_parent).status_code == 400
    bad_time = {**post, "createdAt": "2024-02-29T23:59:59Z"}
    assert client.put(POST, json=bad_time).status_code == 422
    assert client.put(POST, json={**post, "extra": "field"}).status_code == 422
