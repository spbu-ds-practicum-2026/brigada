import pytest


POST = "/internal/posts/p1"
COMMENT = POST + "/comments/c1"


@pytest.mark.parametrize("kind, limit", [("post", 500), ("comment", 300)])
def test_trim_before_length_check(client, post, comment, kind, limit):
    if kind == "comment":
        assert client.put(POST, json=post).status_code == 201
        path, data, read = COMMENT, comment, "/comments/c1"
    else:
        path, data, read = POST, post, "/posts/p1"

    text = "Я" * limit
    for invalid in ("  \t\n", " " + text + "я ", None, 123):
        assert client.put(path, json={**data, "text": invalid}).status_code == 422
    assert client.get(read).status_code == 404

    padded = {**data, "text": " \t" + text + "\n "}
    assert client.put(path, json=padded).status_code == 201
    assert client.put(path, json={**data, "text": text}).status_code == 200
    stored = client.get(read).json()
    assert stored["text"] == text
    assert stored["created_at"] == data["createdAt"]


@pytest.mark.parametrize("timestamp", [
    "2025-02-29T10:00:00.000000Z",
    "2024-04-31T10:00:00.000000Z",
    "2024-13-01T10:00:00.000000Z",
    "2024-01-01T24:00:00.000000Z",
    "2024-01-01T10:60:00.000000Z",
    "2024-01-01T10:00:60.000000Z",
    "2024-01-01T10:00:00.123Z",
    "2024-01-01T10:00:00.000000+00:00",
    "2024-01-01T10:00:00.000000Z\n",
])
def test_reject_invalid_timestamp(client, post, comment, timestamp):
    assert client.put(POST, json={**post, "createdAt": timestamp}).status_code == 422
    assert client.get("/posts/p1").status_code == 404
    assert client.put(POST, json=post).status_code == 201
    assert client.put(COMMENT, json={**comment, "createdAt": timestamp}).status_code == 422
    assert client.get("/comments/c1").status_code == 404


@pytest.mark.parametrize("fields", [
    {"authorId": "user 1"}, {"authorId": 1}, {"postId": "пост"},
    {"postId": "p1 "}, {"createdAt": None}, {"unexpected": True},
])
def test_reject_invalid_fields(client, post, fields):
    assert client.put(POST, json={**post, **fields}).status_code == 422
    assert client.get("/internal/posts").json() == {"items": []}
