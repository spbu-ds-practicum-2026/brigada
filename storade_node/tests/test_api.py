from fastapi.testclient import TestClient
from app.main import app
import app.database as database

def test_basic_flow(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "test.db"))
    with TestClient(app) as c:
        p = {"postId":"p1","authorId":"u1","text":"Hello","createdAt":"2026-11-23T10:00:00Z"}
        assert c.post("/posts", json=p).status_code == 201
        assert c.post("/posts", json=p).status_code == 200
        assert c.post("/posts", json={**p, "text":"different"}).status_code == 409
        cm = {"commentId":"c1","postId":"p1","authorId":"u2","text":"Hi","createdAt":"2026-11-23T10:01:00Z"}
        assert c.post("/posts/p1/comments", json=cm).status_code == 201
        assert c.post("/posts/p1/comments", json=cm).status_code == 200
        assert len(c.get("/posts/p1/comments").json()["items"]) == 1
