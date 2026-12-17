import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402
from tests.conftest import like, view  # noqa: E402


@pytest.fixture
def client(db_path, monkeypatch):
    monkeypatch.delenv("RABBITMQ_URL", raising=False)
    monkeypatch.setenv("ENABLE_TEST_ENDPOINTS", "1")
    with TestClient(app) as c:
        yield c


def test_ingest_is_disabled_by_default(db_path, monkeypatch):
    monkeypatch.delenv("RABBITMQ_URL", raising=False)
    monkeypatch.delenv("ENABLE_TEST_ENDPOINTS", raising=False)
    with TestClient(app) as c:
        assert c.post("/internal/events", json=view("e1")).status_code == 404


def test_health_without_broker(client):
    r = client.get("/health")
    assert r.status_code == 200 and r.json() == {"status": "ok", "broker": "disabled"}


def test_unknown_post_has_zero_stats(client):
    assert client.get("/stats/nope").json() == {"postId": "nope", "likes": 0, "views": 0}


def test_views_and_dedup_via_ingest(client):
    assert client.post("/internal/events", json=view("e1")).json()["result"] == "applied"
    assert client.post("/internal/events", json=view("e1")).json()["result"] == "duplicate"
    assert client.post("/internal/events", json=view("e2")).json()["result"] == "applied"
    assert client.get("/stats/p1").json() == {"postId": "p1", "likes": 0, "views": 2}


def test_reordered_likes_via_ingest(client):
    client.post("/internal/events", json=like("e2", 2, False))
    client.post("/internal/events", json=like("e1", 1, True))
    assert client.get("/stats/p1").json()["likes"] == 0
    s = client.get("/internal/like-state", params={"userId": "u1", "postId": "p1"}).json()
    assert s == {"userId": "u1", "postId": "p1", "liked": False, "version": 2}


def test_batch_keeps_order_and_fills_zeros(client):
    client.post("/internal/events", json=view("e1", post="b"))
    r = client.post("/stats/batch", json={"postIds": ["a", "b", "a"]})
    assert r.json()["items"] == [
        {"postId": "a", "likes": 0, "views": 0},
        {"postId": "b", "likes": 0, "views": 1},
    ]


def test_batch_limit_and_empty(client):
    assert client.post("/stats/batch", json={"postIds": []}).json() == {"items": []}
    assert client.post("/stats/batch", json={"postIds": [str(i) for i in range(101)]}).status_code == 422


def test_ingest_rejects_garbage(client):
    assert client.post("/internal/events", json={"type": "Nope"}).status_code == 422


def test_event_status(client):
    client.post("/internal/events", json=view("e1"))
    assert client.get("/internal/events/e1").json()["result"] == "applied"
    assert client.get("/internal/events/zzz").status_code == 404
