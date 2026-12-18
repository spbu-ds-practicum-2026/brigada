import json

import pytest

import app.database as database


@pytest.fixture
def db_path(tmp_path, monkeypatch):
    path = str(tmp_path / "stats.db")
    monkeypatch.setattr(database, "DB_PATH", path)
    database.init_db()
    return path


def view(event_id, post="p1", user=None):
    e = {"eventId": event_id, "type": "PostViewed", "postId": post}
    if user:
        e["userId"] = user
    return e


def like(event_id, version, liked, user="u1", post="p1"):
    return {"eventId": event_id, "type": "LikeChanged", "postId": post,
            "userId": user, "liked": liked, "version": version}


def body(event) -> bytes:
    return json.dumps(event).encode()


def stats(post="p1"):
    with database.get_db() as db:
        r = db.execute("SELECT likes,views FROM post_stats WHERE post_id=?", (post,)).fetchone()
    return (r["likes"], r["views"]) if r else (0, 0)


class FakeMethod:
    def __init__(self, tag=1):
        self.delivery_tag = tag


class FakeChannel:
    """Записывает, что consumer сделал с доставкой."""

    def __init__(self):
        self.calls = []

    def basic_ack(self, delivery_tag):
        self.calls.append(("ack", delivery_tag))

    def basic_nack(self, delivery_tag, requeue=True):
        self.calls.append(("nack", delivery_tag, requeue))

    def basic_reject(self, delivery_tag, requeue=True):
        self.calls.append(("reject", delivery_tag, requeue))
