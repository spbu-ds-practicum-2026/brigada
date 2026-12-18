"""Локальная БД шлюза. Записи событий и результатов операций атомарны."""
import hashlib
import json
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from argon2 import PasswordHasher
from argon2.exceptions import VerificationError, InvalidHashError

HASHER = PasswordHasher()
# Для неизвестного имени выполняем такую же проверку хеша, как для неверного пароля.
DUMMY_HASH = HASHER.hash("not-a-real-password")
GUEST = "anonymous"

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id TEXT PRIMARY KEY, username TEXT NOT NULL UNIQUE COLLATE BINARY,
    password_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
    token_hash TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(user_id),
    expires_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS like_state (
    user_id TEXT NOT NULL REFERENCES users(user_id), post_id TEXT NOT NULL,
    liked INTEGER NOT NULL CHECK(liked IN (0,1)), version INTEGER NOT NULL,
    PRIMARY KEY (user_id,post_id)
);
CREATE TABLE IF NOT EXISTS outbox (
    event_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at REAL NOT NULL,
    sent_at REAL
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(sent_at,created_at);
CREATE TABLE IF NOT EXISTS operations (
    actor TEXT NOT NULL, client_op_id TEXT NOT NULL, request_hash TEXT NOT NULL,
    result TEXT NOT NULL, created_at REAL NOT NULL,
    PRIMARY KEY(actor,client_op_id)
);
"""


class OperationConflict(Exception):
    pass


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def request_hash(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


class Database:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    @contextmanager
    def connect(self, write=False):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        try:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if write:
                db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def register(self, username, password):
        uid, hashed = str(uuid4()), HASHER.hash(password)
        with self.connect(write=True) as db:
            db.execute("INSERT INTO users VALUES (?,?,?)", (uid, username, hashed))
        return {"userId": uid, "username": username}

    def login(self, username, password, ttl):
        import secrets
        with self.connect() as db:
            user = db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()
        try:
            valid = HASHER.verify(user["password_hash"] if user else DUMMY_HASH, password)
        except (VerificationError, InvalidHashError):
            valid = False
        if not user or not valid:
            return None
        token = secrets.token_urlsafe(32)
        expires = time.time() + ttl
        with self.connect(write=True) as db:
            db.execute("DELETE FROM sessions WHERE expires_at<=?", (time.time(),))
            db.execute("INSERT INTO sessions VALUES (?,?,?)", (token_hash(token), user["user_id"], expires))
        return {"token": token, "userId": user["user_id"], "username": user["username"], "expiresAt": expires}

    def session(self, token):
        with self.connect() as db:
            row = db.execute(
                "SELECT u.user_id,u.username FROM sessions s JOIN users u ON u.user_id=s.user_id "
                "WHERE s.token_hash=? AND s.expires_at>?", (token_hash(token), time.time())
            ).fetchone()
        return dict(row) if row else None

    def logout(self, token):
        with self.connect(write=True) as db:
            db.execute("DELETE FROM sessions WHERE token_hash=?", (token_hash(token),))

    def username_map(self, user_ids):
        ids = sorted(set(user_ids))
        if not ids:
            return {}
        with self.connect() as db:
            return {r["user_id"]: r["username"] for r in db.execute(
                "SELECT user_id,username FROM users WHERE user_id IN (%s)" % ",".join("?" * len(ids)), ids
            )}

    def likes(self, user_id, ids):
        if not user_id or not ids:
            return {}
        with self.connect() as db:
            return {r["post_id"]: bool(r["liked"]) for r in db.execute(
                "SELECT post_id,liked FROM like_state WHERE user_id=? AND post_id IN (%s)" % ",".join("?" * len(ids)),
                (user_id, *ids)
            )}

    @staticmethod
    def _previous(db, actor, key, fingerprint):
        row = db.execute("SELECT request_hash,result FROM operations WHERE actor=? AND client_op_id=?", (actor,key)).fetchone()
        if row:
            if row["request_hash"] != fingerprint:
                raise OperationConflict
            return json.loads(row["result"])
        return None

    def previous(self, actor, key, fingerprint):
        with self.connect() as db:
            return self._previous(db, actor, key, fingerprint)

    @staticmethod
    def _save(db, actor, key, fingerprint, result):
        db.execute("INSERT INTO operations VALUES (?,?,?,?,?)",
                   (actor, key, fingerprint, json.dumps(result, ensure_ascii=False), time.time()))

    @staticmethod
    def _event(db, event):
        event_id = str(uuid4())
        payload = {"eventId": event_id, "occurredAt": now_iso(), **event}
        db.execute("INSERT INTO outbox(event_id,payload,created_at) VALUES (?,?,?)",
                   (event_id, json.dumps(payload, ensure_ascii=False), time.time()))
        return event_id

    def accept_view(self, actor, key, post_id, post):
        fingerprint = request_hash("view", post_id)
        with self.connect(write=True) as db:
            previous = self._previous(db, actor, key, fingerprint)
            if previous is not None:
                return previous
            event = {"type": "PostViewed", "postId": post_id}
            if actor != GUEST:
                event["userId"] = actor
            result = {"post": post, "eventId": self._event(db,event), "clientOpId": key}
            self._save(db, actor, key, fingerprint, result)
            return result

    def accept_like(self, actor, key, post_id, liked):
        fingerprint = request_hash("like",post_id,liked)
        with self.connect(write=True) as db:
            previous = self._previous(db, actor, key, fingerprint)
            if previous is not None:
                return previous
            old = db.execute("SELECT liked,version FROM like_state WHERE user_id=? AND post_id=?", (actor,post_id)).fetchone()
            version, old_liked = (old["version"], bool(old["liked"])) if old else (0,False)
            changed = old_liked != liked
            event_id = None
            if changed:
                version += 1
                db.execute("INSERT INTO like_state VALUES (?,?,?,?) ON CONFLICT(user_id,post_id) "
                           "DO UPDATE SET liked=excluded.liked,version=excluded.version",(actor,post_id,int(liked),version))
                event_id = self._event(db,{"type":"LikeChanged","postId":post_id,"userId":actor,"liked":liked,"version":version})
            result = {"postId":post_id,"clientOpId":key,"liked":liked,"likeVersion":version,"eventId":event_id,"changed":changed}
            self._save(db,actor,key,fingerprint,result)
            return result

    def pending(self):
        with self.connect() as db:
            row = db.execute("SELECT event_id,payload FROM outbox WHERE sent_at IS NULL ORDER BY created_at,event_id LIMIT 1").fetchone()
            return dict(row) if row else None

    def mark_sent(self, event_id):
        with self.connect(write=True) as db:
            db.execute("UPDATE outbox SET sent_at=? WHERE event_id=? AND sent_at IS NULL", (time.time(),event_id))
