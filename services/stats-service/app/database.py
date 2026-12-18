import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

DB_PATH = os.getenv("DB_PATH", "./data/stats.db")


def connect():
    """Новое соединение. Транзакциями управляем вручную (isolation_level=None)."""
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    # Результат должен быть на диске ДО того, как мы пошлём ACK брокеру.
    db.execute("PRAGMA synchronous=FULL")
    return db


@contextmanager
def get_db():
    db = connect()
    try:
        yield db
    finally:
        db.close()


@contextmanager
def tx(db):
    """Одна транзакция с немедленной блокировкой записи (BEGIN IMMEDIATE).

    Проверка eventId, изменение статистики и запись eventId в processed_events
    должны быть атомарны, иначе два одновременных обработчика одного события
    оба увидят «ещё не обработано».
    """
    db.execute("BEGIN IMMEDIATE")
    try:
        yield db
    except BaseException:
        db.execute("ROLLBACK")
        raise
    else:
        db.execute("COMMIT")


def init_db():
    with get_db() as db:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS processed_events(
              event_id TEXT PRIMARY KEY,
              event_type TEXT NOT NULL,
              result TEXT NOT NULL,          -- applied | stale
              processed_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS like_state(
              user_id TEXT NOT NULL,
              post_id TEXT NOT NULL,
              liked INTEGER NOT NULL CHECK(liked IN (0,1)),
              version INTEGER NOT NULL CHECK(version>=1),
              PRIMARY KEY(user_id,post_id));
            CREATE TABLE IF NOT EXISTS post_stats(
              post_id TEXT PRIMARY KEY,
              likes INTEGER NOT NULL DEFAULT 0 CHECK(likes>=0),
              views INTEGER NOT NULL DEFAULT 0 CHECK(views>=0));
            """
        )
