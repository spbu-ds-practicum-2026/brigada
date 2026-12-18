import os
import sqlite3
from contextlib import closing
from pathlib import Path

DB_PATH = os.getenv("DB_PATH", "./data/storage.db")


def connect():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA journal_mode=WAL")
    return db


def init_db():
    with closing(connect()) as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS posts(
          post_id TEXT PRIMARY KEY,
          author_id TEXT NOT NULL,
          text TEXT NOT NULL CHECK(length(text)<=500),
          created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS comments(
          comment_id TEXT PRIMARY KEY,
          post_id TEXT NOT NULL,
          author_id TEXT NOT NULL,
          text TEXT NOT NULL CHECK(length(text)<=300),
          created_at TEXT NOT NULL,
          FOREIGN KEY(post_id) REFERENCES posts(post_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_comments_post_time
          ON comments(post_id,created_at,comment_id);
        CREATE TABLE IF NOT EXISTS cancelled_posts(
          post_id TEXT PRIMARY KEY NOT NULL,
          cancelled_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
        );
        """)
