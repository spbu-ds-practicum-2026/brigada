import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from .models import FeedError, decode_cursor

# Время SQLite в секундах с долями секунды, в том числе на SQLite до 3.42.
NOW = "((julianday('now') - 2440587.5) * 86400.0)"


class Database:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript(Path(__file__).with_name("schema.sql").read_text())

    @contextmanager
    def connect(self, *, write=False):
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            with db:
                if write:
                    db.execute("BEGIN IMMEDIATE")
                yield db

    def rows(self, sql, *args):
        with self.connect() as db:
            return db.execute(sql, args).fetchall()

    def publication(self, post_id, *, published=False):
        rows = self.rows("SELECT * FROM post_publication WHERE postId=?", post_id)
        if not rows or (published and rows[0]["status"] != "PUBLISHED"):
            raise FeedError(404, "not_found")
        return rows[0]

    def page(self, cursor: str | None, limit: int):
        after = decode_cursor(cursor) if cursor is not None else ()
        condition = "AND (i.createdAt,i.postId)<(?,?)" if after else ""
        return self.rows(
            f"""
            SELECT i.createdAt,i.postId FROM feed_index i
            JOIN post_publication p USING(postId)
            WHERE p.status='PUBLISHED' {condition}
            ORDER BY i.createdAt DESC,i.postId DESC LIMIT ?
        """,
            *after,
            limit + 1,
        )


def check_key(db, author, key, digest):
    # Единственное пространство ключей для двух типов создания.
    row = db.execute(
        """
        SELECT requestHash FROM post_publication WHERE authorId=? AND clientOpId=?
        UNION ALL
        SELECT requestHash FROM comment_operations WHERE authorId=? AND clientOpId=?
    """,
        (author, key, author, key),
    ).fetchone()
    if row and row[0] != digest:
        raise FeedError(409, "idempotency_conflict")
    return row is not None


def missing(db, kind, object_id, post_id, target):
    db.execute(
        """
        INSERT INTO replication_log VALUES (?,?,?,?,'MISSING')
        ON CONFLICT(objectType,objectId,targetNode) DO UPDATE SET status='MISSING'
        WHERE status='REPAIRED'
    """,
        (kind, object_id, post_id, target),
    )


def record_result(db, object_id, node, *, conflict):
    if conflict:
        db.execute("INSERT OR IGNORE INTO write_errors VALUES (?,?)", (object_id, node))
    else:
        db.execute(
            "DELETE FROM write_errors WHERE objectId=? AND targetNode=?",
            (object_id, node),
        )


def blocked(db, object_id):
    return (
        db.execute(
            "SELECT 1 FROM write_errors WHERE objectId=?", (object_id,)
        ).fetchone()
        is not None
    )
