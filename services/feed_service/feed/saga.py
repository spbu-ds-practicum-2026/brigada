import logging
from contextlib import contextmanager
from uuid import uuid4

from .db import NOW, Database, blocked, check_key, missing, record_result
from .models import FeedError, Post, created_at, fingerprint, placement
from .storage import ContractError, Storage, Unavailable

log = logging.getLogger(__name__)
OWNED = f"postId=:postId AND status=:status AND leaseVersion=:leaseVersion AND leaseUntil>{NOW}"


class LeaseLost(Exception):
    pass


class Saga:
    def __init__(self, db: Database, storage: Storage):
        self.db = db
        self.storage = storage

    def begin(self, author, key, text):
        digest = fingerprint("post", text)
        with self.db.connect(write=True) as db:
            if not check_key(db, author, key, digest):
                post_id = str(uuid4())
                db.execute(
                    f"""
                    INSERT INTO post_publication
                    (authorId,clientOpId,requestHash,postId,text,createdAt,status,primaryNode,replicaNode,updatedAt)
                    VALUES (?,?,?,?,?,?,'PENDING',?,?,{NOW})
                """,
                    (
                        author,
                        key,
                        digest,
                        post_id,
                        text,
                        created_at(),
                        *placement(post_id),
                    ),
                )
            return db.execute(
                "SELECT * FROM post_publication WHERE authorId=? AND clientOpId=?",
                (author, key),
            ).fetchone()

    def cancel(self, author, key):
        with self.db.connect(write=True) as db:
            row = db.execute(
                "SELECT * FROM post_publication WHERE authorId=? AND clientOpId=?",
                (author, key),
            ).fetchone()
            if not row:
                raise FeedError(404, "not_found")
            if row["status"] != "PENDING":
                return row
            args = (row["postId"],)
            db.execute(
                f"""
                UPDATE post_publication SET status='COMPENSATING', leaseVersion=leaseVersion+1,
                    leaseUntil=NULL,feedIndexed=0,missingNode=NULL,updatedAt={NOW}
                WHERE postId=? AND status='PENDING'
            """,
                args,
            )
            db.execute("DELETE FROM feed_index WHERE postId=?", args)
            db.execute(
                "UPDATE replication_log SET status='CANCELLED' WHERE postId=? AND status='MISSING'",
                args,
            )
            db.execute("DELETE FROM write_errors WHERE objectId=?", args)
            return db.execute(
                "SELECT * FROM post_publication WHERE postId=?", args
            ).fetchone()

    def claim(self, post_id, status):
        with self.db.connect(write=True) as db:
            return db.execute(
                f"""
                UPDATE post_publication SET leaseVersion=leaseVersion+1,
                    leaseUntil={NOW}+?, updatedAt={NOW}
                WHERE postId=? AND status=? AND status IN ('PENDING','COMPENSATING')
                    AND (leaseUntil IS NULL OR leaseUntil<={NOW})
                RETURNING *
            """,
                (self.storage.settings.lease, post_id, status),
            ).fetchone()

    def check(self, lease, expected_status):
        if lease["status"] != expected_status:
            raise LeaseLost
        with self.db.connect() as db:
            if not db.execute(
                f"SELECT 1 FROM post_publication WHERE {OWNED}", dict(lease)
            ).fetchone():
                raise LeaseLost

    @contextmanager
    def step(self, lease, changes=None, *, expected_status="PENDING", tombstone=False):
        if lease["status"] != expected_status:
            raise LeaseLost
        # Сначала изменения индекса/журнала, затем CAS как последняя команда.
        # Если владелец сменился или истёк TTL, откатываем ВСЮ транзакцию.
        with self.db.connect(write=True) as db:
            params = dict(lease)
            if not db.execute(
                f"SELECT 1 FROM post_publication WHERE {OWNED}", params
            ).fetchone():
                raise LeaseLost
            yield db
            updates = "updatedAt=NULL" if tombstone else f"updatedAt={NOW}"
            if changes:
                updates += "," + changes
            result = db.execute(
                f"UPDATE post_publication SET {updates} WHERE {OWNED}", params
            )
            if result.rowcount != 1:
                raise LeaseLost

    async def run(self, post_id, status):
        lease = self.claim(post_id, status)
        if not lease:
            return False
        try:
            if status == "COMPENSATING":
                await self.compensate(lease)
            else:
                await self.publish(lease)
            return True
        except FeedError:
            try:
                with self.step(lease, "leaseUntil=NULL", expected_status=status):
                    log.info("Will retry postId=%s", post_id)
            except LeaseLost:
                return False
            raise
        except LeaseLost:
            log.info("Lost lease postId=%s version=%s", post_id, lease["leaseVersion"])
            return False

    async def publish(self, lease):
        if lease["feedIndexed"]:
            self.finish(lease)
            return
        obj = Post.model_validate(dict(lease))
        pid = obj.postId
        for role in ("primary", "replica"):
            if lease[role + "Saved"]:
                continue
            node = lease[role + "Node"]
            self.check(lease, "PENDING")
            try:
                await self.storage.put(node, obj)
            except Unavailable:
                continue
            except ContractError:
                with self.step(lease) as db:
                    record_result(db, pid, node, conflict=True)
            else:
                with self.step(lease, role + "Saved=1") as db:
                    record_result(db, pid, node, conflict=False)

        self.index(lease)
        self.finish(lease)

    def index(self, lease):
        pid = lease["postId"]
        with self.step(
            lease,
            "feedIndexed=1,missingNode=CASE WHEN NOT primarySaved THEN primaryNode "
            "WHEN NOT replicaSaved THEN replicaNode END",
        ) as db:
            row = db.execute(
                "SELECT * FROM post_publication WHERE postId=?", (pid,)
            ).fetchone()
            if blocked(db, pid) or not (row["primarySaved"] or row["replicaSaved"]):
                raise FeedError(503, "publication_pending")
            for role in ("primary", "replica"):
                if not row[role + "Saved"]:
                    missing(db, "post", pid, pid, row[role + "Node"])
            db.execute(
                "INSERT OR IGNORE INTO feed_index VALUES (?,?)", (pid, row["createdAt"])
            )

    def finish(self, lease):
        with self.step(lease, "status='PUBLISHED',leaseUntil=NULL") as db:
            ready = db.execute(
                """
                SELECT 1 FROM post_publication p JOIN feed_index i USING(postId)
                WHERE p.postId=? AND p.status='PENDING' AND p.feedIndexed=1 AND (
                    (p.primarySaved AND p.replicaSaved AND p.missingNode IS NULL)
                    OR (p.primarySaved+ p.replicaSaved=1 AND
                        p.missingNode=CASE WHEN p.primarySaved THEN p.replicaNode ELSE p.primaryNode END
                        AND EXISTS (SELECT 1 FROM replication_log r WHERE r.objectType='post'
                            AND r.objectId=p.postId AND r.targetNode=p.missingNode AND r.status='MISSING'))
                )
            """,
                (lease["postId"],),
            ).fetchone()
            if not ready:
                raise FeedError(503, "publication_pending")

    async def compensate(self, lease):
        complete = True
        for node in (lease["primaryNode"], lease["replicaNode"]):
            self.check(lease, "COMPENSATING")
            try:
                await self.storage.delete(node, lease["postId"])
            except (Unavailable, ContractError):
                complete = False
        if not complete:
            raise FeedError(503, "compensation_pending")
        with self.step(
            lease,
            """status='CANCELLED',text=NULL,createdAt=NULL,primaryNode=NULL,
            replicaNode=NULL,primarySaved=NULL,replicaSaved=NULL,feedIndexed=NULL,
            missingNode=NULL,leaseVersion=NULL,leaseUntil=NULL""",
            expected_status="COMPENSATING",
            tombstone=True,
        ):
            log.info("Both DELETE acknowledged postId=%s", lease["postId"])

    async def recover(self):
        rows = self.db.rows(f"""
            SELECT postId,status FROM post_publication
            WHERE status IN ('PENDING','COMPENSATING') AND (leaseUntil IS NULL OR leaseUntil<={NOW})
            ORDER BY updatedAt
        """)
        for row in rows:
            try:
                await self.run(row["postId"], row["status"])
            except FeedError as exc:
                log.warning("%s postId=%s", exc.error, row["postId"])
