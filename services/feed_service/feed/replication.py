import asyncio
import logging
from uuid import uuid4

from .db import Database, blocked, check_key, missing, record_result
from .models import Comment, FeedError, Post, created_at, fingerprint, placement
from .storage import ContractError, Storage, Unavailable

log = logging.getLogger(__name__)
OFFLINE = object()


class Replication:
    def __init__(self, db: Database, storage: Storage):
        self.db = db
        self.storage = storage

    def begin_comment(self, author, key, pid, text):
        digest = fingerprint("comment", text, pid)
        with self.db.connect(write=True) as db:
            exists = check_key(db, author, key, digest)
            if not db.execute(
                "SELECT 1 FROM post_publication WHERE postId=? AND status='PUBLISHED'",
                (pid,),
            ).fetchone():
                raise FeedError(404, "not_found")
            if not exists:
                db.execute(
                    """
                    INSERT INTO comment_operations
                    (authorId,clientOpId,requestHash,objectId,postId,createdAt,status)
                    VALUES (?,?,?,?,?,?,'PENDING')
                """,
                    (author, key, digest, str(uuid4()), pid, created_at()),
                )
            return db.execute(
                "SELECT * FROM comment_operations WHERE authorId=? AND clientOpId=?",
                (author, key),
            ).fetchone()

    async def put_comment(self, node, obj):
        try:
            await self.storage.put(node, obj)
        except ContractError as exc:
            # Вернувшийся узел может ещё не иметь родителя. Одна попытка
            # восстановить пост до повторной записи комментария.
            if exc.status != 404 or not await self.restore_parent(obj.postId, node):
                raise
            await self.storage.put(node, obj)

    async def create_comment(self, author, key, pid, text):
        op = self.begin_comment(author, key, pid, text)
        cid = op["objectId"]
        obj = Comment(
            postId=pid,
            commentId=cid,
            authorId=author,
            text=text,
            createdAt=op["createdAt"],
        )
        if op["status"] == "COMPLETED":
            return 200, obj
        saved = set()
        for node in placement(pid):
            try:
                await self.put_comment(node, obj)
            except Unavailable:
                continue
            except ContractError:
                with self.db.connect(write=True) as db:
                    if not self.completed(db, cid):
                        record_result(db, cid, node, conflict=True)
            else:
                saved.add(node)

        with self.db.connect(write=True) as db:
            # Два повтора могут одновременно делать PUT, завершение фиксирует только первый.
            if self.completed(db, cid):
                return 200, obj
            for node in saved:
                record_result(db, cid, node, conflict=False)
            if not saved or blocked(db, cid):
                raise FeedError(503, "comment_pending")
            for node in set(placement(pid)) - saved:
                missing(db, "comment", cid, pid, node)
            db.execute(
                "UPDATE comment_operations SET status='COMPLETED' WHERE objectId=?",
                (cid,),
            )
            return 201, obj

    @staticmethod
    def completed(db, cid):
        return db.execute(
            "SELECT 1 FROM comment_operations WHERE objectId=? AND status='COMPLETED'",
            (cid,),
        ).fetchone()

    async def repair(self, obj: Post, target: int) -> bool:
        pid = obj.postId
        kind, oid = (
            ("comment", obj.commentId) if isinstance(obj, Comment) else ("post", pid)
        )
        if target not in placement(pid):
            return False
        with self.db.connect(write=True) as db:
            row = db.execute(
                "SELECT status FROM post_publication WHERE postId=?", (pid,)
            ).fetchone()
            if not row or row[0] != "PUBLISHED":
                log.info(
                    "Skip repair postId=%s status=%s target=%s",
                    pid,
                    row[0] if row else "unknown",
                    target,
                )
                return False
            if (
                kind == "comment"
                and db.execute(
                    "SELECT 1 FROM comment_operations WHERE objectId=? AND status='PENDING'",
                    (oid,),
                ).fetchone()
            ):
                return False
            missing(db, kind, oid, pid, target)
        try:
            await self.storage.put(target, obj)
        except (Unavailable, ContractError):
            return False
        with self.db.connect(write=True) as db:
            db.execute(
                """
                UPDATE replication_log SET status='REPAIRED'
                WHERE objectType=? AND objectId=? AND targetNode=? AND status='MISSING'
                AND EXISTS (SELECT 1 FROM post_publication WHERE postId=? AND status='PUBLISHED')
            """,
                (kind, oid, target, pid),
            )
        return True

    async def read_copy(self, node, model, pid):
        try:
            return await self.storage.read(node, model, pid)
        except Unavailable:
            return OFFLINE
        except ContractError:
            raise FeedError(502, "storage_contract") from None

    async def restore_parent(self, pid, target):
        source = next(n for n in placement(pid) if n != target)
        obj = await self.read_copy(source, Post, pid)
        return obj is not OFFLINE and obj is not None and await self.repair(obj, target)

    def pending_repairs(self, pid, kind):
        return self.db.rows(
            """
            SELECT objectId,targetNode FROM replication_log
            WHERE postId=? AND objectType=? AND status='MISSING'
        """,
            pid,
            kind,
        )

    async def post(self, pid):
        self.db.publication(pid, published=True)
        primary, replica = placement(pid)
        obj = await self.read_copy(primary, Post, pid)
        if obj is None or obj is OFFLINE:
            missing_primary = obj is None
            obj = await self.read_copy(replica, Post, pid)
            if obj is None or obj is OFFLINE:
                raise FeedError(503, "post_unavailable")
            if missing_primary:
                await self.repair(obj, primary)
        else:
            for entry in self.pending_repairs(pid, "post"):
                await self.repair(obj, entry["targetNode"])
        return obj

    async def comments(self, pid):
        self.db.publication(pid, published=True)
        # Берём нижнюю границу до HTTP: комментарий, завершённый после
        # обоих GET, не должен превращать согласованный ответ в 503.
        required = {
            r[0]
            for r in self.db.rows(
                "SELECT objectId FROM comment_operations WHERE postId=? AND status='COMPLETED'",
                pid,
            )
        }
        pair = placement(pid)
        copies = await asyncio.gather(*(self.read_copy(n, Comment, pid) for n in pair))
        if all(items is None or items is OFFLINE for items in copies):
            raise FeedError(503, "comments_unavailable")
        merged = {}
        ids = {}
        for node, items in zip(pair, copies):
            if items is None or items is OFFLINE:
                continue
            ids[node] = set()
            for item in items:
                cid = item.commentId
                if merged.setdefault(cid, item) != item:
                    raise FeedError(502, "comment_conflict")
                ids[node].add(cid)
        if required - merged.keys():
            raise FeedError(503, "comments_unavailable")
        # На узлах может быть частичная запись до завершения операции.
        for row in self.db.rows(
            "SELECT objectId FROM comment_operations WHERE postId=? AND status='PENDING'",
            pid,
        ):
            merged.pop(row[0], None)
        repairs = {
            (entry["objectId"], entry["targetNode"])
            for entry in self.pending_repairs(pid, "comment")
        }
        for node, items in zip(pair, copies):
            if items is OFFLINE:
                continue
            if node not in ids:
                if not await self.restore_parent(pid, node):
                    continue
                ids[node] = set()
            repairs.update((cid, node) for cid in merged.keys() - ids[node])
        for cid, node in repairs:
            if cid in merged and node in ids:
                await self.repair(merged[cid], node)
        return sorted(
            merged.values(),
            key=lambda obj: (obj.createdAt, obj.commentId),
        )

    async def inventory(self, node, model):
        try:
            return await self.storage.read(node, model)
        except (Unavailable, ContractError):
            return None

    async def synchronize(self):
        # Для небольшого стенда списки содержат сами объекты. Сравниваем только
        # назначенные узлы. Неизвестный ответ не равен пустому списку.
        parents = {}
        for model, kind in ((Post, "post"), (Comment, "comment")):
            lists = await asyncio.gather(*(self.inventory(n, model) for n in range(3)))
            copies = {}
            for node, items in enumerate(lists):
                for obj in items or []:
                    if node in placement(obj.postId):
                        oid = obj.postId if kind == "post" else obj.commentId
                        copies.setdefault(oid, {})[node] = obj
            outstanding = {
                (r[0], r[1])
                for r in self.db.rows(
                    "SELECT objectId,targetNode FROM replication_log WHERE objectType=? AND status='MISSING'",
                    kind,
                )
            }
            for oid, by_node in copies.items():
                sample = next(iter(by_node.values()))
                if any(obj != sample for obj in by_node.values()):
                    log.error("Conflicting copies %s=%s", kind, oid)
                    continue
                for target in placement(sample.postId):
                    if lists[target] is None:
                        continue
                    if target in by_node and (oid, target) not in outstanding:
                        continue
                    if kind == "comment" and target not in parents.get(
                        sample.postId, {}
                    ):
                        continue
                    # Даже при потерянном ответе и двух копиях MISSING требует
                    # подтверждённого повторного PUT, одного GET недостаточно.
                    if await self.repair(sample, target):
                        by_node[target] = sample
            if kind == "post":
                parents = copies
