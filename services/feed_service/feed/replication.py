import asyncio
import logging
from uuid import uuid4
from weakref import WeakValueDictionary

from .db import Database, blocked, check_key, missing, record_result
from .models import Comment, FeedError, Post, created_at, fingerprint, placement
from .storage import ContractError, Storage, Unavailable

log = logging.getLogger(__name__)
OFFLINE = object()


def matches_operation(obj: Post, row) -> bool:
    """Сверяем неизменяемые поля, не храним в Feed DB текст комментария."""
    if (
        not row
        or row["postId"] != obj.postId
        or row["authorId"] != obj.authorId
        or row["createdAt"] != obj.createdAt
    ):
        return False
    if isinstance(obj, Comment):
        return (
            row["status"] == "COMPLETED"
            and row["objectId"] == obj.commentId
            and row["requestHash"] == fingerprint("comment", obj.text, obj.postId)
        )
    return row["status"] == "PUBLISHED" and row["requestHash"] == fingerprint(
        "post", obj.text
    )


class Replication:
    def __init__(self, db: Database, storage: Storage):
        self.db = db
        self.storage = storage
        # Один процесс Feed. Слабые ссылки освобождают блокировки после последнего
        # повтора. Уникальность ID по-прежнему обеспечивает SQLite.
        self.comment_locks: WeakValueDictionary[str, asyncio.Lock] = (
            WeakValueDictionary()
        )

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
        async with self.comment_locks.setdefault(cid, asyncio.Lock()):
            with self.db.connect() as db:
                if self.completed(db, cid):
                    return 200, obj
            return await self.replicate_comment(obj)

    async def replicate_comment(self, obj: Comment):
        pid, cid = obj.postId, obj.commentId
        saved = set()
        for node in placement(pid):
            try:
                await self.put_comment(node, obj)
            except Unavailable:
                continue
            except ContractError:
                conflict = True
            else:
                saved.add(node)
                conflict = False
            # Подтверждение снимает прошлый конфликт именно этого узла, даже
            # если финализация позже откажет из-за второго узла.
            with self.db.connect(write=True) as db:
                if self.completed(db, cid):
                    return 200, obj
                record_result(db, cid, node, conflict=conflict)

        with self.db.connect(write=True) as db:
            # Вторая проверка защищает от повтора из другого процесса.
            if self.completed(db, cid):
                return 200, obj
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
                "SELECT * FROM post_publication WHERE postId=?", (pid,)
            ).fetchone()
            if not row or row["status"] != "PUBLISHED":
                log.info(
                    "Skip repair postId=%s status=%s target=%s",
                    pid,
                    row["status"] if row else "unknown",
                    target,
                )
                return False
            if kind == "comment":
                row = db.execute(
                    "SELECT * FROM comment_operations WHERE objectId=?", (oid,)
                ).fetchone()
            if not matches_operation(obj, row):
                log.warning("Skip unverified source %s=%s target=%s", kind, oid, target)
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
        row = self.db.publication(pid, published=True)
        primary, replica = placement(pid)
        primary_result = await self.read_copy(primary, Post, pid)
        obj = primary_result
        if obj is None or obj is OFFLINE:
            obj = await self.read_copy(replica, Post, pid)
            if obj is None or obj is OFFLINE:
                raise FeedError(503, "post_unavailable")
        if not matches_operation(obj, row):
            raise FeedError(502, "post_conflict")
        if primary_result is None:
            await self.repair(obj, primary)
        elif primary_result is not OFFLINE:
            for entry in self.pending_repairs(pid, "post"):
                await self.repair(obj, entry["targetNode"])
        return obj

    async def comments(self, pid):
        self.db.publication(pid, published=True)
        # Берём нижнюю границу до HTTP: комментарий, завершённый после
        # обоих GET, не должен превращать согласованный ответ в 503.
        required = {
            r["objectId"]: r
            for r in self.db.rows(
                "SELECT * FROM comment_operations WHERE postId=? AND status='COMPLETED'",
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
                if cid not in required:
                    continue
                if not matches_operation(item, required[cid]):
                    raise FeedError(502, "comment_conflict")
                if merged.setdefault(cid, item) != item:
                    raise FeedError(502, "comment_conflict")
                ids[node].add(cid)
        if required.keys() - merged.keys():
            raise FeedError(503, "comments_unavailable")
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
        # Снимок для полной сверки, включая объекты без MISSING.
        # Непосредственно перед PUT repair повторно проверяет журнал.
        publications = {
            r["postId"]: r
            for r in self.db.rows(
                "SELECT postId,status,authorId,createdAt,requestHash FROM post_publication"
            )
        }
        parents = {}
        for model, kind in ((Post, "post"), (Comment, "comment")):
            lists = await asyncio.gather(*(self.inventory(n, model) for n in range(3)))
            copies = {}
            for node, items in enumerate(lists):
                for obj in items or []:
                    if node not in placement(obj.postId):
                        continue
                    row = publications.get(obj.postId)
                    if not row or row["status"] != "PUBLISHED":
                        log.info(
                            "Skip inventory postId=%s status=%s node=%s",
                            obj.postId,
                            row["status"] if row else "unknown",
                            node,
                        )
                        continue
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
                if kind == "post":
                    if not matches_operation(sample, publications[oid]):
                        log.error("Unverified postId=%s", oid)
                        continue
                    parents[oid] = by_node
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
