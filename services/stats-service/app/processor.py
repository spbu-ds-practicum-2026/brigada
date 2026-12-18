from datetime import datetime, timezone

from app.database import tx


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def process_event(db, ev) -> str:
    """Обрабатывает одно событие в ОДНОЙ транзакции Stats DB.

    Внутри транзакции: проверка eventId -> изменение статистики -> запись eventId.
    Если что-то упало, откатывается всё, и событие можно безопасно обработать повторно.

    Возвращает: "duplicate" | "applied" | "stale".
    """
    with tx(db):
        if db.execute("SELECT 1 FROM processed_events WHERE event_id=?", (ev.eventId,)).fetchone():
            return "duplicate"

        if ev.type == "PostViewed":
            db.execute(
                "INSERT INTO post_stats(post_id,likes,views) VALUES(?,0,1) "
                "ON CONFLICT(post_id) DO UPDATE SET views=views+1",
                (ev.postId,),
            )
            result = "applied"
        else:  # LikeChanged
            row = db.execute(
                "SELECT liked,version FROM like_state WHERE user_id=? AND post_id=?",
                (ev.userId, ev.postId),
            ).fetchone()
            stored_version = row["version"] if row else 0
            stored_liked = bool(row["liked"]) if row else False

            if ev.version > stored_version:
                # likes меняется на ±1 только при реальном переходе состояния
                delta = 0
                if ev.liked != stored_liked:
                    delta = 1 if ev.liked else -1
                db.execute(
                    "INSERT INTO like_state(user_id,post_id,liked,version) VALUES(?,?,?,?) "
                    "ON CONFLICT(user_id,post_id) DO UPDATE SET liked=excluded.liked, version=excluded.version",
                    (ev.userId, ev.postId, int(ev.liked), ev.version),
                )
                if delta:
                    db.execute(
                        "INSERT INTO post_stats(post_id,likes,views) VALUES(?,?,0) "
                        "ON CONFLICT(post_id) DO UPDATE SET likes=MAX(likes+?,0)",
                        (ev.postId, max(delta, 0), delta),
                    )
                result = "applied"
            else:
                # версия не больше сохранённой — событие устарело, состояние не трогаем
                result = "stale"

        db.execute(
            "INSERT INTO processed_events(event_id,event_type,result,processed_at) VALUES(?,?,?,?)",
            (ev.eventId, ev.type, result, _now()),
        )
        return result
