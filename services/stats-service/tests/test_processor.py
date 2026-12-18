import itertools
import random
import threading

import pytest

import app.database as database
import app.processor as processor
from app.processor import process_event
from app.schemas import parse_event
from tests.conftest import like, stats, view


def run(event):
    with database.get_db() as db:
        return process_event(db, parse_event(event))


def like_row(user="u1", post="p1"):
    with database.get_db() as db:
        r = db.execute("SELECT liked,version FROM like_state WHERE user_id=? AND post_id=?", (user, post)).fetchone()
    return (bool(r["liked"]), r["version"]) if r else None


# ---------- просмотры ----------

def test_repeated_delivery_of_same_view_counts_once(db_path):
    assert run(view("e1")) == "applied"
    assert run(view("e1")) == "duplicate"
    assert run(view("e1")) == "duplicate"
    assert stats() == (0, 1)


def test_two_different_openings_are_two_views(db_path):
    run(view("e1"))
    run(view("e2"))
    assert stats() == (0, 2)


def test_views_of_different_posts_are_separate(db_path):
    run(view("e1", post="a"))
    run(view("e2", post="b"))
    run(view("e3", post="b"))
    assert stats("a") == (0, 1) and stats("b") == (0, 2)


# ---------- лайки и порядок ----------

def test_version2_before_version1_final_state_is_version2(db_path):
    run(like("e2", 2, False))   # «снять» пришло первым
    run(like("e1", 1, True))    # «поставить» опоздало
    assert like_row() == (False, 2)
    assert stats() == (0, 0)


def test_late_old_event_is_stale_but_marked_processed(db_path):
    run(like("e2", 2, False))
    assert run(like("e1", 1, True)) == "stale"
    with database.get_db() as db:
        r = db.execute("SELECT result FROM processed_events WHERE event_id='e1'").fetchone()
    assert r["result"] == "stale"


def test_duplicate_like_does_not_change_state(db_path):
    run(like("e1", 1, True))
    assert run(like("e1", 1, True)) == "duplicate"
    assert stats() == (1, 0)


def test_like_unlike_like_counts_user_once(db_path):
    run(like("e1", 1, True))
    run(like("e2", 2, False))
    run(like("e3", 3, True))
    assert stats() == (1, 0)
    assert like_row() == (True, 3)


def test_unlike_never_makes_likes_negative(db_path):
    run(like("e2", 2, False))   # снятие без известного лайка
    assert stats() == (0, 0)
    run(like("e1", 1, True))    # устарело
    assert stats() == (0, 0)


def test_different_event_ids_same_version_second_is_ignored(db_path):
    run(like("a", 1, True))
    assert run(like("b", 1, False)) == "stale"
    assert like_row() == (True, 1)


def test_two_users_like_same_post(db_path):
    run(like("e1", 1, True, user="u1"))
    run(like("e2", 1, True, user="u2"))
    assert stats() == (2, 0)


@pytest.mark.parametrize("order", list(itertools.permutations([1, 2, 3])))
def test_versions_1_2_3_in_any_order_with_duplicates(tmp_path, monkeypatch, order):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "s.db"))
    database.init_db()
    ev = {1: like("e1", 1, True), 2: like("e2", 2, False), 3: like("e3", 3, True)}
    for v in order:
        run(ev[v])
        run(ev[v])  # дубль сразу после
    assert like_row() == (True, 3)
    assert stats() == (1, 0)


def test_random_shuffles_keep_invariants(tmp_path, monkeypatch):
    """likes == число пар с liked=1, итог = последняя версия, likes не отрицательны."""
    rnd = random.Random(42)
    for round_no in range(30):
        monkeypatch.setattr(database, "DB_PATH", str(tmp_path / f"r{round_no}.db"))
        database.init_db()
        events, expected = [], 0
        for u in range(4):
            k = rnd.randint(1, 7)
            for v in range(1, k + 1):           # шлюз выдаёт чередующиеся версии: true, false, true...
                events.append(like(f"u{u}v{v}", v, v % 2 == 1, user=f"u{u}"))
            expected += 1 if k % 2 == 1 else 0
        events += rnd.sample(events, 5)           # дубли
        rnd.shuffle(events)
        for e in events:
            run(e)
        with database.get_db() as db:
            liked_rows = db.execute("SELECT COUNT(*) c FROM like_state WHERE liked=1").fetchone()["c"]
        assert stats()[0] == liked_rows == expected


# ---------- атомарность и конкурентность ----------

def test_failure_mid_transaction_rolls_back_everything(db_path, monkeypatch):
    """Статистика обновлена, но запись eventId упала -> откат, повтор применяется ровно один раз."""
    def boom():
        raise RuntimeError("диск отвалился")

    monkeypatch.setattr(processor, "_now", boom)
    with pytest.raises(RuntimeError):
        run(view("e1"))
    assert stats() == (0, 0)
    with database.get_db() as db:
        assert db.execute("SELECT COUNT(*) c FROM processed_events").fetchone()["c"] == 0

    monkeypatch.undo()
    monkeypatch.setattr(database, "DB_PATH", db_path)
    assert run(view("e1")) == "applied"
    assert stats() == (0, 1)


def test_concurrent_deliveries_of_same_event_counted_once(db_path):
    results, errors = [], []

    def worker():
        try:
            results.append(run(view("same")))
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    assert results.count("applied") == 1 and results.count("duplicate") == 11
    assert stats() == (0, 1)


def test_state_survives_reconnect(db_path):
    run(view("e1"))
    run(like("e2", 1, True))
    # «перезапуск сервиса» = новые соединения к тому же файлу
    assert stats() == (1, 1)
    assert run(view("e1")) == "duplicate"


def test_state_field_is_accepted_as_alias_of_liked(db_path):
    """В ТР событие называется LikeChanged(state=..., version=...); код принимает оба названия поля."""
    from app.schemas import parse_event

    ev = parse_event({"eventId": "s1", "type": "LikeChanged", "postId": "p1",
                      "userId": "u1", "state": True, "version": 1})
    assert ev.liked is True
    # если пришли оба поля, приоритет у liked
    ev2 = parse_event({"eventId": "s2", "type": "LikeChanged", "postId": "p1",
                       "userId": "u1", "liked": False, "state": True, "version": 2})
    assert ev2.liked is False
    # строка вместо булева значения по-прежнему отклоняется
    with pytest.raises(ValueError):
        parse_event({"eventId": "s3", "type": "LikeChanged", "postId": "p1",
                     "userId": "u1", "state": "true", "version": 1})
