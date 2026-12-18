"""Проверка работающего Compose-стенда через публичный API Gateway.

Использует только стандартную библиотеку Python 3.12. Не удаляет данные:
создает две тестовые учетные записи, пост и комментарий в выбранном стенде.
Для выдачи статистики опрашивает ленту, которая не регистрирует просмотры.
"""
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = f"http://127.0.0.1:{os.getenv('MINIFEED_PORT', '8000')}"
PASSWORD = "demo-pass-123"
TOKEN = None


def call(path, *, method="GET", body=None, key=None, expected=200, token=None):
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if key:
        headers["Idempotency-Key"] = key
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(
        BASE + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers=headers,
    )
    try:
        with urlopen(req, timeout=30) as response:
            status, data = response.status, json.load(response)
    except HTTPError as exc:
        status, data = exc.code, json.load(exc)
    if status != expected:
        raise AssertionError(f"{method} {path}: ожидался HTTP {expected}, получен {status}: {data}")
    return data


def new_key():
    return str(uuid4())


def find_post(post_id):
    cursor = None
    for _ in range(10):
        path = "/feed?limit=20"
        if cursor is not None:
            from urllib.parse import quote
            path += "&cursor=" + quote(cursor, safe="")
        page = call(path, token=TOKEN)
        for post in page["items"]:
            if post["postId"] == post_id:
                return post
        cursor = page["nextCursor"]
        if cursor is None:
            break
    raise AssertionError("Тестовая публикация не найдена в ленте")


def wait_stats(post_id, likes, views, timeout=30):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        post = find_post(post_id)
        last = (post["likes"], post["views"], post["statsAvailable"])
        if last == (likes, views, True):
            return
        time.sleep(0.5)
    raise AssertionError(f"Счетчики не сошлись к ({likes}, {views}); получено {last}")


def main():
    global TOKEN
    call("/health")
    print("OK Gateway /health")
    tag = uuid4().hex[:8]
    u1 = {"username": "demoA" + tag, "password": PASSWORD}
    u2 = {"username": "demoB" + tag, "password": PASSWORD}
    call("/register", method="POST", body=u1, expected=201)
    call("/register", method="POST", body=u1, expected=409)
    call("/register", method="POST", body=u2, expected=201)
    call("/login", method="POST", body={**u1, "password": "wrong123"}, expected=401)
    TOKEN = call("/login", method="POST", body=u1)["token"]
    other = call("/login", method="POST", body=u2)["token"]
    print("OK регистрация, уникальность имени, проверка пароля")
    key = new_key()
    post = {"text": "MiniFeed Compose smoke " + tag}
    call("/posts", method="POST", body=post, key=new_key(), expected=401)
    result = call("/posts", method="POST", body=post, key=key, expected=201, token=TOKEN)
    assert result["status"] == "PUBLISHED", result
    post_id = result["postId"]
    assert call("/posts", method="POST", body=post, key=key, token=TOKEN)["postId"] == post_id
    path = "/posts/" + post_id
    call(path + "/comments", method="POST", body={"text": "Проверка Compose"}, key=new_key(), expected=201, token=other)
    assert any(c["text"] == "Проверка Compose" for c in call(path + "/comments")["items"])
    print("OK Feed, Storage Node, публикация и комментарий", post_id)
    first = new_key()
    view1 = call(path, key=first)
    assert call(path, key=first)["eventId"] == view1["eventId"]
    view2 = call(path, key=new_key())
    assert view1["eventId"] != view2["eventId"]
    wait_stats(post_id, likes=0, views=2)
    print("OK RabbitMQ, outbox, два отдельных просмотра, повтор запроса не удваивает счетчик")
    like_key = new_key()
    first_like = call(path + "/like", method="POST", body={"liked": True}, key=like_key, token=TOKEN)
    assert first_like["likeVersion"] == 1
    assert call(path + "/like", method="POST", body={"liked": True}, key=like_key, token=TOKEN) == first_like
    wait_stats(post_id, likes=1, views=2)
    unlike = call(path + "/like", method="POST", body={"liked": False}, key=new_key(), token=TOKEN)
    assert unlike["likeVersion"] == 2
    wait_stats(post_id, likes=0, views=2)
    print("OK Stats, принятие и снятие лайка, версии 1 и 2")
    print("PASS Compose smoke; тестовая публикация:", post_id)


if __name__ == "__main__":
    try:
        main()
    except (URLError, TimeoutError) as exc:
        raise SystemExit(f"Стенд недоступен: {exc}. Проверьте docker compose ps и логи.")
