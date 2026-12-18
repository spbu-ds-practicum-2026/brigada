"""Проверки HTTP-контракта шлюза и атомарности принятия событий."""
import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from gateway.db import Database
from gateway.main import Settings, create_app
from gateway.outbox import Sender

PID = str(uuid4())
CID = str(uuid4())
POST = dict(postId=PID, authorId="author", text="текст", createdAt="2026-12-18T12:00:00Z")

def key():
    return {"Idempotency-Key": str(uuid4())}

class Services:
    def __init__(self):
        self.published = True
        self.stats_mode = "up"
        self.calls = []

    async def __call__(self, request):
        path = request.url.path
        self.calls.append(request)
        if request.url.host == "stats":
            assert path == "/stats/batch"
            if self.stats_mode == "slow":
                await asyncio.sleep(.2)
            if self.stats_mode == "down":
                raise httpx.ConnectError("stats offline")
            if self.stats_mode == "invalid":
                return httpx.Response(200, json={"items": [None]})
            return httpx.Response(200, json={"items":[{"postId": i,"likes":2,"views":3} for i in json.loads(request.content)["postIds"]]})
        assert request.url.host == "feed"
        if path == "/feed":
            return httpx.Response(200,json={"items":[POST] if self.published else [], "nextCursor":"abc"})
        if path.endswith("/status"):
            return httpx.Response(200,json={"postId":PID,"status":"PUBLISHED"}) if self.published else httpx.Response(404,json={"error":"not_found"})
        if request.method == "POST" and path == "/posts":
            return httpx.Response(201,json={"postId":PID,"status":"PUBLISHED","clientOpId":request.headers["Idempotency-Key"]})
        if path == "/posts/cancel":
            return httpx.Response(409,json={"postId":PID,"status":"PUBLISHED","clientOpId":request.headers["Idempotency-Key"]})
        if not self.published:
            return httpx.Response(404,json={"error":"not_found"})
        if path.endswith("/comments"):
            comment = {**POST,"commentId":CID}
            return httpx.Response(201,json=comment) if request.method=="POST" else httpx.Response(200,json={"items":[comment]})
        assert path == f"/posts/{PID}"
        return httpx.Response(200,json=POST)

@pytest.fixture
def stand(tmp_path):
    services = Services()
    app = create_app(Settings(db=str(tmp_path/"gateway.db"),stats_deadline=.04),transport=httpx.MockTransport(services),workers=False)
    with TestClient(app) as c:
        yield c,app.state.db,services

def auth(c, username="alice"):
    body={"username":username,"password":"secret123"}
    assert c.post("/register",json=body).status_code==201
    result=c.post("/login",json=body)
    assert result.status_code==200
    return {"Authorization":"Bearer "+result.json()["token"]}, result.json()["userId"]

def rows(db,table):
    with db.connect() as conn:
        return [dict(row) for row in conn.execute(f"SELECT * FROM {table}")]

def test_registration_and_session(stand):
    c,db,_=stand
    h,uid=auth(c)
    assert c.post("/register",json={"username":"alice","password":"other12"}).status_code==409
    assert c.post("/register",json={"username":"ALICE","password":"other12"}).status_code==201
    assert c.post("/login",json={"username":"alice","password":"wrong99"}).status_code==401
    assert c.get("/me",headers=h).json()["userId"]==uid
    assert rows(db,"users")[0]["password_hash"].startswith("$argon2id$")
    assert rows(db,"sessions")[0]["token_hash"]!=h["Authorization"].split()[1]
    assert c.post("/logout",headers=h).status_code==200
    assert c.get("/me",headers=h).status_code==401

def test_invalid_credentials_no_echo(stand):
    c,_,_=stand
    r=c.post("/register",json={"username":"a","password":"super-secret-password-too-long"})
    assert r.status_code==422
    assert "super-secret-password-too-long" not in r.text

def test_forward_auth_and_cursor(stand):
    c,db,services=stand
    assert c.post("/posts",headers=key(),json={"text":"hello"}).status_code==401
    h,uid=auth(c)
    k=key()
    r=c.post("/posts",headers=h|k|{"X-User-Id":"forged"},json={"text":"  hello  "})
    assert r.status_code==201
    sent=services.calls[-1]
    assert sent.headers["X-User-Id"]==uid and sent.headers["Idempotency-Key"]==k["Idempotency-Key"]
    assert json.loads(sent.content)=={"text":"hello"}
    assert c.post("/posts/cancel",headers=h|k).status_code==409
    r=c.get("/feed?cursor=abc",headers=h)
    assert r.json()["nextCursor"]=="abc" and r.json()["items"][0]["views"]==3
    assert c.get(f"/posts/{PID}/comments").status_code==200
    assert c.post(f"/posts/{PID}/comments",headers=h|key(),json={"text":"answer"}).status_code==201
    assert rows(db,"outbox")==[]

@pytest.mark.parametrize("guest",[True,False])
def test_view_retry(stand,guest):
    c,db,services=stand
    h={} if guest else auth(c)[0]
    k=key()
    first=c.get(f"/posts/{PID}",headers=h|k)
    assert first.status_code==200
    assert c.get(f"/posts/{PID}",headers=h|k).json()["eventId"]==first.json()["eventId"]
    assert c.get(f"/posts/{PID}",headers=h|key()).json()["eventId"]!=first.json()["eventId"]
    assert len(rows(db,"outbox"))==2
    for row in rows(db,"outbox"):
        event=json.loads(row["payload"])
        assert event["type"]=="PostViewed" and event["postId"]==PID
        assert ("userId" in event) is not guest

def test_likes_and_retries(stand):
    c,db,_=stand
    h,uid=auth(c)
    path=f"/posts/{PID}/like"
    k=key()
    a=c.post(path,headers=h|k,json={"liked":True}).json()
    assert a["likeVersion"]==1 and a["changed"]
    same=c.post(path,headers=h|key(),json={"liked":True}).json()
    assert not same["changed"] and same["eventId"] is None
    b=c.post(path,headers=h|key(),json={"liked":False}).json()
    assert b["likeVersion"]==2
    assert c.post(path,headers=h|k,json={"liked":True}).json()==a
    assert c.post(path,headers=h|k,json={"liked":False}).status_code==409
    assert c.get(f"/posts/{PID}",headers=h|k).status_code==409
    events=[json.loads(r["payload"]) for r in rows(db,"outbox")]
    assert [(e["version"],e["liked"]) for e in events]==[(1,True),(2,False)]
    assert c.get("/feed",headers=h).json()["items"][0]["likedByMe"] is False

def test_unpublished_no_events(stand):
    c,db,services=stand
    h,_=auth(c)
    services.published=False
    assert c.get(f"/posts/{PID}",headers=key()).status_code==404
    assert c.post(f"/posts/{PID}/like",headers=h|key(),json={"liked":True}).status_code==404
    assert rows(db,"outbox")==[]

@pytest.mark.parametrize("mode",["down","slow","invalid"])
def test_stats_unavailable(stand,mode):
    c,db,services=stand
    services.stats_mode=mode
    r=c.get("/feed")
    assert r.status_code==200
    assert r.json()["statsAvailable"] is False
    assert r.json()["items"][0]["views"] is None
    r=c.get(f"/posts/{PID}",headers=key())
    assert r.status_code==200 and not r.json()["statsAvailable"]
    assert len(rows(db,"outbox"))==1

def test_concurrent_repeat_and_restart(tmp_path):
    path=tmp_path/"gateway.db"
    db=Database(path)
    uid=db.register("alice","secret123")["userId"]
    operation=str(uuid4())
    with ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(lambda _: db.accept_like(uid,operation,PID,True),range(20)))
    assert all(r==results[0] for r in results)
    assert len(rows(db,"outbox"))==1
    assert Database(path).accept_like(uid,operation,PID,True)==results[0]

def test_outbox_retry_after_confirm(tmp_path):
    path=tmp_path/"gateway.db"
    db=Database(path)
    result=db.accept_view("anonymous",str(uuid4()),PID,POST)
    published=[]
    def interrupt(row):
        raise RuntimeError("crash after confirm")
    sender=Sender(db,"unused")
    with pytest.raises(RuntimeError):
        sender.send_one(published.append,interrupt)
    assert db.pending()["event_id"]==result["eventId"]
    assert Sender(Database(path),"unused").send_one(published.append)
    assert published[0]==published[1] and db.pending() is None

def test_outbox_no_confirm(tmp_path):
    db=Database(tmp_path/"gateway.db")
    db.accept_view("anonymous",str(uuid4()),PID,POST)
    def failed(row):
        raise OSError("broker unavailable")
    with pytest.raises(OSError):
        Sender(db,"unused").send_one(failed)
    assert db.pending() is not None
