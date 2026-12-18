"""Локальная интеграция через настоящий HTTP без Docker и RabbitMQ.

Запуск: python tests/integration_smoke.py (из services/gateway).
Stats получает события через свой тестовый HTTP-вход, а не через брокер.
"""
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

import httpx

SERVICES = Path(__file__).resolve().parents[2]

def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()

def check(response, status):
    assert response.status_code == status, (response.status_code, response.text)
    return response.json()

def main():
    with tempfile.TemporaryDirectory(prefix="minifeed-") as directory, httpx.Client(timeout=30, trust_env=False) as client:
        root = Path(directory)
        ports = free_ports(6)
        processes = {}
        def url(i):
            return f"http://127.0.0.1:{ports[i]}"
        def start(i, cwd, module, **variables):
            # Все HTTP-адреса стенда локальные; внешний прокси не требуется.
            env = {k:v for k,v in os.environ.items() if k.lower() not in {"http_proxy","https_proxy","all_proxy","no_proxy"}}
            env.update(NO_PROXY="127.0.0.1,localhost", RABBITMQ_URL="", **variables)
            with (root/f"{i}.log").open("a") as log:
                p = subprocess.Popen([sys.executable,"-m","uvicorn",module,"--host","127.0.0.1","--port",str(ports[i]),"--log-level","warning", *(["--factory"] if module.endswith(":create_app") else [])],cwd=cwd,env=env,stdout=log,stderr=log)
            processes[i] = p
            deadline=time.monotonic()+15
            while time.monotonic()<deadline:
                if p.poll() is not None:
                    raise RuntimeError(f"Service {i} exited: "+(root/f"{i}.log").read_text())
                try:
                    if client.get(url(i)+"/health",timeout=.4).status_code==200:
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(.1)
            raise RuntimeError(f"Service {i} did not start")
        def stop(i):
            p=processes.pop(i)
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        def request(method,path,**kwargs):
            return client.request(method,url(5)+path,**kwargs)
        def new_key():
            return {"Idempotency-Key":str(uuid4())}
        try:
            for i in range(3):
                start(i,SERVICES/"storade_node","app.main:app", DB_PATH=str(root/f"storage{i}.db"))
            start(3,SERVICES/"feed_service","feed.main:create_app",FEED_DB=str(root/"feed.db"),STORAGE_NODES=",".join(url(i) for i in range(3)),HTTP_TIMEOUT=".4")
            start(4,SERVICES/"stats-service","app.main:app",DB_PATH=str(root/"stats.db"),ENABLE_TEST_ENDPOINTS="1")
            start(5,SERVICES/"gateway","gateway.main:app",GATEWAY_DB=str(root/"gateway.db"),FEED_URL=url(3),STATS_URL=url(4))
            creds={"username":"alice","password":"secret123"}
            check(request("POST","/register",json=creds),201)
            check(request("POST","/register",json=creds),409)
            token=check(request("POST","/login",json=creds),200)["token"]
            auth={"Authorization":"Bearer "+token}
            create_key=new_key()
            created=check(request("POST","/posts",headers=auth|create_key,json={"text":"Integration test"}),201)
            assert created["status"]=="PUBLISHED"
            pid=created["postId"]
            assert check(request("POST","/posts",headers=auth|create_key,json={"text":"Integration test"}),200)["postId"]==pid
            check(request("POST","/posts",headers=auth|create_key,json={"text":"Different"}),409)
            check(request("POST","/posts/cancel",headers=auth|create_key),409)
            path=f"/posts/{pid}"
            check(request("POST",path+"/comments",headers=auth|new_key(),json={"text":"real comment"}),201)
            assert check(request("GET",path+"/comments"),200)["items"][0]["text"]=="real comment"
            for i in range(20):
                check(request("POST","/posts",headers=auth|new_key(),json={"text":f"post {i}"}),201)
            page=check(request("GET","/feed"),200)
            later=check(request("GET","/feed",params={"cursor":page["nextCursor"]}),200)
            assert len(page["items"])==20 and len(later["items"])==1
            assert not ({p["postId"] for p in page["items"]}&{p["postId"] for p in later["items"]})
            print("PASS registration, publication, retries, comment, pagination")
            view_key=new_key()
            a=check(request("GET",path,headers=view_key),200)
            assert check(request("GET",path,headers=view_key),200)["eventId"]==a["eventId"]
            b=check(request("GET",path,headers=new_key()),200)
            assert b["eventId"]!=a["eventId"]
            x=check(request("POST",path+"/like",headers=auth|new_key(),json={"liked":True}),200)
            y=check(request("POST",path+"/like",headers=auth|new_key(),json={"liked":False}),200)
            assert x["likeVersion"]==1 and y["likeVersion"]==2
            with sqlite3.connect(root/"gateway.db") as db:
                events={e["eventId"]:e for row in db.execute("SELECT payload FROM outbox") for e in [json.loads(row[0])]}
            assert len(events)==4
            # Доставка не через брокер: проверяем точный JSON-контракт и
            # реальную дедупликацию Stats Service при переупорядочивании.
            for event_id in [a["eventId"],a["eventId"],b["eventId"],y["eventId"],x["eventId"]]:
                check(client.post(url(4)+"/internal/events",json=events[event_id]),200)
            stats=check(client.get(url(4)+f"/stats/{pid}"),200)
            assert (stats["likes"],stats["views"])==(0,2),stats
            print("PASS event contract, duplicate views, reverse like versions")
            stop(4)
            assert check(request("GET","/feed"),200)["statsAvailable"] is False
            assert check(request("GET",path,headers=new_key()),200)["statsAvailable"] is False
            check(request("POST",path+"/like",headers=auth|new_key(),json={"liked":True}),200)
            print("PASS content, view and like with Stats Service stopped")
            storage_with_copy=next(i for i in range(3) if sqlite3.connect(root/f"storage{i}.db").execute("SELECT 1 FROM posts WHERE post_id=?",(pid,)).fetchone())
            stop(storage_with_copy)
            assert check(request("GET",path,headers=new_key()),200)["text"]=="Integration test"
            print("PASS reading actual replicated post with one storage node stopped")
        except Exception:
            for i in processes:
                print(f"Service {i}: {(root/f'{i}.log').read_text()[-2500:]}")
            raise
        finally:
            for i in list(processes):
                stop(i)

if __name__=="__main__":
    main()
