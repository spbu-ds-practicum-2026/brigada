from contextlib import asynccontextmanager
from fastapi import FastAPI,HTTPException,Response
from app.database import connect,init_db
from app.schemas import PostIn,CommentIn

@asynccontextmanager
async def lifespan(app):
    init_db()
    yield
app=FastAPI(title="MiniFeed Storage Node",version="1.0.0",lifespan=lifespan)
def asdict(row): return dict(row) if row else None

@app.get("/health")
def health():
    try:
        with connect() as db: db.execute("SELECT 1")
        return {"status":"ok"}
    except Exception:
        raise HTTPException(503,"Database unavailable")

@app.post("/posts",status_code=201)
def create_post(p:PostIn,response:Response):
    d=p.model_dump()
    with connect() as db:
        old=db.execute("SELECT * FROM posts WHERE post_id=?",(p.postId,)).fetchone()
        if old:
            same=(old["author_id"]==p.authorId and old["text"]==p.text and old["created_at"]==p.createdAt)
            if not same: raise HTTPException(409,"postId already exists with different content")
            response.status_code=200
            return {"result":"already_exists","post":asdict(old)}
        db.execute("INSERT INTO posts VALUES(?,?,?,?)",(p.postId,p.authorId,p.text,p.createdAt))
        row=db.execute("SELECT * FROM posts WHERE post_id=?",(p.postId,)).fetchone()
        return {"result":"created","post":asdict(row)}

@app.get("/posts/{post_id}")
def get_post(post_id:str):
    with connect() as db: row=db.execute("SELECT * FROM posts WHERE post_id=?",(post_id,)).fetchone()
    if not row: raise HTTPException(404,"Post not found")
    return asdict(row)

@app.get("/posts/{post_id}/exists")
def exists(post_id:str):
    with connect() as db: row=db.execute("SELECT 1 FROM posts WHERE post_id=?",(post_id,)).fetchone()
    return {"postId":post_id,"exists":row is not None}

@app.get("/internal/posts")
def list_posts():
    with connect() as db: rows=db.execute("SELECT * FROM posts ORDER BY post_id").fetchall()
    return {"items":[asdict(r) for r in rows]}

@app.post("/posts/{post_id}/comments",status_code=201)
def create_comment(post_id:str,c:CommentIn,response:Response):
    if c.postId!=post_id: raise HTTPException(400,"postId in URL and body differ")
    with connect() as db:
        parent=db.execute("SELECT 1 FROM posts WHERE post_id=?",(post_id,)).fetchone()
        if not parent: raise HTTPException(404,"Parent post not found on this node")
        old=db.execute("SELECT * FROM comments WHERE comment_id=?",(c.commentId,)).fetchone()
        if old:
            same=(old["post_id"]==c.postId and old["author_id"]==c.authorId and old["text"]==c.text and old["created_at"]==c.createdAt)
            if not same: raise HTTPException(409,"commentId already exists with different content")
            response.status_code=200
            return {"result":"already_exists","comment":asdict(old)}
        db.execute("INSERT INTO comments VALUES(?,?,?,?,?)",(c.commentId,c.postId,c.authorId,c.text,c.createdAt))
        row=db.execute("SELECT * FROM comments WHERE comment_id=?",(c.commentId,)).fetchone()
        return {"result":"created","comment":asdict(row)}

@app.get("/posts/{post_id}/comments")
def get_comments(post_id:str):
    with connect() as db:
        if not db.execute("SELECT 1 FROM posts WHERE post_id=?",(post_id,)).fetchone():
            raise HTTPException(404,"Post not found")
        rows=db.execute("SELECT * FROM comments WHERE post_id=? ORDER BY created_at,comment_id",(post_id,)).fetchall()
    return {"items":[asdict(r) for r in rows]}

@app.get("/comments/{comment_id}")
def get_comment(comment_id:str):
    with connect() as db: row=db.execute("SELECT * FROM comments WHERE comment_id=?",(comment_id,)).fetchone()
    if not row: raise HTTPException(404,"Comment not found")
    return asdict(row)

@app.get("/internal/comments")
def list_comments(postId:str|None=None):
    with connect() as db:
        if postId:
            rows=db.execute("SELECT * FROM comments WHERE post_id=? ORDER BY comment_id",(postId,)).fetchall()
        else: rows=db.execute("SELECT * FROM comments ORDER BY comment_id").fetchall()
    return {"items":[asdict(r) for r in rows]}
