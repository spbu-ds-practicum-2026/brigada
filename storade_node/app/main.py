from contextlib import asynccontextmanager, closing

from fastapi import FastAPI, HTTPException, Response

from app.database import connect, init_db
from app.schemas import PostIn, CommentIn


@asynccontextmanager
async def lifespan(app):
    init_db()
    yield


app = FastAPI(title="MiniFeed Storage Node", version="1.1.0", lifespan=lifespan)


def asdict(row):
    return dict(row) if row else None


def write_post(post: PostIn, response: Response):
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        cancelled = db.execute(
            "SELECT 1 FROM cancelled_posts WHERE post_id=?", (post.postId,)
        ).fetchone()
        if cancelled:
            raise HTTPException(409, "Post has been cancelled")

        old = db.execute("SELECT * FROM posts WHERE post_id=?", (post.postId,)).fetchone()
        if old:
            same = (old["author_id"] == post.authorId and old["text"] == post.text
                    and old["created_at"] == post.createdAt)
            if not same:
                raise HTTPException(409, "postId already exists with different content")
            db.commit()
            response.status_code = 200
            return {"result": "already_exists", "post": asdict(old)}

        db.execute("INSERT INTO posts VALUES(?,?,?,?)",
                   (post.postId, post.authorId, post.text, post.createdAt))
        row = db.execute("SELECT * FROM posts WHERE post_id=?", (post.postId,)).fetchone()
        db.commit()
        response.status_code = 201
        return {"result": "created", "post": asdict(row)}
    except Exception:
        if db.in_transaction:
            db.rollback()
        raise
    finally:
        db.close()


def write_comment(post_id: str, comment: CommentIn, response: Response):
    if comment.postId != post_id:
        raise HTTPException(400, "postId in URL and body differ")
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM cancelled_posts WHERE post_id=?", (post_id,)).fetchone():
            raise HTTPException(409, "Post has been cancelled")
        if not db.execute("SELECT 1 FROM posts WHERE post_id=?", (post_id,)).fetchone():
            raise HTTPException(404, "Parent post not found on this node")

        old = db.execute("SELECT * FROM comments WHERE comment_id=?", (comment.commentId,)).fetchone()
        if old:
            same = (old["post_id"] == comment.postId and old["author_id"] == comment.authorId
                    and old["text"] == comment.text and old["created_at"] == comment.createdAt)
            if not same:
                raise HTTPException(409, "commentId already exists with different content")
            db.commit()
            response.status_code = 200
            return {"result": "already_exists", "comment": asdict(old)}

        db.execute("INSERT INTO comments VALUES(?,?,?,?,?)",
                   (comment.commentId, comment.postId, comment.authorId,
                    comment.text, comment.createdAt))
        row = db.execute("SELECT * FROM comments WHERE comment_id=?", (comment.commentId,)).fetchone()
        db.commit()
        response.status_code = 201
        return {"result": "created", "comment": asdict(row)}
    except Exception:
        if db.in_transaction:
            db.rollback()
        raise
    finally:
        db.close()


@app.get("/health")
def health():
    try:
        with closing(connect()) as db:
            db.execute("SELECT 1")
        return {"status": "ok"}
    except Exception:
        raise HTTPException(503, "Database unavailable")


@app.post("/posts", status_code=201)
def create_post(post: PostIn, response: Response):
    return write_post(post, response)


@app.put("/internal/posts/{postId}", status_code=201)
def put_internal_post(postId: str, post: PostIn, response: Response):
    if post.postId != postId:
        raise HTTPException(400, "postId in URL and body differ")
    return write_post(post, response)


@app.get("/posts/{post_id}")
def get_post(post_id: str):
    with closing(connect()) as db:
        row = db.execute("SELECT * FROM posts WHERE post_id=?", (post_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Post not found")
    return asdict(row)


@app.get("/posts/{post_id}/exists")
def exists(post_id: str):
    with closing(connect()) as db:
        row = db.execute("SELECT 1 FROM posts WHERE post_id=?", (post_id,)).fetchone()
    return {"postId": post_id, "exists": row is not None}


@app.get("/internal/posts")
def list_posts():
    with closing(connect()) as db:
        rows = db.execute("SELECT * FROM posts ORDER BY post_id").fetchall()
    return {"items": [asdict(row) for row in rows]}


@app.post("/posts/{post_id}/comments", status_code=201)
def create_comment(post_id: str, comment: CommentIn, response: Response):
    return write_comment(post_id, comment, response)


@app.put("/internal/posts/{postId}/comments/{commentId}", status_code=201)
def put_internal_comment(postId: str, commentId: str, comment: CommentIn, response: Response):
    if comment.commentId != commentId:
        raise HTTPException(400, "commentId in URL and body differ")
    return write_comment(postId, comment, response)


@app.delete("/internal/posts/{postId}", status_code=204)
def cancel_post(postId: str):
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR IGNORE INTO cancelled_posts(post_id) VALUES(?)", (postId,))
        db.execute("DELETE FROM comments WHERE post_id=?", (postId,))
        db.execute("DELETE FROM posts WHERE post_id=?", (postId,))
        db.commit()
        return Response(status_code=204)
    except Exception:
        if db.in_transaction:
            db.rollback()
        raise
    finally:
        db.close()


@app.get("/posts/{post_id}/comments")
def get_comments(post_id: str):
    with closing(connect()) as db:
        if not db.execute("SELECT 1 FROM posts WHERE post_id=?", (post_id,)).fetchone():
            raise HTTPException(404, "Post not found")
        rows = db.execute(
            "SELECT * FROM comments WHERE post_id=? ORDER BY created_at,comment_id", (post_id,)
        ).fetchall()
    return {"items": [asdict(row) for row in rows]}


@app.get("/comments/{comment_id}")
def get_comment(comment_id: str):
    with closing(connect()) as db:
        row = db.execute("SELECT * FROM comments WHERE comment_id=?", (comment_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Comment not found")
    return asdict(row)


@app.get("/internal/comments")
def list_comments(postId: str | None = None):
    with closing(connect()) as db:
        if postId:
            rows = db.execute(
                "SELECT * FROM comments WHERE post_id=? ORDER BY comment_id", (postId,)
            ).fetchall()
        else:
            rows = db.execute("SELECT * FROM comments ORDER BY comment_id").fetchall()
    return {"items": [asdict(row) for row in rows]}
