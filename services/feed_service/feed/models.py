import base64
import json
from datetime import UTC, datetime
from hashlib import sha256
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_snake


class FeedError(Exception):
    def __init__(self, code: int, error: str):
        self.code = code
        self.error = error


def placement(post_id: str) -> tuple[int, int]:
    h = int.from_bytes(sha256(post_id.encode("utf-8")).digest()[:8], "big")
    primary = h % 3
    return primary, (primary + 1) % 3


def fingerprint(kind: str, text: str, post_id: str | None = None) -> str:
    payload = json.dumps(
        [kind, post_id, text], ensure_ascii=False, separators=(",", ":")
    )
    return sha256(payload.encode()).hexdigest()


def created_at() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class PostInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    text: str = Field(min_length=1, max_length=500)


class CommentInput(PostInput):
    text: str = Field(min_length=1, max_length=300)


Identifier = Annotated[str, Field(min_length=1, max_length=100)]
ObjectId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")]


class Post(BaseModel):
    # nodes принимает camelCase, но возвращает строки SQLite в snake_case.
    model_config = ConfigDict(alias_generator=to_snake, populate_by_name=True)
    postId: ObjectId
    authorId: Identifier
    text: str = Field(min_length=1, max_length=500)
    createdAt: str = Field(min_length=1, max_length=40)


class Comment(Post):
    commentId: ObjectId
    text: str = Field(min_length=1, max_length=300)


def encode_cursor(date: str, post_id: str) -> str:
    return base64.urlsafe_b64encode(f"{date}|{post_id}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[str, str]:
    try:
        date, post_id = (
            base64.b64decode(cursor, altchars=b"-_", validate=True).decode().split("|")
        )
        stamp = datetime.strptime(date, "%Y-%m-%dT%H:%M:%S.%fZ")
        if (
            stamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ") != date
            or str(UUID(post_id)) != post_id
            or encode_cursor(date, post_id) != cursor
        ):
            raise ValueError
        return date, post_id
    except ValueError:
        raise FeedError(400, "invalid_cursor") from None
