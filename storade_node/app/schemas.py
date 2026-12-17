from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator


ObjectId = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,100}$")]
UTC_FORMAT = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z$"


class PostIn(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    postId: ObjectId
    authorId: str = Field(min_length=1, max_length=100, pattern=r"^\S+$")
    text: str = Field(min_length=1, max_length=500)
    createdAt: str = Field(pattern=UTC_FORMAT)

    @field_validator("text", mode="before")
    @classmethod
    def trim_text(cls, value):
        return value.strip() if isinstance(value, str) else value

    @field_validator("createdAt")
    @classmethod
    def validate_timestamp(cls, value: str) -> str:
        # Проверяем календарную дату и время, сохраняя исходную строку Feed.
        try:
            datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError as exc:
            raise ValueError("Invalid UTC date or time") from exc
        return value


class CommentIn(PostIn):
    commentId: ObjectId
    text: str = Field(min_length=1, max_length=300)
