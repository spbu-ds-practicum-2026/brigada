"""Контракт событий, которые API Gateway кладёт в outbox и публикует в RabbitMQ.

PostViewed:  {"eventId":"...","type":"PostViewed","postId":"...","userId":"..."(необязательно),"occurredAt":"..."}
LikeChanged: {"eventId":"...","type":"LikeChanged","postId":"...","userId":"...","liked":true,"version":1,"occurredAt":"..."}
            Вместо "liked" принимается и "state" (так событие названо в ТР); если пришли оба поля, используется "liked".

eventId уникален для каждого события и НЕ меняется при повторной отправке из outbox.
version — likeVersion пары (userId, postId), присваивается шлюзом, начинается с 1.
"""
from typing import Annotated, Literal, Union

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, StrictBool, TypeAdapter


class _EventBase(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")
    eventId: str = Field(min_length=1, max_length=100)
    postId: str = Field(min_length=1, max_length=100)
    occurredAt: str | None = Field(default=None, max_length=40)


class PostViewed(_EventBase):
    type: Literal["PostViewed"]
    userId: str | None = Field(default=None, max_length=100)


class LikeChanged(_EventBase):
    type: Literal["LikeChanged"]
    userId: str = Field(min_length=1, max_length=100)
    liked: StrictBool = Field(validation_alias=AliasChoices("liked", "state"))
    version: int = Field(ge=1, strict=True)


Event = Annotated[Union[PostViewed, LikeChanged], Field(discriminator="type")]
_adapter = TypeAdapter(Event)


def parse_event(raw):
    """bytes/str с JSON или уже разобранный dict -> PostViewed | LikeChanged.

    Бросает ValueError (pydantic.ValidationError — его подкласс), если сообщение битое.
    """
    if isinstance(raw, (bytes, bytearray, str)):
        return _adapter.validate_json(raw)
    return _adapter.validate_python(raw)


class BatchIn(BaseModel):
    postIds: list[str] = Field(max_length=100)
