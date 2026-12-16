import asyncio
import logging

import httpx
from pydantic.alias_generators import to_snake

from .config import Settings
from .models import Comment, Post

log = logging.getLogger(__name__)


class Unavailable(Exception):
    """Только таймаут или сетевая ошибка допускают неполную запись."""


class ContractError(Exception):
    def __init__(self, status=None):
        self.status = status
        super().__init__(status)


def decode_object(model, data):
    """GET от nodes возвращает строку SQLite. Не смешиваем два набора ключей."""
    if not isinstance(data, dict):
        raise TypeError("expected an object")
    fields = {to_snake(key): key for key in model.model_fields}
    if data.keys() == fields.keys():
        data = {fields[key]: value for key, value in data.items()}
    elif data.keys() != model.model_fields.keys():
        raise ValueError("unexpected storage fields")
    return model.model_validate(data)


class Storage:
    def __init__(self, client: httpx.AsyncClient, settings: Settings):
        self.client = client
        self.settings = settings

    async def request(self, node, method, path, expected, **kwargs):
        try:
            async with asyncio.timeout(self.settings.timeout):
                response = await self.client.request(
                    method, self.settings.nodes[node] + path, **kwargs
                )
        except (TimeoutError, httpx.TimeoutException, httpx.NetworkError) as exc:
            raise Unavailable(node) from exc
        except httpx.HTTPError as exc:
            log.error("node=%s %s %s: %s", node, method, path, type(exc).__name__)
            raise ContractError() from exc
        if response.status_code not in expected:
            log.error(
                "node=%s %s %s: HTTP %s", node, method, path, response.status_code
            )
            raise ContractError(response.status_code)
        return response

    async def put(self, node: int, obj: Post):
        path = f"/internal/posts/{obj.postId}"
        if isinstance(obj, Comment):
            path += f"/comments/{obj.commentId}"
        await self.request(node, "PUT", path, (200, 201), json=obj.model_dump())

    async def delete(self, node: int, post_id: str):
        await self.request(node, "DELETE", f"/internal/posts/{post_id}", (204,))

    async def read(self, node: int, model, post_id: str | None = None):
        many = post_id is None or model is Comment
        if post_id is None:
            path = "/internal/comments" if model is Comment else "/internal/posts"
        else:
            path = f"/posts/{post_id}" + ("/comments" if many else "")
        res = await self.request(node, "GET", path, (200, 404) if post_id else (200,))
        if res.status_code == 404:
            return None
        try:
            data = res.json()
            if many and not isinstance(data["items"], list):
                raise ValueError
            objects = [
                decode_object(model, item)
                for item in (data["items"] if many else [data])
            ]
            if post_id and any(obj.postId != post_id for obj in objects):
                raise ValueError
            return objects if many else objects[0]
        except (KeyError, TypeError, ValueError) as exc:
            log.error("node=%s GET %s: invalid response", node, path)
            raise ContractError() from exc
