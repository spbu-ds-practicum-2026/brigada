import json
import subprocess
import sys
from pathlib import Path

import pytest

from feed.config import Settings
from feed.models import (
    FeedError,
    Post,
    decode_cursor,
    encode_cursor,
    fingerprint,
    placement,
)
from feed.storage import decode_object

from .conftest import uid


def test_sha256_processes():
    expected = {uid(1): [0, 1], uid(3): [2, 0], uid(5): [1, 2]}
    for pid, pair in expected.items():
        assert list(placement(pid)) == pair
    code = f"import json; from feed.models import placement; print(json.dumps({{p:placement(p) for p in {list(expected)!r}}}))"
    for _ in range(2):
        assert (
            json.loads(
                subprocess.check_output(
                    [sys.executable, "-c", code], cwd=Path(__file__).parents[1]
                )
            )
            == expected
        )


def test_request_hash():
    assert (
        fingerprint("post", "abc")
        == "61bac6e335b8cf2cc56daf419ce874b72f176c09ceb3648195fbc3152bd0ca05"
    )
    assert (
        len(
            {
                fingerprint("post", "a"),
                fingerprint("comment", "a", uid(1)),
                fingerprint("comment", "a", uid(2)),
                fingerprint("comment", "b", uid(1)),
            }
        )
        == 4
    )


def test_cursor_canonical():
    date = "2026-01-02T03:04:05.000001Z"
    assert decode_cursor(encode_cursor(date, uid(1))) == (date, uid(1))
    for cursor in (
        encode_cursor(date, "bad"),
        encode_cursor(date.replace("-01-", "-13-"), uid(1)),
        encode_cursor(date, uid(1)) + "=",
    ):
        with pytest.raises(FeedError) as err:
            decode_cursor(cursor)
        assert err.value.code == 400


def test_storage_wire_fields():
    raw = {
        "post_id": uid(1),
        "author_id": "A",
        "text": "😀",
        "created_at": "2026-01-01T10:00:00Z",
    }
    post = decode_object(Post, raw)
    assert post.model_dump() == {
        "postId": uid(1),
        "authorId": "A",
        "text": "😀",
        "createdAt": raw["created_at"],
    }
    assert decode_object(Post, post.model_dump()) == post
    with pytest.raises(ValueError):
        decode_object(Post, {**raw, "postId": uid(2)})


@pytest.mark.parametrize(
    "nodes",
    [
        ("http://node", "http://NODE:80", "http://other"),
        ("https://a", "https://a.:443", "https://b"),
        ("http://a", "http://b"),
        ("http://a:0", "http://b", "http://c"),
        ("http://a", "http://b", "http://user:pass@a"),
    ],
)
def test_bad_origins(tmp_path, nodes):
    with pytest.raises(ValueError):
        Settings(tmp_path / "db", nodes)


def test_settings_env(tmp_path, monkeypatch):
    monkeypatch.setenv("STORAGE_NODES", "http://a/, http://b:81,https://c")
    monkeypatch.setenv("FEED_DB", str(tmp_path / "db"))
    monkeypatch.setenv("LEASE_TTL", "12.5")
    settings = Settings.from_env()
    assert settings.nodes == ("http://a", "http://b:81", "https://c")
    assert settings.lease == 12.5
    with pytest.raises(ValueError):
        Settings(Path(":memory:"), settings.nodes)
    for value in ("0", "inf", "nan", "-1"):
        monkeypatch.setenv("HTTP_TIMEOUT", value)
        with pytest.raises(ValueError):
            Settings.from_env()
