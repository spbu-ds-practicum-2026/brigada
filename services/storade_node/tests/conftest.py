"""Isolated test data for the Storage Node API suite."""
import pytest
from fastapi.testclient import TestClient

from app import database
from app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "DB_PATH", str(tmp_path / "storage.db"))
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def post():
    return {
        "postId": "p1",
        "authorId": "user1",
        "text": "Test post",
        "createdAt": "2024-02-29T23:59:59.000000Z",
    }


@pytest.fixture
def comment():
    return {
        "postId": "p1",
        "commentId": "c1",
        "authorId": "user2",
        "text": "Test comment",
        "createdAt": "2024-02-29T23:59:59.500000Z",
    }
