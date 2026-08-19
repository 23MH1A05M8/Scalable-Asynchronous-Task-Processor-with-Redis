"""
Unit tests for the API service. The real Redis connection is replaced with
fakeredis so tests run without any external services.
"""

import json
import sys
import os

import fakeredis
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import main  # noqa: E402


@pytest.fixture(autouse=True)
def fake_redis(monkeypatch):
    """Replace the module-level redis_client with an in-memory fake."""
    fake = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(main, "redis_client", fake)
    return fake


@pytest.fixture
def client():
    return TestClient(main.app)


def test_submit_task_returns_202_and_pending(client, fake_redis):
    response = client.post(
        "/tasks", json={"task_type": "send_email", "parameters": {"to": "a@b.com"}}
    )

    assert response.status_code == 202
    body = response.json()
    assert "task_id" in body
    assert body["status"] == "PENDING"

    # Confirm it was actually enqueued in Redis
    queued_raw = fake_redis.rpop("task_queue")
    queued = json.loads(queued_raw)
    assert queued["task_id"] == body["task_id"]
    assert queued["task_type"] == "send_email"
    assert queued["retries"] == 0


def test_submit_task_validation_error(client):
    response = client.post("/tasks", json={"parameters": {}})
    assert response.status_code == 422


def test_get_task_status_found(client, fake_redis):
    fake_redis.hset(
        "task:abc123",
        mapping={"task_id": "abc123", "status": "COMPLETED", "result": "done"},
    )

    response = client.get("/tasks/abc123")
    assert response.status_code == 200
    body = response.json()
    assert body["task_id"] == "abc123"
    assert body["status"] == "COMPLETED"
    assert body["result"] == "done"


def test_get_task_status_not_found(client):
    response = client.get("/tasks/does-not-exist")
    assert response.status_code == 404


def test_get_task_status_failed_includes_error_message(client, fake_redis):
    fake_redis.hset(
        "task:err1",
        mapping={
            "task_id": "err1",
            "status": "FAILED",
            "error_message": "boom",
        },
    )

    response = client.get("/tasks/err1")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "FAILED"
    assert body["error_message"] == "boom"
