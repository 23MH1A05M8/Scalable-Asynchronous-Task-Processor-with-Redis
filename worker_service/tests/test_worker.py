"""
Unit tests for the worker's task-processing and retry logic. Redis is
replaced with fakeredis so no external services are required.
"""

import json
import os
import sys

import fakeredis
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import worker as worker_module  # noqa: E402


@pytest.fixture
def fake_redis():
    return fakeredis.FakeRedis(decode_responses=True)


def make_payload(task_id="t1", retries=0, task_type="demo"):
    return json.dumps(
        {
            "task_id": task_id,
            "task_type": task_type,
            "parameters": {"foo": "bar"},
            "retries": retries,
        }
    )


def test_process_task_success(monkeypatch, fake_redis):
    # Force the "random failure" roll to never trigger, and skip the sleep.
    monkeypatch.setattr(worker_module.random, "random", lambda: 1.0)
    monkeypatch.setattr(worker_module.time, "sleep", lambda _s: None)

    fake_redis.hset("task:t1", mapping={"task_id": "t1", "status": "PENDING"})

    worker_module.process_task(fake_redis, make_payload())

    record = fake_redis.hgetall("task:t1")
    assert record["status"] == "COMPLETED"
    assert "result" in record


def test_process_task_retries_on_failure(monkeypatch, fake_redis):
    # Force failure every time.
    monkeypatch.setattr(worker_module.random, "random", lambda: 0.0)
    monkeypatch.setattr(worker_module.time, "sleep", lambda _s: None)
    monkeypatch.setattr(worker_module, "MAX_RETRIES", 3)

    fake_redis.hset("task:t2", mapping={"task_id": "t2", "status": "PENDING"})

    worker_module.process_task(fake_redis, make_payload(task_id="t2", retries=0))

    record = fake_redis.hgetall("task:t2")
    # Should be re-queued, not permanently failed yet.
    assert record["status"] == "PENDING"
    assert "error_message" in record

    requeued_raw = fake_redis.rpop(worker_module.RETRY_QUEUE_KEY)
    requeued = json.loads(requeued_raw)
    assert requeued["retries"] == 1


def test_process_task_marks_failed_after_max_retries(monkeypatch, fake_redis):
    monkeypatch.setattr(worker_module.random, "random", lambda: 0.0)
    monkeypatch.setattr(worker_module.time, "sleep", lambda _s: None)
    monkeypatch.setattr(worker_module, "MAX_RETRIES", 3)

    fake_redis.hset("task:t3", mapping={"task_id": "t3", "status": "PENDING"})

    # Already at MAX_RETRIES -> next failure should be terminal.
    worker_module.process_task(fake_redis, make_payload(task_id="t3", retries=3))

    record = fake_redis.hgetall("task:t3")
    assert record["status"] == "FAILED"
    assert "error_message" in record
    # Must NOT be re-enqueued.
    assert fake_redis.llen(worker_module.RETRY_QUEUE_KEY) == 0


def test_process_task_updates_status_to_processing_first(monkeypatch, fake_redis):
    statuses_seen = []

    original_hset = fake_redis.hset

    def spy_hset(key, mapping=None, **kwargs):
        if mapping and "status" in mapping:
            statuses_seen.append(mapping["status"])
        return original_hset(key, mapping=mapping, **kwargs)

    monkeypatch.setattr(fake_redis, "hset", spy_hset)
    monkeypatch.setattr(worker_module.random, "random", lambda: 1.0)
    monkeypatch.setattr(worker_module.time, "sleep", lambda _s: None)

    worker_module.process_task(fake_redis, make_payload(task_id="t4"))

    assert statuses_seen[0] == "PROCESSING"
    assert statuses_seen[-1] == "COMPLETED"
