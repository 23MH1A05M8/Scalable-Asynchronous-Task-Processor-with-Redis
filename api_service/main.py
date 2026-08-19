"""
API Service (Producer)
-----------------------
A lightweight FastAPI application that accepts task submissions, generates a
unique task id, records the initial state in Redis, and pushes the task
payload onto a Redis List (task_queue) for asynchronous processing by the
Worker Service.

The API never executes task logic itself - it only enqueues work and lets
clients poll for status via GET /tasks/{task_id}.
"""

import json
import os
import uuid
from typing import Any, Dict, Optional

import redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration (all values sourced from environment variables)
# ---------------------------------------------------------------------------
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
TASK_QUEUE_KEY = os.getenv("TASK_QUEUE_KEY", "task_queue")

app = FastAPI(title="Async Task Processing API")

# A single shared connection pool is fine for this workload; redis-py handles
# thread-safety internally.
redis_client = redis.Redis(
    host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
)


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------
class TaskRequest(BaseModel):
    task_type: str = Field(..., description="Type/category of task to run")
    parameters: Dict[str, Any] = Field(default_factory=dict)


class TaskAcceptedResponse(BaseModel):
    task_id: str
    status: str


class TaskStatusResponse(BaseModel):
    task_id: str
    status: str
    result: Optional[str] = None
    error_message: Optional[str] = None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.post("/tasks", response_model=TaskAcceptedResponse, status_code=202)
def submit_task(payload: TaskRequest):
    """
    Accepts a new task, persists its initial PENDING state in Redis, and
    enqueues it onto the Redis List task queue. Returns immediately with
    202 Accepted - the actual work happens asynchronously in the Worker
    Service.
    """
    task_id = str(uuid.uuid4())

    task_record = {
        "task_id": task_id,
        "task_type": payload.task_type,
        "status": "PENDING",
    }

    # 1. Persist initial state in a Redis Hash: task:{task_id}
    redis_client.hset(f"task:{task_id}", mapping=task_record)

    # 2. Build the queue payload (includes parameters + retry bookkeeping)
    queue_payload = {
        "task_id": task_id,
        "task_type": payload.task_type,
        "parameters": payload.parameters,
        "retries": 0,
    }

    # 3. Push onto the Redis List (LPUSH = producer pushes to head,
    #    worker BRPOP's from the tail => classic FIFO queue).
    redis_client.lpush(TASK_QUEUE_KEY, json.dumps(queue_payload))

    return TaskAcceptedResponse(task_id=task_id, status="PENDING")


@app.get("/tasks/{task_id}", response_model=TaskStatusResponse)
def get_task_status(task_id: str):
    """
    Looks up the current state of a task in Redis and returns it. Returns
    404 if the task_id has never been submitted / recorded.
    """
    record = redis_client.hgetall(f"task:{task_id}")

    if not record:
        raise HTTPException(status_code=404, detail="Task not found")

    response = {
        "task_id": record.get("task_id", task_id),
        "status": record.get("status", "UNKNOWN"),
    }

    if "result" in record:
        response["result"] = record["result"]
    if "error_message" in record:
        response["error_message"] = record["error_message"]

    return response


@app.get("/health")
def health_check():
    """Simple liveness/readiness probe used by docker-compose / operators."""
    try:
        redis_client.ping()
        return {"status": "ok"}
    except redis.exceptions.RedisError:
        raise HTTPException(status_code=503, detail="Redis unavailable")
