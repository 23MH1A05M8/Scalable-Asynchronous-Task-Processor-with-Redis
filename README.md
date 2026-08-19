# Redis-Backed Asynchronous Task Processing System

A distributed background task processing system built with **FastAPI**,
**Redis**, and a **Python worker service**. Clients submit tasks via a REST
API, which acknowledges instantly (`202 Accepted`) and hands the work off to
a pool of concurrent workers via a Redis-backed queue. Clients poll a status
endpoint to track progress through `PENDING -> PROCESSING -> COMPLETED /
FAILED`.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the full design rationale
(queue choice, concurrency model, graceful shutdown).

## Project Structure

```
.
├── api_service/          # FastAPI producer service
│   ├── main.py
│   ├── requirements.txt
│   ├── Dockerfile
│   └── tests/test_api.py
├── worker_service/        # Background consumer service
│   ├── worker.py
│   ├── requirements.txt
│   ├── Dockerfile
│   └── tests/test_worker.py
├── docker-compose.yml
├── .env.example
├── README.md
└── ARCHITECTURE.md
```

## Quick Start

1. Copy the environment template:

   ```bash
   cp .env.example .env
   ```

2. Build and start everything (Redis, API, Worker):

   ```bash
   docker-compose up -d --build
   ```

3. Confirm the API is healthy:

   ```bash
   curl http://localhost:8000/health
   ```

4. Tear down:

   ```bash
   docker-compose down
   ```

## API Reference

### `POST /tasks` — Submit a new task

Enqueues a task and returns immediately.

**Request**

```bash
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
        "task_type": "send_email",
        "parameters": { "to": "user@example.com", "subject": "Hello" }
      }'
```

**Response — `202 Accepted`**

```json
{
  "task_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "PENDING"
}
```

### `GET /tasks/{task_id}` — Poll task status

**Request**

```bash
curl http://localhost:8000/tasks/3fa85f64-5717-4562-b3fc-2c963f66afa6
```

**Response — `200 OK` (in progress)**

```json
{
  "task_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "PROCESSING"
}
```

**Response — `200 OK` (completed)**

```json
{
  "task_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "COMPLETED",
  "result": "Task 'send_email' completed successfully with params={'to': 'user@example.com', 'subject': 'Hello'}"
}
```

**Response — `200 OK` (failed after exhausting retries)**

```json
{
  "task_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "FAILED",
  "error_message": "Simulated transient failure while processing task_type=send_email"
}
```

**Response — `404 Not Found`**

Returned when `task_id` was never submitted.

| Status | Meaning |
|---|---|
| `PENDING` | Queued, not yet picked up by a worker |
| `PROCESSING` | A worker is actively executing the task |
| `COMPLETED` | Finished successfully; see `result` |
| `FAILED` | Exhausted all retries; see `error_message` |

## Running Tests

Each service has its own isolated test suite (Redis is mocked with
`fakeredis`, so no live services are required).

```bash
# API tests
cd api_service
pip install -r requirements.txt
pytest

# Worker tests
cd ../worker_service
pip install -r requirements.txt
pytest
```

## Manual End-to-End Test

With `docker-compose up -d` running:

```bash
TASK_ID=$(curl -s -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{"task_type": "demo", "parameters": {}}' | python3 -c "import sys,json;print(json.load(sys.stdin)['task_id'])")

echo "Submitted $TASK_ID"

while true; do
  STATUS=$(curl -s http://localhost:8000/tasks/$TASK_ID | python3 -c "import sys,json;print(json.load(sys.stdin)['status'])")
  echo "Status: $STATUS"
  if [ "$STATUS" = "COMPLETED" ] || [ "$STATUS" = "FAILED" ]; then
    break
  fi
  sleep 1
done
```

## Testing Graceful Shutdown

1. `docker-compose up` (foreground, no `-d`).
2. Submit a task.
3. Press `Ctrl+C` immediately.
4. Observe the worker log a caught signal, then wait for the in-flight task
   to finish (up to `SIMULATED_WORK_SECONDS`) before the container exits.

## Configuration

All configuration is environment-driven — see [`.env.example`](./.env.example)
for the full list of variables (Redis connection, queue names, API port,
`WORKER_CONCURRENCY`, `MAX_RETRIES`, etc.).
