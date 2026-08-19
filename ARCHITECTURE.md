# Architecture

## Overview

This system follows the classic **Producer–Consumer** pattern, decoupled by
Redis:

```
HTTP Client
   │  1. POST /tasks
   ▼
API Service (Producer)  ──2. Enqueue task payload──►  Redis (task_queue List)
   │  3. 202 Accepted + task_id                              │
   ▼                                                          │ 4. BRPOP (blocking)
HTTP Client polls                                             ▼
   │  GET /tasks/{id}                              Worker Service (Consumer)
   ▼                                                          │ 5. Dispatch to
Redis (task:{id} Hash)  ◄──── state updates ──────────────────┘    thread pool
```

The API and Worker never talk to each other directly — Redis is the sole
integration point. This means either side can restart, scale, or fail
independently without the other needing to know.

## Queue Choice: Redis Lists vs. Redis Streams

**Decision: Redis Lists (`LPUSH` / `BRPOP`).**

Justification:

- **Simplicity matches the requirements.** This system needs a single FIFO
  work queue with one logical consumer group (the worker pool). Streams add
  consumer-group bookkeeping, pending-entry-list management, and explicit
  `XACK` acknowledgement — valuable for multi-consumer-group fan-out or
  message replay, but unnecessary overhead here.
- **`BRPOP` gives us blocking consumption for free.** It solves the busy-wait
  problem directly: the worker blocks efficiently on Redis instead of
  spinning a `while True` loop and burning CPU.
- **Retry queue reuses the same primitive.** Failed tasks are simply
  re-`LPUSH`'d onto a dedicated `retry_task_queue`, which the worker also
  `BRPOP`s from — no new data structure required.
- **Trade-off acknowledged:** Lists don't give "redelivery on crash" the way
  Streams' Pending Entries List does. If a worker dies *mid-task* (not just
  between polls), that in-flight task is not automatically recovered. Our
  graceful-shutdown handling mitigates the common case (planned restarts),
  and task state is always visible in Redis (`PROCESSING` with no further
  update signals a stuck task for operational alerting). For a system that
  needed at-least-once delivery guarantees even across hard crashes, Redis
  Streams with consumer groups would be the correct upgrade path.

## Concurrency Model

The worker uses a **bounded `ThreadPoolExecutor`** sized by the
`WORKER_CONCURRENCY` environment variable, paired with a
`threading.BoundedSemaphore` of the same size:

1. Before popping a new task off Redis, the main loop acquires a semaphore
   slot. If all slots are taken, the loop blocks (does not pop), which
   naturally caps in-flight work at `WORKER_CONCURRENCY`.
2. Once a slot is acquired, `BRPOP` waits (with a timeout, so the loop can
   still notice shutdown signals) for a task.
3. The task is submitted to the thread pool and processed concurrently with
   any other in-flight tasks.
4. When a task finishes (success, failure, or retry), its slot is released
   back to the semaphore, allowing the main loop to pop the next task.

This decouples fetching from processing: the loop only ever blocks on
*either* "waiting for a free slot" or "waiting for a task," never on task
execution itself — so the simulated 5-second workload of one task never
delays the pickup of others (up to the concurrency limit). Threads (not
processes) are used because the simulated work is I/O-bound (`time.sleep`),
so no GIL contention is incurred; a process pool would be the natural
substitution if the workload became CPU-bound.

## Graceful Shutdown

The worker installs handlers for `SIGTERM` and `SIGINT`. On receipt of
either:

1. A shared `is_shutting_down` flag is flipped.
2. The main loop stops acquiring new semaphore slots / popping new tasks
   from Redis on its next iteration.
3. The process does **not** exit immediately. It calls
   `ThreadPoolExecutor.shutdown(wait=True)`, which blocks until every
   currently-executing task in the pool finishes and writes its final state
   (`COMPLETED` or `FAILED`) to Redis.
4. Only after all in-flight work has been persisted does the process exit.

This prevents the "zombie task" scenario described in the requirements: a
task that was popped off Redis (and is therefore no longer in the queue) but
never reaches a terminal state because the worker died mid-execution.

## State Management

Each task's lifecycle is tracked in a Redis Hash (`task:{task_id}`) with the
following fields:

| Field | Set by | When |
|---|---|---|
| `status` | API | `PENDING` on submission |
| `status` | Worker | `PROCESSING` when dequeued |
| `status`, `result` | Worker | `COMPLETED` on success |
| `status`, `error_message` | Worker | `PENDING` + re-enqueued on transient failure |
| `status`, `error_message` | Worker | `FAILED` after exhausting `MAX_RETRIES` |

The API is a pure reader of this hash for `GET /tasks/{task_id}` — it never
mutates state after initial submission, keeping write ownership of
in-progress/terminal states entirely with the worker.

## Fault Tolerance / Retry Strategy

- Each task payload carries a `retries` counter, initialized to `0` by the
  API.
- On a simulated failure, the worker increments this counter and re-pushes
  the payload onto `retry_task_queue` (which the worker also blocks on),
  as long as `retries < MAX_RETRIES`.
- Once `retries >= MAX_RETRIES`, the task is marked `FAILED` with the
  triggering exception recorded in `error_message`, and it is **not**
  re-enqueued — it is considered dead. In a more advanced system this is the
  point a task would be routed to a Dead Letter Queue for manual review;
  here, the terminal `FAILED` state in Redis satisfies that requirement.
