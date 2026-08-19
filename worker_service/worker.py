"""
Worker Service (Consumer)
--------------------------
A long-running background daemon that:
  1. Blocks on Redis (BRPOP) waiting for tasks - no busy-waiting.
  2. Dispatches tasks to a bounded ThreadPoolExecutor for concurrent
     execution (never processes more than WORKER_CONCURRENCY tasks at once).
  3. Tracks task state transitions (PENDING -> PROCESSING -> COMPLETED/FAILED)
     in a Redis Hash.
  4. Retries transient failures up to MAX_RETRIES before giving up.
  5. Shuts down gracefully on SIGTERM/SIGINT, waiting for in-flight tasks to
     finish before exiting (no "zombie tasks").
"""

import json
import logging
import os
import random
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import redis

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
TASK_QUEUE_KEY = os.getenv("TASK_QUEUE_KEY", "task_queue")
RETRY_QUEUE_KEY = os.getenv("RETRY_QUEUE_KEY", "retry_task_queue")

WORKER_CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "4"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BLOCKING_TIMEOUT_SECONDS = int(os.getenv("BLOCKING_TIMEOUT_SECONDS", "5"))
SIMULATED_WORK_SECONDS = int(os.getenv("SIMULATED_WORK_SECONDS", "5"))
SIMULATED_FAILURE_RATE = float(os.getenv("SIMULATED_FAILURE_RATE", "0.2"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("worker")


class SimulatedTaskError(Exception):
    """Represents a transient failure encountered while processing a task."""


class TaskWorker:
    def __init__(self):
        self.redis = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
        )
        self.executor = ThreadPoolExecutor(max_workers=WORKER_CONCURRENCY)
        # Bounds how many tasks are in-flight at once. The main loop only
        # pops a new task once a slot is available, which keeps memory and
        # CPU usage predictable under heavy load.
        self.slots = threading.BoundedSemaphore(WORKER_CONCURRENCY)
        self.active_tasks = 0
        self.active_lock = threading.Lock()
        self.is_shutting_down = False

    # ------------------------------------------------------------------
    # Signal handling / graceful shutdown
    # ------------------------------------------------------------------
    def install_signal_handlers(self):
        signal.signal(signal.SIGTERM, self._handle_shutdown_signal)
        signal.signal(signal.SIGINT, self._handle_shutdown_signal)

    def _handle_shutdown_signal(self, signum, _frame):
        log.info("Received signal %s - initiating graceful shutdown", signum)
        self.is_shutting_down = True

    def _connect_with_retry(self):
        while True:
            try:
                self.redis.ping()
                log.info("Connected to Redis at %s:%s", REDIS_HOST, REDIS_PORT)
                return
            except redis.exceptions.RedisError as exc:
                log.warning("Redis not ready yet (%s). Retrying in 2s...", exc)
                time.sleep(2)

    # ------------------------------------------------------------------
    # Main consumer loop
    # ------------------------------------------------------------------
    def start(self):
        self.install_signal_handlers()
        self._connect_with_retry()
        log.info(
            "Worker started. concurrency=%s max_retries=%s",
            WORKER_CONCURRENCY,
            MAX_RETRIES,
        )

        while not self.is_shutting_down:
            # Respect the concurrency bound: don't pop a new task until a
            # slot is free. Use a short timeout so we can still notice
            # shutdown signals promptly.
            acquired = self.slots.acquire(timeout=1)
            if not acquired:
                continue

            if self.is_shutting_down:
                self.slots.release()
                break

            try:
                item = self.redis.brpop(
                    [TASK_QUEUE_KEY, RETRY_QUEUE_KEY], timeout=BLOCKING_TIMEOUT_SECONDS
                )
            except redis.exceptions.RedisError as exc:
                log.error("Redis error while polling queue: %s", exc)
                self.slots.release()
                time.sleep(1)
                continue

            if item is None:
                # Timed out with no task available - release the slot and
                # loop again (also gives us a chance to check shutdown).
                self.slots.release()
                continue

            _queue_name, raw_payload = item
            with self.active_lock:
                self.active_tasks += 1
            self.executor.submit(self._run_task, raw_payload)

        log.info("Stopped accepting new tasks. Draining in-flight work...")
        self._drain()
        log.info("All in-flight tasks finished. Worker exiting cleanly.")

    def _drain(self):
        """Wait until every currently-executing task has finished."""
        self.executor.shutdown(wait=True)
        with self.active_lock:
            remaining = self.active_tasks
        if remaining:
            log.warning("Exiting with %s tasks unexpectedly still marked active", remaining)

    # ------------------------------------------------------------------
    # Task execution
    # ------------------------------------------------------------------
    def _run_task(self, raw_payload: str):
        try:
            process_task(self.redis, raw_payload)
        except Exception:  # noqa: BLE001 - last-resort safety net
            log.exception("Unhandled error while processing task payload")
        finally:
            with self.active_lock:
                self.active_tasks -= 1
            self.slots.release()


# ---------------------------------------------------------------------------
# Task processing + fault tolerance
# ---------------------------------------------------------------------------
def process_task(redis_client: "redis.Redis", raw_payload: str) -> None:
    """
    Processes a single task payload end-to-end:
      - marks it PROCESSING
      - simulates work (and a random transient failure)
      - on success: marks COMPLETED with a result
      - on failure: retries (re-enqueue) until MAX_RETRIES, then marks FAILED
    """
    payload = json.loads(raw_payload)
    task_id = payload["task_id"]
    retries = payload.get("retries", 0)

    task_key = f"task:{task_id}"

    # 1. Transition PENDING -> PROCESSING before the heavy work begins.
    redis_client.hset(task_key, mapping={"status": "PROCESSING"})
    log.info("Task %s -> PROCESSING (attempt %s)", task_id, retries + 1)

    try:
        result = _simulate_work(payload)
    except SimulatedTaskError as exc:
        _handle_failure(redis_client, payload, str(exc))
        return

    # 2. Success: persist result and mark COMPLETED.
    redis_client.hset(
        task_key,
        mapping={"status": "COMPLETED", "result": result},
    )
    log.info("Task %s -> COMPLETED", task_id)


def _simulate_work(payload: dict) -> str:
    """Simulates a long-running, possibly-flaky operation."""
    time.sleep(SIMULATED_WORK_SECONDS)

    if random.random() < SIMULATED_FAILURE_RATE:
        raise SimulatedTaskError(
            f"Simulated transient failure while processing task_type="
            f"{payload.get('task_type')}"
        )

    task_type = payload.get("task_type", "unknown")
    params = payload.get("parameters", {})
    return f"Task '{task_type}' completed successfully with params={params}"


def _handle_failure(redis_client: "redis.Redis", payload: dict, error_message: str) -> None:
    task_id = payload["task_id"]
    retries = payload.get("retries", 0)
    task_key = f"task:{task_id}"

    if retries < MAX_RETRIES:
        new_retries = retries + 1
        payload["retries"] = new_retries
        redis_client.hset(
            task_key,
            mapping={"status": "PENDING", "error_message": error_message},
        )
        redis_client.lpush(RETRY_QUEUE_KEY, json.dumps(payload))
        log.warning(
            "Task %s failed (%s). Re-enqueued (retry %s/%s)",
            task_id,
            error_message,
            new_retries,
            MAX_RETRIES,
        )
    else:
        redis_client.hset(
            task_key,
            mapping={"status": "FAILED", "error_message": error_message},
        )
        log.error(
            "Task %s exhausted %s retries. Marked FAILED: %s",
            task_id,
            MAX_RETRIES,
            error_message,
        )


if __name__ == "__main__":
    worker = TaskWorker()
    worker.start()
