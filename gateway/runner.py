from __future__ import annotations

import logging
import threading
import time

from .config import Settings
from .llm.base import LLMError, LLMProvider
from .retry import RetryPolicy
from .store import JobStore

logger = logging.getLogger("nexuscore.runner")
PRIORITY = {"low": 1, "normal": 2, "high": 3, "critical": 4}


class JobRunner:
    def __init__(self, scheduler, store: JobStore, provider: LLMProvider, settings: Settings):
        self.scheduler = scheduler
        self.store = store
        self.provider = provider
        self.settings = settings
        self.retry_policy = RetryPolicy(settings.max_retries, settings.retry_base_seconds, settings.retry_max_seconds)
        self._lock = threading.RLock()
        self._timers: dict[str, threading.Timer] = {}
        self._native_ids: dict[str, int] = {}
        self._accepting = True
        self._retry_count = 0

    @property
    def accepting(self) -> bool:
        with self._lock:
            return self._accepting

    def submit(self, job: dict, *, retry_submission: bool = False) -> None:
        with self._lock:
            if not self._accepting:
                raise RuntimeError("gateway is shutting down")
        self.store.set_enqueued(job["id"], time.monotonic())
        try:
            task_id = self.scheduler.submit(lambda: self._execute(job["id"]), PRIORITY[job["priority"]])
            # Store the native cancellation id only in process memory.
            with self._lock:
                latest = self.store.get(job["id"])
                if latest and latest["status"] in ("queued", "running"):
                    self._native_ids[job["id"]] = task_id
        except Exception:
            if retry_submission:
                self.store.transition(job["id"], "retrying", error="queue_full_during_retry")
            else:
                self.store.transition(job["id"], "failed", error="queue_full_or_stopping", finished=True)
            raise

    def cancel(self, job_id: str) -> bool:
        with self._lock:
            timer = self._timers.pop(job_id, None)
            if timer is not None:
                timer.cancel()
                return self.store.transition(job_id, "cancelled", finished=True)
            task_id = self._native_ids.get(job_id)
            if task_id is None:
                return False
            if self.scheduler.cancel(task_id):
                self._native_ids.pop(job_id, None)
                return self.store.transition(job_id, "cancelled", finished=True)
            return False

    def _execute(self, job_id: str) -> None:
        job = self.store.get(job_id)
        if not job or job["status"] not in ("queued", "retrying"):
            return
        if not self.store.transition(job_id, "running", increment_attempt=True, started=True):
            return
        try:
            timeout = job["timeout_seconds"] or self.settings.request_timeout
            result = self.provider.generate(job["prompt"], timeout)
            self.store.transition(job_id, "succeeded", result=result.text, finished=True)
        except LLMError as exc:
            current = self.store.get(job_id)
            attempts = current["attempts"] if current else self.settings.max_retries + 1
            if exc.retryable and attempts <= self.settings.max_retries and self.accepting:
                self.store.transition(job_id, "retrying", error=str(exc))
                with self._lock:
                    self._retry_count += 1
                self._schedule_retry(job_id, attempts, exc.retry_after)
            else:
                self.store.transition(job_id, "failed", error=str(exc), finished=True)
        except Exception as exc:  # Defensive boundary: never leak prompt or credentials.
            logger.exception("job execution failed", extra={"job_id": job_id})
            self.store.transition(job_id, "failed", error=f"internal_error:{type(exc).__name__}", finished=True)
        finally:
            with self._lock:
                self._native_ids.pop(job_id, None)

    def _schedule_retry(self, job_id: str, attempt: int, retry_after: float | None) -> None:
        delay = self.retry_policy.delay(attempt, retry_after)
        timer = threading.Timer(delay, self._resubmit, args=(job_id,))
        timer.daemon = True
        with self._lock:
            if not self._accepting:
                self.store.transition(job_id, "failed", error="shutdown_during_retry", finished=True)
                return
            self._timers[job_id] = timer
        timer.start()

    def _resubmit(self, job_id: str) -> None:
        with self._lock:
            self._timers.pop(job_id, None)
            if not self._accepting:
                self.store.transition(job_id, "failed", error="shutdown_during_retry", finished=True)
                return
        if not self.store.transition(job_id, "queued"):
            return
        job = self.store.get(job_id)
        if not job:
            return
        try:
            self.submit(job, retry_submission=True)
        except Exception:
            # Queue pressure is transient: retry scheduling happens outside workers.
            self._schedule_retry(job_id, max(1, job["attempts"]), None)

    def shutdown(self) -> None:
        with self._lock:
            self._accepting = False
            timer_items = list(self._timers.items())
            self._timers.clear()
        for _, timer in timer_items:
            timer.cancel()
        for job_id, _ in timer_items:
            self.store.transition(job_id, "failed", error="shutdown_during_retry", finished=True)
        self.scheduler.shutdown()

    @property
    def retries(self) -> int:
        with self._lock:
            return self._retry_count
