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
MAX_REQUEUE_ATTEMPTS = 5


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
        self._requeues: dict[str, int] = {}
        self._accepting = True
        self._retry_count = 0

    @property
    def accepting(self) -> bool:
        with self._lock:
            return self._accepting

    def submit(self, job: dict, *, retry_submission: bool = False) -> None:
        job_id = job["id"]
        # The lock covers the native submit and saving its id, so cancel() and a
        # fast worker cannot run between the two.
        with self._lock:
            try:
                if not self._accepting:
                    raise RuntimeError("gateway is shutting down")
                self.store.set_enqueued(job_id, time.monotonic())
                self._native_ids[job_id] = self.scheduler.submit(
                    lambda: self._execute(job_id), PRIORITY[job["priority"]])
            except Exception:
                if retry_submission:
                    self.store.transition(job_id, "retrying", error="queue_full_during_retry")
                else:
                    self.store.transition(job_id, "failed", error="queue_full_or_stopping", finished=True)
                raise

    def cancel(self, job_id: str) -> bool:
        with self._lock:
            timer = self._timers.pop(job_id, None)
            if timer is not None:
                timer.cancel()
                self._requeues.pop(job_id, None)
                return self.store.transition(job_id, "cancelled", finished=True)
            task_id = self._native_ids.get(job_id)
            if task_id is None:
                return False
            if self.scheduler.cancel(task_id):
                self._native_ids.pop(job_id, None)
                return self.store.transition(job_id, "cancelled", finished=True)
            return False

    def _execute(self, job_id: str) -> None:
        with self._lock:
            # Once a worker has the job it cannot be cancelled natively. Drop the id
            # here, not at the end, so a fast resubmit's new id is never removed.
            self._native_ids.pop(job_id, None)
            job = self.store.get(job_id)
            if not job or not self.store.transition(job_id, "running", increment_attempt=True, started=True):
                return
        try:
            timeout = job["timeout_seconds"] or self.settings.request_timeout
            result = self.provider.generate(job["prompt"], timeout)
            self.store.transition(job_id, "succeeded", result=result.text, finished=True)
        except LLMError as exc:
            current = self.store.get(job_id)
            attempts = current["attempts"] if current else self.settings.max_retries + 1
            with self._lock:
                if exc.retryable and attempts <= self.settings.max_retries and self._accepting:
                    self.store.transition(job_id, "retrying", error=str(exc))
                    self._retry_count += 1
                    self._schedule_retry(job_id, attempts, exc.retry_after)
                else:
                    self.store.transition(job_id, "failed", error=str(exc), finished=True)
        except Exception as exc:  # Defensive boundary: never leak prompt or credentials.
            logger.exception("job execution failed", extra={"job_id": job_id})
            self.store.transition(job_id, "failed", error=f"internal_error:{type(exc).__name__}", finished=True)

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
        # Held throughout so cancel() never sees a job with neither timer nor native id.
        with self._lock:
            if self._timers.pop(job_id, None) is None:
                return  # cancelled or shut down while this timer was firing
            if not self.store.transition(job_id, "queued"):
                return
            job = self.store.get(job_id)
            try:
                self.submit(job, retry_submission=True)
                self._requeues.pop(job_id, None)
            except Exception:
                tries = self._requeues.get(job_id, 0) + 1
                if tries > MAX_REQUEUE_ATTEMPTS:
                    self._requeues.pop(job_id, None)
                    self.store.transition(job_id, "failed", error="queue_full_retry_limit", finished=True)
                else:
                    self._requeues[job_id] = tries
                    self._schedule_retry(job_id, tries, None)

    def shutdown(self) -> None:
        with self._lock:
            self._accepting = False
            for job_id, timer in self._timers.items():
                timer.cancel()
                self.store.transition(job_id, "failed", error="shutdown_during_retry", finished=True)
            self._timers.clear()
            # Jobs still waiting are recorded, not run. Running jobs finish below.
            for job_id, task_id in list(self._native_ids.items()):
                if self.scheduler.cancel(task_id):
                    self.store.transition(job_id, "failed", error="shutdown_before_start", finished=True)
            self._native_ids.clear()
        # Outside the lock: running jobs need it to finish.
        self.scheduler.shutdown()

    @property
    def retries(self) -> int:
        with self._lock:
            return self._retry_count
