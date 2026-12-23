from __future__ import annotations

import subprocess
import sys
import threading
import time

from gateway._nexuscore import Scheduler
from gateway.config import Settings
from gateway.llm.base import LLMError, LLMResult
from gateway.runner import JobRunner
from gateway.store import JobStore


def wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return False


class Blocking:
    def __init__(self):
        self.started = threading.Event()
        self.release = threading.Event()
        self.prompts = []

    def generate(self, prompt, timeout):
        self.prompts.append(prompt)
        self.started.set()
        self.release.wait(5)
        return LLMResult("ok")


def make(tmp_path, provider, scheduler=None, **overrides):
    settings = Settings(database_path=str(tmp_path / "j.db"), **overrides)
    store = JobStore(settings.database_path)
    scheduler = scheduler or Scheduler(1, 16)
    return JobRunner(scheduler, store, provider, settings), store


def new_job(store, prompt="p"):
    return store.create(prompt, "normal", 5, None)[0]


def test_shutdown_finishes_running_job_and_does_not_run_queued_jobs(tmp_path):
    provider = Blocking()
    runner, store = make(tmp_path, provider)
    first, second = new_job(store, "first"), new_job(store, "second")
    runner.submit(first)
    assert provider.started.wait(2)
    runner.submit(second)
    stopper = threading.Thread(target=runner.shutdown)
    stopper.start()
    assert wait_until(lambda: not runner.accepting)
    provider.release.set()
    stopper.join(5)
    assert provider.prompts == ["first"]
    assert store.get(first["id"])["status"] == "succeeded"
    assert store.get(second["id"])["error"] == "shutdown_before_start"


def test_resubmit_gives_up_when_queue_stays_full(tmp_path):
    class FullAfterFirst:
        def __init__(self):
            self.real, self.calls = Scheduler(1, 16), 0

        def submit(self, callback, priority):
            self.calls += 1
            if self.calls > 1:
                raise RuntimeError("full")
            return self.real.submit(callback, priority)

        def cancel(self, task_id):
            return self.real.cancel(task_id)

        def shutdown(self):
            self.real.shutdown()

    class AlwaysRetry:
        def generate(self, prompt, timeout):
            raise LLMError("temporary", retryable=True, retry_after=0.001)

    runner, store = make(tmp_path, AlwaysRetry(), FullAfterFirst(),
                         retry_base_seconds=0.001, retry_max_seconds=0.002)
    job = new_job(store)
    runner.submit(job)
    assert wait_until(lambda: store.get(job["id"])["status"] == "failed", 1)
    assert store.get(job["id"])["error"] == "queue_full_retry_limit"
    runner.shutdown()


def test_cancel_right_after_native_submit_is_not_lost(tmp_path):
    class CancelDuringSubmit:
        def __init__(self):
            self.real, self.hook = Scheduler(1, 16), None

        def submit(self, callback, priority):
            task_id = self.real.submit(callback, priority)
            if self.hook:
                self.hook()
            return task_id

        def cancel(self, task_id):
            return self.real.cancel(task_id)

        def shutdown(self):
            self.real.shutdown()

    provider, scheduler = Blocking(), CancelDuringSubmit()
    runner, store = make(tmp_path, provider, scheduler)
    runner.submit(new_job(store, "blocker"))
    assert provider.started.wait(2)
    target = new_job(store, "target")
    outcome = []
    canceller = threading.Thread(target=lambda: outcome.append(runner.cancel(target["id"])))

    def hook():
        canceller.start()
        canceller.join(0.2)

    scheduler.hook = hook
    runner.submit(target)
    canceller.join(2)
    provider.release.set()
    runner.shutdown()
    assert outcome == [True]


def test_submit_during_shutdown_leaves_no_queued_row(tmp_path):
    runner, store = make(tmp_path, Blocking())
    runner.shutdown()
    job = new_job(store)
    try:
        runner.submit(job)
    except RuntimeError:
        pass
    assert store.get(job["id"])["status"] == "failed"


def test_requeued_job_is_not_counted_as_zero_wait(tmp_path):
    store = JobStore(str(tmp_path / "j.db"))
    job = new_job(store)
    store.set_enqueued(job["id"], 1.0)
    store.transition(job["id"], "running", started=True)
    store.transition(job["id"], "retrying")
    store.transition(job["id"], "queued")
    store.set_enqueued(job["id"], time.monotonic() + 100)
    assert store.completed_waits() == []


def test_exit_without_shutdown_neither_hangs_nor_crashes():
    code = ("import time\nfrom gateway._nexuscore import Scheduler\n"
            "s = Scheduler(2, 64)\n"
            "for _ in range(20): s.submit(lambda: time.sleep(0.01), 2)\n")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_shutdown_requested_by_a_job_still_lets_the_owner_join():
    code = ("import threading\nfrom gateway._nexuscore import Scheduler\n"
            "s = Scheduler(1, 8)\nasked, release = threading.Event(), threading.Event()\n"
            "def job():\n    s.shutdown(); asked.set(); release.wait(5)\n"
            "s.submit(job, 2)\nasked.wait(2)\n"
            "threading.Timer(0.2, release.set).start()\n"
            "s.shutdown()\ndel s\n")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr
