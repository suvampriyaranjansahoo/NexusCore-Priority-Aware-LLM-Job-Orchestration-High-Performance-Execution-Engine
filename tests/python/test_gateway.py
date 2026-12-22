from __future__ import annotations

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from gateway.config import Settings
from gateway.llm.fake import FakeLLM
from gateway.retry import RetryPolicy
from gateway.store import IdempotencyConflict, JobStore
from gateway._nexuscore import Scheduler
from gateway.runner import JobRunner


def test_store_idempotency_and_conflict(tmp_path: Path):
    store = JobStore(str(tmp_path / "jobs.db"))
    first, created = store.create("hello", "normal", 10, "key-1")
    second, created_again = store.create("hello", "normal", 10, "key-1")
    assert created and not created_again
    assert first["id"] == second["id"]
    with pytest.raises(IdempotencyConflict):
        store.create("different", "normal", 10, "key-1")
    store.close()


def test_state_machine_rejects_illegal_transition(tmp_path: Path):
    store = JobStore(str(tmp_path / "jobs.db"))
    job, _ = store.create("hello", "normal", None, None)
    assert not store.transition(job["id"], "succeeded", result="bad")
    assert store.transition(job["id"], "running", increment_attempt=True, started=True)
    assert store.transition(job["id"], "succeeded", result="ok", finished=True)
    assert not store.transition(job["id"], "cancelled")
    store.close()


def test_restart_marks_unfinished_jobs_failed(tmp_path: Path):
    path = str(tmp_path / "jobs.db")
    store = JobStore(path)
    job, _ = store.create("hello", "normal", None, None)
    store.close()
    restarted = JobStore(path)
    row = restarted.get(job["id"])
    assert row["status"] == "failed"
    assert row["error"] == "service_restarted"
    restarted.close()


def test_native_scheduler_executes_callbacks_and_cancels_queued():
    scheduler = Scheduler(1, 16)
    values: list[int] = []
    import threading
    gate = threading.Event()
    started = threading.Event()
    first = scheduler.submit(lambda: (started.set(), gate.wait(2)), 2)
    assert started.wait(1)
    second = scheduler.submit(lambda: values.append(2), 2)
    assert scheduler.cancel(second)
    gate.set()
    scheduler.shutdown()
    assert values == []
    stats = scheduler.stats()
    assert stats["submitted"] == 2
    assert stats["cancelled"] == 1


def test_runner_success(tmp_path: Path):
    store = JobStore(str(tmp_path / "jobs.db"))
    scheduler = Scheduler(2, 32)
    settings = Settings(database_path=str(tmp_path / "jobs.db"), workers=2, queue_capacity=32,
                        fake_latency_seconds=0, max_retries=0)
    runner = JobRunner(scheduler, store, FakeLLM(latency=0), settings)
    job, _ = store.create("say hi", "high", 5, None)
    runner.submit(job)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        row = store.get(job["id"])
        if row["status"] in ("succeeded", "failed"):
            break
        time.sleep(.01)
    assert store.get(job["id"])["status"] == "succeeded"
    runner.shutdown()
    store.close()


def test_retry_policy_respects_retry_after_and_cap():
    policy = RetryPolicy(max_retries=3, base_seconds=.2, max_seconds=2, seed=1)
    assert policy.delay(1, retry_after=1.5) == 1.5
    assert policy.delay(1, retry_after=5) == 5
    assert policy.delay(10) <= 2


def test_http_api_job_lifecycle(tmp_path: Path, monkeypatch):
    from gateway import app as app_module

    monkeypatch.setattr(app_module, "settings", Settings(
        database_path=str(tmp_path / "api.db"), workers=2, queue_capacity=8,
        fake_latency_seconds=0, max_retries=0, provider="fake"))
    with TestClient(app_module.app) as client:
        response = client.post("/jobs", json={"prompt": "hello", "priority": "normal", "idempotency_key": "api-1"})
        assert response.status_code == 202
        job_id = response.json()["id"]
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            detail = client.get(f"/jobs/{job_id}")
            if detail.json()["status"] == "succeeded":
                break
            time.sleep(.01)
        assert client.get(f"/jobs/{job_id}").json()["status"] == "succeeded"
        assert client.get("/metrics").status_code == 200
        assert client.get("/health").json()["status"] == "ready"
        assert client.post("/jobs", json={"prompt": "different", "idempotency_key": "api-1"}).status_code == 409


class FlakyProvider:
    def __init__(self):
        self.calls = 0

    def generate(self, prompt: str, timeout: float):
        from gateway.llm.base import LLMError, LLMResult
        self.calls += 1
        if self.calls == 1:
            raise LLMError("temporary", retryable=True, retry_after=0.01)
        return LLMResult("recovered")


def test_runner_retries_transient_provider_failure(tmp_path: Path):
    store = JobStore(str(tmp_path / "retry.db"))
    scheduler = Scheduler(1, 16)
    settings = Settings(database_path=str(tmp_path / "retry.db"), workers=1, queue_capacity=16,
                        max_retries=2, retry_base_seconds=.01, retry_max_seconds=.05)
    provider = FlakyProvider()
    runner = JobRunner(scheduler, store, provider, settings)
    job, _ = store.create("retry me", "normal", 5, None)
    runner.submit(job)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        row = store.get(job["id"])
        if row["status"] in ("succeeded", "failed"):
            break
        time.sleep(.01)
    row = store.get(job["id"])
    assert row["status"] == "succeeded"
    assert row["attempts"] == 2
    assert provider.calls == 2
    assert runner.retries == 1
    runner.shutdown()
    store.close()


def test_openai_provider_does_not_retry_client_errors(monkeypatch):
    import httpx
    from gateway.llm.openai_compatible import OpenAICompatibleProvider
    from gateway.llm.base import LLMError

    def fake_post(*args, **kwargs):
        return httpx.Response(400, json={"error": {"message": "bad request"}})

    monkeypatch.setattr(httpx, "post", fake_post)
    provider = OpenAICompatibleProvider("https://example.test/v1", "test-key", "test-model")
    with pytest.raises(LLMError) as caught:
        provider.generate("hello", 1)
    assert caught.value.retryable is False


def test_native_binding_10k_callbacks():
    import queue
    completed = queue.SimpleQueue()
    scheduler = Scheduler(4, 10_000)
    for index in range(10_000):
        scheduler.submit(lambda value=index: completed.put(value), 2)
    scheduler.shutdown()
    values = [completed.get() for _ in range(10_000)]
    assert len(values) == 10_000
    assert len(set(values)) == 10_000
    assert scheduler.stats()["completed"] == 10_000


def test_native_binding_50_consecutive_lifecycles():
    for cycle in range(50):
        scheduler = Scheduler(2, 64)
        seen = []
        for value in range(10):
            scheduler.submit(lambda item=(cycle, value): seen.append(item), 2)
        scheduler.shutdown()
        assert len(seen) == 10
