from __future__ import annotations

import logging
import math
import statistics
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Response, status

from .config import settings
from .llm import FakeLLM, OpenAICompatibleProvider
from .models import JobCreate, JobResponse, MetricsResponse
from .runner import JobRunner
from .store import IdempotencyConflict, JobStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("nexuscore")

try:
    from ._nexuscore import Scheduler
except ImportError as exc:  # Clear actionable error for source checkouts.
    Scheduler = None
    _BINDING_ERROR = exc
else:
    _BINDING_ERROR = None


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(percentile * len(ordered)) - 1))
    return round(ordered[index], 3)


def _response(row: dict) -> JobResponse:
    return JobResponse(id=row["id"], status=row["status"], priority=row["priority"], attempts=row["attempts"],
                       created_at=row["created_at"], updated_at=row["updated_at"], started_at=row["started_at"],
                       finished_at=row["finished_at"], result=row["result"], error=row["error"], queue_wait_ms=row.get("queue_wait_ms"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    if Scheduler is None:
        raise RuntimeError("NexusCore extension is not built. Run `pip install -e .` first.") from _BINDING_ERROR
    store = JobStore(settings.database_path)
    if settings.provider == "fake":
        provider = FakeLLM(settings.fake_latency_seconds, settings.fake_error_rate, settings.fake_seed)
    elif settings.provider in ("openai", "openai-compatible"):
        provider = OpenAICompatibleProvider(settings.openai_base_url, settings.openai_api_key, settings.openai_model)
    else:
        raise RuntimeError("NEXUSCORE_LLM_PROVIDER must be 'fake' or 'openai'")
    scheduler = Scheduler(settings.workers, settings.queue_capacity, settings.aging_seconds)
    runner = JobRunner(scheduler, store, provider, settings)
    app.state.store = store
    app.state.runner = runner
    app.state.ready = True
    logger.info("gateway ready; provider=%s workers=%d capacity=%d", settings.provider, settings.workers, settings.queue_capacity)
    try:
        yield
    finally:
        app.state.ready = False
        runner.shutdown()
        store.close()


app = FastAPI(title="NexusCore LLM Job Gateway", version="5.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    ready = bool(getattr(app.state, "ready", False))
    return {"status": "ready" if ready else "shutting_down_or_not_started"}


@app.post("/jobs", response_model=JobResponse, status_code=status.HTTP_202_ACCEPTED)
def create_job(request: JobCreate, response: Response):
    runner: JobRunner = app.state.runner
    store: JobStore = app.state.store
    if not runner.accepting:
        raise HTTPException(status_code=503, detail="gateway is shutting down")
    try:
        row, created = store.create(request.prompt, request.priority, request.timeout_seconds, request.idempotency_key)
    except IdempotencyConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if not created:
        response.status_code = status.HTTP_200_OK
        return _response(row)
    try:
        runner.submit(row)
    except Exception as exc:
        store.delete_rejected(row["id"])
        raise HTTPException(status_code=429, detail="scheduler queue is full or stopping") from exc
    return _response(store.get(row["id"]))


@app.get("/jobs/{job_id}", response_model=JobResponse)
def get_job(job_id: str):
    row = app.state.store.get(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="job not found")
    return _response(row)


@app.delete("/jobs/{job_id}", status_code=status.HTTP_204_NO_CONTENT)
def cancel_job(job_id: str):
    row = app.state.store.get(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="job not found")
    if row["status"] not in ("queued", "retrying") or not app.state.runner.cancel(job_id):
        raise HTTPException(status_code=409, detail="only queued or retrying jobs can be cancelled")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/metrics", response_model=MetricsResponse)
def metrics():
    store: JobStore = app.state.store
    counts = store.counts()
    waits: dict[str, list[float]] = {key: [] for key in ("low", "normal", "high", "critical")}
    for priority, wait in store.completed_waits():
        waits[priority].append(wait)
    runner: JobRunner = app.state.runner
    return MetricsResponse(
        queued=counts.get("queued", 0), running=counts.get("running", 0), retrying=counts.get("retrying", 0),
        succeeded=counts.get("succeeded", 0), failed=counts.get("failed", 0), cancelled=counts.get("cancelled", 0),
        retries=runner.retries,
        queue_wait_p50_ms={key: _percentile(value, .50) for key, value in waits.items()},
        queue_wait_p95_ms={key: _percentile(value, .95) for key, value in waits.items()},
    )
