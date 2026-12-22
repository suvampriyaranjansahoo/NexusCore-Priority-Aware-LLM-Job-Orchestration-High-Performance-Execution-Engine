from __future__ import annotations

from typing import Literal
from pydantic import BaseModel, Field

PriorityName = Literal["low", "normal", "high", "critical"]
JobState = Literal["queued", "running", "retrying", "succeeded", "failed", "cancelled"]


class JobCreate(BaseModel):
    prompt: str = Field(min_length=1, max_length=100_000)
    priority: PriorityName = "normal"
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200)
    timeout_seconds: float | None = Field(default=None, gt=0, le=600)


class JobResponse(BaseModel):
    id: str
    status: JobState
    priority: PriorityName
    attempts: int
    created_at: str
    updated_at: str
    started_at: str | None = None
    finished_at: str | None = None
    result: str | None = None
    error: str | None = None
    queue_wait_ms: float | None = None


class MetricsResponse(BaseModel):
    queued: int
    running: int
    retrying: int
    succeeded: int
    failed: int
    cancelled: int
    retries: int
    queue_wait_p50_ms: dict[str, float | None]
    queue_wait_p95_ms: dict[str, float | None]
