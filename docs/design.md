# NexusCore Design Notes

## Ownership boundaries

- `TaskScheduler` remains the source of truth for native queue admission, priority selection, queued cancellation, worker execution, and native task accounting.
- `bindings/python_module.cpp` owns the Python/C++ boundary. A submitted Python callable is held by a shared reference whose deleter acquires the GIL. Callback invocation acquires the GIL. Scheduler shutdown releases the calling Python thread's GIL while native workers drain and join.
- `JobStore` owns durable logical-job state and validates transitions under a process-local lock. SQLite uses WAL mode.
- `JobRunner` maps one logical job attempt to one native scheduler submission. Retries are scheduled by `threading.Timer`; a native worker never sleeps waiting for a retry.
- Provider implementations own transport details and classify transient provider failures.

## State machine

```text
queued -> running -> succeeded
                  -> failed
                  -> retrying -> queued
queued ---------------------> cancelled
retrying -------------------> cancelled
```

Queue pressure while a retry is being resubmitted can move `queued -> retrying` so another timer can attempt admission later. A running task is not cancelled because the underlying synchronous provider call cannot be safely interrupted.

## Failure and restart semantics

Only provider timeout, connection failure, HTTP `429`, and HTTP `5xx` are retryable. Invalid requests and other provider `4xx` are terminal. Retry count is bounded by `NEXUSCORE_MAX_RETRIES`; backoff is exponential, jittered, and capped. A numeric `Retry-After` value takes precedence over the calculated delay.

SQLite records logical job state. The native queue and retry timers are not persisted. On process startup, previously queued/running/retrying records are marked `failed` with `service_restarted`; the system does not claim to resume work it cannot reconstruct.

## Concurrency and GIL

FastAPI handlers are synchronous endpoints executed by FastAPI's threadpool and do not wait for an LLM completion. Native scheduler workers execute Python callbacks by acquiring the GIL. `Scheduler.shutdown()` releases the caller's GIL while joining workers, preventing a shutdown caller from holding the GIL while a worker needs it to finish. Python callable references are released through a GIL-acquiring deleter. The application must perform orderly shutdown before interpreter finalization; forced interpreter teardown with active callbacks is unsupported.

## Metrics semantics

The `/metrics` endpoint reports logical-job state counts and the number of transient retry schedules. Queue wait is measured from native enqueue to the latest recorded native start using monotonic timestamps. It is not provider latency, end-to-end latency, or a cross-process timestamp. The load test reports per-priority p50/p95 queue wait and completed-job throughput for each run.

## Scope exclusions

This version intentionally does not add Redis, Celery, Kubernetes, a web UI, multi-process queue coordination, authentication, or forced cancellation of running provider requests.
