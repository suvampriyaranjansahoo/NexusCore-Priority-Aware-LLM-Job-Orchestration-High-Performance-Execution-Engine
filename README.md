# NexusCore | C++17 LLM Job Gateway

NexusCore combines a native C++17 priority scheduler with a Python HTTP gateway for asynchronous LLM jobs. The gateway persists job state in SQLite, limits native worker concurrency, supports queued cancellation, retries selected transient provider failures, and exposes operational metrics.

## Architecture

```text
HTTP client
    |  FastAPI (request validation, job lookup, metrics)
    v
SQLite job store <---- retry timers (never sleep in native workers)
    |
    v
pybind11 adapter
    |
    v
C++17 TaskScheduler ---- fixed native worker pool
    |
    v
LLM provider (fake for local development / OpenAI-compatible HTTP API)
```

The existing public C++ scheduler API remains unchanged. Python callbacks acquire the GIL only while executing; native shutdown releases the caller's GIL while joining workers. The Python binding also arranges for callback references to be released with the GIL held. Stop the gateway cleanly before interpreter teardown; forcibly terminating a process with active Python callbacks is not supported.

## Features

- Four priorities: `low`, `normal`, `high`, `critical` (mapped to the C++ scheduler).
- Bounded native waiting queue; full queue returns HTTP `429`.
- Job states: `queued`, `running`, `retrying`, `succeeded`, `failed`, `cancelled`.
- Cancellation succeeds only while queued or while a retry timer is pending. Running calls are not forcibly interrupted.
- SQLite persistence and explicit `service_restarted` failure for unfinished jobs after restart.
- Idempotency keys: same key and same request returns the existing job; changed request returns `409`.
- Retries for timeouts, connection failures, HTTP `429`, and `5xx`; other `4xx` are not retried. Default maximum is three retries.
- Retry delay uses capped exponential backoff with jitter and honors numeric `Retry-After` values.
- Fake provider supports latency, error rate, and a deterministic seed.
- OpenAI-compatible chat-completions provider; secrets are read from environment variables and are not logged.

## HTTP API

| Method | Path | Behaviour |
|---|---|---|
| `POST` | `/jobs` | Create job; `202` accepted, `429` queue full, `409` idempotency conflict |
| `GET` | `/jobs/{id}` | State, attempts, timestamps, result/error, queue wait |
| `DELETE` | `/jobs/{id}` | Cancel queued/retrying job; `409` if already running or terminal |
| `GET` | `/metrics` | State counts, retry count, queue-wait p50/p95 by priority |
| `GET` | `/health` | Process readiness state |

Example request:

```json
{
  "prompt": "Summarize the trade-offs of a thread pool.",
  "priority": "high",
  "idempotency_key": "request-001",
  "timeout_seconds": 20
}
```

## Local setup (Windows PowerShell)

Python 3.10+ and a C++17 compiler are required. CMake 3.16+ is required for direct native builds.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[test]"
Copy-Item .env.example .env
uvicorn gateway.app:app --reload
```

The default provider is `fake`, so no API key is required. For a real provider, set these values in `.env`:

```dotenv
NEXUSCORE_LLM_PROVIDER=openai
OPENAI_BASE_URL=https://api.openai.com/v1
OPENAI_API_KEY=replace-me
OPENAI_MODEL=gpt-4o-mini
```

Never commit `.env`. `.env.example` contains placeholders only.

## Direct C++ build and tests

```powershell
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --output-on-failure
```

The Python package build compiles the pybind11 extension through scikit-build-core. For a direct CMake binding build, use `-DNEXUSCORE_BUILD_PYTHON=ON` and ensure CMake can find Python development files and pybind11.

Run Python tests:

```powershell
python -m pytest -q
```

## Load test

Start the service with the fake provider, then run:

```powershell
python loadtest/load_test.py --jobs 200 --repetitions 5 --concurrency 20 --workers 4
```

The script waits for job completion and reports accepted/rejected/failed jobs, completed-job throughput, and p50/p95 queue wait by priority for each repetition. Results are machine- and configuration-specific; do not compare runs without recording the environment and settings.

## Docker

```powershell
Copy-Item .env.example .env
docker compose up --build
```

The container uses a non-root user and a named volume for SQLite data.

## Repository layout

```text
include/nexuscore/       C++ public headers
src/                     C++ scheduler implementation and demo
bindings/                pybind11 adapter
gateway/                 FastAPI app, store, runner, retry and LLM providers
tests/                   C++ and Python tests
loadtest/                repeatable HTTP load test
docs/                    architecture and operational notes
Dockerfile               container image
docker-compose.yml       local service orchestration
```

## Known limitations

- SQLite is intended for a single gateway process; this is not a multi-replica distributed queue.
- Running LLM requests cannot be interrupted by the scheduler cancellation API.
- Retry timers are in-memory. On restart, unfinished persisted jobs are marked failed rather than replayed.
- Queue-wait metrics are process-local monotonic measurements and cover the most recent enqueue/start pair for a job.
- Numeric `Retry-After` is supported; HTTP-date form is not currently parsed.
- No authentication, tenant isolation, streaming responses, or distributed rate limiting is included.
