<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:0f2027,50:6a11cb,100:ff0080&height=220&section=header&text=NexusCore&fontSize=72&fontColor=ffffff&desc=C%2B%2B17%20Priority%20Scheduler%20%C3%97%20LLM%20Job%20Gateway&descAlignY=65" width="100%" alt="NexusCore"/>

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&size=22&pause=900&color=FF0080&center=true&vCenter=true&width=700&lines=Critical+jobs+jump+the+queue.;Retries+never+block+a+worker.;C%2B%2B+threads%2C+Python+API%2C+measured+proof." alt="Highlights"/>

[![CI](https://github.com/suvampriyaranjansahoo/NexusCore-Priority-Aware-LLM-Job-Orchestration-High-Performance-Execution-Engine/actions/workflows/ci.yml/badge.svg)](https://github.com/suvampriyaranjansahoo/NexusCore-Priority-Aware-LLM-Job-Orchestration-High-Performance-Execution-Engine/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C%2B%2B-17-00599C?style=for-the-badge&logo=cplusplus&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?style=for-the-badge&logo=sqlite&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)

</div>

## 💥 The problem

LLM calls are slow and limited. If 200 requests arrive together, an urgent one should not wait behind a bulk summary. NexusCore runs every call as a job with **priority, a concurrency limit, cancellation, retries and metrics**.

## 🚀 The proof

> ### Median critical-job queue wait: **951 ms ➜ 17 ms**

```text
p50 queue wait      all equal priority             mixed priority
🔴 critical         ██████████           951 ms    ▏                       17 ms
🟠 high             ██████████           953 ms    ▍                       41 ms
🔵 normal           █████████            868 ms    █████████              935 ms
⚪ low              ██████████           979 ms    ██████████████████    1774 ms
```

| Class (share) | Equal p50 / p95 (ms) | Mixed p50 / p95 (ms) |
|:--|--:|--:|
| 🔴 Critical (10%) | 951 / 1785 | **17 / 39** |
| 🟠 High (20%) | 953 / 1764 | **41 / 129** |
| 🔵 Normal (40%) | 868 / 1709 | 935 / 1066 |
| ⚪ Low (30%) | 979 / 1708 | 1774 / 1822 |

<sub>Median of 5 runs, 200 jobs each, same seed, 4 workers, fake LLM at 50 ms, ageing 2 s, 1-CPU Linux container. All jobs succeeded. Priority is a trade-off: low-priority jobs waited longer.</sub>

## 🧠 Architecture

```mermaid
flowchart LR
    U([👤 Client]) --> A[⚡ FastAPI]
    A <--> DB[(🗄️ SQLite)]
    A --> R[🎛️ JobRunner]
    R -->|pybind11| S[⚙️ C++17 TaskScheduler]
    S --> W[🧵 Worker pool]
    W --> L[🤖 Fake or OpenAI-compatible LLM]
    W -.retryable error.-> T[⏱️ Retry timer]
    T -.resubmit.-> R
```

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    running --> succeeded
    running --> failed
    running --> retrying
    retrying --> queued
    queued --> cancelled
    retrying --> cancelled
```

## ✨ Features

| | |
|:--|:--|
| 🎯 **4 priorities + ageing** | Waiting jobs get promoted, so low priority is not starved |
| 🚧 **Bounded queue** | Full queue returns `429` |
| 🔁 **Smart retries** | Timeouts, connection errors, `429`, `5xx`. Backoff with jitter |
| 🔑 **Idempotency** | Same key, same job. Changed request returns `409` |
| 🛑 **Cancel and shutdown** | Queued jobs can be cancelled. Running jobs finish |
| 📊 **Metrics** | p50 and p95 queue wait per priority |

## ⚡ Quick start

```powershell
docker compose up --build      # fake LLM, no API key needed
```

Then open **http://localhost:8000/docs**. Without Docker (needs a C++17 compiler):

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[test]"
uvicorn gateway.app:app
```

## 🔌 API

```powershell
$body = @{ prompt = "Explain thread pools"; priority = "critical" } | ConvertTo-Json
$job = Invoke-RestMethod http://localhost:8000/jobs -Method Post -ContentType "application/json" -Body $body
Invoke-RestMethod "http://localhost:8000/jobs/$($job.id)"
```

`POST /jobs` · `GET /jobs/{id}` · `DELETE /jobs/{id}` · `GET /metrics` · `GET /health`

For a real model, set `NEXUSCORE_LLM_PROVIDER=openai` and `OPENAI_API_KEY` in `.env`. Use a larger `NEXUSCORE_AGING_SECONDS` (try 30), because slow calls make queued jobs age quickly.

## 🧪 Tests

```powershell
python -m pytest -q
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

CI covers GCC, Clang, AddressSanitizer, ThreadSanitizer, MSVC and the Python gateway.

## ⚖️ Trade-offs and limitations

- **Why C++ and not plain `asyncio`?** To get explicit priority, ageing and bounded workers, and to learn native concurrency. For I/O-only work, `asyncio` would be simpler.
- **No Redis or Celery:** one process, easy to run. It does not scale across servers.
- Running LLM calls cannot be cancelled. Unfinished jobs are marked failed after a restart.
- No authentication, streaming or distributed rate limiting.

More in [`docs/design.md`](docs/design.md).

<div align="center">

### Built by [Suvam Priyaranjan Sahoo](https://github.com/suvampriyaranjansahoo) 🛠️

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:ff0080,50:6a11cb,100:0f2027&height=120&section=footer" width="100%" alt=""/>

</div>
