# NexusCore Scheduler Benchmark Results

## Run identity

This document describes the raw measurements in `benchmark-results.csv`, produced by the Release benchmark in the current execution container.

| Field | Value |
|---|---|
| OS | Linux |
| Kernel | 6.18.64 |
| CPU model | AMD EPYC 9V74 80-Core Processor |
| Compiler | GCC 14.2.0 |
| Build | Release (`NDEBUG`) |
| `hardware_concurrency()` | 5 |
| CPU affinity | CPUs 0–4 |
| cgroup CPU quota | `400000 100000` = 4 CPU-equivalents |
| Worker counts | 1, 2, 4, 8 |
| Measured repetitions | 5 per matched configuration |
| Warm-up | One per implementation/workload/worker/telemetry configuration |
| Raw rows | 240 (header excluded) |
| Task counts | Tiny 50,000; CPU-heavy 1,000; mixed-priority 5,000 |

The environment capture is saved as `benchmark-environment.txt`.

## Method

The command was:

```bash
./build-release/nexuscore_bench 5 5000 benchmark-results.csv
```

The benchmark covers tiny/no-op-style work, CPU-heavy integer mixing, and mixed-priority work with varied task sizes. Both scheduler implementations receive the same generated work for every matched workload, worker count and telemetry mode. Shared-queue ageing is disabled for this structural comparison.

The measured order alternates between implementations by repetition. Each configuration receives one unreported warm-up before five measured repetitions. The CSV retains every measured run, rather than only a median summary.

The timed interval begins after scheduler construction and ends after graceful shutdown. It includes task submission and drain. Each task writes a dedicated preallocated vector element, and the checksum is verified after the timed interval. There is no shared atomic sink in the task hot path.

Queue wait is measured from task enqueue timestamp to dequeue/removal. p50/p99 are calculated per measured run, then the table below reports the median of those per-run percentiles. Queue wait is not task execution time or end-to-end completion latency.

The benchmark runs with telemetry enabled and disabled. Disabled rows report `NaN` for queue-wait percentiles.

## Median results — telemetry enabled

Throughput is tasks/second. Queue-wait columns are median `p50 / p99` microseconds across the five repetitions.

### Tiny — 50,000 tasks

| Workers | Shared tasks/s | Work stealing tasks/s | Shared p50/p99 µs | Work-stealing p50/p99 µs |
|---:|---:|---:|---:|---:|
| 1 | 1,681,726 | 1,790,385 | 5,353.54 / 12,079.95 | 4,599.67 / 7,487.52 |
| 2 | 428,989 | 617,294 | 27.18 / 766.97 | 10.99 / 1,178.21 |
| 4 | 188,061 | 194,694 | 2.78 / 34.55 | 3.13 / 30.44 |
| 8 | 212,730 | 242,160 | 2.92 / 10.87 | 3.22 / 32.75 |

### CPU-heavy — 1,000 tasks

Each task executes a deterministic 25,000-iteration integer-mixing loop.

| Workers | Shared tasks/s | Work stealing tasks/s | Shared p50/p99 µs | Work-stealing p50/p99 µs |
|---:|---:|---:|---:|---:|
| 1 | 22,450 | 22,908 | 22,766.22 / 42,782.51 | 21,759.10 / 42,928.87 |
| 2 | 41,018 | 42,253 | 12,022.34 / 23,809.51 | 11,217.67 / 23,116.67 |
| 4 | 83,734 | 82,507 | 5,748.18 / 11,172.29 | 6,519.09 / 11,718.79 |
| 8 | 95,444 | 91,945 | 5,116.97 / 9,852.80 | 5,012.35 / 9,866.17 |

### Mixed priority — 5,000 tasks

The priority distribution is Critical 5%, High 15%, Normal 40%, Low 40%; task work varies from 300 to 17,100 integer-mixing iterations.

| Workers | Shared tasks/s | Work stealing tasks/s | Shared p50/p99 µs | Work-stealing p50/p99 µs |
|---:|---:|---:|---:|---:|
| 1 | 49,690 | 54,389 | 50,453.35 / 98,700.86 | 46,695.59 / 90,042.85 |
| 2 | 118,475 | 123,509 | 20,018.08 / 39,375.85 | 20,496.08 / 38,466.98 |
| 4 | 207,990 | 224,220 | 9,441.59 / 19,386.04 | 10,229.35 / 20,948.02 |
| 8 | 223,778 | 258,153 | 8,499.83 / 19,238.81 | 9,016.78 / 18,236.16 |

## Telemetry overhead experiment

The table compares median throughput with telemetry disabled against median throughput with telemetry enabled for each matched workload/worker-count pair. Positive values mean the telemetry-disabled run was faster.

| Implementation | Median across 12 matched pairs | Range across pairs |
|---|---:|---:|
| Shared queue | +1.82% | -6.42% to +17.39% |
| Work stealing | -1.23% | -23.42% to +63.86% |

This spread is too wide to claim a reliable single telemetry-overhead percentage. For shared queue, the median off-vs-on difference was +4.94% in tiny, -3.55% in CPU-heavy and +10.15% in mixed-priority configurations. For work stealing it was +4.13%, -10.09% and -1.23% respectively. Negative values mean the telemetry-on median happened to be faster; they are evidence of measurement noise, not a claim that instrumentation improves performance.

## Interpretation

- Work stealing led the measured throughput median in the tiny and mixed-priority configurations on this host, although the tiny workload had some high run-to-run queue-wait spread.
- The shared queue was slightly faster in the CPU-heavy 4- and 8-worker medians; work stealing was slightly faster at 1 and 2 workers. These differences are small and do not support a universal conclusion.
- The container had a four-CPU quota while the process could run on five listed CPUs. Eight-worker results are oversubscribed relative to quota.
- A 5-run median on one container host is useful for portfolio demonstration but is not a production performance study. Additional runs on dedicated hardware and under controlled system load would be required for stronger claims.

## Raw artifacts and reproducibility

- `benchmark-results.csv`: all 240 measured rows, including telemetry-on/off raw repetitions, elapsed time, throughput, p50/p99 where enabled, and checksum.
- `benchmark-environment.txt`: environment information captured by the benchmark run.

Re-run on another machine with:

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release --parallel
./build-release/nexuscore_bench 5 5000 benchmark-results.csv
```

Do not copy these numbers into a resume as expected performance. Attribute them to the recorded environment, or replace them with fresh measurements from the machine on which the project is being demonstrated.
