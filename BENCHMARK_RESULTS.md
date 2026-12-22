# NexusCore Gateway Load-Test Results

## Recorded run

- Date: 2026-12-22
- OS/kernel: Linux 6.18.64 x86_64 (glibc 2.41)
- Python: 3.13.5
- Logical CPUs visible: 5
- C++ compiler: GCC 14.2.0
- Native scheduler workers: 4
- Native queue capacity: 256
- Provider: deterministic fake provider, 10 ms configured latency, 0% configured error rate
- Load: 200 jobs per repetition, 20 concurrent HTTP submissions, 5 repetitions (1,000 requested jobs total)
- Raw output: [`loadtest/results-linux-python313.json`](loadtest/results-linux-python313.json)

## Results

All five repetitions accepted and completed all 200 jobs: 1,000 accepted, 1,000 succeeded, zero HTTP 429 responses, zero failed jobs. Median completed-job throughput across repetitions was **180.55 jobs/second**, with per-run throughput from **148.16 to 204.35 jobs/second**.

Median of the per-run queue-wait percentiles (milliseconds):

| Priority | p50 | p95 |
|---|---:|---:|
| Critical | 6.72 | 29.65 |
| High | 35.87 | 96.65 |
| Normal | 105.30 | 278.30 |
| Low | 327.20 | 443.26 |

## Interpretation and limitations

The priority ordering is visible in this workload: critical jobs generally started sooner than low-priority jobs. The measured run completed within the scheduler's two-second default ageing interval, so this experiment does **not** validate long-wait starvation prevention. It is a local fake-provider smoke/load test, not a real-provider throughput claim. The figures depend on the container's CPU quota, Python runtime, scheduler settings, request polling, and fake latency. Queue wait measures native enqueue-to-start time for the most recently recorded attempt; it is not end-to-end request latency or provider execution time. Run on target hardware and with realistic provider/network conditions before making production capacity claims.
