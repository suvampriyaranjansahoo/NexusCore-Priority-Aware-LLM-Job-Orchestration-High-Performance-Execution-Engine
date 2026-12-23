"""Repeatable 200-job load test with completion and queue-wait reporting."""
from __future__ import annotations
import argparse
import asyncio
import json
import platform
import random
import statistics
import time
from collections import defaultdict
import os
import httpx

PRIORITIES = ["low", "normal", "high", "critical"]


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, max(0, int((len(values) - 1) * p)))], 3)


def priority_mix(jobs: int, seed: int) -> list[str]:
    """10% critical, 20% high, 40% normal, 30% low, shuffled with a fixed seed."""
    critical, high, normal = jobs // 10, jobs // 5, jobs * 2 // 5
    mix = (["critical"] * critical + ["high"] * high + ["normal"] * normal
           + ["low"] * (jobs - critical - high - normal))
    random.Random(seed).shuffle(mix)
    return mix


async def run_once(client: httpx.AsyncClient, jobs: int, concurrency: int, run_number: int,
                   mode: str, seed: int) -> dict:
    classes = priority_mix(jobs, seed)
    semaphore = asyncio.Semaphore(concurrency)
    started = time.perf_counter()
    async def submit(index: int):
        async with semaphore:
            priority = classes[index]  # reporting class, same in both modes
            sent = priority if mode == "mixed" else "normal"
            response = await client.post("/jobs", json={"prompt": f"load-run-{run_number}-job-{index}", "priority": sent})
            return priority, response
    submitted = await asyncio.gather(*(submit(i) for i in range(jobs)))
    accepted: list[tuple[str, str]] = []
    rejected = 0
    other: dict[int, int] = defaultdict(int)
    for priority, response in submitted:
        if response.status_code == 202:
            accepted.append((priority, response.json()["id"]))
        elif response.status_code == 429:
            rejected += 1
        else:
            other[response.status_code] += 1

    results: list[tuple[str, dict]] = []
    async def wait_job(priority: str, job_id: str):
        while True:
            response = await client.get(f"/jobs/{job_id}")
            if response.status_code != 200:
                return priority, {"status": "lookup_error", "queue_wait_ms": None}
            body = response.json()
            if body["status"] in {"succeeded", "failed", "cancelled"}:
                return priority, body
            await asyncio.sleep(.05)
    if accepted:
        results = await asyncio.gather(*(wait_job(priority, job_id) for priority, job_id in accepted))
    elapsed = time.perf_counter() - started
    waits: dict[str, list[float]] = defaultdict(list)
    for priority, row in results:
        if row.get("queue_wait_ms") is not None:
            waits[priority].append(float(row["queue_wait_ms"]))
    states = [row.get("status") for _, row in results]
    return {
        "run": run_number, "mode": mode, "requested": jobs, "accepted": len(accepted), "rejected_429": rejected,
        "other_http_statuses": dict(other), "succeeded": states.count("succeeded"),
        "failed": states.count("failed"), "cancelled": states.count("cancelled"),
        "elapsed_seconds": round(elapsed, 3), "throughput_completed_jobs_per_second": round(len(results) / elapsed, 2) if elapsed else 0,
        "queue_wait_ms": {priority: {"p50": percentile(waits[priority], .50), "p95": percentile(waits[priority], .95), "samples": len(waits[priority])} for priority in PRIORITIES},
    }


async def main(args):
    async with httpx.AsyncClient(base_url=args.url, timeout=30) as client:
        reports = []
        for run_number in range(1, args.repetitions + 1):
            reports.append(await run_once(client, args.jobs, args.concurrency, run_number, args.mode, args.seed))
    output = {"environment": {"platform": platform.platform(), "python": platform.python_version(),
                              "logical_cpus": os.cpu_count(), "configured_workers": args.workers,
                              "jobs_per_run": args.jobs, "concurrency": args.concurrency}, "runs": reports}
    print(json.dumps(output, indent=2))

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--mode", choices=["mixed", "equal"], default="mixed")
    parser.add_argument("--seed", type=int, default=7)
    asyncio.run(main(parser.parse_args()))
