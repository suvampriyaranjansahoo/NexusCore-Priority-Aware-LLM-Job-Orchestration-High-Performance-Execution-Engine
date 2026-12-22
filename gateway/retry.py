from __future__ import annotations
import random


class RetryPolicy:
    def __init__(self, max_retries: int = 3, base_seconds: float = 0.5, max_seconds: float = 20.0, seed: int = 31):
        self.max_retries = max_retries
        self.base_seconds = base_seconds
        self.max_seconds = max_seconds
        self._random = random.Random(seed)

    def delay(self, retry_number: int, retry_after: float | None = None) -> float:
        exponential = min(self.max_seconds, self.base_seconds * (2 ** max(0, retry_number - 1)))
        jittered = exponential * self._random.uniform(0.8, 1.2)
        if retry_after is not None:
            return max(0.0, retry_after)
        return min(self.max_seconds, jittered)
