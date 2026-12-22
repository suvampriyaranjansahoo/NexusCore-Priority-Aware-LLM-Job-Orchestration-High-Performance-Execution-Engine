from __future__ import annotations
import random
import time
from .base import LLMProvider, LLMResult, LLMError


class FakeLLM(LLMProvider):
    def __init__(self, latency: float = 0.05, error_rate: float = 0.0, seed: int = 7):
        if latency < 0 or not 0 <= error_rate <= 1:
            raise ValueError("invalid fake provider configuration")
        self.latency = latency
        self.error_rate = error_rate
        self._random = random.Random(seed)

    def generate(self, prompt: str, timeout: float) -> LLMResult:
        if self.latency > timeout:
            time.sleep(timeout)
            raise LLMError("fake provider timed out", retryable=True)
        time.sleep(self.latency)
        if self._random.random() < self.error_rate:
            raise LLMError("simulated transient provider failure", retryable=True)
        return LLMResult(text=f"[fake-llm] {prompt[:500]}")
