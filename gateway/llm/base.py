from __future__ import annotations
from dataclasses import dataclass


@dataclass
class LLMResult:
    text: str


class LLMError(Exception):
    def __init__(self, message: str, *, retryable: bool = False, retry_after: float | None = None):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after


class LLMProvider:
    def generate(self, prompt: str, timeout: float) -> LLMResult:
        raise NotImplementedError
