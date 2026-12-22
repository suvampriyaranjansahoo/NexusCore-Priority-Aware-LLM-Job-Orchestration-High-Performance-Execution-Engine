from __future__ import annotations
import httpx
from .base import LLMProvider, LLMResult, LLMError


class OpenAICompatibleProvider(LLMProvider):
    def __init__(self, base_url: str, api_key: str, model: str):
        if not api_key:
            raise ValueError("OPENAI_API_KEY is required for the openai provider")
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.api_key = api_key
        self.model = model

    def generate(self, prompt: str, timeout: float) -> LLMResult:
        try:
            response = httpx.post(
                self.url,
                headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
                json={"model": self.model, "messages": [{"role": "user", "content": prompt}]},
                timeout=timeout,
            )
        except httpx.TimeoutException as exc:
            raise LLMError("provider timeout", retryable=True) from exc
        except httpx.ConnectError as exc:
            raise LLMError("provider connection error", retryable=True) from exc
        except httpx.HTTPError as exc:
            raise LLMError("provider transport error", retryable=False) from exc

        if response.status_code == 429 or response.status_code >= 500:
            retry_after = None
            try:
                retry_after = float(response.headers.get("Retry-After", ""))
            except ValueError:
                pass
            raise LLMError(f"provider returned HTTP {response.status_code}", retryable=True, retry_after=retry_after)
        if response.status_code >= 400:
            raise LLMError(f"provider rejected request (HTTP {response.status_code})", retryable=False)
        try:
            body = response.json()
            content = body["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise LLMError("provider returned an invalid response", retryable=False) from exc
        return LLMResult(text=str(content))
