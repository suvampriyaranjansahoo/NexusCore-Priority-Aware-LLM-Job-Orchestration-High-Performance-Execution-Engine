from __future__ import annotations

import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    database_path: str = os.getenv("NEXUSCORE_DATABASE", "./nexuscore.db")
    workers: int = int(os.getenv("NEXUSCORE_WORKERS", "4"))
    queue_capacity: int = int(os.getenv("NEXUSCORE_QUEUE_CAPACITY", "256"))
    aging_seconds: float = float(os.getenv("NEXUSCORE_AGING_SECONDS", "2"))
    request_timeout: float = float(os.getenv("NEXUSCORE_REQUEST_TIMEOUT", "30"))
    max_retries: int = int(os.getenv("NEXUSCORE_MAX_RETRIES", "3"))
    retry_base_seconds: float = float(os.getenv("NEXUSCORE_RETRY_BASE_SECONDS", "0.5"))
    retry_max_seconds: float = float(os.getenv("NEXUSCORE_RETRY_MAX_SECONDS", "20"))
    provider: str = os.getenv("NEXUSCORE_LLM_PROVIDER", "fake").lower()
    openai_base_url: str = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1")
    openai_api_key: str = os.getenv("OPENAI_API_KEY", "")
    openai_model: str = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
    fake_latency_seconds: float = float(os.getenv("FAKE_LLM_LATENCY_SECONDS", "0.05"))
    fake_error_rate: float = float(os.getenv("FAKE_LLM_ERROR_RATE", "0"))
    fake_seed: int = int(os.getenv("FAKE_LLM_SEED", "7"))


settings = Settings()
