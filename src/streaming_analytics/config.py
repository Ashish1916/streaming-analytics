"""Configuration, overridable via ``STREAM_*`` environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    window_seconds: int = int(os.getenv("STREAM_WINDOW_SECONDS", "60"))
    allowed_lateness_seconds: int = int(os.getenv("STREAM_ALLOWED_LATENESS", "30"))
    db_path: Path = ROOT / "data" / "stream.duckdb"


settings = Settings()
