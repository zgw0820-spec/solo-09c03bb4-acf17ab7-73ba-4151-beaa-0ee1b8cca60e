"""Configuration for the edge image cache API.

All settings are overridable through environment variables so the same image
runs both in ``docker compose`` and in a local test process.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on", "y"}


@dataclass(frozen=True)
class Settings:
    #: Root directory holding ``registry/`` (built-in source seed) and ``cache/``.
    data_dir: Path
    #: Single byte budget shared by committed layer files and download staging.
    quota_bytes: int
    host: str
    port: int
    #: Base URL the puller uses to reach the built-in OCI registry source.
    registry_base_url: str
    #: Allow ``POST /api/v1/admin/reset`` (demo / test helper).
    enable_reset: bool
    #: Generate the bundled demo registry on first start when the seed is absent.
    seed_on_startup: bool
    #: Per-request HTTP timeout for registry fetches (seconds).
    http_timeout_seconds: float = 300.0

    @classmethod
    def from_env(cls) -> Settings:
        data_dir = Path(
            os.environ.get("DATA_DIR")
            or os.environ.get("EDGE_CACHE_DATA_DIR")
            or "data"
        )
        port = int(os.environ.get("PORT", "8000"))
        quota = int(
            os.environ.get(
                "CACHE_QUOTA_BYTES", str(64 * 1024 * 1024)  # 64 MiB default
            )
        )
        base_url = (
            os.environ.get("REGISTRY_BASE_URL")
            or f"http://127.0.0.1:{port}"
        ).rstrip("/")
        return cls(
            data_dir=data_dir,
            quota_bytes=quota,
            host=os.environ.get("HOST", "0.0.0.0"),
            port=port,
            registry_base_url=base_url,
            enable_reset=_env_bool("ENABLE_RESET", True),
            seed_on_startup=_env_bool("SEED_ON_STARTUP", True),
        )
