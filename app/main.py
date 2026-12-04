"""FastAPI application entry point.

Run locally:

    DATA_DIR=./data CACHE_QUOTA_BYTES=4194304 \
        python -m uvicorn app.main:app --host 127.0.0.1 --port 8000

Or with Docker Compose (see ``docker-compose.yml``).
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .api import make_api_router
from .config import Settings
from .errors import CacheError
from .pods import PodManager
from .puller import PullManager
from .registry import RegistrySource, make_registry_router
from .seed import ensure_seed
from .store import CacheStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("edge-cache")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    settings.data_dir.mkdir(parents=True, exist_ok=True)

    registry_root = settings.data_dir / "registry"
    if settings.seed_on_startup:
        index = ensure_seed(registry_root)
        logger.info(
            "built-in registry ready at %s with %d seed image(s)",
            registry_root,
            len(index.get("images", [])),
        )

    store = CacheStore(settings.data_dir / "cache", settings.quota_bytes)
    pods = PodManager(store)
    pulls = PullManager(settings, store, pods)
    source = RegistrySource(registry_root)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pulls.client = httpx.AsyncClient(
            base_url=settings.registry_base_url,
            timeout=httpx.Timeout(settings.http_timeout_seconds, connect=10.0),
        )
        logger.info(
            "edge image cache listening; quota=%d bytes; source=%s",
            settings.quota_bytes,
            settings.registry_base_url,
        )
        try:
            yield
        finally:
            await pulls.aclose()

    app = FastAPI(
        title="Edge Image Cache",
        version="1.0.0",
        description=(
            "Single-node FastAPI image cache with an embedded OCI registry "
            "source, digest-verified layer reuse, a single global pull slot, "
            "shared layer/staging byte quota, pod-aware LRU eviction and "
            "failure rollback."
        ),
        lifespan=lifespan,
    )

    app.include_router(make_registry_router(source))
    app.include_router(make_api_router(settings, store, pods, pulls, source))

    @app.get("/", tags=["meta"])
    async def root() -> dict:
        return {
            "service": "edge-image-cache",
            "docs": "/docs",
            "health": "/health",
            "api": "/api/v1",
            "registry": "/v2/",
        }

    @app.get("/health", tags=["meta"])
    async def health() -> dict:
        return {
            "status": "ok",
            "service": "edge-image-cache",
            "time": time.time(),
            "quota_bytes": settings.quota_bytes,
            "active_pull": pulls.active_job_id,
        }

    @app.exception_handler(CacheError)
    async def cache_error_handler(request: Request, exc: CacheError) -> JSONResponse:
        body = {
            "error": {
                "code": exc.code,
                "message": exc.message,
                **exc.extra,
            }
        }
        return JSONResponse(status_code=exc.status_code, content=body)

    # Make the wiring available to tests/tooling.
    app.state.settings = settings
    app.state.store = store
    app.state.pods = pods
    app.state.pulls = pulls
    app.state.registry_source = source
    return app


#: Default ASGI app used by ``uvicorn app.main:app``.
app = create_app()
