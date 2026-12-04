"""Built-in, read-only OCI Distribution v2 registry source.

The FastAPI cache process itself serves the seed images under ``/v2/...``.  The
puller is therefore a normal OCI HTTP client: manifests and layer blobs are
fetched over HTTP and verified by digest, exactly as against a remote mirror.

Demo hooks (used by ``scripts/demo.py`` and the self-test):

* ``X-Demo-Fault: abort-midstream`` (or ``?fault=abort-midstream``) aborts the
  blob response after ``X-Demo-Abort-After`` bytes, simulating a broken
  transfer / dropped connection.
* ``X-Demo-Throttle-Bps: <bytes/s>`` (or ``?throttle_bps=...``) rate-limits
  blob delivery so a pull stays in progress long enough to exercise pod
  start/stop and the global single-pull lock.

These hooks only affect the bundled demo source; the cache API and its
eviction logic are unaware of them.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import Response, StreamingResponse

from .oci import sha256_hex

logger = logging.getLogger("edge-cache.registry")

FAULT_ABORT = "abort-midstream"


class RegistrySource:
    """Read-only view over the on-disk seed registry layout."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.blobs_dir = self.root / "blobs" / "sha256"
        self.manifests_dir = self.root / "manifests"

    def catalog(self) -> list[str]:
        if not self.manifests_dir.is_dir():
            return []
        return sorted(
            p.name for p in self.manifests_dir.iterdir() if p.is_dir()
        )

    def tags(self, repo: str) -> list[str]:
        tags_dir = self.manifests_dir / repo / "tags"
        if not tags_dir.is_dir():
            return []
        return sorted(p.name for p in tags_dir.iterdir() if p.is_file())

    def manifest_path(self, repo: str, ref: str) -> Path | None:
        if ref.startswith("sha256:"):
            hex_part = ref.split(":", 1)[1]
            path = self.manifests_dir / repo / "digests" / "sha256" / hex_part
        else:
            path = self.manifests_dir / repo / "tags" / ref
        return path if path.is_file() else None

    def blob_path(self, digest: str) -> Path | None:
        if not digest.startswith("sha256:"):
            return None
        path = self.blobs_dir / digest.split(":", 1)[1]
        return path if path.is_file() else None


def _opt_int(value: str | int | None) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def _blob_stream(
    path: Path,
    *,
    fault: str | None,
    abort_after: int | None,
    throttle_bps: int | None,
    chunk_size: int = 64 * 1024,
) -> AsyncIterator[bytes]:
    sent = 0
    with open(path, "rb") as handle:  # noqa: ASYNC230 - streamed in 64KiB chunks
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break

            if fault == FAULT_ABORT:
                limit = abort_after if abort_after is not None else 0
                if sent >= limit:
                    raise ConnectionResetError(
                        f"demo fault: aborting blob transfer after {sent} bytes"
                    )
                if sent + len(chunk) > limit:
                    piece = chunk[: max(0, limit - sent)]
                    if piece:
                        yield piece
                    raise ConnectionResetError(
                        f"demo fault: connection aborted after {sent + len(piece)} bytes"
                    )

            if throttle_bps and throttle_bps > 0:
                # Rate limit by sleeping for the time this chunk would take.
                await asyncio.sleep(len(chunk) / float(throttle_bps))

            sent += len(chunk)
            yield chunk


def make_registry_router(source: RegistrySource) -> APIRouter:
    router = APIRouter(tags=["built-in-oci-registry"])

    @router.get("/v2/")
    async def registry_version() -> dict:
        return {}

    @router.get("/v2/_catalog")
    async def catalog() -> dict:
        return {"repositories": source.catalog()}

    @router.get("/v2/{repo:path}/tags/list")
    async def tags_list(repo: str) -> dict:
        tags = source.tags(repo)
        if not tags and not (source.manifests_dir / repo).is_dir():
            return Response(
                status_code=404,
                content=b'{"errors":[{"code":"NAME_UNKNOWN"}]}',
                media_type="application/json",
            )
        return {"name": repo, "tags": tags}

    async def _manifest_response(repo: str, ref: str, request: Request) -> Response:
        path = source.manifest_path(repo, ref)
        if path is None:
            return Response(
                status_code=404,
                content=(
                    b'{"errors":[{"code":"MANIFEST_UNKNOWN","message":"'
                    + f"{repo}:{ref}".encode()
                    + b'"}]}'
                ),
                media_type="application/json",
            )
        raw = path.read_bytes()
        digest = "sha256:" + sha256_hex(raw)
        headers = {
            "Docker-Content-Digest": digest,
            "Content-Type": "application/vnd.oci.image.manifest.v1+json",
        }
        if request.method == "HEAD":
            return Response(status_code=200, headers=headers)
        return Response(content=raw, media_type=headers["Content-Type"], headers=headers)

    @router.head("/v2/{repo:path}/manifests/{ref}")
    async def manifest_head(repo: str, ref: str, request: Request) -> Response:
        return await _manifest_response(repo, ref, request)

    @router.get("/v2/{repo:path}/manifests/{ref}")
    async def manifest_get(repo: str, ref: str, request: Request) -> Response:
        return await _manifest_response(repo, ref, request)

    async def _blob_response(
        repo: str,
        digest: str,
        request: Request,
        fault: str | None = None,
        abort_after: int | None = None,
        throttle_bps: int | None = None,
    ) -> Response:
        path = source.blob_path(digest)
        if path is None:
            return Response(
                status_code=404,
                content=(
                    b'{"errors":[{"code":"BLOB_UNKNOWN","message":"'
                    + digest.encode()
                    + b'"}]}'
                ),
                media_type="application/json",
            )

        fault = fault or request.headers.get("x-demo-fault")
        abort_after = abort_after or _opt_int(
            request.headers.get("x-demo-abort-after")
        )
        throttle_bps = throttle_bps or _opt_int(
            request.headers.get("x-demo-throttle-bps")
        )

        size = path.stat().st_size
        headers = {
            "Docker-Content-Digest": digest,
            "Content-Length": str(size),
            "Content-Type": "application/octet-stream",
            "Cache-Control": "no-store",
        }
        if request.method == "HEAD":
            return Response(status_code=200, headers=headers)

        return StreamingResponse(
            _blob_stream(
                path,
                fault=fault,
                abort_after=abort_after,
                throttle_bps=throttle_bps,
            ),
            media_type="application/octet-stream",
            headers=headers,
        )

    @router.head("/v2/{repo:path}/blobs/{digest}")
    async def blob_head(
        repo: str,
        digest: str,
        request: Request,
        fault: str | None = None,
        abort_after: int | None = None,
        throttle_bps: int | None = None,
    ) -> Response:
        return await _blob_response(
            repo,
            digest,
            request,
            fault=fault,
            abort_after=abort_after,
            throttle_bps=throttle_bps,
        )

    @router.get("/v2/{repo:path}/blobs/{digest}")
    async def blob_get(
        repo: str,
        digest: str,
        request: Request,
        fault: str | None = None,
        abort_after: int | None = None,
        throttle_bps: int | None = None,
    ) -> Response:
        return await _blob_response(
            repo,
            digest,
            request,
            fault=fault,
            abort_after=abort_after,
            throttle_bps=throttle_bps,
        )

    return router
