"""Pull orchestration: the global one-image-at-a-time slot, OCI fetch,
digest verification, quota-aware eviction and failure rollback.

Concurrency model
-----------------
The API event loop is single-threaded.  ``create_job`` reserves the global pull
slot synchronously (sets ``active_job_id``) before scheduling the background
task, so a second pull arriving while one is running is rejected with
``409 PULL_IN_PROGRESS``.  Pod operations and status reads run on the same
loop while a pull is in progress.

Failure handling
----------------
Every missing layer streams into ``staging/<job>/<hex>.part`` and is SHA-256
verified before an atomic rename into ``blobs/``.  If anything fails
(network drop / injected abort / digest mismatch / insufficient space), the
job records a structured error and rollback removes:

* the whole job staging directory (partial bytes), and
* layer files this job newly committed that no image record references.

Layers that already existed in the store (shared/reused) are never deleted.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import shutil
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from .config import Settings
from .errors import (
    DigestMismatchError,
    InsufficientSpaceError,
    PullError,
    PullInProgress,
)
from .oci import (
    OCI_INDEX_MEDIA_TYPE,
    OCI_MANIFEST_MEDIA_TYPE,
    parse_reference,
    sha256_hex,
    version_key,
)
from .pods import PodManager
from .store import CacheStore, ImageRecord, LayerInfo

logger = logging.getLogger("edge-cache.puller")

#: Error codes surfaced in ``PullJob.error.code``.
CODE_INSUFFICIENT_SPACE = "INSUFFICIENT_SPACE"
CODE_DIGEST_MISMATCH = "DIGEST_MISMATCH"
CODE_DOWNLOAD_INTERRUPTED = "DOWNLOAD_INTERRUPTED"
CODE_SOURCE_ERROR = "SOURCE_ERROR"
CODE_MANIFEST_ERROR = "MANIFEST_ERROR"
CODE_PULL_FAILED = "PULL_FAILED"

MANIFEST_ACCEPT = (
    f"{OCI_MANIFEST_MEDIA_TYPE}, {OCI_INDEX_MEDIA_TYPE}, "
    "application/vnd.docker.distribution.manifest.v2+json, "
    "application/vnd.docker.distribution.manifest.list.v2+json"
)


@dataclass
class PullJob:
    id: str
    image: str
    repo: str
    tag: str
    reference: str
    fault: str | None = None
    fault_after_bytes: int | None = None
    throttle_bps: int | None = None
    status: str = "pulling"  # pulling | succeeded | failed
    phase: str = "queued"  # queued|resolving|evicting|downloading|committing|finalizing|done|failed
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    layers_total: int = 0
    layers_done: int = 0
    bytes_total: int = 0
    bytes_downloaded: int = 0
    current_digest: str | None = None
    reused_layers: list[str] = field(default_factory=list)
    new_layers: list[str] = field(default_factory=list)
    evictions: list[dict[str, Any]] = field(default_factory=list)
    manifest_digest: str | None = None
    #: Version key the pulled manifest resolves to (``repo@sha256:<hex>``).
    version_key: str | None = None
    #: True when this exact manifest digest was already fully cached.
    already_cached: bool = False
    #: Manifest digest the tag pointed at before this pull, if any.
    previous_manifest_digest: str | None = None
    result_image: dict[str, Any] | None = None
    error: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "image": self.image,
            "reference": self.reference,
            "repo": self.repo,
            "tag": self.tag,
            "status": self.status,
            "phase": self.phase,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": (
                round(self.finished_at - self.started_at, 3)
                if self.started_at and self.finished_at
                else None
            ),
            "layers_total": self.layers_total,
            "layers_done": self.layers_done,
            "bytes_total": self.bytes_total,
            "bytes_downloaded": self.bytes_downloaded,
            "current_digest": self.current_digest,
            "reused_layers": self.reused_layers,
            "new_layers": self.new_layers,
            "evictions": self.evictions,
            "manifest_digest": self.manifest_digest,
            "version_key": self.version_key,
            "already_cached": self.already_cached,
            "previous_manifest_digest": self.previous_manifest_digest,
            "result_image": self.result_image,
            "error": self.error,
            "fault": self.fault,
            "fault_after_bytes": self.fault_after_bytes,
            "throttle_bps": self.throttle_bps,
        }


class PullManager:
    def __init__(self, settings: Settings, store: CacheStore, pods: PodManager):
        self.settings = settings
        self.store = store
        self.pods = pods
        self.jobs: dict[str, PullJob] = {}
        self.active_job_id: str | None = None
        self.client: httpx.AsyncClient | None = None
        self._tasks: set[asyncio.Task] = set()

    async def aclose(self) -> None:
        if self.client is not None:
            await self.client.aclose()
            self.client = None

    def reset_jobs(self) -> None:
        self.jobs.clear()
        self.active_job_id = None

    def list_jobs(self, limit: int = 50) -> list[PullJob]:
        return sorted(self.jobs.values(), key=lambda j: j.created_at, reverse=True)[:limit]

    def get_job(self, job_id: str) -> PullJob | None:
        return self.jobs.get(job_id)

    # ------------------------------------------------------------- submission

    def create_job(
        self,
        *,
        image: str,
        fault: str | None = None,
        fault_after_bytes: int | None = None,
        throttle_bps: int | None = None,
    ) -> PullJob:
        """Reserve the global pull slot and schedule the background pull."""
        if self.active_job_id is not None:
            raise PullInProgress(self.active_job_id)

        repo, tag = parse_reference(image)
        job = PullJob(
            id=f"pull-{uuid.uuid4().hex[:12]}",
            image=image,
            repo=repo,
            tag=tag,
            reference=f"{repo}:{tag}",
            fault=fault,
            fault_after_bytes=fault_after_bytes,
            throttle_bps=throttle_bps,
        )
        self.jobs[job.id] = job
        # Synchronous reservation: no await between the check and this set.
        self.active_job_id = job.id
        task = asyncio.create_task(self._run(job))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return job

    # -------------------------------------------------------------- main flow

    def _http(self) -> httpx.AsyncClient:
        if self.client is None:  # pragma: no cover - lifespan normally sets it
            self.client = httpx.AsyncClient(
                base_url=self.settings.registry_base_url,
                timeout=httpx.Timeout(self.settings.http_timeout_seconds, connect=10.0),
            )
        return self.client

    async def _run(self, job: PullJob) -> None:
        job.started_at = time.time()
        job.status = "pulling"
        newly_committed: list[str] = []
        staging_dir = self.store.staging_job_dir(job.id)
        try:
            layers, manifest_digest, config_digest = await self._resolve(job)

            job.manifest_digest = manifest_digest
            vk = version_key(job.repo, manifest_digest)
            job.version_key = vk
            existing = self.store.find_by_manifest(job.repo, manifest_digest)
            previous = self.store.tag_pointer(job.repo, job.tag)
            if previous is not None:
                prev_record = self.store.get_by_key(previous)
                if prev_record is not None:
                    job.previous_manifest_digest = prev_record.manifest_digest

            job.layers_total = len(layers)
            job.bytes_total = sum(layer.size for layer in layers)
            job.reused_layers = [
                layer.digest for layer in layers if self.store.layer_exists(layer.digest)
            ]

            if existing is not None:
                # The exact manifest the tag now resolves to is already fully
                # cached: no bytes move, no eviction; just (re)point the tag.
                job.already_cached = True
                job.layers_done = len(layers)
                job.phase = "finalizing"
                self.store.set_tag_pointer(job.repo, job.tag, existing)
                self.store.touch_used(existing.key)
                record = existing
            else:
                # Quota-aware eviction against pod pins + this pull's required
                # set.  Pinned old versions are never evicted, so a failed or
                # rejected pull always leaves the previous tag target intact.
                job.phase = "evicting"
                actions = self.store.prepare_space(
                    layers, self.pods.pinned_keys()
                )
                job.evictions = [action.to_dict() for action in actions]
                if actions:
                    logger.info(
                        "pull %s evicted %d idle version(s): %s",
                        job.id,
                        len(actions),
                        [a.reference for a in actions],
                    )

                for index, layer in enumerate(layers):
                    if self.store.layer_exists(layer.digest):
                        # Already present and content-addressed: reuse the file.
                        job.layers_done = index + 1
                        continue

                    job.phase = "downloading"
                    job.current_digest = layer.digest
                    part_path = self.store.staging_part_path(job.id, layer.digest)
                    await self._download_layer(job, layer, part_path)

                    job.phase = "committing"
                    self.store.commit_layer(part_path, layer.digest)
                    newly_committed.append(layer.digest)
                    job.new_layers.append(layer.digest)
                    job.layers_done = index + 1
                    job.current_digest = None

                job.phase = "finalizing"
                now = time.time()
                record = ImageRecord(
                    key=vk,
                    repo=job.repo,
                    tag=job.tag,
                    manifest_digest=manifest_digest,
                    config_digest=config_digest,
                    config_size=0,
                    layers=layers,
                    size_bytes=sum(layer.size for layer in layers),
                    pulled_at=now,
                    last_used_at=now,
                )
                # Persist the complete new version first; only then move the
                # tag pointer, so new pods cannot observe a half-written state.
                self.store.save_image(record)
                self.store.set_tag_pointer(job.repo, job.tag, record)

            job.status = "succeeded"
            job.phase = "done"
            job.finished_at = time.time()
            job.result_image = self._image_summary(record)
            logger.info(
                "pull %s succeeded for %s version %s (reused=%d new=%d "
                "evicted=%d already_cached=%s previous=%s)",
                job.id,
                job.reference,
                vk,
                len(job.reused_layers),
                len(job.new_layers),
                len(job.evictions),
                job.already_cached,
                job.previous_manifest_digest,
            )
        except Exception as exc:  # noqa: BLE001 - every failure must roll back
            await self._rollback(job, newly_committed, staging_dir, exc)
        finally:
            self.active_job_id = None

    async def _resolve(
        self, job: PullJob
    ) -> tuple[list[LayerInfo], str, str]:
        """Fetch and verify the manifest, resolving OCI indexes if present."""
        job.phase = "resolving"
        client = self._http()
        url = f"/v2/{job.repo}/manifests/{job.tag}"
        resp = await client.get(url, headers={"Accept": MANIFEST_ACCEPT})
        if resp.status_code == 404:
            raise PullError(
                f"built-in source has no image {job.reference} (manifest 404)"
            )
        resp.raise_for_status()

        raw = resp.content
        manifest = json.loads(raw)
        manifest_digest = "sha256:" + sha256_hex(raw)
        header_digest = resp.headers.get("docker-content-digest")
        if header_digest and header_digest != manifest_digest:
            raise DigestMismatchError(
                f"manifest digest header {header_digest} != computed {manifest_digest}"
            )

        # Support an OCI index / manifest list by selecting the first manifest.
        if "manifests" in manifest and "config" not in manifest:
            manifests = manifest.get("manifests", [])
            if not manifests:
                raise PullError(f"manifest index for {job.reference} is empty")
            chosen = manifests[0]
            child_digest = chosen["digest"]
            child = await client.get(
                f"/v2/{job.repo}/manifests/{child_digest}",
                headers={"Accept": MANIFEST_ACCEPT},
            )
            child.raise_for_status()
            manifest = json.loads(child.content)
            manifest_digest = child_digest

        config_desc = manifest.get("config")
        layer_descs = manifest.get("layers")
        if not config_desc or layer_descs is None:
            raise PullError(f"manifest for {job.reference} is not an image manifest")

        # Fetch and verify the config blob (small) so the record is OCI-complete.
        config_digest = config_desc["digest"]
        config_resp = await client.get(f"/v2/{job.repo}/blobs/{config_digest}")
        if config_resp.status_code != 200:
            raise PullError(
                f"config blob {config_digest} fetch failed: "
                f"HTTP {config_resp.status_code}"
            )
        config_bytes = config_resp.content
        actual_config_digest = "sha256:" + sha256_hex(config_bytes)
        if actual_config_digest != config_digest:
            raise DigestMismatchError(
                f"config digest mismatch: expected {config_digest}, "
                f"got {actual_config_digest}"
            )

        layers = [
            LayerInfo(
                digest=item["digest"],
                size=int(item["size"]),
                media_type=item.get("media_type", "application/octet-stream"),
            )
            for item in layer_descs
        ]
        return layers, manifest_digest, config_digest

    async def _download_layer(
        self, job: PullJob, layer: LayerInfo, part_path: Path
    ) -> None:
        """Stream one layer to staging, hashing and enforcing its digest."""
        client = self._http()
        headers: dict[str, str] = {}
        if job.fault:
            headers["X-Demo-Fault"] = job.fault
        if job.fault_after_bytes is not None:
            headers["X-Demo-Abort-After"] = str(job.fault_after_bytes)
        if job.throttle_bps is not None:
            headers["X-Demo-Throttle-Bps"] = str(job.throttle_bps)

        url = f"/v2/{job.repo}/blobs/{layer.digest}"
        hasher = hashlib.sha256()
        written = 0

        try:
            async with client.stream("GET", url, headers=headers) as resp:
                if resp.status_code != 200:
                    body = await resp.aread()
                    raise PullError(
                        f"layer {layer.digest} fetch failed: HTTP "
                        f"{resp.status_code}: {body[:200]!r}"
                    )
                with open(part_path, "wb") as handle:  # noqa: ASYNC230 - 64KiB buffered chunks
                    async for chunk in resp.aiter_bytes(64 * 1024):
                        if not chunk:
                            continue
                        handle.write(chunk)
                        hasher.update(chunk)
                        written += len(chunk)
                        job.bytes_downloaded += len(chunk)
        except (httpx.HTTPError, OSError, ConnectionError) as exc:
            # Clean the partial file immediately; the job rollback also
            # removes the whole staging directory.
            part_path.unlink(missing_ok=True)
            if isinstance(exc, (httpx.RemoteProtocolError, httpx.ReadError,
                                httpx.CloseError, ConnectionResetError, OSError)):
                raise PullError(
                    f"download of {layer.digest} interrupted after "
                    f"{written}/{layer.size} bytes: {exc}"
                ) from exc
            raise PullError(f"download of {layer.digest} failed: {exc}") from exc

        actual_digest = "sha256:" + hasher.hexdigest()
        if actual_digest != layer.digest:
            part_path.unlink(missing_ok=True)
            raise DigestMismatchError(
                f"layer digest verification failed for {layer.digest}: "
                f"computed {actual_digest}"
            )
        if written != layer.size:
            part_path.unlink(missing_ok=True)
            raise DigestMismatchError(
                f"layer {layer.digest} size mismatch: received {written}, "
                f"manifest declares {layer.size}"
            )

    async def _rollback(
        self,
        job: PullJob,
        newly_committed: list[str],
        staging_dir: Path,
        exc: Exception,
    ) -> None:
        job.status = "failed"
        job.phase = "failed"
        job.finished_at = time.time()
        code, message = self._classify(exc)
        job.error = {
            "code": code,
            "message": message,
            "error_type": type(exc).__name__,
            "retriable": code in {
                CODE_DOWNLOAD_INTERRUPTED,
                CODE_SOURCE_ERROR,
                CODE_DIGEST_MISMATCH,
            },
        }
        # Surface the structured quota diagnostic on the job as well.
        if isinstance(exc, InsufficientSpaceError):
            job.error.update(
                {
                    "quota_bytes": exc.quota_bytes,
                    "used_bytes": exc.used_bytes,
                    "needed_bytes": exc.needed_bytes,
                    "shortfall_bytes": exc.shortfall,
                    "evicted": exc.evicted,
                }
            )
        logger.warning("pull %s failed for %s: [%s] %s", job.id, job.reference, code, message)

        # 1) Remove all partial downloads for this job.
        shutil.rmtree(staging_dir, ignore_errors=True)

        # 2) Remove layers this pull newly committed, unless some record now
        #    references them (it cannot for a failed pull, but stay defensive).
        for digest in newly_committed:
            if not self.store.layer_referenced_by(digest):
                self.store.delete_layer(digest)

    @staticmethod
    def _classify(exc: Exception) -> tuple[str, str]:
        if isinstance(exc, InsufficientSpaceError):
            return CODE_INSUFFICIENT_SPACE, exc.message
        if isinstance(exc, DigestMismatchError):
            return CODE_DIGEST_MISMATCH, str(exc)
        if isinstance(exc, PullError):
            text = str(exc).lower()
            if "interrupted" in text or "closed" in text or "reset" in text:
                return CODE_DOWNLOAD_INTERRUPTED, str(exc)
            if "manifest" in text:
                return CODE_MANIFEST_ERROR, str(exc)
            return CODE_SOURCE_ERROR, str(exc)
        if isinstance(exc, (httpx.RemoteProtocolError, httpx.ReadError,
                             httpx.CloseError, ConnectionResetError)):
            return CODE_DOWNLOAD_INTERRUPTED, f"connection interrupted: {exc}"
        if isinstance(exc, httpx.HTTPError):
            return CODE_SOURCE_ERROR, f"source request failed: {exc}"
        if isinstance(exc, (json.JSONDecodeError, KeyError)):
            return CODE_MANIFEST_ERROR, f"invalid OCI manifest: {exc}"
        return CODE_PULL_FAILED, f"{type(exc).__name__}: {exc}"

    @staticmethod
    def _image_summary(record: ImageRecord) -> dict[str, Any]:
        return {
            "reference": record.display_reference,
            "version_key": record.key,
            "manifest_digest": record.manifest_digest,
            "size_bytes": record.size_bytes,
            "layer_count": len(record.layers),
        }
