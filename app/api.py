"""HTTP API for the single-node edge image cache.

Routes (all under ``/api/v1`` except the embedded registry at ``/v2``):

* ``GET  /health``
* ``GET  /api/v1/source``             built-in local registry description
* ``GET  /api/v1/images``              currently available (complete) versions
* ``GET  /api/v1/images/{reference}``  one image detail (tag or digest)
* ``POST /api/v1/images/pull``         start a pull job (202 + job id)
* ``GET  /api/v1/pulls`` / ``/pulls/{id}``  pull jobs and progress
* ``GET  /api/v1/usage``               quota / occupancy accounting
* ``GET  /api/v1/layers``              layer files with reference counts
* ``POST /api/v1/pods`` / ``GET ...`` / ``/{id}`` / stop / start / DELETE
* ``POST /api/v1/admin/reset``         demo/test cache reset
* ``POST /api/v1/admin/registry/retag``  simulate an upstream tag re-point
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from .config import Settings
from .errors import ResetDisabled
from .pods import PodManager
from .puller import PullManager
from .registry import RegistrySource
from .store import CacheStore, ImageRecord


class PullRequest(BaseModel):
    image: str = Field(
        ...,
        min_length=1,
        max_length=256,
        description="Image reference served by the built-in source, e.g. demo-app:v1",
        examples=["demo-app:v2"],
    )
    fault: Literal["abort-midstream"] | None = Field(
        default=None,
        description="Demo fault injection: abort the layer transfer mid-stream",
    )
    fault_after_bytes: int | None = Field(
        default=None, ge=0, le=256 * 1024 * 1024,
        description="Send this many bytes before injecting the abort",
    )
    throttle_bps: int | None = Field(
        default=None, ge=1, le=256 * 1024 * 1024,
        description="Demo rate limit for layer delivery (bytes/second)",
    )


class PodCreateRequest(BaseModel):
    image: str = Field(..., min_length=1, max_length=256, examples=["demo-app:v1"])
    name: str | None = Field(default=None, max_length=128)


class RetagRequest(BaseModel):
    repo: str = Field(..., min_length=1, max_length=256, examples=["demo-app"])
    source_ref: str = Field(
        ..., min_length=1, max_length=256,
        description="Tag or sha256 digest whose manifest the target gets",
        examples=["v2"],
    )
    target_tag: str = Field(..., min_length=1, max_length=128, examples=["v1"])


def image_summary(record: ImageRecord, pods: PodManager, store: CacheStore) -> dict[str, Any]:
    current_version_key = store.tag_pointer(record.repo, record.tag)
    return {
        "reference": record.display_reference,
        "version_key": record.key,
        "repo": record.repo,
        "tag": record.tag,
        "status": "available",
        "manifest_digest": record.manifest_digest,
        "config_digest": record.config_digest,
        "size_bytes": record.size_bytes,
        "layer_count": len(record.layers),
        "layers": [layer.to_dict() for layer in record.layers],
        "pulled_at": record.pulled_at,
        "last_used_at": record.last_used_at,
        # True when this record is the manifest the tag currently resolves to.
        "tag_current": current_version_key == record.key,
        "tag_target_version": current_version_key,
        "pods": pods.pods_for_image(record.key),
    }


def pod_summary(pod, store: CacheStore) -> dict[str, Any]:
    body = pod.to_dict()
    bound = store.get_by_key(pod.image_key) if pod.image_key else None
    tag_key = f"{bound.repo}:{bound.tag}" if bound else None
    tag_current = None
    if bound is not None:
        tag_current = store.tag_pointer(bound.repo, bound.tag) == bound.key
    body["bound_image"] = {
        "version_key": pod.image_key,
        "manifest_digest": pod.manifest_digest,
        "reference": bound.display_reference if bound else pod.image,
        "still_cached": bound is not None,
        "tag_pointer_current": tag_current,
        "tag_pointer_version": store.tag_pointer(bound.repo, bound.tag)
        if bound is not None else None,
        "tag_key": tag_key,
    }
    return body


def make_api_router(
    settings: Settings,
    store: CacheStore,
    pods: PodManager,
    pulls: PullManager,
    source: RegistrySource,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["image-cache"])

    @router.get("/source")
    async def source_info(request: Request) -> dict:
        index = None
        index_path = settings.data_dir / "registry" / "seed-index.json"
        if index_path.is_file():
            import json

            index = json.loads(index_path.read_text())
        base = str(request.base_url).rstrip("/")
        return {
            "name": "built-in-local-oci-registry",
            "type": "oci-distribution-v2-readonly",
            "endpoints": {
                "catalog": f"{base}/v2/_catalog",
                "tags": f"{base}/v2/{{repo}}/tags/list",
                "manifest": f"{base}/v2/{{repo}}/manifests/{{reference}}",
                "blob": f"{base}/v2/{{repo}}/blobs/{{digest}}",
            },
            "pull_base": settings.registry_base_url,
            "seed": index,
        }

    # --------------------------------------------------------------- images

    @router.get("/images")
    async def list_images() -> dict:
        records = store.list_images()
        return {
            "count": len(records),
            "tag_pointers": store.list_tag_pointers(),
            "images": [image_summary(record, pods, store) for record in records],
        }

    @router.get("/images/{image_ref}")
    async def get_image(image_ref: str) -> dict:
        record = store.get_image(image_ref)
        if record is None:
            from .errors import ImageNotFound

            raise ImageNotFound(f"image {image_ref!r} is not cached/available")
        return image_summary(record, pods, store)

    @router.post("/images/pull", status_code=202)
    async def pull_image(req: PullRequest) -> dict:
        job = pulls.create_job(
            image=req.image,
            fault=req.fault,
            fault_after_bytes=req.fault_after_bytes,
            throttle_bps=req.throttle_bps,
        )
        return {"accepted": True, "job": job.to_dict()}

    @router.get("/pulls")
    async def list_pulls() -> dict:
        jobs = pulls.list_jobs()
        return {"count": len(jobs), "active_job_id": pulls.active_job_id,
                "jobs": [job.to_dict() for job in jobs]}

    @router.get("/pulls/{job_id}")
    async def get_pull(job_id: str) -> dict:
        job = pulls.get_job(job_id)
        if job is None:
            from .errors import PullJobNotFound

            raise PullJobNotFound(f"pull job {job_id!r} not found")
        return job.to_dict()

    @router.get("/usage")
    async def usage() -> dict:
        committed = store.committed_bytes()
        staging = store.staging_bytes()
        used = committed + staging
        quota = settings.quota_bytes
        layer_files = [p for p in store.blobs_dir.iterdir() if p.is_file()] if store.blobs_dir.is_dir() else []
        return {
            "quota_bytes": quota,
            "used_bytes": used,
            "committed_layer_bytes": committed,
            "staging_bytes": staging,
            "free_bytes": max(0, quota - used),
            "utilization": round(used / quota, 4) if quota > 0 else None,
            "layer_file_count": len(layer_files),
            "image_version_count": len(store.list_images()),
            "image_count": len(store.list_tag_pointers()),
            "pod_count": len(pods.list()),
            "active_pull": pulls.active_job_id,
            "accounting": "committed layer blobs + staging parts share quota_bytes",
        }

    @router.get("/layers")
    async def list_layers() -> dict:
        return {"count": len(store.all_layers()), "layers": store.all_layers()}

    # ------------------------------------------------------------------ pods

    @router.post("/pods", status_code=201)
    async def create_pod(req: PodCreateRequest) -> dict:
        pod = pods.create(image=req.image, name=req.name)
        return pod_summary(pod, store)

    @router.get("/pods")
    async def list_pods() -> dict:
        pod_list = pods.list()
        return {"count": len(pod_list), "pods": [pod_summary(pod, store) for pod in pod_list]}

    @router.get("/pods/{pod_id}")
    async def get_pod(pod_id: str) -> dict:
        return pod_summary(pods.get(pod_id), store)

    @router.post("/pods/{pod_id}/stop")
    async def stop_pod(pod_id: str) -> dict:
        return pod_summary(pods.stop(pod_id), store)

    @router.post("/pods/{pod_id}/start")
    async def start_pod(pod_id: str) -> dict:
        return pod_summary(pods.start(pod_id), store)

    @router.delete("/pods/{pod_id}")
    async def delete_pod(pod_id: str) -> dict:
        pod = pods.delete(pod_id)
        return {"deleted": True, "pod": pod.to_dict()}

    # ----------------------------------------------------------------- admin

    @router.post("/admin/reset")
    async def admin_reset() -> dict:
        if not settings.enable_reset:
            raise ResetDisabled(
                "admin reset is disabled (set ENABLE_RESET=true to enable)"
            )
        if pulls.active_job_id is not None:
            from .errors import PullInProgress

            raise PullInProgress(pulls.active_job_id)
        store.reset()
        pods.clear()
        pulls.reset_jobs()
        return {"reset": True, "usage": await usage()}

    @router.post("/admin/registry/retag")
    async def admin_retag(req: RetagRequest) -> dict:
        """Simulate an upstream mirror re-pointing a tag at another manifest."""
        if not settings.enable_reset:
            raise ResetDisabled(
                "admin retag is disabled (set ENABLE_RESET=true to enable)"
            )
        try:
            result = source.retag(req.repo, req.source_ref, req.target_tag)
        except KeyError as exc:
            from .errors import ImageNotFound

            raise ImageNotFound(str(exc).strip("'")) from exc
        return {"retag": True, **result}

    return router
