"""Minimal simulated Pod lifecycle with immutable image-version binding.

A pod is a lightweight record bound to a *fully cached* image **version**
(identified by its OCI manifest digest / content-addressed version key).
There is no container runtime in this API: starting/stopping a pod simulates
the workload lifecycle needed to reason about image pinning.

Semantics:

* ``POST /pods`` creates a pod in ``running`` state.  The tag given in the
  request is resolved to one concrete cached version at creation time and the
  pod stores that version's key + manifest digest.  Re-pointing the tag
  afterwards (or restarting the service) never changes which version the pod
  uses.
* ``POST /pods/{id}/stop`` marks the pod ``stopped``; the record (and its
  image-version pin) remains.
* ``POST /pods/{id}/start`` returns a stopped pod to ``running``; it checks
  the *bound* version still exists, never the tag's current target.
* ``DELETE /pods/{id}`` removes the record and releases the version pin.
* Any existing pod record -- running or stopped -- counts as using its bound
  version for eviction protection.  An old version becomes evictable only
  after the last pod referencing it is deleted.

Legacy pods written before version pinning existed (``pods.json`` records
without ``image_key``) are adopted at load time: the same-tag manifest the
node cached before the upgrade is looked up and bound, then the upgraded
record is persisted.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass

from .errors import ImageNotAvailable, PodConflict, PodNotFound
from .store import CacheStore

logger = logging.getLogger("edge-cache.pods")

STATE_RUNNING = "running"
STATE_STOPPED = "stopped"


@dataclass
class Pod:
    id: str
    name: str
    #: Request-style image reference kept for display (e.g. ``demo-app:v1``).
    image: str
    state: str
    created_at: float
    updated_at: float
    #: Content-addressed version key (``repo@sha256:<hex>``) bound at creation.
    image_key: str | None = None
    #: OCI manifest digest of the bound version (the "bound summary").
    manifest_digest: str | None = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "image": self.image,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "image_key": self.image_key,
            "manifest_digest": self.manifest_digest,
        }


class PodManager:
    def __init__(self, store: CacheStore):
        self.store = store
        self.path = store.root / "pods.json"
        self.pods: dict[str, Pod] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.is_file():
            return
        try:
            data = json.loads(self.path.read_text())
            upgraded = False
            for item in data.get("pods", []):
                pod = Pod(
                    id=item["id"],
                    name=item["name"],
                    image=item["image"],
                    state=item["state"],
                    created_at=float(item["created_at"]),
                    updated_at=float(item["updated_at"]),
                    image_key=item.get("image_key"),
                    manifest_digest=item.get("manifest_digest"),
                )
                # Legacy record: adopt the same-tag version cached on this node
                # before the upgrade, so the pod stays on its old manifest.
                if not pod.image_key:
                    record = self.store.get_image(pod.image)
                    if record is not None:
                        pod.image_key = record.key
                        pod.manifest_digest = record.manifest_digest
                        upgraded = True
                        logger.info(
                            "legacy pod %s adopted bound version %s for %s",
                            pod.id, record.key, pod.image,
                        )
                    else:
                        logger.warning(
                            "legacy pod %s references %s but no cached same-tag "
                            "version exists; it will be rejected on start until "
                            "its image is available again",
                            pod.id, pod.image,
                        )
                self.pods[pod.id] = pod
            if upgraded:
                self._persist()
        except (json.JSONDecodeError, TypeError, ValueError, KeyError) as exc:
            logger.warning("ignoring unreadable pods file: %s", exc)

    def _persist(self) -> None:
        tmp = self.path.with_name(self.path.name + ".tmp")
        payload = {"pods": [pod.to_dict() for pod in self.pods.values()]}
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True))
        tmp.replace(self.path)

    def create(self, image: str, name: str | None = None) -> Pod:
        # Resolve the requested tag/digest to one concrete cached version.
        record = self.store.get_image(image)
        if record is None:
            raise ImageNotAvailable(
                f"image {image!r} is not fully cached; pull it successfully before "
                "starting a pod"
            )
        pod_id = name or f"pod-{uuid.uuid4().hex[:8]}"
        if pod_id in self.pods:
            raise PodConflict(f"pod {pod_id!r} already exists")
        now = time.time()
        pod = Pod(
            id=pod_id,
            name=name or pod_id,
            image=record.display_reference,
            state=STATE_RUNNING,
            created_at=now,
            updated_at=now,
            image_key=record.key,
            manifest_digest=record.manifest_digest,
        )
        self.pods[pod.id] = pod
        # Using the version refreshes its LRU timestamp.
        self.store.touch_used(record.key, at=now)
        self._persist()
        logger.info("pod %s started from bound version %s", pod.id, record.key)
        return pod

    def get(self, pod_id: str) -> Pod:
        pod = self.pods.get(pod_id)
        if pod is None:
            raise PodNotFound(f"pod {pod_id!r} not found")
        return pod

    def list(self) -> list[Pod]:
        return sorted(self.pods.values(), key=lambda p: p.created_at)

    def stop(self, pod_id: str) -> Pod:
        pod = self.get(pod_id)
        pod.state = STATE_STOPPED
        pod.updated_at = time.time()
        self._persist()
        logger.info(
            "pod %s stopped (bound version %s still pinned)",
            pod_id, pod.image_key,
        )
        return pod

    def start(self, pod_id: str) -> Pod:
        pod = self.get(pod_id)
        bound_key = pod.image_key
        if not bound_key or self.store.get_by_key(bound_key) is None:
            raise ImageNotAvailable(
                f"pod {pod_id!r} cannot start: bound image version "
                f"{bound_key or pod.image!r} is no longer cached"
            )
        pod.state = STATE_RUNNING
        pod.updated_at = time.time()
        self.store.touch_used(bound_key)
        self._persist()
        logger.info("pod %s started from bound version %s", pod_id, bound_key)
        return pod

    def delete(self, pod_id: str) -> Pod:
        pod = self.get(pod_id)
        del self.pods[pod_id]
        self._persist()
        logger.info("pod %s deleted; version %s unpinned", pod_id, pod.image_key)
        return pod

    def pinned_keys(self) -> set[str]:
        """Content-addressed version keys referenced by any existing pod."""
        return {pod.image_key for pod in self.pods.values() if pod.image_key}

    def pods_for_image(self, key: str) -> list[str]:
        return [pod.id for pod in self.pods.values() if pod.image_key == key]

    def clear(self) -> None:
        self.pods.clear()
        self._persist()
