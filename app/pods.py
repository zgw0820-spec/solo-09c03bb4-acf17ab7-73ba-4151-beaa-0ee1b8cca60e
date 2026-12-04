"""Minimal simulated Pod lifecycle.

A pod is a lightweight record bound to a *fully cached* image.  There is no
container runtime in this API: starting/stopping a pod simulates the workload
lifecycle needed to reason about image pinning during disk eviction.

Semantics (documented in README):

* ``POST /pods`` creates a pod in ``running`` state; the image must be present
  as a complete available cache record, otherwise ``IMAGE_NOT_AVAILABLE``.
* ``POST /pods/{id}/stop`` marks the pod ``stopped``; the record (and its
  image pin) remains.
* ``POST /pods/{id}/start`` returns a stopped pod to ``running``.
* ``DELETE /pods/{id}`` removes the record and releases the image pin.
* Any existing pod record -- running or stopped -- counts as using its image
  for eviction protection.  Only deleting the pod makes its image evictable.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import asdict, dataclass

from .errors import ImageNotAvailable, PodConflict, PodNotFound
from .oci import reference_key
from .store import CacheStore

logger = logging.getLogger("edge-cache.pods")

STATE_RUNNING = "running"
STATE_STOPPED = "stopped"


@dataclass
class Pod:
    id: str
    name: str
    image: str
    state: str
    created_at: float
    updated_at: float

    def to_dict(self) -> dict:
        return asdict(self)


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
            for item in data.get("pods", []):
                pod = Pod(**item)
                self.pods[pod.id] = pod
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning("ignoring unreadable pods file: %s", exc)

    def _persist(self) -> None:
        tmp = self.path.with_name(self.path.name + ".tmp")
        payload = {"pods": [pod.to_dict() for pod in self.pods.values()]}
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True))
        tmp.replace(self.path)

    def create(self, image: str, name: str | None = None) -> Pod:
        key = reference_key(image)
        record = self.store.get_by_key(key)
        if record is None:
            raise ImageNotAvailable(
                f"image {key!r} is not fully cached; pull it successfully before "
                "starting a pod"
            )
        pod_id = name or f"pod-{uuid.uuid4().hex[:8]}"
        if pod_id in self.pods:
            raise PodConflict(f"pod {pod_id!r} already exists")
        now = time.time()
        pod = Pod(
            id=pod_id,
            name=name or pod_id,
            image=record.reference,
            state=STATE_RUNNING,
            created_at=now,
            updated_at=now,
        )
        self.pods[pod.id] = pod
        # Using the image refreshes its LRU timestamp.
        self.store.touch_used(record.key, at=now)
        self._persist()
        logger.info("pod %s started from %s", pod.id, record.reference)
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
        logger.info("pod %s stopped (image %s still pinned)", pod_id, pod.image)
        return pod

    def start(self, pod_id: str) -> Pod:
        pod = self.get(pod_id)
        key = reference_key(pod.image)
        if self.store.get_by_key(key) is None:
            raise ImageNotAvailable(
                f"pod {pod_id!r} cannot start: image {key!r} is no longer cached"
            )
        pod.state = STATE_RUNNING
        pod.updated_at = time.time()
        self.store.touch_used(key)
        self._persist()
        logger.info("pod %s started from %s", pod_id, pod.image)
        return pod

    def delete(self, pod_id: str) -> Pod:
        pod = self.get(pod_id)
        del self.pods[pod_id]
        self._persist()
        logger.info("pod %s deleted; image %s unpinned", pod_id, pod.image)
        return pod

    def pinned_keys(self) -> set[str]:
        """Canonical image keys referenced by any existing pod record."""
        return {reference_key(pod.image) for pod in self.pods.values()}

    def pods_for_image(self, key: str) -> list[str]:
        return [pod.id for pod in self.pods.values() if reference_key(pod.image) == key]

    def clear(self) -> None:
        self.pods.clear()
        self._persist()
