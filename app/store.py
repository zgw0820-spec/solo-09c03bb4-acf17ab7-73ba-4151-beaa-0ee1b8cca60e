"""Content-addressed layer store, quota accounting and LRU eviction.

On-disk layout (``<data_dir>/cache``):

```
cache/
  blobs/sha256/<hex>          # committed layer files, one per digest
  staging/<pull_id>/<hex>.part  # in-flight downloads (shares the quota)
  images/<safe-key>.json      # complete cached image records
  pods.json                   # simulated pod records (managed by PodManager)
```

Quota is a single byte budget over **committed layer files + staging bytes**.
Eviction only removes complete images that no pod references, and deletes a
layer file only when no remaining image record *and* the in-flight pull's
required digest set still need it.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .errors import InsufficientSpaceError
from .oci import OCI_LAYER_MEDIA_TYPE, digest_hex, reference_key, safe_filename

logger = logging.getLogger("edge-cache.store")


@dataclass
class LayerInfo:
    digest: str
    size: int
    media_type: str = OCI_LAYER_MEDIA_TYPE

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> LayerInfo:
        return cls(
            digest=data["digest"],
            size=int(data["size"]),
            media_type=data.get("media_type", OCI_LAYER_MEDIA_TYPE),
        )


@dataclass
class ImageRecord:
    key: str
    repo: str
    tag: str
    reference: str
    manifest_digest: str
    config_digest: str
    config_size: int
    layers: list[LayerInfo]
    size_bytes: int
    pulled_at: float
    last_used_at: float

    @property
    def layer_digests(self) -> list[str]:
        return [layer.digest for layer in self.layers]

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "repo": self.repo,
            "tag": self.tag,
            "reference": self.reference,
            "manifest_digest": self.manifest_digest,
            "config_digest": self.config_digest,
            "config_size": self.config_size,
            "layers": [layer.to_dict() for layer in self.layers],
            "size_bytes": self.size_bytes,
            "pulled_at": self.pulled_at,
            "last_used_at": self.last_used_at,
        }

    @classmethod
    def from_dict(cls, data: dict) -> ImageRecord:
        return cls(
            key=data["key"],
            repo=data["repo"],
            tag=data["tag"],
            reference=data["reference"],
            manifest_digest=data["manifest_digest"],
            config_digest=data["config_digest"],
            config_size=int(data.get("config_size", 0)),
            layers=[LayerInfo.from_dict(item) for item in data.get("layers", [])],
            size_bytes=int(data.get("size_bytes", 0)),
            pulled_at=float(data.get("pulled_at", 0.0)),
            last_used_at=float(data.get("last_used_at", 0.0)),
        )


@dataclass
class EvictionAction:
    image_key: str
    reference: str
    freed_bytes: int
    removed_layers: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


class CacheStore:
    def __init__(self, root: Path | str, quota_bytes: int):
        self.root = Path(root)
        self.quota_bytes = int(quota_bytes)
        self.blobs_dir = self.root / "blobs" / "sha256"
        self.staging_dir = self.root / "staging"
        self.images_dir = self.root / "images"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

        self._images: dict[str, ImageRecord] = {}
        self._load_images()
        # A process restart cannot have live downloads; drop leftover parts.
        self.sweep_staging()
        # Remove layer blobs no complete image record references (crashed pulls).
        self.reconcile_orphan_blobs()

    # ------------------------------------------------------------------ paths

    def layer_path(self, digest: str) -> Path:
        return self.blobs_dir / digest_hex(digest)

    def staging_job_dir(self, job_id: str) -> Path:
        path = self.staging_dir / job_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def staging_part_path(self, job_id: str, digest: str) -> Path:
        return self.staging_job_dir(job_id) / f"{digest_hex(digest)}.part"

    def image_record_path(self, key: str) -> Path:
        return self.images_dir / f"{safe_filename(key)}.json"

    # ------------------------------------------------------------- persistence

    def _load_images(self) -> None:
        for path in sorted(self.images_dir.glob("*.json")):
            try:
                record = ImageRecord.from_dict(json.loads(path.read_text()))
                self._images[record.key] = record
            except (json.JSONDecodeError, KeyError, ValueError) as exc:
                logger.warning("ignoring unreadable image record %s: %s", path, exc)

    def save_image(self, record: ImageRecord) -> None:
        path = self.image_record_path(record.key)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(record.to_dict(), indent=2, sort_keys=True))
        tmp.replace(path)
        self._images[record.key] = record

    def delete_image_record(self, key: str) -> ImageRecord | None:
        record = self._images.pop(key, None)
        path = self.image_record_path(key)
        path.unlink(missing_ok=True)
        return record

    def get_image(self, reference: str) -> ImageRecord | None:
        return self._images.get(reference_key(reference))

    def get_by_key(self, key: str) -> ImageRecord | None:
        return self._images.get(key)

    def list_images(self) -> list[ImageRecord]:
        return sorted(self._images.values(), key=lambda r: r.reference)

    def touch_used(self, key: str, *, at: float | None = None) -> None:
        record = self._images.get(key)
        if record is not None:
            record.last_used_at = at if at is not None else time.time()
            self.save_image(record)

    # ------------------------------------------------------------------ bytes

    def layer_exists(self, digest: str) -> bool:
        return self.layer_path(digest).is_file()

    def commit_layer(self, part_path: Path, digest: str) -> Path:
        """Atomically move a verified staging blob into the content store."""
        dest = self.layer_path(digest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        os.replace(part_path, dest)
        return dest

    def delete_layer(self, digest: str) -> int:
        path = self.layer_path(digest)
        if not path.is_file():
            return 0
        size = path.stat().st_size
        path.unlink()
        return size

    def _dir_bytes(self, directory: Path) -> int:
        total = 0
        if not directory.exists():
            return 0
        for path in directory.rglob("*"):
            if path.is_file():
                try:
                    total += path.stat().st_size
                except FileNotFoundError:
                    pass
        return total

    def committed_bytes(self) -> int:
        return self._dir_bytes(self.blobs_dir)

    def staging_bytes(self) -> int:
        return self._dir_bytes(self.staging_dir)

    def used_bytes(self) -> int:
        return self.committed_bytes() + self.staging_bytes()

    def free_bytes(self) -> int:
        return max(0, self.quota_bytes - self.used_bytes())

    def layer_referenced_by(self, digest: str) -> list[str]:
        """Keys of complete image records that reference ``digest``."""
        return [
            record.key
            for record in self._images.values()
            if digest in record.layer_digests
        ]

    def all_layers(self) -> list[dict]:
        layers: dict[str, int] = {}
        for path in self.blobs_dir.iterdir():
            if path.is_file():
                layers[f"sha256:{path.name}"] = path.stat().st_size
        result = []
        for digest, size in sorted(layers.items()):
            result.append(
                {
                    "digest": digest,
                    "size_bytes": size,
                    "referenced_by": self.layer_referenced_by(digest),
                }
            )
        return result

    # ------------------------------------------------------------ maintenance

    def sweep_staging(self) -> None:
        for child in self.staging_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                child.unlink(missing_ok=True)

    def discard_job_staging(self, job_id: str) -> None:
        shutil.rmtree(self.staging_dir / job_id, ignore_errors=True)

    def reconcile_orphan_blobs(self) -> list[str]:
        """Delete committed blobs not referenced by any image record."""
        referenced = {
            digest_hex(d)
            for record in self._images.values()
            for d in record.layer_digests
        }
        removed: list[str] = []
        for path in self.blobs_dir.iterdir():
            if path.is_file() and path.name not in referenced:
                path.unlink(missing_ok=True)
                removed.append(f"sha256:{path.name}")
        if removed:
            logger.info("removed %d orphan layer blob(s) at startup", len(removed))
        return removed

    def reset(self) -> None:
        """Wipe all cache state (images, layers, staging)."""
        for child in self.root.iterdir():
            if child.is_dir() and not child.name.endswith("?"):
                shutil.rmtree(child, ignore_errors=True)
            elif child.is_file():
                child.unlink(missing_ok=True)
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)
        self._images.clear()

    # --------------------------------------------------------------- eviction

    def prepare_space(
        self,
        required_layers: list[LayerInfo],
        pinned_keys: set[str],
    ) -> list[EvictionAction]:
        """Make room for a pull's missing layers.

        ``required_layers`` is the target image's full layer descriptor list
        (already-present digests are reused and cost nothing).  Images whose
        key is in ``pinned_keys`` (images used by any pod record) are never
        candidates.  Candidates are evicted oldest-``last_used_at`` first.

        Raises :class:`InsufficientSpaceError` if evicting every idle image is
        still not enough.  The eviction actions actually performed are returned
        and reported to the pull job.
        """
        required_digests = {layer.digest for layer in required_layers}
        missing_bytes = sum(
            layer.size
            for layer in required_layers
            if not self.layer_exists(layer.digest)
        )
        used = self.used_bytes()
        free_needed = used + missing_bytes - self.quota_bytes
        if free_needed <= 0:
            return []

        candidates = [
            record
            for record in self.list_images()
            if record.key not in pinned_keys
        ]
        candidates.sort(key=lambda r: (r.last_used_at, r.pulled_at, r.key))

        actions: list[EvictionAction] = []
        freed_total = 0
        for victim in candidates:
            if freed_total >= free_needed:
                break

            # Drop the record first so reference checks see the remaining set.
            self.delete_image_record(victim.key)

            removed_digests: list[str] = []
            freed_bytes = 0
            for layer in victim.layers:
                digest = layer.digest
                # Layers the incoming pull still needs (shared with it) stay.
                if digest in required_digests:
                    continue
                # Shared with another retained cached image -> keep the file.
                if self.layer_referenced_by(digest):
                    continue
                size = self.delete_layer(digest)
                if size:
                    freed_bytes += size
                    freed_total += size
                    removed_digests.append(digest)

            actions.append(
                EvictionAction(
                    image_key=victim.key,
                    reference=victim.reference,
                    freed_bytes=freed_bytes,
                    removed_layers=removed_digests,
                )
            )
            logger.info(
                "evicted idle image %s (freed %d bytes, layers %s)",
                victim.reference,
                freed_bytes,
                removed_digests,
            )

        if freed_total < free_needed:
            used_now = self.used_bytes()
            shortfall = max(0, used_now + missing_bytes - self.quota_bytes)
            raise InsufficientSpaceError(
                "cache quota exhausted: evicted all pod-free images but "
                f"{shortfall} more byte(s) are needed for the pull",
                quota_bytes=self.quota_bytes,
                used_bytes=used_now,
                needed_bytes=missing_bytes,
                shortfall=shortfall,
                evicted=[action.to_dict() for action in actions],
            )
        return actions
