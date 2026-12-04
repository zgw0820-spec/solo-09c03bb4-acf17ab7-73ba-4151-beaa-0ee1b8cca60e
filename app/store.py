"""Content-addressed layer store, per-digest image versions and LRU eviction.

On-disk layout (``<data_dir>/cache``):

```
cache/
  blobs/sha256/<hex>             # committed layer files, one per digest
  staging/<pull_id>/<hex>.part   # in-flight downloads (shares the quota)
  images/<safe-key>.json         # one record per concrete manifest digest
  tags.json                      # mutable repo:tag -> version-key pointers
  pods.json                      # simulated pod records (managed by PodManager)
```

Version pinning model
---------------------
An :class:`ImageRecord` is content-addressed by its manifest digest: its key is
``<repo>@<manifest-hex>`` and re-pulling a tag whose manifest changed never
overwrites the old record -- the new manifest becomes a *second* record.  The
separate ``tags.json`` index only records which version a tag currently points
at; moving a pointer cannot delete or mutate an older version.

Pods bind to a concrete version key at creation time, so tag re-pointing,
process restarts and stop/start cycles can never move a pod to another
version.  An old version becomes evictable only once no pod references it.

Quota is a single byte budget over **committed layer files + staging bytes**.
Eviction only removes complete image versions that no pod references, and
deletes a layer file only when no remaining image record *and* the in-flight
pull's required digest set still need it.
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
from .oci import (
    OCI_LAYER_MEDIA_TYPE,
    digest_hex,
    safe_filename,
    split_image_reference,
    version_key,
)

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
    #: Content-addressed version key: ``<repo>@<manifest hex>``.
    key: str
    repo: str
    #: Tag through which this version was last pulled (informational).
    tag: str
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

    @property
    def display_reference(self) -> str:
        """Human-readable ``repo:tag`` style reference for reports/logs."""
        return f"{self.repo}:{self.tag}"

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "repo": self.repo,
            "tag": self.tag,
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
        self.tags_path = self.root / "tags.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

        self._images: dict[str, ImageRecord] = {}
        self._tags: dict[str, str] = {}
        self._load_images()
        self._load_tags()
        self._migrate_legacy_records()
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

    def _load_tags(self) -> None:
        if not self.tags_path.is_file():
            return
        try:
            data = json.loads(self.tags_path.read_text())
            for tag_key, version in data.get("tags", {}).items():
                if isinstance(tag_key, str) and isinstance(version, str):
                    self._tags[tag_key] = version
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning("ignoring unreadable tag index %s: %s", self.tags_path, exc)

    def _persist_tags(self) -> None:
        tmp = self.tags_path.with_name(self.tags_path.name + ".tmp")
        tmp.write_text(
            json.dumps({"tags": self._tags}, indent=2, sort_keys=True)
        )
        tmp.replace(self.tags_path)

    def _migrate_legacy_records(self) -> None:
        """Upgrade pre-versioning caches (one record per repo:tag).

        Legacy records were keyed ``repo:tag`` and re-pulls overwrote them.
        Re-key every such record to its content-addressed version key and
        seed the tag index from the records' original repo:tag names, so
        existing on-disk pods keep resolving to the version they used before
        the upgrade.
        """
        legacy = [
            record
            for record in list(self._images.values())
            if "@" not in record.key
        ]
        if not legacy:
            # Even with new-style records, a missing tags.json is rebuilt from
            # the records' own repo:tag metadata.
            if not self.tags_path.is_file():
                for record in self._images.values():
                    tag_key = f"{record.repo}:{record.tag}"
                    self._tags.setdefault(tag_key, record.key)
                self._persist_tags()
            self._prune_tag_pointers()
            return

        logger.info("migrating %d legacy image record(s) to version keys", len(legacy))
        for old in legacy:
            old_key = old.key
            new_key = version_key(old.repo, old.manifest_digest)
            old_path = self.image_record_path(old_key)
            old.key = new_key
            self.save_image(old)  # writes the new content-addressed record
            if old_path != self.image_record_path(new_key):
                old_path.unlink(missing_ok=True)
            self._images.pop(old_key, None)
            tag_key = f"{old.repo}:{old.tag}"
            # First writer wins: every legacy tag had exactly one record.
            self._tags.setdefault(tag_key, new_key)
        self._persist_tags()
        self._prune_tag_pointers()

    def _prune_tag_pointers(self) -> None:
        """Drop tag pointers whose version record is missing on disk."""
        stale = [tag_key for tag_key, vk in self._tags.items() if vk not in self._images]
        for tag_key in stale:
            logger.warning("tag %s pointed at missing record %s; clearing pointer",
                           tag_key, self._tags[tag_key])
            del self._tags[tag_key]
        if stale:
            self._persist_tags()

    def save_image(self, record: ImageRecord) -> None:
        path = self.image_record_path(record.key)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(record.to_dict(), indent=2, sort_keys=True))
        tmp.replace(path)
        self._images[record.key] = record

    def set_tag_pointer(self, repo: str, tag: str, record: ImageRecord) -> None:
        """Point ``repo:tag`` at the given already-saved version record."""
        self._tags[f"{repo}:{tag}"] = record.key
        self._persist_tags()

    def tag_pointer(self, repo: str, tag: str) -> str | None:
        return self._tags.get(f"{repo}:{tag}")

    def list_tag_pointers(self) -> dict[str, str]:
        return dict(sorted(self._tags.items()))

    def delete_image_record(self, key: str) -> ImageRecord | None:
        record = self._images.pop(key, None)
        path = self.image_record_path(key)
        path.unlink(missing_ok=True)
        # A tag cannot keep pointing at a removed version.
        stale = [tag_key for tag_key, vk in self._tags.items() if vk == key]
        for tag_key in stale:
            del self._tags[tag_key]
        if stale:
            self._persist_tags()
        return record

    def get_image(self, reference: str) -> ImageRecord | None:
        """Resolve a tag or digest reference to one concrete version record."""
        repo, tag, digest_hex_value = split_image_reference(reference)
        if digest_hex_value is not None:
            wanted = f"sha256:{digest_hex_value}"
            if repo:
                return self._images.get(version_key(repo, wanted))
            # Bare digest: identify the version by manifest digest alone.
            for record in self._images.values():
                if record.manifest_digest == wanted:
                    return record
            return None
        version = self.tag_pointer(repo, tag)
        return self._images.get(version) if version else None

    def get_by_key(self, key: str) -> ImageRecord | None:
        return self._images.get(key)

    def find_by_manifest(self, repo: str, manifest_digest: str) -> ImageRecord | None:
        return self._images.get(version_key(repo, manifest_digest))

    def list_images(self) -> list[ImageRecord]:
        return sorted(
            self._images.values(),
            key=lambda r: (r.repo, r.tag, r.pulled_at),
        )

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
        """Version keys of complete image records that reference ``digest``."""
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
        """Wipe all cache state (images, layers, staging, tag pointers)."""
        for child in self.root.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            elif child.is_file():
                child.unlink(missing_ok=True)
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)
        self._images.clear()
        self._tags.clear()

    # --------------------------------------------------------------- eviction

    def prepare_space(
        self,
        required_layers: list[LayerInfo],
        pinned_keys: set[str],
    ) -> list[EvictionAction]:
        """Make room for a pull's missing layers.

        ``required_layers`` is the target image's full layer descriptor list
        (already-present digests are reused and cost nothing).  Versions whose
        key is in ``pinned_keys`` (versions used by any pod record) are never
        candidates.  Candidates are evicted oldest-``last_used_at`` first.

        Raises :class:`InsufficientSpaceError` if evicting every idle version
        is still not enough.  The eviction actions actually performed are
        returned and reported to the pull job.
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
                # Shared with another retained cached version -> keep the file.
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
                    reference=victim.display_reference,
                    freed_bytes=freed_bytes,
                    removed_layers=removed_digests,
                )
            )
            logger.info(
                "evicted idle image version %s (freed %d bytes, layers %s)",
                victim.key,
                freed_bytes,
                removed_digests,
            )

        if freed_total < free_needed:
            used_now = self.used_bytes()
            shortfall = max(0, used_now + missing_bytes - self.quota_bytes)
            raise InsufficientSpaceError(
                "cache quota exhausted: evicted all pod-free image versions but "
                f"{shortfall} more byte(s) are needed for the pull",
                quota_bytes=self.quota_bytes,
                used_bytes=used_now,
                needed_bytes=missing_bytes,
                shortfall=shortfall,
                evicted=[action.to_dict() for action in actions],
            )
        return actions
