"""Small, dependency-free OCI helpers.

The bundled local source serves genuine OCI image manifests and
``application/vnd.oci.image.layer.v1.tar+gzip`` blobs.  Layer identity is the
SHA-256 digest of the *compressed* blob, exactly as the OCI distribution spec
requires; the config's ``rootfs.diff_ids`` carries the digest of the
uncompressed tar.

The cache stores the compressed blob bytes verbatim under
``blobs/sha256/<hex>`` and reuses that one file for every image referencing
the same digest.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass
from typing import Any

OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
OCI_CONFIG_MEDIA_TYPE = "application/vnd.oci.image.config.v1+json"
OCI_LAYER_MEDIA_TYPE = "application/vnd.oci.image.layer.v1.tar+gzip"
OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_digest(data: bytes) -> str:
    return "sha256:" + sha256_hex(data)


def digest_hex(digest: str) -> str:
    """Return the hex part of an ``algorithm:hex`` digest."""
    if ":" not in digest:
        raise ValueError(f"invalid digest: {digest!r}")
    alg, hex_part = digest.split(":", 1)
    if alg != "sha256":
        raise ValueError(f"unsupported digest algorithm: {alg!r}")
    return hex_part


@dataclass(frozen=True)
class BuiltLayer:
    """A built OCI layer blob."""

    #: Digest of the compressed blob (the OCI descriptor digest).
    digest: str
    #: Digest of the uncompressed tar (``rootfs.diff_ids`` entry).
    diff_id: str
    #: Compressed blob length in bytes (descriptor ``size``).
    size: int
    #: Compressed blob bytes.
    data: bytes


def build_layer(files: list[tuple[str, bytes]], *, mtime: int = 0) -> BuiltLayer:
    """Build a deterministic gzip-compressed tar layer from ``(name, payload)``.

    Fixed metadata (mtime 0, uid/gid 0, empty owner names, gzip mtime 0)
    makes the produced bytes reproducible for a given payload.
    """
    tar_buf = io.BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w") as tf:
        for name, payload in files:
            info = tarfile.TarInfo(name=name)
            info.size = len(payload)
            info.mtime = mtime
            info.mode = 0o644
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            tf.addfile(info, io.BytesIO(payload))
    tar_bytes = tar_buf.getvalue()

    gz_buf = io.BytesIO()
    # mtime=0 keeps the gzip header deterministic.
    with gzip.GzipFile(
        filename="", mode="wb", fileobj=gz_buf, mtime=0, compresslevel=6
    ) as gz:
        gz.write(tar_bytes)
    blob = gz_buf.getvalue()

    return BuiltLayer(
        digest=sha256_digest(blob),
        diff_id=sha256_digest(tar_bytes),
        size=len(blob),
        data=blob,
    )


def build_config(
    diff_ids: list[str],
    *,
    cmd: list[str] | None = None,
    entrypoint: list[str] | None = None,
    env: list[str] | None = None,
    labels: dict[str, str] | None = None,
) -> bytes:
    config: dict[str, Any] = {
        "architecture": "amd64",
        "os": "linux",
        "config": {
            "Env": env
            or [
                "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                "DEMO_IMAGE=1",
            ],
            "Cmd": cmd or ["/bin/sh", "-c", "echo demo"],
            "Entrypoint": entrypoint or [],
            "Labels": labels or {"io.edge-cache.demo": "true"},
        },
        "rootfs": {"type": "layers", "diff_ids": diff_ids},
        "history": [
            {
                "created": "1970-01-01T00:00:00Z",
                "created_by": "edge-image-cache seed builder",
                "comment": "deterministic demo layer",
            }
            for _ in diff_ids
        ],
    }
    return json.dumps(config, separators=(",", ":")).encode()


def build_manifest(
    config_digest: str,
    config_size: int,
    layers: list[BuiltLayer],
) -> bytes:
    manifest = {
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": OCI_CONFIG_MEDIA_TYPE,
            "digest": config_digest,
            "size": config_size,
        },
        "layers": [
            {
                "mediaType": OCI_LAYER_MEDIA_TYPE,
                "digest": layer.digest,
                "size": layer.size,
            }
            for layer in layers
        ],
    }
    return json.dumps(manifest, separators=(",", ":")).encode()


def parse_reference(reference: str) -> tuple[str, str]:
    """Parse a cache-side image reference into ``(repo, tag)``.

    Accepted forms (the built-in source is a single-node registry):

    * ``demo-app:v1``            -> ``("demo-app", "v1")``
    * ``demo-app``                -> ``("demo-app", "latest")``
    * ``localhost:5000/demo-app:v1`` -> ``("demo-app", "v1")``
    * ``registry.local/org/app:1`` -> ``("org/app", "1")``
    """
    ref = (reference or "").strip()
    if not ref:
        raise ValueError("empty image reference")

    # Strip an optional registry host[:port] prefix.
    if "/" in ref:
        first_segment = ref.split("/", 1)[0]
        looks_like_host = (
            "." in first_segment
            or ":" in first_segment
            or first_segment in {"localhost", "registry", "registry.local"}
        )
        if looks_like_host:
            ref = ref.split("/", 1)[1]

    if ":" in ref:
        repo, tag = ref.rsplit(":", 1)
        if not repo or not tag:
            raise ValueError(f"invalid image reference: {reference!r}")
        return repo, tag
    return ref, "latest"


def reference_key(reference: str) -> str:
    """Canonical ``repo:tag`` key used for tag-index lookups."""
    repo, tag = parse_reference(reference)
    return f"{repo}:{tag}"


def digest_hex_or_none(reference: str) -> str | None:
    """Return the hex part when ``reference`` is a ``sha256:<hex>`` digest."""
    if not reference or ":" not in reference:
        return None
    alg, hex_part = reference.split(":", 1)
    if alg != "sha256" or not hex_part:
        return None
    return hex_part


def split_image_reference(reference: str) -> tuple[str, str, str | None]:
    """Split an image reference into ``(repo, tag, digest_hex | None)``.

    Accepts both tag references (``demo-app:v1``) and digest references
    (``demo-app@sha256:ab12...`` / a bare ``sha256:ab12...``).
    """
    ref = (reference or "").strip()
    if not ref:
        raise ValueError("empty image reference")

    # A bare manifest digest (``sha256:<hex>``) with no name component.
    if "@" not in ref and "/" not in ref and ref.startswith("sha256:"):
        return "", "", digest_hex(ref)

    digest_hex_value: str | None = None
    if "@" in ref:
        name_part, digest_part = ref.rsplit("@", 1)
        if digest_part.startswith("sha256:"):
            digest_hex_value = digest_hex(digest_part)
        elif all(c in "0123456789abcdefABCDEF" for c in digest_part) and digest_part:
            # Version keys are encoded as ``repo@<hex>`` (no algorithm prefix).
            digest_hex_value = digest_part.lower()
        else:
            raise ValueError(f"invalid digest in reference: {reference!r}")
        ref = name_part

    # A bare digest reference has no repo/tag component.
    if not ref:
        return "", "", digest_hex_value

    # Strip an optional registry host[:port] prefix.
    if "/" in ref:
        first_segment = ref.split("/", 1)[0]
        looks_like_host = (
            "." in first_segment
            or ":" in first_segment
            or first_segment in {"localhost", "registry", "registry.local"}
        )
        if looks_like_host:
            ref = ref.split("/", 1)[1]

    if ":" in ref:
        repo, tag = ref.rsplit(":", 1)
        if not repo or not tag:
            raise ValueError(f"invalid image reference: {reference!r}")
        return repo, tag, digest_hex_value
    return ref, "latest", digest_hex_value


def version_key(repo: str, manifest_digest: str) -> str:
    """Content-addressed key of one concrete image version record."""
    return f"{repo}@{digest_hex(manifest_digest)}"


def version_key_digest(key: str) -> str:
    """Manifest ``sha256:...`` digest encoded in a version key."""
    if "@" not in key:
        raise ValueError(f"not a version key: {key!r}")
    return "sha256:" + key.rsplit("@", 1)[1]


def safe_filename(key: str) -> str:
    """Turn a key into a filesystem-safe file stem."""
    return key.replace("/", "__").replace(":", "__").replace("@", "__AT__")
