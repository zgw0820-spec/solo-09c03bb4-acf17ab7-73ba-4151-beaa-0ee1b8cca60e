"""Build the bundled local OCI registry source.

The seed is a real on-disk OCI registry layout consumed by
:mod:`app.registry`:

```
<registry_root>/
  blobs/sha256/<hex>                 # config + layer blobs, content addressed
  manifests/<repo>/tags/<tag>        # manifest bytes for a tag
  manifests/<repo>/digests/sha256/<hex>
  seed-index.json                    # human/machine summary of the seed
```

Fixture sizes are chosen so that the default Compose quota (4 MiB) produces a
deterministic, explainable eviction scenario:

* ``demo-app:v1``        = shared ``base`` (512 KiB) + ``app-v1`` (256 KiB)
* ``demo-app:v2``        = the *same* ``base`` blob + ``app-v2`` (384 KiB)
* ``demo-extra:v1``      = two exclusive layers (~640 + 256 KiB)
* ``demo-big:v1``        = one ~2.06 MiB layer (triggers one LRU eviction)
* ``demo-slow:v1``       = 1 MiB layer used with throttling for the lock demo
* ``demo-broken:v1``     = 1 MiB layer used with mid-stream fault injection

Payloads are deterministic pseudo-random bytes so gzip does not shrink them
much; actual OCI blob sizes (tar + gzip overhead) are always used for quota
math.
"""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from pathlib import Path

from .oci import (
    BuiltLayer,
    build_config,
    build_layer,
    build_manifest,
    sha256_digest,
)

KIB = 1024
MIB = 1024 * KIB


@dataclass(frozen=True)
class SeedLayerSpec:
    arcname: str
    size: int
    seed: int


@dataclass(frozen=True)
class SeedImageSpec:
    repo: str
    tag: str
    cmd: list[str]
    layers: list[SeedLayerSpec]


def prng_bytes(size: int, seed: int) -> bytes:
    """Deterministic incompressible-looking bytes via xorshift32."""
    state = (seed & 0xFFFFFFFF) or 0x9E3779B9
    out = bytearray()
    while len(out) < size:
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        state &= 0xFFFFFFFF
        out.extend(struct.pack("<I", state))
    return bytes(out[:size])


def default_seed_specs() -> list[SeedImageSpec]:
    base = SeedLayerSpec("base/payload.bin", 512 * KIB, 101)
    app_v1 = SeedLayerSpec("app-v1/payload.bin", 256 * KIB, 202)
    app_v2 = SeedLayerSpec("app-v2/payload.bin", 384 * KIB, 303)
    extra_base = SeedLayerSpec("extra-base/payload.bin", 640 * KIB, 404)
    extra_app = SeedLayerSpec("extra-app/payload.bin", 256 * KIB, 505)
    big = SeedLayerSpec("big/payload.bin", 2 * MIB + 64 * KIB, 606)
    slow = SeedLayerSpec("slow/payload.bin", 1 * MIB, 707)
    broken = SeedLayerSpec("broken/payload.bin", 1 * MIB, 808)

    return [
        SeedImageSpec(
            repo="demo-app", tag="v1",
            cmd=["/usr/local/bin/demo-app", "v1"],
            layers=[base, app_v1],
        ),
        SeedImageSpec(
            repo="demo-app", tag="v2",
            cmd=["/usr/local/bin/demo-app", "v2"],
            layers=[base, app_v2],  # same SeedLayerSpec -> same blob/digest
        ),
        SeedImageSpec(
            repo="demo-extra", tag="v1",
            cmd=["/usr/local/bin/demo-extra"],
            layers=[extra_base, extra_app],
        ),
        SeedImageSpec(
            repo="demo-big", tag="v1",
            cmd=["/usr/local/bin/demo-big"],
            layers=[big],
        ),
        SeedImageSpec(
            repo="demo-slow", tag="v1",
            cmd=["/usr/local/bin/demo-slow"],
            layers=[slow],
        ),
        SeedImageSpec(
            repo="demo-broken", tag="v1",
            cmd=["/usr/local/bin/demo-broken"],
            layers=[broken],
        ),
    ]


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    tmp.replace(path)


class SeedBuilder:
    """Builds (or opens) the seed registry under ``root``."""

    def __init__(self, root: Path):
        self.root = root
        self.blobs_dir = root / "blobs" / "sha256"
        self.manifests_dir = root / "manifests"
        self.index_path = root / "seed-index.json"
        self._layer_cache: dict[tuple[str, int, int], BuiltLayer] = {}

    def _layer_for(self, spec: SeedLayerSpec) -> BuiltLayer:
        key = (spec.arcname, spec.size, spec.seed)
        built = self._layer_cache.get(key)
        if built is None:
            payload = prng_bytes(spec.size, spec.seed)
            built = build_layer([(spec.arcname, payload)])
            self._layer_cache[key] = built
            blob_path = self.blobs_dir / built.digest.split(":", 1)[1]
            if not blob_path.exists():
                _atomic_write(blob_path, built.data)
        return built

    def build(self, specs: list[SeedImageSpec] | None = None) -> dict:
        specs = specs or default_seed_specs()
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        index_images: list[dict] = []

        for image_spec in specs:
            layers = [self._layer_for(layer_spec) for layer_spec in image_spec.layers]
            config_bytes = build_config(
                [layer.diff_id for layer in layers], cmd=image_spec.cmd
            )
            config_digest = sha256_digest(config_bytes)
            _atomic_write(
                self.blobs_dir / config_digest.split(":", 1)[1], config_bytes
            )

            manifest_bytes = build_manifest(config_digest, len(config_bytes), layers)
            manifest_digest = sha256_digest(manifest_bytes)

            tag_path = (
                self.manifests_dir / image_spec.repo / "tags" / image_spec.tag
            )
            digest_path = (
                self.manifests_dir
                / image_spec.repo
                / "digests"
                / "sha256"
                / manifest_digest.split(":", 1)[1]
            )
            _atomic_write(tag_path, manifest_bytes)
            _atomic_write(digest_path, manifest_bytes)

            index_images.append(
                {
                    "repo": image_spec.repo,
                    "tag": image_spec.tag,
                    "reference": f"{image_spec.repo}:{image_spec.tag}",
                    "manifest_digest": manifest_digest,
                    "config_digest": config_digest,
                    "layers": [
                        {
                            "digest": layer.digest,
                            "size_bytes": layer.size,
                            "diff_id": layer.diff_id,
                        }
                        for layer in layers
                    ],
                    "size_bytes": sum(layer.size for layer in layers),
                }
            )

        index = {
            "schema": "edge-image-cache-seed/1",
            "registry_base": "/v2",
            "images": index_images,
        }
        _atomic_write(self.index_path, json.dumps(index, indent=2).encode())
        return index

    def load_index(self) -> dict | None:
        if self.index_path.is_file():
            return json.loads(self.index_path.read_text())
        return None


def ensure_seed(root: Path, specs: list[SeedImageSpec] | None = None) -> dict:
    """Build the seed only when it is missing; otherwise return its index."""
    builder = SeedBuilder(root)
    existing = builder.load_index()
    if existing is not None and (builder.blobs_dir.is_dir()):
        return existing
    return builder.build(specs)


def seed_summary() -> list[dict]:
    """Build fixture layer metadata in memory (no files written)."""
    out = []
    for spec in default_seed_specs():
        layers = [
            build_layer([(layer_spec.arcname, prng_bytes(layer_spec.size, layer_spec.seed))])
            for layer_spec in spec.layers
        ]
        out.append(
            {
                "reference": f"{spec.repo}:{spec.tag}",
                "layers": [
                    {"digest": layer.digest, "size_bytes": layer.size} for layer in layers
                ],
                "size_bytes": sum(layer.size for layer in layers),
            }
        )
    return out


if __name__ == "__main__":  # pragma: no cover - CLI helper
    import argparse

    parser = argparse.ArgumentParser(description="Build the bundled demo registry")
    parser.add_argument("--registry-dir", required=True, help="registry root path")
    args = parser.parse_args()
    idx = ensure_seed(Path(args.registry_dir))
    print(json.dumps(idx, indent=2))
