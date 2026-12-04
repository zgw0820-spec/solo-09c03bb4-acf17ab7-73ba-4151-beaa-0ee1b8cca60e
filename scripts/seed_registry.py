#!/usr/bin/env python3
"""Build the bundled local OCI registry seed into a directory.

Example:
    python scripts/seed_registry.py --data-dir ./data
    # -> ./data/registry contains blobs + manifests
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Allow running from a checkout without installing the package.
REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.seed import ensure_seed


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed the built-in OCI registry")
    parser.add_argument(
        "--data-dir",
        default="data",
        help="data root; the registry is written to <data-dir>/registry",
    )
    parser.add_argument(
        "--registry-dir",
        default=None,
        help="registry root directly (overrides --data-dir)",
    )
    args = parser.parse_args()

    registry_root = Path(args.registry_dir) if args.registry_dir else Path(args.data_dir) / "registry"
    index = ensure_seed(registry_root)
    print(f"seeded {len(index['images'])} image(s) under {registry_root}")
    for image in index["images"]:
        print(
            f"  {image['reference']:<16} "
            f"{image['size_bytes']:>10} bytes  "
            f"manifest {image['manifest_digest'][:24]}..."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
