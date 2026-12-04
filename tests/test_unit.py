#!/usr/bin/env python3
"""Fast, dependency-light logic + wiring tests (run with the project venv).

    python tests/test_unit.py

Covers:
* deterministic OCI layer construction and digest identity;
* seed fixtures sharing one base layer blob between demo-app:v1 and :v2;
* CacheStore byte accounting (committed + staging share quota), LRU eviction
  with pod pins and shared-layer reference counting, and the
  insufficient-space path;
* the full PullManager against the embedded registry via httpx ASGI transport:
  successful pulls with layer reuse, mid-stream fault -> failed job +
  rollback (new layers/staging removed), pod guard, and INSUFFICIENT_SPACE.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import httpx
from fastapi import FastAPI

from app.config import Settings
from app.errors import ImageNotAvailable, InsufficientSpaceError, PullInProgress
from app.oci import build_layer, sha256_digest
from app.pods import PodManager
from app.puller import PullManager
from app.registry import RegistrySource, make_registry_router
from app.seed import ensure_seed
from app.store import CacheStore, ImageRecord, LayerInfo

MIB = 1024 * 1024


def make_settings(data_dir: Path, quota: int) -> Settings:
    return Settings(
        data_dir=data_dir,
        quota_bytes=quota,
        host="127.0.0.1",
        port=0,
        registry_base_url="http://registry",
        enable_reset=True,
        seed_on_startup=False,
    )


async def wait_job(manager: PullManager, job_id: str, timeout: float = 40.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        job = manager.get_job(job_id)
        if job is not None and job.status != "pulling":
            return job
        if loop.time() > deadline:
            raise AssertionError(f"job {job_id} did not finish within {timeout}s")
        await asyncio.sleep(0.02)


class OciLayerTests(unittest.TestCase):
    def test_layer_digest_matches_blob_and_tar_diff_id(self):
        payload = b"hello layer" * 100
        layer = build_layer([("app/file.txt", payload)])
        self.assertEqual(layer.digest, sha256_digest(layer.data))
        self.assertEqual(layer.size, len(layer.data))
        # Compressed blob must differ from the raw payload and be gzip.
        self.assertTrue(layer.data[:2] == b"\x1f\x8b")
        self.assertNotEqual(layer.digest, layer.diff_id)
        # Deterministic build for identical input.
        again = build_layer([("app/file.txt", payload)])
        self.assertEqual(again.digest, layer.digest)


class SeedSharingTests(unittest.TestCase):
    def test_v1_and_v2_share_base_blob(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-seed-"))
        try:
            root = tmp / "registry"
            index = ensure_seed(root)
            by_ref = {img["reference"]: img for img in index["images"]}
            v1 = by_ref["demo-app:v1"]["layers"]
            v2 = by_ref["demo-app:v2"]["layers"]
            self.assertEqual(len(v1), 2)
            self.assertEqual(len(v2), 2)
            self.assertEqual(v1[0]["digest"], v2[0]["digest"], "base layer shared")
            self.assertNotEqual(v1[1]["digest"], v2[1]["digest"])
            base_blob = root / "blobs" / "sha256" / v1[0]["digest"].split(":")[1]
            self.assertTrue(base_blob.is_file())
            # All unique layer blobs (8 specs, base shared) + one config per
            # image (6 distinct configs) are present exactly once.
            layer_digests = {
                layer["digest"]
                for image in index["images"]
                for layer in image["layers"]
            }
            config_digests = {image["config_digest"] for image in index["images"]}
            blob_count = len(list((root / "blobs" / "sha256").glob("*")))
            self.assertEqual(blob_count, len(layer_digests) + len(config_digests))
            self.assertEqual(len(layer_digests), 8)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class EvictionLogicTests(unittest.TestCase):
    def _make_layer_file(self, store: CacheStore, content: bytes) -> LayerInfo:
        digest = sha256_digest(content)
        path = store.layer_path(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return LayerInfo(digest=digest, size=len(content))

    def _record(self, store: CacheStore, key: str, layers: list[LayerInfo],
                last_used: float) -> ImageRecord:
        repo, tag = key.split(":")
        rec = ImageRecord(
            key=key, repo=repo, tag=tag, reference=key,
            manifest_digest="sha256:" + "0" * 64,
            config_digest="sha256:" + "1" * 64, config_size=10,
            layers=layers, size_bytes=sum(l.size for l in layers),
            pulled_at=last_used - 100, last_used_at=last_used,
        )
        store.save_image(rec)
        return rec

    def test_eviction_keeps_pinned_and_shared_layers(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=1500)
            shared = self._make_layer_file(store, b"S" * 300)
            pinned_only = self._make_layer_file(store, b"P" * 100)
            old_only = self._make_layer_file(store, b"O" * 200)
            new_only = self._make_layer_file(store, b"N" * 500)
            target = LayerInfo(digest=sha256_digest(b"T" * 800), size=800)

            self._record(store, "web:v1", [shared, pinned_only], last_used=1000.0)
            self._record(store, "old:v1", [shared, old_only], last_used=1.0)
            self._record(store, "new:v1", [new_only], last_used=2.0)

            # Staging bytes count toward the same budget.
            staging_file = store.staging_job_dir("job-y") / "chunk.part"
            staging_file.write_bytes(b"Q" * 100)

            actions = store.prepare_space([target], pinned_keys={"web:v1"})
            refs = [a.reference for a in actions]
            self.assertEqual(refs, ["old:v1", "new:v1"])

            # Pinned image and its layers survive; shared base survives because
            # web:v1 still references it.
            self.assertIsNotNone(store.get_image("web:v1"))
            self.assertTrue(store.layer_path(shared.digest).exists())
            self.assertTrue(store.layer_path(pinned_only.digest).exists())
            # Victim-exclusive layers removed.
            self.assertFalse(store.layer_path(old_only.digest).exists())
            self.assertFalse(store.layer_path(new_only.digest).exists())
            self.assertIsNone(store.get_image("old:v1"))
            self.assertIsNone(store.get_image("new:v1"))
            # The incoming pull's required digest set is protected (not present
            # yet, but no eviction may touch a matching blob).
            for action in actions:
                self.assertNotIn(target.digest, action.removed_layers)
            # After eviction the projected fit is within quota.
            self.assertLessEqual(store.used_bytes() + target.size, store.quota_bytes)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_insufficient_space_raises_after_evicting_all_idle(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store2-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=100)
            tiny = self._make_layer_file(store, b"T" * 50)
            self._record(store, "idle:v1", [tiny], last_used=1.0)
            big = LayerInfo(digest=sha256_digest(b"B" * 200), size=200)

            with self.assertRaises(InsufficientSpaceError) as ctx:
                store.prepare_space([big], pinned_keys=set())
            err = ctx.exception
            self.assertEqual(err.code, "INSUFFICIENT_SPACE")
            self.assertGreater(err.shortfall, 0)
            self.assertEqual([e["reference"] for e in err.evicted], ["idle:v1"])
            # Evicted idle image is gone and not restored.
            self.assertIsNone(store.get_image("idle:v1"))
            self.assertFalse(store.layer_path(tiny.digest).exists())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_reset_wipes_store(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store3-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=1000)
            layer = self._make_layer_file(store, b"x" * 10)
            self._record(store, "a:v1", [layer], last_used=1.0)
            store.reset()
            self.assertEqual(store.list_images(), [])
            self.assertEqual(store.committed_bytes(), 0)
            self.assertEqual(store.used_bytes(), 0)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class PullFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="edge-pull-"))
        self.data = self.tmp / "data"
        self.registry_root = self.data / "registry"
        ensure_seed(self.registry_root)
        self.reg_app = FastAPI()
        self.reg_app.include_router(
            make_registry_router(RegistrySource(self.registry_root))
        )

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _manager(self, quota: int = 64 * MIB) -> tuple[PullManager, CacheStore, PodManager, httpx.AsyncClient]:
        settings = make_settings(self.data, quota)
        store = CacheStore(self.data / "cache", quota)
        pods = PodManager(store)
        manager = PullManager(settings, store, pods)
        client = httpx.AsyncClient(
            base_url="http://registry",
            transport=httpx.ASGITransport(app=self.reg_app),
            timeout=30.0,
        )
        manager.client = client
        return manager, store, pods, client

    def test_pull_reuse_fault_rollback_and_pod_guard(self):
        async def scenario():
            manager, store, pods, client = self._manager()
            try:
                job1 = manager.create_job(image="demo-app:v1")
                j1 = await wait_job(manager, job1.id)
                self.assertEqual(j1.status, "succeeded", j1.error)
                self.assertEqual(j1.reused_layers, [])
                self.assertIsNotNone(store.get_image("demo-app:v1"))

                job2 = manager.create_job(image="demo-app:v2")
                j2 = await wait_job(manager, job2.id)
                self.assertEqual(j2.status, "succeeded", j2.error)
                index = json.loads((self.registry_root / "seed-index.json").read_text())
                v1_layers = {l["digest"] for l in index["images"][0]["layers"]}
                v2_layers = {l["digest"] for l in index["images"][1]["layers"]}
                shared = sorted(v1_layers & v2_layers)
                self.assertEqual(len(shared), 1)
                self.assertEqual(j2.reused_layers, shared)

                # Exactly three distinct layer blobs for v1+v2 (base shared).
                blob_files = list((store.blobs_dir).glob("*"))
                self.assertEqual(len(blob_files), 3)
                distinct_size = sum(p.stat().st_size for p in blob_files)
                self.assertEqual(store.committed_bytes(), distinct_size)

                # Pod can start from the complete cached image.
                pod = pods.create(image="demo-app:v1", name="unit-web")
                self.assertEqual(pod.state, "running")
                pods.stop(pod.id)
                self.assertEqual(pods.get(pod.id).state, "stopped")

                # Concurrent pull slot is exclusive.
                slow = manager.create_job(
                    image="demo-slow:v1", throttle_bps=1024 * 1024
                )
                try:
                    with self.assertRaises(PullInProgress) as ctx:
                        manager.create_job(image="demo-app:v1")
                    self.assertEqual(ctx.exception.active_job_id, slow.id)
                finally:
                    jslow = await wait_job(manager, slow.id, timeout=30)
                    self.assertEqual(jslow.status, "succeeded", jslow.error)
                self.assertIsNone(manager.active_job_id)

                # Faulty transfer fails and rolls back all new bytes.
                before_used = store.used_bytes()
                bad = manager.create_job(
                    image="demo-broken:v1",
                    fault="abort-midstream",
                    fault_after_bytes=16384,
                )
                jbad = await wait_job(manager, bad.id, timeout=30)
                self.assertEqual(jbad.status, "failed")
                self.assertIn(
                    jbad.error["code"],
                    {"DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH", "SOURCE_ERROR"},
                    jbad.error,
                )
                # Broken image never becomes available; pod start is rejected.
                self.assertIsNone(store.get_image("demo-broken:v1"))
                with self.assertRaises(ImageNotAvailable):
                    pods.create(image="demo-broken:v1")
                # Staging is empty and no broken layer blob remains.
                self.assertEqual(list(store.staging_dir.rglob("*.part")), [])
                broken_digest = next(
                    l["digest"]
                    for img in json.loads(
                        (self.registry_root / "seed-index.json").read_text()
                    )["images"]
                    if img["reference"] == "demo-broken:v1"
                    for l in img["layers"]
                )
                self.assertFalse(store.layer_path(broken_digest).exists())
                # Reused/cached layers untouched; accounting returned to prior.
                self.assertEqual(store.used_bytes(), before_used)

                # A clean retry of the same image succeeds.
                retry = manager.create_job(image="demo-broken:v1")
                jretry = await wait_job(manager, retry.id, timeout=40)
                self.assertEqual(jretry.status, "succeeded", jretry.error)
                self.assertIsNotNone(store.get_image("demo-broken:v1"))
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_insufficient_space_job_fails_with_code(self):
        async def scenario():
            # 1-byte quota: even evicting nothing (empty cache) cannot fit.
            manager, store, _pods, client = self._manager(quota=1)
            try:
                job = manager.create_job(image="demo-big:v1")
                j = await wait_job(manager, job.id, timeout=30)
                self.assertEqual(j.status, "failed")
                self.assertEqual(j.error["code"], "INSUFFICIENT_SPACE", j.error)
                self.assertEqual(j.evictions, [])
                self.assertEqual(list(store.blobs_dir.glob("*")), [])
                self.assertEqual(list(store.staging_dir.rglob("*.part")), [])
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_eviction_during_pull_frees_idle_image_but_keeps_pinned(self):
        async def scenario():
            # Quota tight enough that pulling demo-big forces eviction.
            manager, store, pods, client = self._manager(quota=4 * MIB)
            try:
                j1 = await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                self.assertEqual(j1.status, "succeeded", j1.error)
                pods.create(image="demo-app:v1", name="keeper")
                j2 = await wait_job(manager, manager.create_job(image="demo-app:v2").id)
                self.assertEqual(j2.status, "succeeded", j2.error)
                j3 = await wait_job(manager, manager.create_job(image="demo-extra:v1").id)
                self.assertEqual(j3.status, "succeeded", j3.error)

                big = manager.create_job(image="demo-big:v1")
                jb = await wait_job(manager, big.id, timeout=40)
                self.assertEqual(jb.status, "succeeded", jb.error)
                self.assertEqual(
                    [e["reference"] for e in jb.evictions], ["demo-app:v2"]
                )
                # v1 (pod-pinned) and demo-extra survive; v2 idle is gone.
                self.assertIsNotNone(store.get_image("demo-app:v1"))
                self.assertIsNotNone(store.get_image("demo-extra:v1"))
                self.assertIsNotNone(store.get_image("demo-big:v1"))
                self.assertIsNone(store.get_image("demo-app:v2"))
                # Shared base layer still on disk and referenced by v1 only.
                index = json.loads((self.registry_root / "seed-index.json").read_text())
                base = index["images"][0]["layers"][0]["digest"]
                self.assertTrue(store.layer_path(base).exists())
                self.assertEqual(store.layer_referenced_by(base), ["demo-app:v1"])
                self.assertLessEqual(store.used_bytes(), 4 * MIB)
                # The keeper pod is still there and its image still starts.
                self.assertEqual(pods.get("keeper").state, "running")
                with self.assertRaises(ImageNotAvailable):
                    pods.create(image="demo-app:v2")
            finally:
                await client.aclose()

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main(verbosity=2)
