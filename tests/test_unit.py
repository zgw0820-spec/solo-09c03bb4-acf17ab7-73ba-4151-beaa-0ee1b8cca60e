#!/usr/bin/env python3
"""Fast, dependency-light logic + wiring tests (run with the project venv).

    python tests/test_unit.py

Covers:
* deterministic OCI layer construction and digest identity;
* seed fixtures sharing one base layer blob between demo-app:v1 and :v2;
* CacheStore byte accounting (committed + staging share quota), LRU eviction
  with pod version pins and shared-layer reference counting, and the
  insufficient-space path;
* content-addressed image versions: tag re-point keeps the old version, pods
  bind the creation-time manifest and never drift, legacy records/pods are
  adopted, and old versions stay until their last pod is deleted;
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
from app.oci import build_layer, sha256_digest, version_key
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


class OciReferenceTests(unittest.TestCase):
    def test_split_image_reference_forms(self):
        from app.oci import split_image_reference
        self.assertEqual(
            split_image_reference("demo-app:v1"), ("demo-app", "v1", None)
        )
        self.assertEqual(
            split_image_reference("demo-app@sha256:" + "a" * 64),
            ("demo-app", "latest", "a" * 64),
        )
        # Version-key form (bare hex after @).
        self.assertEqual(
            split_image_reference("demo-app@" + "b" * 64),
            ("demo-app", "latest", "b" * 64),
        )
        # A bare manifest digest has no repo/tag component.
        self.assertEqual(
            split_image_reference("sha256:" + "c" * 64),
            ("", "", "c" * 64),
        )
        with self.assertRaises(ValueError):
            split_image_reference("demo-app@not-a-digest")
        with self.assertRaises(ValueError):
            split_image_reference("")

    def test_store_resolves_every_reference_form(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-ref-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=10_000)
            manifest_digest = sha256_digest(b"manifest-ref")
            rec = ImageRecord(
                key=version_key("demo-app", manifest_digest),
                repo="demo-app", tag="v1",
                manifest_digest=manifest_digest,
                config_digest="sha256:" + "1" * 64, config_size=1,
                layers=[], size_bytes=0, pulled_at=1.0, last_used_at=2.0,
            )
            store.save_image(rec)
            store.set_tag_pointer("demo-app", "v1", rec)
            hex_part = manifest_digest.split(":", 1)[1]
            self.assertIs(
                store.get_image(f"demo-app@{hex_part}"), rec
            )
            self.assertIs(
                store.get_image(f"demo-app@{manifest_digest}"), rec
            )
            self.assertIs(store.get_image(manifest_digest), rec)
            self.assertIs(store.get_image("demo-app:v1"), rec)
            self.assertIsNone(store.get_image("demo-app:nope"))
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
        manifest_digest = sha256_digest(f"manifest-{key}".encode())
        vk = version_key(repo, manifest_digest)
        rec = ImageRecord(
            key=vk, repo=repo, tag=tag,
            manifest_digest=manifest_digest,
            config_digest="sha256:" + "1" * 64, config_size=10,
            layers=layers, size_bytes=sum(l.size for l in layers),
            pulled_at=last_used - 100, last_used_at=last_used,
        )
        store.save_image(rec)
        store.set_tag_pointer(repo, tag, rec)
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

            actions = store.prepare_space([target], pinned_keys={store.get_image("web:v1").key})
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
            # Evicted versions drop their tag pointers too.
            self.assertNotIn("old:v1", store.list_tag_pointers())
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
                v1_key = store.get_image("demo-app:v1").key
                self.assertEqual(store.layer_referenced_by(base), [v1_key])
                self.assertLessEqual(store.used_bytes(), 4 * MIB)
                # The keeper pod is still there and its image still starts.
                self.assertEqual(pods.get("keeper").state, "running")
                with self.assertRaises(ImageNotAvailable):
                    pods.create(image="demo-app:v2")
            finally:
                await client.aclose()

        asyncio.run(scenario())


class VersionPinningTests(unittest.TestCase):
    """Tag re-point, immutable pod binding, restart and legacy adoption."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="edge-pin-"))
        self.data = self.tmp / "data"
        self.registry_root = self.data / "registry"
        ensure_seed(self.registry_root)
        self.reg_app = FastAPI()
        self.reg_app.include_router(
            make_registry_router(RegistrySource(self.registry_root))
        )

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _managers(self, quota: int = 64 * MIB):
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

    def _seed_index(self) -> dict:
        return json.loads((self.registry_root / "seed-index.json").read_text())

    def test_tag_repoint_keeps_old_version_and_pods_never_drift(self):
        async def scenario():
            manager, store, pods, client = self._managers()
            try:
                index = self._seed_index()
                by_ref = {img["reference"]: img for img in index["images"]}
                v1_manifest = by_ref["demo-app:v1"]["manifest_digest"]
                v2_manifest = by_ref["demo-app:v2"]["manifest_digest"]

                j1 = await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                self.assertEqual(j1.status, "succeeded", j1.error)
                pod = pods.create(image="demo-app:v1", name="pinned")
                self.assertEqual(pod.manifest_digest, v1_manifest)
                v1_key = pod.image_key

                # Simulate the upstream mirror moving tag v1 onto the v2 image.
                source = RegistrySource(self.registry_root)
                retag_info = source.retag("demo-app", "v2", "v1")
                self.assertEqual(retag_info["manifest_digest"], v2_manifest)
                tag_path = (
                    self.registry_root / "manifests" / "demo-app" / "tags" / "v1"
                )
                self.assertEqual(
                    "sha256:" + __import__("hashlib").sha256(tag_path.read_bytes()).hexdigest(),
                    v2_manifest,
                )

                # While the re-pull is in flight, tag-based pod creation must
                # still resolve to the previously cached version.
                slow = manager.create_job(image="demo-app:v1", throttle_bps=256 * 1024)
                try:
                    race = pods.create(image="demo-app:v1", name="during-pull")
                    self.assertEqual(race.manifest_digest, v1_manifest)
                    j = await wait_job(manager, slow.id, timeout=40)
                finally:
                    pass
                self.assertEqual(j.status, "succeeded", j.error)
                self.assertEqual(j.manifest_digest, v2_manifest)
                self.assertEqual(j.previous_manifest_digest, v1_manifest)

                # Two concrete versions coexist; the tag now points at the new one.
                versions = {r.manifest_digest for r in store.list_images()
                            if r.repo == "demo-app"}
                self.assertEqual(versions, {v1_manifest, v2_manifest})
                self.assertEqual(store.tag_pointer("demo-app", "v1"),
                                 version_key("demo-app", v2_manifest))

                # A new pod follows the new tag target; the old pod stays on v1.
                new_pod = pods.create(image="demo-app:v1", name="new-version")
                self.assertEqual(new_pod.manifest_digest, v2_manifest)
                self.assertEqual(pods.get("pinned").manifest_digest, v1_manifest)

                # Stop/start and a simulated process restart never move the pod.
                pods.stop("pinned")
                pods.start("pinned")
                self.assertEqual(pods.get("pinned").image_key, v1_key)

                store2 = CacheStore(self.data / "cache", 64 * MIB)
                pods2 = PodManager(store2)
                restarted = pods2.get("pinned")
                self.assertEqual(restarted.manifest_digest, v1_manifest)
                self.assertEqual(restarted.image_key, v1_key)
                restarted_running = pods2.start("pinned")
                self.assertEqual(restarted_running.state, "running")
                self.assertEqual(pods2.get("new-version").manifest_digest, v2_manifest)
                self.assertTrue(store2.get_by_key(v1_key) is not None)
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_failed_repull_leaves_old_version_and_tag_intact(self):
        async def scenario():
            manager, store, pods, client = self._managers(quota=64 * MIB)
            try:
                index = self._seed_index()
                v1_manifest = next(
                    img["manifest_digest"] for img in index["images"]
                    if img["reference"] == "demo-app:v1"
                )
                await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                pods.create(image="demo-app:v1", name="keeper")
                before_key = store.tag_pointer("demo-app", "v1")

                # Re-point v1 at demo-big's manifest, then make the pull fail
                # both by interruption and by an impossibly tight quota retry.
                RegistrySource(self.registry_root).retag("demo-app", "v2", "v1")
                bad = manager.create_job(
                    image="demo-app:v1",
                    fault="abort-midstream",
                    fault_after_bytes=16384,
                )
                jbad = await wait_job(manager, bad.id, timeout=40)
                self.assertEqual(jbad.status, "failed")
                # Tag pointer and old version are untouched after failure.
                self.assertEqual(store.tag_pointer("demo-app", "v1"), before_key)
                self.assertEqual(
                    store.get_image("demo-app:v1").manifest_digest, v1_manifest
                )
                # Pods still start from the old bound version.
                self.assertEqual(pods.start("keeper").state, "running")
                # No staging residue.
                self.assertEqual(list(store.staging_dir.rglob("*.part")), [])
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_old_version_evictable_only_after_last_pod_deleted(self):
        async def scenario():
            manager, store, pods, client = self._managers(quota=4 * MIB)
            try:
                index = self._seed_index()
                v1_manifest = next(
                    img["manifest_digest"] for img in index["images"]
                    if img["reference"] == "demo-app:v1"
                )
                await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                pods.create(image="demo-app:v1", name="keeper")

                RegistrySource(self.registry_root).retag("demo-app", "v2", "v1")
                j = await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                self.assertEqual(j.status, "succeeded", j.error)
                v1_key = version_key("demo-app", v1_manifest)
                self.assertIsNotNone(store.get_by_key(v1_key))

                # A quota-pressured pull may not evict the pod-pinned old v1.
                big = manager.create_job(image="demo-big:v1")
                jbig = await wait_job(manager, big.id, timeout=40)
                self.assertEqual(jbig.status, "succeeded", jbig.error)
                self.assertIsNotNone(store.get_by_key(v1_key))
                evicted_keys = [e["image_key"] for e in jbig.evictions]
                self.assertNotIn(v1_key, evicted_keys)
                # v1-exclusive app layer still on disk because the pod pins it.
                v1_app = next(
                    img["layers"][1]["digest"]
                    for img in index["images"]
                    if img["reference"] == "demo-app:v1"
                )
                self.assertTrue(store.layer_path(v1_app).exists())

                # Once the last referencing pod is gone, nothing protects the
                # old version any more; it becomes an ordinary LRU candidate.
                pods.delete("keeper")
                self.assertNotIn(v1_key, pods.pinned_keys())
                # Recreate the manager's view fresh, as a restart would, and
                # confirm the unprotected old version is a plain idle record.
                store3 = CacheStore(self.data / "cache", 4 * MIB)
                self.assertIsNotNone(store3.get_by_key(v1_key))
                self.assertNotIn(v1_key, PodManager(store3).pinned_keys())
                # The newer tag target is also still present and reachable.
                self.assertEqual(
                    store3.get_image("demo-app:v1").manifest_digest,
                    next(img["manifest_digest"] for img in index["images"]
                         if img["reference"] == "demo-app:v2"),
                )
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_legacy_records_and_pods_are_adopted_on_load(self):
        # Write a pre-upgrade layout directly: image record keyed repo:tag and
        # a pods.json record without image_key/manifest_digest.
        cache = self.data / "cache"
        cache.mkdir(parents=True, exist_ok=True)
        (cache / "blobs" / "sha256").mkdir(parents=True, exist_ok=True)
        layer = build_layer([("legacy/payload.bin", b"legacy-bytes" * 50)])
        (cache / "blobs" / "sha256" / layer.digest.split(":")[1]).write_bytes(layer.data)
        manifest_digest = sha256_digest(b"legacy-manifest")
        legacy_record = {
            "key": "legacy:v1",
            "repo": "legacy",
            "tag": "v1",
            "reference": "legacy:v1",
            "manifest_digest": manifest_digest,
            "config_digest": "sha256:" + "1" * 64,
            "config_size": 10,
            "layers": [{
                "digest": layer.digest,
                "size": layer.size,
                "media_type": "application/vnd.oci.image.layer.v1.tar+gzip",
            }],
            "size_bytes": layer.size,
            "pulled_at": 1.0,
            "last_used_at": 2.0,
        }
        img_dir = cache / "images"
        img_dir.mkdir(parents=True, exist_ok=True)
        (img_dir / "legacy__v1.json").write_text(json.dumps(legacy_record))
        (cache / "pods.json").write_text(json.dumps({"pods": [{
            "id": "legacy-pod", "name": "legacy-pod", "image": "legacy:v1",
            "state": "stopped", "created_at": 3.0, "updated_at": 4.0,
        }]}))

        store = CacheStore(cache, 64 * MIB)
        vk = version_key("legacy", manifest_digest)
        self.assertIsNotNone(store.get_by_key(vk))
        self.assertEqual(store.tag_pointer("legacy", "v1"), vk)
        # Old-style file is gone; tags.json has been created.
        self.assertFalse((img_dir / "legacy__v1.json").exists())
        self.assertTrue((cache / "tags.json").is_file())

        pods = PodManager(store)
        pod = pods.get("legacy-pod")
        self.assertEqual(pod.image_key, vk)
        self.assertEqual(pod.manifest_digest, manifest_digest)
        # Adoption was persisted back to pods.json.
        on_disk = json.loads((cache / "pods.json").read_text())
        self.assertEqual(on_disk["pods"][0]["manifest_digest"], manifest_digest)
        # And the adopted pod can start using its old bound version.
        self.assertEqual(pods.start("legacy-pod").state, "running")


if __name__ == "__main__":
    unittest.main(verbosity=2)
