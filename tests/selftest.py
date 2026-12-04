#!/usr/bin/env python3
"""Live end-to-end self-test: spawns the real uvicorn app on an ephemeral
port with a temporary DATA_DIR and the demo quota (4 MiB), exercises the full
HTTP surface with httpx, then runs scripts/demo.py against the same server.

    python tests/selftest.py
    SELFTEST_PORT=18091 python tests/selftest.py   # pin a port

Exit code 0 = all checks passed.  The uvicorn log is written under the
temporary run directory and its path is printed on failure.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import httpx

QUOTA = 4 * 1024 * 1024

failures: list[str] = []
checks = 0


def check(name: str, ok: bool, detail="") -> None:
    global checks
    checks += 1
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if not ok else ""),
          flush=True)
    if not ok:
        failures.append(name)


def free_port() -> int:
    forced = os.environ.get("SELFTEST_PORT")
    if forced:
        return int(forced)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_health(client: httpx.Client, timeout: float = 45.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = client.get("/health")
            if r.status_code == 200 and r.json().get("status") == "ok":
                return True
        except (httpx.HTTPError, OSError):
            pass
        time.sleep(0.25)
    return False


def wait_job(client: httpx.Client, job_id: str, timeout: float = 90.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = client.get(f"/api/v1/pulls/{job_id}")
        r.raise_for_status()
        job = r.json()
        if job["status"] in {"succeeded", "failed"}:
            return job
        time.sleep(0.15)
    raise TimeoutError(f"job {job_id} timed out")


def pull(client: httpx.Client, image: str, **payload) -> dict:
    body = {"image": image, **payload}
    r = client.post("/api/v1/images/pull", json=body)
    assert r.status_code == 202, (r.status_code, r.text)
    return wait_job(client, r.json()["job"]["id"])


def restore_seed_tags(client: httpx.Client, data_dir: Path) -> None:
    """Point every seed tag back at its original manifest on the registry.

    The retag demo mutates the on-disk seed registry; this rewrites each
    ``manifests/<repo>/tags/<tag>`` from the digest store so later scenarios
    (and the narrated demo) see the canonical seed layout again.
    """
    index_path = data_dir / "registry" / "seed-index.json"
    if not index_path.is_file():
        return
    index = json.loads(index_path.read_text())
    reg_root = data_dir / "registry"
    for image in index["images"]:
        repo = image["repo"]
        tag = image["tag"]
        hex_digest = image["manifest_digest"].split(":", 1)[1]
        digest_manifest = (
            reg_root / "manifests" / repo / "digests" / "sha256" / hex_digest
        )
        tag_path = reg_root / "manifests" / repo / "tags" / tag
        if digest_manifest.is_file():
            tmp = tag_path.with_name(tag_path.name + ".tmp")
            tmp.write_bytes(digest_manifest.read_bytes())
            tmp.replace(tag_path)
    try:
        r = client.get("/v2/demo-app/manifests/v1")
        expected = next(
            img["manifest_digest"] for img in index["images"]
            if img["reference"] == "demo-app:v1"
        )
        assert r.headers.get("docker-content-digest") == expected
    except (httpx.HTTPError, AssertionError, StopIteration):
        pass


def main() -> int:
    port = free_port()
    run_dir = Path(tempfile.mkdtemp(prefix="edge-selftest-"))
    data_dir = run_dir / "data"
    log_path = run_dir / "uvicorn.log"
    base_url = f"http://127.0.0.1:{port}"
    print(f"[selftest] run dir: {run_dir}")
    print(f"[selftest] base url: {base_url}")
    print(f"[selftest] uvicorn log: {log_path}")

    env = {
        **os.environ,
        "PYTHONPATH": str(REPO_ROOT),
        "DATA_DIR": str(data_dir),
        "CACHE_QUOTA_BYTES": str(QUOTA),
        "ENABLE_RESET": "true",
        "SEED_ON_STARTUP": "true",
        "PORT": str(port),
        "REGISTRY_BASE_URL": base_url,
    }
    log_handle = open(log_path, "wb")  # noqa: SIM115 - closed in finally after server stops
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )

    try:
        with httpx.Client(base_url=base_url, timeout=30.0) as client:
            if not wait_health(client):
                print("[selftest] server did not become healthy; log tail:")
                print(log_path.read_text(errors="replace")[-4000:])
                return 2
            print("[selftest] server healthy\n")

            # ---- registry source over real HTTP -----------------------
            r = client.get("/v2/_catalog")
            repos = r.json()["repositories"]
            check("registry catalog lists seed repos",
                  {"demo-app", "demo-extra", "demo-big", "demo-slow", "demo-broken"} <= set(repos),
                  repos)

            r = client.get("/v2/demo-app/manifests/v1")
            check("manifest GET 200", r.status_code == 200, r.text[:200])
            manifest = r.json()
            header_digest = r.headers.get("docker-content-digest")
            import hashlib
            computed = "sha256:" + hashlib.sha256(r.content).hexdigest()
            check("manifest Docker-Content-Digest matches body", header_digest == computed,
                  f"{header_digest} vs {computed}")

            first_layer = manifest["layers"][0]
            r = client.get(f"/v2/demo-app/blobs/{first_layer['digest']}")
            check("blob GET 200", r.status_code == 200)
            blob_digest = "sha256:" + hashlib.sha256(r.content).hexdigest()
            check("served layer blob verifies by OCI digest",
                  blob_digest == first_layer["digest"], blob_digest)
            check("blob Content-Length matches descriptor",
                  len(r.content) == first_layer["size"],
                  f"{len(r.content)} vs {first_layer['size']}")
            r = client.head(f"/v2/demo-app/blobs/{first_layer['digest']}")
            check("blob HEAD returns digest header",
                  r.status_code == 200 and r.headers.get("docker-content-digest") == first_layer["digest"])

            r = client.get("/api/v1/source")
            seed = r.json()["seed"]["images"]
            check("source endpoint exposes 6 seed images", len(seed) == 6, len(seed))

            client.post("/api/v1/admin/reset")

            # ---- pod guard before any image ---------------------------
            r = client.post("/api/v1/pods", json={"image": "demo-app:v1"})
            check("pod before pull -> 409 IMAGE_NOT_AVAILABLE",
                  r.status_code == 409 and r.json()["error"]["code"] == "IMAGE_NOT_AVAILABLE",
                  (r.status_code, r.text))

            # ---- first pull -------------------------------------------
            j1 = pull(client, "demo-app:v1")
            check("pull demo-app:v1 succeeds", j1["status"] == "succeeded", j1.get("error"))
            check("first pull reuses nothing", j1["reused_layers"] == [], j1["reused_layers"])
            r = client.get("/api/v1/images")
            refs = {i["reference"] for i in r.json()["images"]}
            check("images list contains demo-app:v1", refs == {"demo-app:v1"}, refs)

            r = client.post("/api/v1/pods", json={"name": "web-1", "image": "demo-app:v1"})
            check("pod web-1 created running", r.status_code == 201 and r.json()["state"] == "running",
                  (r.status_code, r.text))
            r = client.post("/api/v1/pods", json={"image": "demo-app:v2"})
            check("pod on uncached v2 -> 409", r.status_code == 409, (r.status_code, r.text))

            # ---- shared layer reuse -----------------------------------
            j2 = pull(client, "demo-app:v2")
            check("pull demo-app:v2 succeeds", j2["status"] == "succeeded", j2.get("error"))
            m1 = client.get("/v2/demo-app/manifests/v1").json()
            m2 = client.get("/v2/demo-app/manifests/v2").json()
            common = sorted({l["digest"] for l in m1["layers"]} & {l["digest"] for l in m2["layers"]})
            check("v1/v2 share exactly one layer digest", len(common) == 1, common)
            check("v2 job reports the shared layer as reused",
                  j2["reused_layers"] == common, j2["reused_layers"])
            layers = client.get("/api/v1/layers").json()["layers"]
            common_info = next(l for l in layers if l["digest"] == common[0])
            check("shared layer referenced by both image versions (one physical file)",
                  {v.split("@", 1)[0] for v in common_info["referenced_by"]} == {"demo-app"}
                  and len(common_info["referenced_by"]) == 2,
                  common_info)
            usage = client.get("/api/v1/usage").json()
            check("store holds exactly 3 distinct layer files for v1+v2",
                  usage["layer_file_count"] == 3, usage)
            check("committed bytes equal sum of physical layer sizes",
                  usage["committed_layer_bytes"] == sum(l["size_bytes"] for l in layers))

            # ---- global lock + pod ops during pull --------------------
            r = client.post("/api/v1/images/pull",
                            json={"image": "demo-slow:v1", "throttle_bps": 131072})
            check("throttled slow pull accepted", r.status_code == 202, r.text)
            slow_id = r.json()["job"]["id"]
            time.sleep(0.5)  # let the task start
            r = client.post("/api/v1/images/pull", json={"image": "demo-app:v1"})
            body = r.json()
            check("concurrent pull -> 409 with active job id",
                  r.status_code == 409
                  and body["error"]["code"] == "PULL_IN_PROGRESS"
                  and body["error"]["active_job_id"] == slow_id,
                  (r.status_code, body))
            r = client.get("/api/v1/pulls")
            check("pulls list reports active job", r.json()["active_job_id"] == slow_id)

            r = client.post("/api/v1/pods", json={"name": "web-2", "image": "demo-app:v1"})
            check("pod web-2 started during slow pull", r.status_code == 201, (r.status_code, r.text))
            r = client.post("/api/v1/pods/web-1/stop")
            check("stop web-1 during pull", r.status_code == 200 and r.json()["state"] == "stopped")
            r = client.post("/api/v1/pods/web-1/start")
            check("start web-1 during pull", r.status_code == 200 and r.json()["state"] == "running")
            # The throttled source delays ~0.5s before the first 64KiB chunk;
            # poll until staging bytes are observable (the pull itself takes
            # ~8s, so this is a bounded wait, not a race against completion).
            mid = None
            for _ in range(60):
                mid = client.get("/api/v1/usage").json()
                if mid["staging_bytes"] > 0:
                    break
                time.sleep(0.1)
            check("staging bytes counted in shared usage",
                  mid is not None and mid["staging_bytes"] > 0, mid)
            check("usage = committed + staging",
                  mid is not None
                  and mid["used_bytes"] == mid["committed_layer_bytes"] + mid["staging_bytes"],
                  mid)

            jslow = wait_job(client, slow_id, timeout=60)
            check("slow pull completes", jslow["status"] == "succeeded", jslow.get("error"))
            r = client.get("/api/v1/pods")
            check("pods remain after pull", r.json()["count"] == 2, r.json())

            # ---- interrupted transfer + rollback ----------------------
            client.post("/api/v1/admin/reset")
            usage0 = client.get("/api/v1/usage").json()
            check("fresh reset gives zero usage", usage0["used_bytes"] == 0, usage0)

            jbad = pull(client, "demo-broken:v1",
                        fault="abort-midstream", fault_after_bytes=16384)
            check("fault pull failed", jbad["status"] == "failed", jbad)
            check("failure code is interruption/digest class",
                  jbad["error"]["code"] in {"DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH", "SOURCE_ERROR"},
                  jbad.get("error"))
            usage1 = client.get("/api/v1/usage").json()
            check("failed pull left zero layer/staging bytes",
                  usage1["used_bytes"] == 0, usage1)
            images = client.get("/api/v1/images").json()["images"]
            check("failed image absent from available list",
                  all(i["reference"] != "demo-broken:v1" for i in images), images)
            r = client.post("/api/v1/pods", json={"image": "demo-broken:v1"})
            check("pod on failed image -> 409",
                  r.status_code == 409 and r.json()["error"]["code"] == "IMAGE_NOT_AVAILABLE",
                  (r.status_code, r.text))
            parts = list(data_dir.rglob("*.part"))
            check("no .part staging files remain on disk", parts == [], parts)

            jretry = pull(client, "demo-broken:v1")
            check("clean retry of broken fixture succeeds", jretry["status"] == "succeeded",
                  jretry.get("error"))
            r = client.post("/api/v1/pods", json={"name": "bp", "image": "demo-broken:v1"})
            check("pod on retried image starts", r.status_code == 201, (r.status_code, r.text))
            r = client.delete("/api/v1/pods/bp")
            check("delete pod ok", r.status_code == 200)

            # ---- quota eviction scenario ------------------------------
            client.post("/api/v1/admin/reset")
            check("eviction: v1", pull(client, "demo-app:v1")["status"] == "succeeded")
            r = client.post("/api/v1/pods", json={"name": "keeper", "image": "demo-app:v1"})
            check("keeper pod pinned", r.status_code == 201, r.text)
            check("eviction: v2", pull(client, "demo-app:v2")["status"] == "succeeded")
            check("eviction: extra", pull(client, "demo-extra:v1")["status"] == "succeeded")
            jbig = pull(client, "demo-big:v1")
            check("big pull succeeds", jbig["status"] == "succeeded", jbig.get("error"))
            evicted = [e["reference"] for e in jbig.get("evictions", [])]
            check("eviction report is exactly [demo-app:v2]", evicted == ["demo-app:v2"], evicted)
            images = client.get("/api/v1/images").json()["images"]
            refs = {i["reference"] for i in images}
            check("remaining images are v1/extra/big",
                  refs == {"demo-app:v1", "demo-extra:v1", "demo-big:v1"}, refs)
            layers = client.get("/api/v1/layers").json()["layers"]
            m_v2 = client.get("/v2/demo-app/manifests/v2").json()
            app2_digest = m_v2["layers"][1]["digest"]
            base_digest = m1["layers"][0]["digest"]
            check("v2-exclusive layer file removed",
                  all(l["digest"] != app2_digest for l in layers), app2_digest)
            base_info = next(l for l in layers if l["digest"] == base_digest)
            check("shared base retained, referenced only by pinned v1 version",
                  len(base_info["referenced_by"]) == 1
                  and base_info["referenced_by"][0].startswith("demo-app@"),
                  base_info)
            usage = client.get("/api/v1/usage").json()
            check("usage within 4 MiB quota", usage["used_bytes"] <= QUOTA, usage)
            r = client.get("/api/v1/pods/keeper")
            check("keeper pod still running",
                  r.status_code == 200 and r.json()["state"] == "running", r.text)
            r = client.post("/api/v1/pods", json={"image": "demo-app:v2"})
            check("pod on evicted v2 -> 409", r.status_code == 409, (r.status_code, r.text))

            # ---- reset-disabled path is enforced elsewhere; check 404 --
            r = client.get("/api/v1/pulls/nope")
            check("unknown job -> 404", r.status_code == 404, r.status_code)
            r = client.get("/api/v1/images/does-not-exist:v9")
            check("unknown image -> 404", r.status_code == 404, r.status_code)

            # ==== tag re-point: immutable pod version binding ============
            client.post("/api/v1/admin/reset")
            # Restore any earlier demo retag so the seed tags are canonical.
            restore_seed_tags(client, data_dir)
            check("re-point: pull demo-app:v1",
                  pull(client, "demo-app:v1")["status"] == "succeeded")
            seed = client.get("/api/v1/source").json()["seed"]["images"]
            digest_of = {
                img["reference"]: img["manifest_digest"] for img in seed
            }
            v1_digest = digest_of["demo-app:v1"]
            v2_digest = digest_of["demo-app:v2"]

            r = client.post("/api/v1/pods", json={"name": "pin-old", "image": "demo-app:v1"})
            check("pod pin-old created on v1 digest",
                  r.status_code == 201
                  and r.json()["manifest_digest"] == v1_digest
                  and r.json()["bound_image"]["version_key"].startswith("demo-app@"),
                  r.text)
            r = client.get("/api/v1/pods/pin-old")
            check("pod detail exposes the bound manifest summary",
                  r.json()["bound_image"]["manifest_digest"] == v1_digest
                  and r.json()["bound_image"]["still_cached"] is True,
                  r.json())

            # Re-point the upstream tag v1 at the v2 manifest, then re-pull.
            r = client.post("/api/v1/admin/registry/retag",
                            json={"repo": "demo-app", "source_ref": "v2",
                                  "target_tag": "v1"})
            check("upstream tag v1 re-pointed at v2 manifest",
                  r.status_code == 200 and r.json()["manifest_digest"] == v2_digest,
                  (r.status_code, r.text))
            r = client.get("/v2/demo-app/manifests/v1")
            check("registry now serves the v2 manifest under tag v1",
                  r.headers.get("docker-content-digest") == v2_digest)

            # During the (throttled) re-pull, tag-based pod creation must still
            # land on the previously cached v1 version.
            r = client.post("/api/v1/images/pull",
                            json={"image": "demo-app:v1", "throttle_bps": 131072})
            check("re-pull accepted", r.status_code == 202, r.text)
            repull_id = r.json()["job"]["id"]
            time.sleep(0.5)
            r = client.post("/api/v1/pods", json={"name": "mid-pull", "image": "demo-app:v1"})
            check("pod created mid-pull still binds the old v1 version",
                  r.status_code == 201 and r.json()["manifest_digest"] == v1_digest,
                  (r.status_code, r.text))
            repull = wait_job(client, repull_id, timeout=60)
            check("re-pull succeeds and reports previous->new digest handoff",
                  repull["status"] == "succeeded"
                  and repull["manifest_digest"] == v2_digest
                  and repull["previous_manifest_digest"] == v1_digest,
                  repull.get("error"))

            # Both versions coexist; tag pointer moved, old pod did not.
            images = client.get("/api/v1/images").json()
            demo_versions = [i for i in images["images"] if i["repo"] == "demo-app"
                             and i["tag"] == "v1"]
            check("two cached demo-app:v1 versions coexist",
                  len(demo_versions) == 2
                  and {i["manifest_digest"] for i in demo_versions} == {v1_digest, v2_digest},
                  images)
            current = [i for i in demo_versions if i["tag_current"]]
            check("exactly one version is the current tag target",
                  len(current) == 1 and current[0]["manifest_digest"] == v2_digest,
                  demo_versions)
            r = client.post("/api/v1/pods", json={"name": "pin-new", "image": "demo-app:v1"})
            check("new pod after handoff binds the new v2 version",
                  r.status_code == 201 and r.json()["manifest_digest"] == v2_digest, r.text)
            r = client.get("/api/v1/pods/pin-old")
            check("old pod keeps v1 after stop/start cycle",
                  r.json()["manifest_digest"] == v1_digest)
            client.post("/api/v1/pods/pin-old/stop")
            r = client.post("/api/v1/pods/pin-old/start")
            check("restarted old pod still runs v1 and is running",
                  r.json()["state"] == "running"
                  and r.json()["manifest_digest"] == v1_digest
                  and r.json()["bound_image"]["tag_pointer_current"] is False,
                  r.json())

            # A failed re-pull must leave the current cached version and the
            # tag pointer untouched.  First: the exact same manifest re-pull is
            # a zero-byte no-op (the fault never gets a chance to run).
            client.post("/api/v1/admin/registry/retag",
                        json={"repo": "demo-app", "source_ref": "v2", "target_tag": "v1"})
            bad = pull(client, "demo-app:v1",
                       fault="abort-midstream", fault_after_bytes=16384)
            check("duplicate-content pull short-circuits before faulting",
                  bad["status"] == "succeeded" and bad["already_cached"] is True, bad)

            # Then move the tag to a genuinely new, large manifest and make the
            # transfer fail: the tag must keep resolving to the old v2 version.
            pointer_before = client.get("/api/v1/images/demo-app:v1").json()["version_key"]
            big_digest = next(i["manifest_digest"] for i in seed
                              if i["reference"] == "demo-big:v1")
            r = client.post("/api/v1/admin/registry/retag",
                            json={"repo": "demo-app",
                                  "source_ref": big_digest,
                                  "target_tag": "v3"})
            check("demo-app:v3 now points at the big manifest",
                  r.status_code == 200 and r.json()["manifest_digest"] == big_digest,
                  (r.status_code, r.text))
            bad2 = pull(client, "demo-app:v3",
                        fault="abort-midstream", fault_after_bytes=16384)
            check("fresh-tag faulty pull failed and rolled back",
                  bad2["status"] == "failed"
                  and bad2["error"]["code"] in {
                      "DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH", "SOURCE_ERROR",
                      "INSUFFICIENT_SPACE"},
                  bad2)
            r = client.get("/api/v1/images/demo-app:v1")
            check("failed re-pull left the demo-app:v1 pointer/version intact",
                  r.status_code == 200 and r.json()["version_key"] == pointer_before,
                  r.text)
            r = client.get("/api/v1/pods/pin-old")
            check("old pod unaffected by the failed pull",
                  r.status_code == 200 and r.json()["manifest_digest"] == v1_digest)

            # ---- restart persistence on the same data volume -------------
            print("[selftest] restarting uvicorn with the same DATA_DIR ...", flush=True)
            proc.terminate()
            proc.wait(timeout=15)
            log_handle.close()
            log_handle = open(log_path, "ab")  # noqa: SIM115
            proc = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "app.main:app",
                 "--host", "127.0.0.1", "--port", str(port)],
                cwd=str(REPO_ROOT), env=env, stdout=log_handle,
                stderr=subprocess.STDOUT,
            )
            with httpx.Client(base_url=base_url, timeout=30.0) as client2:
                self_healthy = wait_health(client2)
                check("server healthy after restart on the same volume", self_healthy)
                if self_healthy:
                    r = client2.get("/api/v1/pods/pin-old")
                    check("restart: old pod still bound to v1 digest",
                          r.status_code == 200
                          and r.json()["manifest_digest"] == v1_digest
                          and r.json()["bound_image"]["still_cached"] is True,
                          r.text)
                    r = client2.post("/api/v1/pods/pin-old/stop")
                    check("restart: pod stop works", r.status_code == 200)
                    r = client2.post("/api/v1/pods/pin-old/start")
                    check("restart: pod start keeps the bound v1 version",
                          r.status_code == 200
                          and r.json()["manifest_digest"] == v1_digest, r.text)
                    r = client2.get("/api/v1/pods/pin-new")
                    check("restart: newer pod still bound to v2 digest",
                          r.status_code == 200
                          and r.json()["manifest_digest"] == v2_digest, r.text)
                    imgs = client2.get("/api/v1/images").json()
                    digests = {i["manifest_digest"] for i in imgs["images"]}
                    check("restart: both cached versions survive",
                          {v1_digest, v2_digest} <= digests, digests)
                    r = client2.get("/api/v1/usage")
                    check("restart: quota accounting intact",
                          r.json()["used_bytes"] <= r.json()["quota_bytes"], r.json())
                    # Restore canonical seed tags so the narrated demo is clean.
                    restore_seed_tags(client2, data_dir)

            print(f"\n[selftest] HTTP checks: {checks - len(failures)}/{checks} passed")

        # ---- run the narrated demo against the same live server --------
        print("\n[selftest] running scripts/demo.py against the live server ...\n",
              flush=True)
        demo_env = {**os.environ, "BASE_URL": base_url}
        demo_proc = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts" / "demo.py")],
            cwd=str(REPO_ROOT),
            env=demo_env,
            check=False,  # return code is asserted below
        )
        demo_ok = demo_proc.returncode == 0
        check("scripts/demo.py end-to-end scenario", demo_ok,
              f"exit={demo_proc.returncode}")

    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        log_handle.close()

    print(f"\n[selftest] artifacts in {run_dir}")
    if failures:
        print(f"[selftest] {len(failures)} FAILURE(S):")
        for name in failures:
            print(f"  - {name}")
        print(f"[selftest] uvicorn log: {log_path}")
        return 1
    print("[selftest] ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
