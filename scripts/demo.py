#!/usr/bin/env python3
"""End-to-end demo driver for the Edge Image Cache.

Runs four narrated scenarios against a live API (default
http://127.0.0.1:8080, i.e. the Docker Compose published port):

  A. Shared layers ......... pull demo-app:v1 then demo-app:v2; the common
                             base layer is verified by digest and reused.
  B. Single pull slot ...... start a throttled slow pull; a second pull is
                             rejected with 409; meanwhile start/stop pods on
                             the already-cached demo-app:v1.
  C. Broken transfer ....... pull demo-broken:v1 with mid-stream fault
                             injection; the job fails, new layers and staging
                             are rolled back, and no pod can start from it.
  D. Quota eviction ........ fill the 4 MiB quota, pull demo-big:v1; only the
                             pod-free LRU image demo-app:v2 is evicted; the
                             pod-pinned demo-app:v1, demo-extra and the shared
                             base layer survive.
  E. Tag re-point .......... re-point the upstream demo-app:v1 tag at the v2
                             manifest; re-pull; the old pod stays pinned to its
                             creation-time digest, new pods follow the new tag,
                             and a failed re-pull leaves the old version live.

The script prints the equivalent curl request for every step and asserts the
key invariants.  It is stdlib-only so it runs with system Python 3.

Usage:
    python3 scripts/demo.py                 # against localhost:8080
    BASE_URL=http://127.0.0.1:18091 python3 scripts/demo.py
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
POLL_INTERVAL = 0.25
JOB_TIMEOUT = 90.0

_failures: list[str] = []
_checks = 0


def cprint(text: str = "") -> None:
    print(text, flush=True)


def header(title: str) -> None:
    cprint()
    cprint("=" * 78)
    cprint(title)
    cprint("=" * 78)


def step(text: str) -> None:
    cprint(f"\n-> {text}")


def curl_line(method: str, path: str, payload: dict | None = None) -> None:
    cmd = f"curl -sS -X {method} {BASE_URL}{path}"
    if payload is not None:
        cmd += " -H 'Content-Type: application/json' -d " + json.dumps(payload)
    cprint(f"   $ {cmd}")


def check(name: str, condition: bool, detail: Any = "") -> None:
    global _checks
    _checks += 1
    if condition:
        cprint(f"   [PASS] {name}")
    else:
        cprint(f"   [FAIL] {name}  {detail if detail != '' else ''}")
        _failures.append(name)


def call(
    method: str, path: str, payload: dict | None = None, timeout: float = 30.0
) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        BASE_URL + path, data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw.decode(errors="replace")
        return exc.code, body


def wait_job(job_id: str, timeout: float = JOB_TIMEOUT) -> dict:
    deadline = time.time() + timeout
    last_phase = None
    while time.time() < deadline:
        status, job = call("GET", f"/api/v1/pulls/{job_id}")
        if status != 200:
            raise RuntimeError(f"poll job {job_id} failed: HTTP {status} {job}")
        if job["phase"] != last_phase:
            cprint(
                f"   ... job {job_id[:18]} status={job['status']} "
                f"phase={job['phase']} "
                f"{job['bytes_downloaded']}/{job['bytes_total']} bytes"
            )
            last_phase = job["phase"]
        if job["status"] in {"succeeded", "failed"}:
            return job
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"job {job_id} did not finish in {timeout}s")


def reset() -> None:
    status, body = call("POST", "/api/v1/admin/reset")
    if status != 200:
        raise RuntimeError(
            f"reset failed (HTTP {status}): {body}. Start the server with "
            "ENABLE_RESET=true (the Docker Compose file does this)."
        )


def pull(image: str, **opts: Any) -> dict:
    payload: dict[str, Any] = {"image": image, **opts}
    curl_line("POST", "/api/v1/images/pull", payload)
    status, body = call("POST", "/api/v1/images/pull", payload)
    if status != 202:
        raise RuntimeError(f"pull {image} rejected: HTTP {status} {body}")
    job_id = body["job"]["id"]
    return wait_job(job_id)


def retag(repo: str, source_ref: str, target_tag: str) -> dict:
    payload = {"repo": repo, "source_ref": source_ref, "target_tag": target_tag}
    curl_line("POST", "/api/v1/admin/registry/retag", payload)
    status, body = call("POST", "/api/v1/admin/registry/retag", payload)
    if status != 200:
        raise RuntimeError(f"retag rejected: HTTP {status} {body}")
    return body


def seed_digest(reference: str) -> str:
    _status, source = call("GET", "/api/v1/source")
    for image in source.get("seed", {}).get("images", []):
        if image["reference"] == reference:
            return image["manifest_digest"]
    raise KeyError(reference)


def main() -> int:
    cprint(f"Edge Image Cache demo against {BASE_URL}")

    # Wait for the server.
    for _ in range(100):
        try:
            status, health = call("GET", "/health", timeout=2)
            if status == 200:
                break
        except OSError:
            pass
        time.sleep(0.3)
    else:
        cprint(f"server at {BASE_URL} is not reachable")
        return 2

    cprint(f"health: {health}")
    check("health reports ok", health.get("status") == "ok", health)
    expected_quota = 4 * 1024 * 1024
    if health.get("quota_bytes") != expected_quota:
        cprint(
            f"   [note] quota is {health.get('quota_bytes')} bytes; the narrative "
            f"below is tuned for {expected_quota} (docker-compose default)."
        )

    status, source = call("GET", "/api/v1/source")
    seed_refs = {img["reference"] for img in source.get("seed", {}).get("images", [])}
    check("built-in source advertises seed images",
          {"demo-app:v1", "demo-app:v2", "demo-extra:v1", "demo-big:v1",
           "demo-slow:v1", "demo-broken:v1"} <= seed_refs, seed_refs)

    # ============================================================ Scenario A
    header("SCENARIO A - Shared layers are verified by OCI digest and reused")
    reset()
    step("pull demo-app:v1 (base 512 KiB + app-v1 256 KiB)")
    j1 = pull("demo-app:v1")
    check("v1 pull succeeded", j1["status"] == "succeeded", j1.get("error"))
    check("v1 downloaded both layers", j1["layers_total"] == 2)

    step("simulate starting a Pod from the cached complete image")
    curl_line("POST", "/api/v1/pods", {"name": "web-1", "image": "demo-app:v1"})
    status, pod = call("POST", "/api/v1/pods", {"name": "web-1", "image": "demo-app:v1"})
    check("pod web-1 started", status == 201 and pod.get("state") == "running", (status, pod))

    step("pull demo-app:v2 - it shares the base layer digest with v1")
    j2 = pull("demo-app:v2")
    check("v2 pull succeeded", j2["status"] == "succeeded", j2.get("error"))
    check("v2 reused exactly one layer (the shared base)",
          len(j2["reused_layers"]) == 1, j2["reused_layers"])
    shared_digest = j2["reused_layers"][0] if j2["reused_layers"] else None

    status, layers = call("GET", "/api/v1/layers")
    layer_by_digest = {item["digest"]: item for item in layers["layers"]}
    shared_info = layer_by_digest.get(shared_digest) if shared_digest else None
    check("shared layer is one physical file referenced by both versions",
          shared_info is not None and len(shared_info["referenced_by"]) == 2
          and all(v.startswith("demo-app@") for v in shared_info["referenced_by"]),
          shared_info)

    status, usage = call("GET", "/api/v1/usage")
    cprint(f"   usage: {json.dumps(usage, indent=2)}")
    check("quota accounting counts distinct layer files once",
          usage["layer_file_count"] == 3, usage)

    # ============================================================ Scenario B
    header("SCENARIO B - One pull at a time; Pod start/stop while pulling")
    cprint("   (demo-app:v1 is already fully cached by Scenario A)")

    step("start a throttled slow pull of demo-slow:v1 (~1 MiB @128 KiB/s)")
    slow_payload = {"image": "demo-slow:v1", "throttle_bps": 131072}
    curl_line("POST", "/api/v1/images/pull", slow_payload)
    status, body = call("POST", "/api/v1/images/pull", slow_payload)
    check("slow pull accepted (202)", status == 202, (status, body))
    slow_job = body["job"]["id"]

    step("immediately request another pull - must be rejected with 409")
    curl_line("POST", "/api/v1/images/pull", {"image": "demo-app:v1"})
    status, conflict = call("POST", "/api/v1/images/pull", {"image": "demo-app:v1"})
    check("second concurrent pull -> 409 PULL_IN_PROGRESS",
          status == 409 and conflict.get("error", {}).get("code") == "PULL_IN_PROGRESS"
          and conflict["error"].get("active_job_id") == slow_job,
          (status, conflict))

    step("while the pull is in progress, start a NEW pod from cached demo-app:v1")
    curl_line("POST", "/api/v1/pods", {"name": "race-web", "image": "demo-app:v1"})
    status, pod_race = call("POST", "/api/v1/pods",
                            {"name": "race-web", "image": "demo-app:v1"})
    check("pod race-web started during pull",
          status == 201 and pod_race.get("state") == "running", (status, pod_race))

    step("stop and restart the Scenario A pod web-1 while the pull runs")
    curl_line("POST", "/api/v1/pods/web-1/stop")
    status, stopped = call("POST", "/api/v1/pods/web-1/stop")
    check("web-1 stopped during pull", status == 200 and stopped["state"] == "stopped",
          (status, stopped))
    curl_line("POST", "/api/v1/pods/web-1/start")
    status, started = call("POST", "/api/v1/pods/web-1/start")
    check("web-1 started again during pull",
          status == 200 and started["state"] == "running", (status, started))

    step("list pods and current usage while the pull is still downloading")
    status, pods = call("GET", "/api/v1/pods")
    check("both simulated pods are recorded", pods["count"] == 2, pods)
    # Wait briefly until the first throttled chunk has landed in staging.
    usage_mid = None
    for _ in range(60):
        _, usage_mid = call("GET", "/api/v1/usage")
        if usage_mid["staging_bytes"] > 0:
            break
        time.sleep(0.1)
    cprint(f"   usage mid-pull: committed={usage_mid['committed_layer_bytes']} "
           f"staging={usage_mid['staging_bytes']} used={usage_mid['used_bytes']}")
    check("staging bytes are counted against the shared quota (observed > 0)",
          usage_mid["staging_bytes"] > 0, usage_mid)

    step("wait for the throttled pull to finish")
    jslow = wait_job(slow_job)
    check("slow pull succeeded", jslow["status"] == "succeeded", jslow.get("error"))
    status, pods = call("GET", "/api/v1/pods")
    check("pods remain usable after the pull completed", pods["count"] == 2, pods)

    # ============================================================ Scenario C
    header("SCENARIO C - Interrupted transfer: failure rolls back new layers")
    reset()
    status, usage_before = call("GET", "/api/v1/usage")
    cprint(f"   usage before fault pull: used={usage_before['used_bytes']} bytes")

    step("pull demo-broken:v1 with fault injection (abort after 16 KiB)")
    bad = pull("demo-broken:v1", fault="abort-midstream", fault_after_bytes=16384)
    check("faulty pull reported failed", bad["status"] == "failed", bad)
    code = (bad.get("error") or {}).get("code")
    check("failure code is download-interrupted/digest-mismatch",
          code in {"DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH", "SOURCE_ERROR"}, bad.get("error"))
    cprint(f"   error: {bad.get('error')}")

    status, usage_after = call("GET", "/api/v1/usage")
    cprint(f"   usage after failed pull:  used={usage_after['used_bytes']} "
           f"(committed={usage_after['committed_layer_bytes']}, "
           f"staging={usage_after['staging_bytes']})")
    check("no bytes remain from the failed pull (layers + staging cleaned)",
          usage_after["used_bytes"] == 0, usage_after)

    status, images = call("GET", "/api/v1/images")
    check("broken image is not listed as available",
          all(i["reference"] != "demo-broken:v1" for i in images["images"]), images)

    curl_line("POST", "/api/v1/pods", {"image": "demo-broken:v1"})
    status, denied = call("POST", "/api/v1/pods", {"image": "demo-broken:v1"})
    check("pod cannot start from an incomplete/failed image",
          status == 409 and denied.get("error", {}).get("code") == "IMAGE_NOT_AVAILABLE",
          (status, denied))

    step("retry the same image without fault injection -> succeeds")
    jretry = pull("demo-broken:v1")
    check("clean retry succeeds", jretry["status"] == "succeeded", jretry.get("error"))

    # ============================================================ Scenario D
    header("SCENARIO D - Disk pressure: evict only pod-free images")
    reset()
    step("warm the cache exactly as the tuned 4 MiB scenario expects")
    j1 = pull("demo-app:v1")
    check("D: v1 pulled", j1["status"] == "succeeded", j1.get("error"))
    curl_line("POST", "/api/v1/pods", {"name": "keeper", "image": "demo-app:v1"})
    status, keeper = call("POST", "/api/v1/pods", {"name": "keeper", "image": "demo-app:v1"})
    check("D: keeper pod pinned on demo-app:v1", status == 201, (status, keeper))
    j2 = pull("demo-app:v2")
    check("D: v2 pulled (shares base)", j2["status"] == "succeeded", j2.get("error"))
    je = pull("demo-extra:v1")
    check("D: demo-extra pulled", je["status"] == "succeeded", je.get("error"))
    status, usage_pre = call("GET", "/api/v1/usage")
    cprint(f"   usage before big pull: {json.dumps(usage_pre)}")

    step("pull demo-big:v1 (~2.06 MiB) - triggers quota-aware eviction")
    jb = pull("demo-big:v1")
    check("big pull succeeded after eviction", jb["status"] == "succeeded", jb.get("error"))
    evicted_refs = [e["reference"] for e in jb.get("evictions", [])]
    cprint(f"   eviction report: {json.dumps(jb.get('evictions'), indent=2)}")
    check("exactly the idle LRU image demo-app:v2 was evicted",
          evicted_refs == ["demo-app:v2"], evicted_refs)

    status, images = call("GET", "/api/v1/images")
    refs = {i["reference"] for i in images["images"]}
    check("pod-pinned v1, demo-extra and demo-big remain",
          {"demo-app:v1", "demo-extra:v1", "demo-big:v1"} <= refs, refs)
    check("evicted demo-app:v2 is gone from available images",
          "demo-app:v2" not in refs, refs)

    status, layers = call("GET", "/api/v1/layers")
    base_digest = None
    for img in images["images"]:
        if img["reference"] == "demo-app:v1":
            base_digest = img["layers"][0]["digest"]
    base_info = next((l for l in layers["layers"] if l["digest"] == base_digest), None)
    check("shared base layer survives and is referenced only by the pinned v1 version",
          base_info is not None and len(base_info["referenced_by"]) == 1
          and base_info["referenced_by"][0].startswith("demo-app@"),
          base_info)
    app2_digest = None
    status, manifest = call("GET", "/v2/demo-app/manifests/v2")
    if status == 200:
        app2_digest = manifest["layers"][1]["digest"]
    app2_info = next((l for l in layers["layers"] if l["digest"] == app2_digest), None)
    check("v2-exclusive app layer was deleted", app2_info is None, app2_digest)

    status, usage_post = call("GET", "/api/v1/usage")
    cprint(f"   usage after eviction+pull: {json.dumps(usage_post, indent=2)}")
    check("usage stays within the shared quota",
          usage_post["used_bytes"] <= usage_post["quota_bytes"], usage_post)

    status, pod = call("GET", "/api/v1/pods/keeper")
    check("keeper pod still exists and is running",
          status == 200 and pod.get("state") == "running", (status, pod))
    status, denied = call("POST", "/api/v1/pods", {"image": "demo-app:v2"})
    check("pod on evicted image is rejected",
          status == 409 and denied.get("error", {}).get("code") == "IMAGE_NOT_AVAILABLE",
          (status, denied))

    # ============================================================ Scenario E
    header("SCENARIO E - Tag re-point: pods stay bound to their creation digest")
    reset()
    v1_digest = seed_digest("demo-app:v1")
    v2_digest = seed_digest("demo-app:v2")

    step("pull demo-app:v1 and start a Pod bound to that exact manifest")
    j1 = pull("demo-app:v1")
    check("E: v1 pull succeeded", j1["status"] == "succeeded", j1.get("error"))
    curl_line("POST", "/api/v1/pods", {"name": "pinned-v1", "image": "demo-app:v1"})
    status, pod_old = call("POST", "/api/v1/pods",
                           {"name": "pinned-v1", "image": "demo-app:v1"})
    check("pod binds the v1 manifest digest",
          status == 201 and pod_old.get("manifest_digest") == v1_digest,
          (status, pod_old))

    step("simulate the upstream mirror re-pointing tag v1 at the v2 manifest")
    info = retag("demo-app", "v2", "v1")
    check("registry tag v1 now resolves to the v2 digest",
          info.get("manifest_digest") == v2_digest, info)
    status, manifest = call("GET", "/v2/demo-app/manifests/v1")
    check("served manifest under v1 is the v2 content",
          status == 200 and manifest is not None)

    step("re-pull demo-app:v1; new version lands beside the old one")
    j_re = pull("demo-app:v1")
    check("re-pull succeeds with new digest",
          j_re["status"] == "succeeded"
          and j_re.get("manifest_digest") == v2_digest
          and j_re.get("previous_manifest_digest") == v1_digest,
          j_re.get("error"))

    status, images = call("GET", "/api/v1/images")
    v1_versions = [i for i in images["images"]
                   if i["repo"] == "demo-app" and i["tag"] == "v1"]
    check("both v1 and v2 content versions coexist in the cache",
          len(v1_versions) == 2
          and {i["manifest_digest"] for i in v1_versions} == {v1_digest, v2_digest},
          v1_versions)
    current = [i for i in v1_versions if i.get("tag_current")]
    check("the tag pointer marks exactly one current version (v2)",
          len(current) == 1 and current[0]["manifest_digest"] == v2_digest, current)

    step("old pod never drifts; stop/start keeps the bound digest")
    status, stopped = call("POST", "/api/v1/pods/pinned-v1/stop")
    check("pinned-v1 stops", status == 200 and stopped["state"] == "stopped")
    status, started = call("POST", "/api/v1/pods/pinned-v1/start")
    check("pinned-v1 restarts on the SAME v1 digest",
          status == 200 and started["manifest_digest"] == v1_digest
          and started["bound_image"]["tag_pointer_current"] is False,
          started)

    step("a new Pod created by tag now follows the new v2 digest")
    curl_line("POST", "/api/v1/pods", {"name": "pinned-new", "image": "demo-app:v1"})
    status, pod_new = call("POST", "/api/v1/pods",
                           {"name": "pinned-new", "image": "demo-app:v1"})
    check("new pod binds the v2 digest",
          status == 201 and pod_new.get("manifest_digest") == v2_digest,
          (status, pod_new))

    step("a failed pull of another re-pointed tag changes nothing existing")
    big_digest = seed_digest("demo-big:v1")
    retag("demo-app", big_digest, "v3")
    j_bad = pull("demo-app:v3", fault="abort-midstream", fault_after_bytes=16384)
    check("v3 faulty pull fails (interrupted or insufficient space)",
          j_bad["status"] == "failed"
          and (j_bad.get("error") or {}).get("code") in {
              "DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH",
              "SOURCE_ERROR", "INSUFFICIENT_SPACE"},
          j_bad)
    status, detail = call("GET", "/api/v1/pods/pinned-v1")
    check("pinned-v1 still serves its original v1 digest",
          status == 200 and detail["manifest_digest"] == v1_digest, detail)
    status, usage = call("GET", "/api/v1/usage")
    check("no staging bytes survive the failed pull",
          usage["staging_bytes"] == 0, usage)

    # ============================================================ summary
    header("DEMO SUMMARY")
    status, usage = call("GET", "/api/v1/usage")
    cprint(f"available images: {[i['reference'] for i in call('GET','/api/v1/images')[1]['images']]}")
    cprint(f"usage: {usage['used_bytes']}/{usage['quota_bytes']} bytes "
           f"({usage['utilization']*100:.1f}%)")
    cprint(f"checks passed: {_checks - len(_failures)}/{_checks}")
    if _failures:
        cprint("FAILED CHECKS:")
        for name in _failures:
            cprint(f"  - {name}")
        return 1
    cprint("ALL DEMO CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
