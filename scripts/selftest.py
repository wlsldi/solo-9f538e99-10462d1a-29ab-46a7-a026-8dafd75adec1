#!/usr/bin/env python3
"""End-to-end self-test for the CPU whole-core scheduler.

Stdlib only (urllib), so it runs with the system Python or the project venv
against a server started natively (uvicorn) or via Docker Compose.

Usage:
    python3 scripts/selftest.py --base-url http://127.0.0.1:8000 \
        [--cancel-iterations 2] [--report /tmp/selftest_report.json]

Checks:
  0. /health and /docs + /openapi.json reachable.
  1. Concurrent jobs get disjoint, complete whole cores of one NUMA node and
     both report positive ops/s.
  2. Overcommit queueing: a job that cannot fit waits; after the holder
     releases cores (child reaped), the queued job starts and succeeds;
     core counts return to full.
  3. A request exceeding eligible whole-core capacity is rejected with a
     failure reason (dispatch refusal).
  4. Cancellation during startup (use JOB_STARTUP_GATE_DELAY_MS>0 on the
     server for a deterministic gate race) ends the job as cancelled, all
     cores are released, no benchmark worker remains, and a probe job can
     immediately use the freed core.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

TERMINAL = {"succeeded", "cancelled", "failed"}


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 30.0):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                try:
                    return resp.status, json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    return resp.status, raw
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                return exc.code, json.loads(raw)
            except json.JSONDecodeError:
                return exc.code, {"detail": raw}
        except Exception as exc:  # connection errors etc.
            return 0, {"_connection_error": repr(exc)}

    def wait_health(self, deadline_s: float = 40.0) -> dict:
        t0 = time.time()
        last = None
        while time.time() - t0 < deadline_s:
            status, body = self.request("GET", "/health", timeout=3)
            if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
                return body
            last = (status, body)
            time.sleep(0.25)
        raise RuntimeError(f"health check failed after {deadline_s}s: {last}")

    def wait_terminal(self, job_id: str, timeout: float = 90.0,
                      interval: float = 0.1) -> dict:
        t0 = time.time()
        job = {}
        while time.time() - t0 < timeout:
            status, job = self.request("GET", f"/jobs/{job_id}")
            if status != 200:
                raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {job}")
            if job["state"] in TERMINAL:
                return job
            time.sleep(interval)
        return job  # last state; callers assert on terminal state

    def wait_settled(self, job_id: str, timeout: float = 30.0) -> dict:
        """Wait until terminal AND the runner's reap/release events are logged."""
        t0 = time.time()
        job = {}
        while time.time() - t0 < timeout:
            status, job = self.request("GET", f"/jobs/{job_id}")
            if status != 200:
                raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {job}")
            events = event_order(job)
            if job["state"] in TERMINAL and "cores_released" in events:
                return job
            time.sleep(0.05)
        return job  # last state; assertions surface the missing settlement


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        flag = "PASS" if ok else "FAIL"
        print(f"[{flag}] {name}" + (f" — {detail}" if detail else ""))
        return ok

    def summary(self) -> tuple[int, int]:
        passed = sum(1 for c in self.checks if c["ok"])
        return passed, len(self.checks) - passed


def topology_maps(topo: dict):
    core_map: dict[tuple, set[int]] = {}
    node_eligible: dict[int, int] = {}
    for node in topo["nodes"]:
        node_eligible[node["numa_node"]] = node["eligible_whole_cores"]
        for core in node["cores"]:
            key = (core["numa_node"], core["package_id"], core["core_id"])
            core_map[key] = set(core["logical_cpus"])
    return core_map, node_eligible


def event_ts(job: dict, event_name: str) -> float | None:
    for ev in job.get("events", []):
        if ev["event"] == event_name:
            return ev["ts"]
    return None


def event_order(job: dict) -> list[str]:
    return [ev["event"] for ev in job.get("events", [])]


def check_api_surface(client: Client, rep: Report) -> None:
    print("\n== 0. OpenAPI / 健康检查 / 404 ==")
    status, spec = client.request("GET", "/openapi.json", timeout=10)
    paths = set(spec.get("paths", {}).keys()) if isinstance(spec, dict) else set()
    required = {"/jobs", "/jobs/{job_id}", "/jobs/{job_id}/cancel",
                "/api/jobs", "/api/jobs/{job_id}", "/api/jobs/{job_id}/cancel",
                "/api/topology", "/health"}
    missing = required - paths
    rep.check("OpenAPI 包含提交/查询/取消/拓扑路由（含 /api 别名）",
              status == 200 and not missing,
              f"status={status}, missing={sorted(missing)}")
    status, body = client.request("GET", "/health", timeout=5)
    rep.check("/health 正常", status == 200 and body.get("status") == "ok",
              json.dumps(body, ensure_ascii=False))
    status, _ = client.request("GET", "/jobs/does-not-exist-xyz", timeout=5)
    rep.check("未知作业返回 404", status == 404, f"status={status}")


def check_docs_html(client: Client, rep: Report) -> None:
    """Raw fetch because /docs is HTML; also verify vendored Swagger assets."""
    try:
        with urllib.request.urlopen(client.base + "/docs", timeout=10) as resp:
            html = resp.read().decode("utf-8", errors="replace")
            ok = resp.status == 200 and "swagger" in html.lower()
            local_asset = "/static/swagger/swagger-ui-bundle.js" in html
            cdn_asset = "cdn.jsdelivr.net" in html
            rep.check("GET /docs 返回 200 且为 Swagger 页面", ok, f"bytes={len(html)}")
            rep.check("/docs 引用本地 vendored Swagger 资源（离线可用）",
                      local_asset and not cdn_asset,
                      f"local_ref={local_asset} cdn_ref={cdn_asset}")
        with urllib.request.urlopen(
            client.base + "/static/swagger/swagger-ui-bundle.js", timeout=15
        ) as resp:
            blob = resp.read()
            rep.check("本地 swagger-ui-bundle.js 可下载且体积正常",
                      resp.status == 200 and len(blob) > 500_000,
                      f"status={resp.status} bytes={len(blob)} ctype={resp.headers.get('content-type')}")
        with urllib.request.urlopen(
            client.base + "/static/swagger/swagger-ui.css", timeout=15
        ) as resp:
            blob = resp.read()
            rep.check("本地 swagger-ui.css 可下载",
                      resp.status == 200 and len(blob) > 50_000,
                      f"status={resp.status} bytes={len(blob)}")
    except Exception as exc:
        rep.check("GET /docs / 静态资源", False, repr(exc))


def validate_job_allocation(job: dict, core_map: dict, affinity: set[int],
                            online: set[int], rep: Report, label: str) -> None:
    rep.check(f"{label}: 作业终态 succeeded", job["state"] == "succeeded",
              f"state={job['state']} reason={job.get('failure_reason')}")
    rep.check(f"{label}: ops_per_second 为正数",
              isinstance(job.get("ops_per_second"), (int, float)) and job["ops_per_second"] > 0,
              f"ops/s={job.get('ops_per_second')}, total={job.get('total_operations')}, "
              f"elapsed={job.get('elapsed_seconds')}")
    allocated = job.get("allocated_cores") or []
    bound = job.get("bound_cpus") or []
    rep.check(f"{label}: 分配核数 == 请求 {job['physical_cores']}",
              len(allocated) == job["physical_cores"],
              f"allocated={len(allocated)} requested={job['physical_cores']}")
    expected_cpus: set[int] = set()
    same_node = {c["numa_node"] for c in allocated}
    for core in allocated:
        key = (core["numa_node"], core["package_id"], core["core_id"])
        siblings = core_map.get(key)
        rep.check(
            f"{label}: 核 {key} 上报逻辑CPU与拓扑兄弟线程一致",
            siblings is not None and set(core["logical_cpus"]) == siblings,
            f"reported={core['logical_cpus']} topo={sorted(siblings) if siblings else None}",
        )
        expected_cpus.update(core["logical_cpus"])
    rep.check(f"{label}: 只使用同一个 NUMA 节点", len(same_node) == 1,
              f"nodes={sorted(same_node)}")
    rep.check(f"{label}: bound_cpus 等于所分配整核的全部兄弟线程",
              sorted(bound) == sorted(expected_cpus),
              f"bound={bound} expected={sorted(expected_cpus)}")
    rep.check(f"{label}: 绑定 CPU 全部在线且在服务亲和掩码内",
              set(bound) <= online and set(bound) <= affinity,
              f"bound={bound}")


def test_concurrent(client: Client, topo: dict, core_map, affinity, online,
                     E: int, rep: Report) -> dict:
    print("\n== 1. 并发分核（两个作业同时跑，各领整核） ==")
    k = max(1, E // 2)  # 两个作业恰好/最多瓜分同一 NUMA 节点的可分配整核
    print(f"topology: eligible whole cores per node={ {n['numa_node']: n['eligible_whole_cores'] for n in topo['nodes']} }; "
          f"concurrent jobs request {k} core(s) each")
    bodies = [
        {"duration_seconds": 2.0, "physical_cores": k, "name": "conc-A"},
        {"duration_seconds": 2.0, "physical_cores": k, "name": "conc-B"},
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(client.request, "POST", "/jobs", b) for b in bodies]
        posted = [f.result(timeout=30) for f in futs]
    for status, body in posted:
        rep.check("并发提交返回 201", status == 201 and isinstance(body, dict) and "id" in body,
                  f"status={status} body={body if status != 201 else body.get('id')}")
    ids = [b["id"] for _s, b in posted]
    jobs = [client.wait_terminal(jid, timeout=120) for jid in ids]
    for label, job in zip(("A", "B"), jobs):
        validate_job_allocation(job, core_map, affinity, online, rep, f"并发作业{label}({job['id']})")
    a, b = jobs
    cpu_a, cpu_b = set(a.get("bound_cpus") or []), set(b.get("bound_cpus") or [])
    keys_a = {(c["numa_node"], c["package_id"], c["core_id"]) for c in a.get("allocated_cores", [])}
    keys_b = {(c["numa_node"], c["package_id"], c["core_id"]) for c in b.get("allocated_cores", [])}
    rep.check("并发两作业绑定的逻辑 CPU 集合互不相交", cpu_a.isdisjoint(cpu_b),
              f"A={sorted(cpu_a)} B={sorted(cpu_b)}")
    rep.check("并发两作业占用的物理整核互不相交", keys_a.isdisjoint(keys_b),
              f"A_cores={sorted(keys_a)} B_cores={sorted(keys_b)}")
    rep.check("两作业合计占用不超过可分配整核数",
              len(keys_a | keys_b) <= E, f"used={len(keys_a | keys_b)} E={E}")
    print(f"  >> A ops/s={a.get('ops_per_second')} total={a.get('total_operations')} "
          f"cpus={a.get('bound_cpus')}")
    print(f"  >> B ops/s={b.get('ops_per_second')} total={b.get('total_operations')} "
          f"cpus={b.get('bound_cpus')}")
    return {"ids": ids, "jobs": jobs, "k": k}


def test_queue(client: Client, E: int, rep: Report) -> None:
    print("\n== 2. 超售排队与释放后启动 ==")
    # Q1 takes EVERY eligible whole core of the best node for 1.5s.
    st, q1 = client.request("POST", "/jobs",
                             {"duration_seconds": 1.5, "physical_cores": E, "name": "queue-holder"})
    rep.check("提交占满整节点的 Q1 返回 201", st == 201, f"status={st}")
    q1_id = q1["id"]
    # Wait until Q1 actually holds the lease (state starting/running).
    t0 = time.time()
    while time.time() - t0 < 10:
        _s, j = client.request("GET", f"/jobs/{q1_id}")
        if j["state"] in ("starting", "running"):
            break
        time.sleep(0.02)
    else:
        rep.check("Q1 进入 starting/running", False, f"last={j['state']}")
    rep.check("Q1 已分配全部 E 个整核", len(j.get("allocated_cores") or []) == E,
              f"allocated={len(j.get('allocated_cores') or [])} E={E}")

    # Q2 needs just one core; no free whole core remains -> must queue.
    st, q2 = client.request("POST", "/jobs",
                            {"duration_seconds": 1.0, "physical_cores": 1, "name": "queue-waiter"})
    rep.check("提交 Q2 返回 201", st == 201, f"status={st}")
    q2_id = q2["id"]

    saw_queued = threading.Event()
    stop_sample = threading.Event()

    def sample_q2():
        while not stop_sample.is_set():
            _s, jj = client.request("GET", f"/jobs/{q2_id}", timeout=5)
            if jj.get("state") == "queued":
                saw_queued.set()
            if jj.get("state") in TERMINAL:
                return
            time.sleep(0.02)

    sampler = threading.Thread(target=sample_q2, daemon=True)
    sampler.start()

    q1_done = client.wait_terminal(q1_id, timeout=60)
    rep.check("Q1 正常 succeeded", q1_done["state"] == "succeeded",
              f"state={q1_done['state']} reason={q1_done.get('failure_reason')}")
    release_ts = event_ts(q1_done, "cores_released")
    reap_ts = event_ts(q1_done, "child_reaped")
    rep.check("Q1 先回收子进程再释放核（事件顺序 child_reaped < cores_released）",
              reap_ts is not None and release_ts is not None and reap_ts <= release_ts + 1e-6,
              f"reaped={reap_ts} released={release_ts}")

    q2_done = client.wait_terminal(q2_id, timeout=60)
    stop_sample.set()
    sampler.join(timeout=3)
    rep.check("Q2 曾处于 queued 等待", saw_queued.is_set(), "采样到 queued 状态")
    rep.check("Q2 在 Q1 释放核后启动并 succeeded", q2_done["state"] == "succeeded",
              f"state={q2_done['state']} reason={q2_done.get('failure_reason')}")
    alloc_ts = event_ts(q2_done, "cores_allocated")
    rep.check("Q2 分配时刻不早于 Q1 释放时刻（核未提前腾退）",
              alloc_ts is not None and release_ts is not None and alloc_ts + 1e-6 >= release_ts,
              f"Q2_allocated={alloc_ts} Q1_released={release_ts}")
    rep.check("Q2 绑定 1 个整核且 ops>0",
              len(q2_done.get("allocated_cores") or []) == 1 and q2_done.get("ops_per_second", 0) > 0,
              f"cores={len(q2_done.get('allocated_cores') or [])} ops/s={q2_done.get('ops_per_second')}")
    print(f"  >> Q1 cpus={q1_done.get('bound_cpus')} ops/s={q1_done.get('ops_per_second')}")
    print(f"  >> Q2 cpus={q2_done.get('bound_cpus')} ops/s={q2_done.get('ops_per_second')}")

    st, topo_after = client.request("GET", "/api/topology")
    free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
    rep.check("全部作业结束后空闲整核恢复为 E", free_total == E, f"free={free_total} E={E}")


def test_rejection(client: Client, E: int, rep: Report) -> None:
    print("\n== 3. 凑不齐整核 -> 拒绝派工并给出原因 ==")
    too_many = E + 1
    st, job = client.request("POST", "/jobs",
                             {"duration_seconds": 1.0, "physical_cores": too_many,
                              "name": "impossible"})
    rep.check(f"提交 {too_many} 核请求返回 201（作业级失败而非 422）", st == 201, f"status={st}")
    done = client.wait_terminal(job["id"], timeout=30)
    rep.check("超额作业终态为 failed", done["state"] == "failed", f"state={done['state']}")
    reason = done.get("failure_reason") or ""
    rep.check("失败原因说明无法在同一 NUMA 节点凑齐整核/掩码限制",
              bool(reason) and ("整核" in reason or "亲和" in reason or "NUMA" in reason),
              reason[:300])
    rep.check("被拒作业未绑定任何 CPU", not done.get("bound_cpus"), f"bound={done.get('bound_cpus')}")
    print(f"  >> failure_reason: {reason[:260]}")


def find_bench_workers() -> list[str]:
    try:
        out = subprocess.run(["pgrep", "-af", "app.bench_worker"],
                             capture_output=True, text=True, timeout=5)
        if out.returncode == 0:
            return [line for line in out.stdout.splitlines() if "selftest" not in line]
        return []
    except FileNotFoundError:
        return []  # pgrep unavailable; skip process-level check
    except Exception as exc:
        return [f"<pgrep error: {exc!r}>"]


def test_cancel_race(client: Client, E: int, iterations: int, rep: Report) -> None:
    print(f"\n== 4. 启动中取消竞态（{iterations} 轮）+ 腾核复用 ==")
    race_wins = 0
    for i in range(iterations):
        label = f"cancel#{i+1}"
        st, job = client.request("POST", "/jobs",
                                 {"duration_seconds": 30.0, "physical_cores": 1,
                                  "name": f"cancel-race-{i}"})
        rep.check(f"{label}: 提交返回 201", st == 201, f"status={st}")
        jid = job["id"]

        # Watch for the explicit startup window and issue the PRIMARY cancel
        # there, so the cancel response itself must be cancel_accepted=true
        # (the job is still active).  With JOB_STARTUP_GATE_DELAY_MS>0 the
        # post-bind/pre-gate window is wide and deterministic.
        pre_state = None
        t0 = time.time()
        cancel_resp = None
        while time.time() - t0 < 8:
            _s, cur = client.request("GET", f"/jobs/{jid}")
            pre_state = cur.get("state")
            if cur.get("state") in ("starting", "running"):
                cs, cancel_resp = client.request("POST", f"/jobs/{jid}/cancel")
                rep.check(f"{label}: 取消接口受理 (HTTP 200, cancel_accepted=true)",
                          cs == 200 and isinstance(cancel_resp, dict)
                          and cancel_resp.get("cancel_accepted") is True,
                          f"status={cs} resp={str(cancel_resp)[:220]}")
                break
            if cur.get("state") in TERMINAL:
                break
            time.sleep(0.005)

        # Idempotent repeat cancels must always answer 200.
        for _ in range(3):
            cs2, _ = client.request("POST", f"/jobs/{jid}/cancel", timeout=5)
            if cs2 != 200:
                rep.check(f"{label}: 重复取消返回 200", False, f"status={cs2}")
                break
        else:
            rep.check(f"{label}: 重复取消幂等返回 200", True)

        done = client.wait_settled(jid, timeout=25)
        events = event_order(done)
        won_gate = "cancel_before_gate" in events
        if won_gate:
            race_wins += 1
        rep.check(f"{label}: 作业终态 cancelled", done["state"] == "cancelled",
                  f"state={done['state']} events={events}")
        rep.check(f"{label}: 取消后未派发跑分（无 benchmark_finished/开闸）",
                  "benchmark_finished" not in events
                  and done.get("ops_per_second") is None,
                  f"events={events}")
        rep.check(f"{label}: 事件链包含 cancel_requested、child_reaped、cores_released",
                  all(name in events for name in
                      ("cancel_requested", "child_reaped", "cores_released")),
                  f"events={events}")
        ts_reap = event_ts(done, "child_reaped")
        ts_release = event_ts(done, "cores_released")
        rep.check(f"{label}: 先回收子进程再释放核",
                  ts_reap is not None and ts_release is not None
                  and ts_reap <= ts_release + 1e-6,
                  f"reaped={ts_reap} released={ts_release}")
        print(f"  >> {label} pre_cancel_state={pre_state} gate_race_won={won_gate} "
              f"events={events}")
        print(f"     reason: {done.get('failure_reason')}")

        # Cores must be fully released after reap.
        _s, topo_after = client.request("GET", "/api/topology")
        free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
        rep.check(f"{label}: 取消回收后空闲整核恢复为 E={E}", free_total == E,
                  f"free={free_total}")

        # Probe: a fresh 1-core job must start and finish on the freed core.
        st, probe = client.request("POST", "/jobs",
                                   {"duration_seconds": 1.0, "physical_cores": 1,
                                    "name": f"probe-after-cancel-{i}"})
        rep.check(f"{label}: 取消后探针作业提交 201", st == 201, f"status={st}")
        pdone = client.wait_terminal(probe["id"], timeout=45)
        rep.check(f"{label}: 探针作业 succeeded 且 ops>0（腾核可用）",
                  pdone["state"] == "succeeded" and (pdone.get("ops_per_second") or 0) > 0,
                  f"state={pdone['state']} ops/s={pdone.get('ops_per_second')} "
                  f"reason={pdone.get('failure_reason')} cpus={pdone.get('bound_cpus')}")
        print(f"  >> {label} probe cpus={pdone.get('bound_cpus')} "
              f"ops/s={pdone.get('ops_per_second')}")

    time.sleep(0.8)  # let process-group teardown settle
    leftovers = find_bench_workers()
    rep.check("系统中无残留 app.bench_worker 子进程", not leftovers,
              f"leftovers={leftovers[:5]}")
    print(f"\n== 4b. 启动闸门竞态确定性证据: {race_wins}/{iterations} 轮在开闸前取消 ==")
    return race_wins


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--cancel-iterations", type=int, default=2)
    ap.add_argument("--report", default=None)
    args = ap.parse_args()

    client = Client(args.base_url)
    rep = Report()
    print(f"Self-test against {args.base_url}  (python {sys.version.split()[0]})")

    health = client.wait_health()
    print(f"health: {json.dumps(health, ensure_ascii=False)}")

    check_docs_html(client, rep)
    check_api_surface(client, rep)  # openapi + health + 404

    status, topo = client.request("GET", "/api/topology", timeout=10)
    if status != 200:
        print(f"FATAL: topology endpoint {status}: {topo}")
        return 2
    core_map, node_eligible = topology_maps(topo)
    E = max(node_eligible.values(), default=0)
    affinity = set(topo["service_affinity_cpus"])
    online = set(topo["online_cpus"])
    print(f"topology: online={len(online)} cpus affinity={len(affinity)} cpus "
          f"eligible_total={topo['eligible_whole_core_total']} "
          f"per_node={node_eligible}")
    for node in topo["nodes"]:
        print(f"  NUMA{node['numa_node']}: {node['physical_cores']} cores, "
              f"{node['eligible_whole_cores']} eligible, {node['free_whole_cores']} free")
        for core in node["cores"]:
            sib = ",".join(str(c) for c in core["logical_cpus"])
            tag = "allocatable" if any(
                ic["numa_node"] == node["numa_node"]
                and ic["core_id"] == core["core_id"]
                for ic in topo.get("ineligible_cores", [])
            ) is False else "INELIGIBLE"
            print(f"    - pkg{core['package_id']} core{core['core_id']} "
                  f"logical_cpus=[{sib}] {tag}")
    for inc in topo.get("ineligible_cores", []):
        print(f"  INELIGIBLE core NUMA{inc['numa_node']}/pkg{inc['package_id']}"
              f"/core{inc['core_id']} cpus={inc['logical_cpus']}: {inc['reason']}")

    if E < 1:
        rep.check("至少存在 1 个可分配整核（否则无法做分核自测）", False,
                  "服务亲和掩码下没有完整整核；请用包含完整兄弟线程的 cpuset 启动")
        passed, failed = rep.summary()
        print(f"\nSUMMARY: {passed} passed, {failed} failed")
        return 1

    test_concurrent(client, topo, core_map, affinity, online, E, rep)
    test_queue(client, E, rep)
    test_rejection(client, E, rep)
    test_cancel_race(client, E, args.cancel_iterations, rep)

    passed, failed = rep.summary()
    elapsed = time.time() - rep.started
    print(f"\n{'='*68}\nSELF-TEST SUMMARY: {passed} passed, {failed} failed, "
          f"elapsed {elapsed:.1f}s")
    if args.report:
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(
            {"base_url": args.base_url, "elapsed_seconds": elapsed,
             "passed": passed, "failed": failed, "checks": rep.checks},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"report written to {args.report}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
