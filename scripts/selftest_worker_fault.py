#!/usr/bin/env python3
"""End-to-end verification for the multi-CPU worker adjudication fix.

This drives the REAL HTTP API (the same surface used from /docs) against a
server whose ``app.bench_worker`` children carry the BENCH_FAULT_* injection
hooks.  Two modes:

* ``--base-url http://127.0.0.1:8013`` -- run against an already running
  fault-instrumented server (start it yourself, see the report commands);
* ``--spawn-server`` -- spawn ``uvicorn app.main:app`` with the fault env on
  ``--port`` using the same Python interpreter, wait for /health and tear it
  down afterwards.

Scenarios:
  1. A multi-physical-core job (=> several logical CPUs) whose LAST-started
     logical-CPU worker exits early must end ``failed`` with score fields
     empty and ``failure_reason`` naming the faulting CPU and cause; the
     ``worker_adjudication_failed`` event carries the structured detail;
     failure is detected far before the requested duration (siblings stopped
     promptly); the process group is reaped and whole cores returned; no
     bench_worker residue.
  2. A follow-up job is still accepted and dispatched on the server after the
     fault (on the instrumented server it fails by the same injection, which
     proves the scheduler/lease cycle keeps moving; the clean-server full
     selftest and the in-process fault-recovery unit test prove a healthy
     follow-up job succeeds on the released cores).

Stdlib only (urllib), matching scripts/selftest.py.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TERMINAL = {"succeeded", "cancelled", "failed"}

FAULT_ENV = {
    "BENCH_FAULT_CPU_INDEX": "last",
    "BENCH_FAULT_MODE": "early_exit",
    "BENCH_FAULT_DELAY_SECONDS": "0.3",
    "BENCH_FAULT_EXIT_CODE": "7",
}


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 30.0):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=headers)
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
        except Exception as exc:  # connection errors
            return 0, {"_connection_error": repr(exc)}

    def wait_health(self, deadline_s: float = 45.0) -> dict:
        t0 = time.time()
        last = None
        while time.time() - t0 < deadline_s:
            status, body = self.request("GET", "/health", timeout=3)
            if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
                return body
            last = (status, body)
            time.sleep(0.25)
        raise RuntimeError(f"health check failed: {last}")

    def wait_terminal(self, job_id: str, timeout: float = 45.0):
        t0 = time.time()
        job = {}
        samples = []
        while time.time() - t0 < timeout:
            status, job = self.request("GET", f"/jobs/{job_id}", timeout=5)
            if status != 200:
                raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {job}")
            samples.append(job.get("state"))
            if job["state"] in TERMINAL:
                return job, time.time() - t0, samples
            time.sleep(0.05)
        return job, time.time() - t0, samples


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        return ok

    def summary(self) -> tuple[int, int]:
        passed = sum(1 for c in self.checks if c["ok"])
        return passed, len(self.checks) - passed


def event_names(job: dict) -> list[str]:
    return [e["event"] for e in job.get("events", [])]


def find_bench_workers() -> list[str]:
    leftovers = []
    for proc_dir in Path("/proc").iterdir():
        if not proc_dir.name.isdigit():
            continue
        try:
            cmdline = (proc_dir / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", errors="replace")
        except OSError:
            continue
        if "app.bench_worker" in cmdline and "selftest_worker_fault" not in cmdline:
            leftovers.append(f"{proc_dir.name}: {cmdline[:140]}")
    return leftovers


def spawn_fault_server(port: int) -> subprocess.Popen:
    env = {**os.environ, **FAULT_ENV, "PYTHONUNBUFFERED": "1"}
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    return proc


def stop_server(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, 15)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, 9)
        except ProcessLookupError:
            pass
        proc.wait(timeout=5)


def run_http_scenario(client: Client, rep: Report, args: argparse.Namespace) -> int:
    print(f"\n== 故障注入 HTTP 复测 against {client.base} ==")
    health = client.wait_health()
    print(f"health: {json.dumps(health, ensure_ascii=False)}")

    status, topo = client.request("GET", "/api/topology", timeout=10)
    if status != 200:
        rep.check("GET /api/topology", False, f"status={status} body={topo}")
        return 2
    node_eligible = {n["numa_node"]: n["eligible_whole_cores"] for n in topo["nodes"]}
    E = max(node_eligible.values(), default=0)
    free_before = sum(n["free_whole_cores"] for n in topo["nodes"])
    print(f"topology eligible per node={node_eligible} total E={E} free={free_before}")
    rep.check("拓扑至少有 1 个可分配整核", E >= 1, f"E={E}")

    cores = max(1, min(args.cores, E))
    st, job = client.request("POST", "/jobs", {
        "duration_seconds": args.duration,
        "physical_cores": cores,
        "name": "fault-worker-interruption",
    })
    rep.check("提交多 CPU 故障作业返回 201",
              st == 201 and isinstance(job, dict) and "id" in job,
              f"status={st} body={str(job)[:200]}")
    if st != 201:
        return 2
    jid = job["id"]
    print(f"submitted fault job {jid} request cores={cores} duration={args.duration}s")

    done, poll_elapsed, states = client.wait_terminal(jid, timeout=45)
    names = event_names(done)
    bound = sorted(done.get("bound_cpus") or [])
    # The injection targets the last assigned logical CPU (highest id for the
    # deterministic best-fit allocation on this machine).
    expected_cpu = bound[-1] if bound else None
    print(f"job={jid} state={done['state']} poll_elapsed={poll_elapsed:.2f}s "
          f"bound_cpus={bound}")
    print(f"failure_reason: {done.get('failure_reason')}")
    print(f"events: {names}")

    rep.check("单个逻辑 CPU worker 中断后作业终态为 failed",
              done["state"] == "failed",
              f"state={done['state']} reason={done.get('failure_reason')}")
    rep.check("成绩字段全部留空（ops/total/elapsed 均为 null）",
              done.get("ops_per_second") is None
              and done.get("total_operations") is None
              and done.get("elapsed_seconds") is None,
              f"ops={done.get('ops_per_second')} total={done.get('total_operations')} "
              f"elapsed={done.get('elapsed_seconds')}")
    reason = done.get("failure_reason") or ""
    rep.check("failure_reason 标出故障逻辑 CPU 与原因",
              expected_cpu is not None and f"CPU {expected_cpu}" in reason
              and ("故障" in reason or "worker" in reason),
              f"expected_cpu={expected_cpu} reason={reason[:400]}")

    fail_event = next((e for e in done.get("events", [])
                       if e["event"] == "worker_adjudication_failed"), None)
    rep.check("事件链包含 worker_adjudication_failed 结构化明细",
              fail_event is not None
              and any(f.get("cpu") == expected_cpu
                      for f in (fail_event["detail"].get("failure", {})
                                .get("failures", []) if fail_event else [])),
              json.dumps(fail_event["detail"] if fail_event else None,
                         ensure_ascii=False)[:600])

    rep.check("事件顺序 child_reaped < process_group_reaped < cores_released",
              all(n in names for n in
                  ("child_reaped", "process_group_reaped", "cores_released"))
              and names.index("child_reaped") < names.index("process_group_reaped")
              < names.index("cores_released"),
              f"events={names}")

    # Promptness: with a 0.3s fault delay and a multi-second duration, the
    # job must settle well before the requested duration elapses.
    prompt_bound = max(2.5, args.duration - 1.0)
    rep.check(f"故障被及时发现并停止剩余 worker（{poll_elapsed:.2f}s < {prompt_bound:.1f}s，"
              f"远短于 duration={args.duration}s）",
              poll_elapsed < prompt_bound,
              f"poll_elapsed={poll_elapsed:.2f}s states={states[:8]}...")

    st, topo_after = client.request("GET", "/api/topology", timeout=10)
    free_after = sum(n["free_whole_cores"] for n in topo_after["nodes"])
    rep.check("故障作业回收后空闲整核恢复到 E（整核已归还）",
              st == 200 and free_after == E,
              f"free_before={free_before} free_after={free_after} E={E}")

    time.sleep(0.8)
    leftovers = find_bench_workers()
    rep.check("系统中无残留 app.bench_worker / per-CPU 进程",
              not leftovers, f"leftovers={leftovers[:5]}")

    # Continuation: the scheduler must still accept and dispatch new jobs.
    # On the dedicated fault server the injection is global, so this probe is
    # expected to fail by the same adjudication -- what we assert here is that
    # it is dispatched (gets cores / reaches running) and recycled, i.e. the
    # lease machinery keeps moving after a worker fault.
    st, probe = client.request("POST", "/jobs", {
        "duration_seconds": 1.0, "physical_cores": 1,
        "name": "dispatch-after-fault-probe",
    })
    rep.check("故障后新作业仍可提交 201", st == 201, f"status={st} body={str(probe)[:160]}")
    if st == 201:
        probe_done, probe_elapsed, probe_states = client.wait_terminal(probe["id"], timeout=30)
        probe_names = event_names(probe_done)
        dispatched = bool(probe_done.get("allocated_cores")) or "cores_allocated" in probe_names
        rep.check("故障归还核后调度器照常派发后续作业（分配整核/进入运行）",
                  dispatched,
                  f"states={probe_states} events={probe_names}")
        rep.check("后续作业同样走完 回收->释放 流程",
                  "cores_released" in probe_names
                  and probe_done["state"] in TERMINAL,
                  f"state={probe_done['state']} events={probe_names}")
        st, topo_final = client.request("GET", "/api/topology", timeout=10)
        free_final = sum(n["free_whole_cores"] for n in topo_final["nodes"])
        rep.check("探针结束后空闲整核仍为 E", free_final == E,
                  f"free_final={free_final} E={E}")
        print(f"  >> probe {probe['id']} state={probe_done['state']} "
              f"cpus={probe_done.get('bound_cpus')} elapsed={probe_elapsed:.2f}s")

    passed, failed = rep.summary()
    print(f"\nFAULT E2E SUMMARY: {passed} passed, {failed} failed, "
          f"elapsed {time.time() - rep.started:.1f}s")
    if args.report:
        from pathlib import Path as _P
        report_path = _P(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(
            {"base_url": client.base, "mode": "spawn" if args.spawn_server else "external",
             "fault_env": FAULT_ENV, "duration": args.duration, "cores": cores,
             "elapsed_seconds": time.time() - rep.started,
             "passed": passed, "failed": failed, "checks": rep.checks},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"report written to {args.report}")
    return 0 if failed == 0 else 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--base-url", default=None,
                   help="URL of an already running fault-instrumented server")
    ap.add_argument("--spawn-server", action="store_true",
                    help="spawn uvicorn with BENCH_FAULT_* env on --port")
    ap.add_argument("--port", type=int, default=8013)
    ap.add_argument("--duration", type=float, default=4.0)
    ap.add_argument("--cores", type=int, default=2)
    ap.add_argument("--report", default=None)
    args = ap.parse_args()

    server_proc = None
    if args.spawn_server:
        base = f"http://127.0.0.1:{args.port}"
        print(f"spawning fault-instrumented uvicorn on {base} with {FAULT_ENV}")
        server_proc = spawn_fault_server(args.port)
        try:
            client = Client(base)
            client.wait_health()
            return run_http_scenario(client, Report(), args)
        finally:
            stop_server(server_proc)
    if args.base_url:
        return run_http_scenario(Client(args.base_url), Report(), args)
    ap.error("provide --base-url URL or --spawn-server")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
