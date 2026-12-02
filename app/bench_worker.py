"""Benchmark entry point launched as a child of the FastAPI service.

Protocol with the scheduler (parent):

1. Parent spawns ``python -m app.bench_worker --duration D --cpus a,b,c``
   with ``stdin=PIPE`` and a new process group.
2. Parent binds this process to exactly ``--cpus`` via
   ``os.sched_setaffinity(pid, ...)`` and verifies the mask *before* opening
   the gate.  Binding happens before any benchmark code runs.
3. Worker blocks reading one line from stdin.  Parent writes ``GO\\n`` only
   after bind verification and a final cancellation check.
4. On ``GO`` the worker forks one pinned worker process per logical CPU
   (see :mod:`app.benchmark`).  It supervises all of them concurrently and
   enforces an **all-or-nothing adjudication**:

   * The aggregate ``BENCH_RESULT_JSON`` line is printed (and the process
     exits 0) only when **every** assigned logical CPU has handed back its
     operation count *and* its worker process exited with code 0.
   * If any worker exits abnormally, reports an error, or exits without
     returning a result, the supervisor immediately terminates the still
     running sibling workers, reaps the whole group and prints one
     ``BENCH_FAILURE_JSON`` line naming every faulty CPU and reason; the
     process exits with :data:`WORKER_FAILURE_EXIT`.  The parent must then
     fail the job and leave the score empty.

Any diagnostics go to stderr.  If stdin reaches EOF / a non-GO line before
the gate, the worker exits with a distinct code and runs nothing.

Test-only fault injection (all inert unless the corresponding environment
variable is set; the scheduler inherits its environment into this child):

* ``BENCH_FAULT_CPU``         -- exact logical CPU id to sabotage, or
* ``BENCH_FAULT_CPU_INDEX``   -- 0-based index into the sorted ``--cpus``
                                 list; ``last`` targets the final
                                 (last-started) CPU;
* ``BENCH_FAULT_MODE``        -- ``early_exit`` (default) | ``no_result``
                                 | ``error`` | ``crash``;
* ``BENCH_FAULT_DELAY_SECONDS`` -- delay before sabotage (default 0);
* ``BENCH_FAULT_EXIT_CODE``   -- exit code for ``early_exit`` (default 7).
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import signal
import sys
import time
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait as conn_wait
from typing import Any

from .benchmark import run_cpu_worker

RESULT_PREFIX = "BENCH_RESULT_JSON "
FAILURE_PREFIX = "BENCH_FAILURE_JSON "
GATE_LINE = "GO"
GATE_ABORT_EXIT = 42
WORKER_FAILURE_EXIT = 1

# Fault-injection environment hooks (verification only).
FAULT_CPU_ENV = "BENCH_FAULT_CPU"
FAULT_INDEX_ENV = "BENCH_FAULT_CPU_INDEX"
FAULT_MODE_ENV = "BENCH_FAULT_MODE"
FAULT_DELAY_ENV = "BENCH_FAULT_DELAY_SECONDS"
FAULT_EXIT_CODE_ENV = "BENCH_FAULT_EXIT_CODE"
FAULT_MODES = ("early_exit", "no_result", "error", "crash")

_EOF = object()


class FaultConfigError(ValueError):
    """Fault-injection configuration is inconsistent with ``--cpus``."""


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Built-in CPU benchmark worker")
    parser.add_argument("--duration", type=float, required=True,
                        help="Benchmark wall-clock seconds per CPU")
    parser.add_argument("--cpus", type=str, required=True,
                        help="Comma-separated logical CPU ids to use")
    return parser.parse_args(argv)


def resolve_fault_spec(cpus: list[int]) -> dict[str, Any] | None:
    """Resolve the optional test-only fault injection target.

    Returns ``None`` when no fault variables are set.  Raises
    :class:`FaultConfigError` when the configuration cannot be applied to the
    assigned CPU set (the caller exits with a distinct code instead of
    silently running a healthy job).
    """
    cpu_raw = os.environ.get(FAULT_CPU_ENV, "").strip()
    index_raw = os.environ.get(FAULT_INDEX_ENV, "").strip()
    if not cpu_raw and not index_raw:
        return None

    target: int
    if cpu_raw:
        try:
            target = int(cpu_raw)
        except ValueError as exc:
            raise FaultConfigError(
                f"{FAULT_CPU_ENV}={cpu_raw!r} 不是整数逻辑 CPU 号") from exc
        if target not in cpus:
            raise FaultConfigError(
                f"{FAULT_CPU_ENV}={target} 不在本次分配的逻辑 CPU {cpus} 内")
    else:
        if index_raw.lower() == "last":
            target = cpus[-1]
        else:
            try:
                index = int(index_raw)
            except ValueError as exc:
                raise FaultConfigError(
                    f"{FAULT_INDEX_ENV}={index_raw!r} 应为 0 基下标或 'last'") from exc
            if not 0 <= index < len(cpus):
                raise FaultConfigError(
                    f"{FAULT_INDEX_ENV}={index} 越界，本次 cpus={cpus}")
            target = cpus[index]

    mode = (os.environ.get(FAULT_MODE_ENV, "early_exit") or "early_exit").strip()
    if mode not in FAULT_MODES:
        raise FaultConfigError(
            f"{FAULT_MODE_ENV}={mode!r} 必须是 {list(FAULT_MODES)} 之一")
    try:
        delay = max(0.0, float(os.environ.get(FAULT_DELAY_ENV, "0") or "0"))
    except ValueError as exc:
        raise FaultConfigError(f"{FAULT_DELAY_ENV} 不是合法秒数") from exc
    try:
        exit_code = int(os.environ.get(FAULT_EXIT_CODE_ENV, "7"))
    except ValueError:
        exit_code = 7

    return {"cpu": target, "mode": mode, "delay": delay, "exit_code": exit_code}


def _exit_description(exitcode: int | None) -> str:
    """Human-readable description of a multiprocessing child exit code."""
    if exitcode is None:
        return "进程仍在运行且未被回收"
    if exitcode < 0:
        try:
            name = signal.Signals(-exitcode).name
        except ValueError:  # pragma: no cover - unknown signal number
            name = f"signal {-exitcode}"
        return f"被信号 {-exitcode}（{name}）终止"
    return f"退出码 {exitcode}"


@dataclass
class CpuSlot:
    """One per-logical-CPU worker process and its result pipe."""

    cpu: int
    proc: mp.Process
    conn: Connection
    payload: Any = None
    recv_error: str | None = None
    supervisor_stopped: bool = False


def cpu_worker_entry(cpu: int, duration_seconds: float, conn: Connection,
                     fault: dict[str, Any] | None) -> None:
    """Process target: the real workload unless this CPU is a fault target."""
    if fault is None or fault.get("cpu") != cpu:
        run_cpu_worker(cpu, duration_seconds, conn)
        return
    _run_injected_fault(cpu, duration_seconds, conn, fault)


def _run_injected_fault(cpu: int, duration_seconds: float, conn: Connection,
                        fault: dict[str, Any]) -> None:
    """Exercise one of the three real-world worker failure classes."""
    # Pin exactly as the production worker does, so the failure is genuinely
    # attributable to the assigned logical CPU and the bind path is exercised.
    try:
        os.sched_setaffinity(0, {cpu})
        bound = sorted(os.sched_getaffinity(0))
    except OSError as exc:  # pragma: no cover - environment dependent
        try:
            conn.send({"cpu": cpu, "error": f"injected-fault pin failed: {exc}",
                       "bound_cpus": []})
            conn.close()
        except Exception:  # noqa: BLE001 - best effort diagnostics
            pass
        return

    delay = float(fault.get("delay", 0.0) or 0.0)
    if delay > 0:
        time.sleep(max(0.0, min(delay, max(0.0, duration_seconds))))

    mode = fault.get("mode", "early_exit")
    if mode == "error":
        conn.send({
            "cpu": cpu,
            "error": f"[fault-injection] CPU {cpu} 计算过程报错"
                     f"（{FAULT_MODE_ENV}=error，模拟 worker 主动上报错误）",
            "bound_cpus": bound,
            "fault_injected": True,
        })
        conn.close()
        return

    if mode == "no_result":
        print(
            f"bench-cpu-{cpu}: [fault-injection] {FAULT_MODE_ENV}=no_result: "
            "worker 正常退出但不回传运算数",
            file=sys.stderr, flush=True,
        )
        conn.close()
        return

    if mode == "crash":
        raise RuntimeError(
            f"[fault-injection] bench-cpu-{cpu} 模拟未捕获异常崩溃 "
            f"({FAULT_MODE_ENV}=crash)")

    # early_exit: abrupt termination before the benchmark deadline.
    code = int(fault.get("exit_code", 7))
    print(
        f"bench-cpu-{cpu}: [fault-injection] {FAULT_MODE_ENV}=early_exit: "
        f"提前退出 exit={code}",
        file=sys.stderr, flush=True,
    )
    sys.stderr.flush()
    os._exit(code)


def _spawn_slots(cpus: list[int], duration: float,
                 fault_spec: dict[str, Any] | None) -> list[CpuSlot]:
    ctx = mp.get_context("fork")
    slots: list[CpuSlot] = []
    for cpu in cpus:
        parent_conn, child_conn = ctx.Pipe(duplex=False)
        slot_fault = (
            fault_spec if fault_spec is not None and fault_spec.get("cpu") == cpu
            else None
        )
        proc = ctx.Process(
            target=cpu_worker_entry,
            args=(cpu, float(duration), child_conn, slot_fault),
            name=f"bench-cpu-{cpu}",
            daemon=False,
        )
        proc.start()
        # Parent must drop its write-end reference so child death surfaces as
        # EOF on parent_conn even if another inherited descriptor lingered.
        child_conn.close()
        slots.append(CpuSlot(cpu=cpu, proc=proc, conn=parent_conn))
    return slots


def _recv_payload(conn: Connection) -> Any:
    try:
        return conn.recv()
    except EOFError:
        return _EOF
    except Exception as exc:  # noqa: BLE001 - any pipe error is a job fault
        return {"__recv_error__": f"{type(exc).__name__}: {exc!r}"}


def _stop_and_reap(slots: list[CpuSlot], abort: bool, duration: float) -> None:
    """Reap every per-CPU child, stopping survivors first on a fault."""
    if abort:
        # Fast failure path: signal every worker still running immediately so
        # a faulty/late worker does not make the job wait for full duration.
        for slot in slots:
            if slot.proc.is_alive():
                slot.supervisor_stopped = True
                try:
                    slot.proc.terminate()
                except Exception as exc:  # noqa: BLE001
                    print(f"bench_worker: terminate cpu {slot.cpu} failed: {exc!r}",
                          file=sys.stderr, flush=True)
        grace_deadline = time.perf_counter() + 5.0
        for slot in slots:
            remaining = max(0.1, grace_deadline - time.perf_counter())
            slot.proc.join(timeout=min(5.0, remaining))
        for slot in slots:
            if slot.proc.is_alive():
                try:
                    slot.proc.kill()
                except Exception:  # noqa: BLE001
                    pass
                slot.proc.join(timeout=5.0)
        return

    join_timeout = max(30.0, float(duration) + 30.0)
    for slot in slots:
        slot.proc.join(timeout=join_timeout)
        if slot.proc.is_alive():
            slot.supervisor_stopped = True
            slot.proc.terminate()
            slot.proc.join(timeout=5.0)
            if slot.proc.is_alive():
                slot.proc.kill()
                slot.proc.join(timeout=5.0)


def _adjudicate(
    slots: list[CpuSlot],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Classify every CPU slot.

    Returns ``(faults, stopped)`` where ``faults`` are the root-cause
    adjudications (empty iff the whole job may publish its score) and
    ``stopped`` lists workers terminated by the supervisor as a consequence
    of another CPU's fault.
    """
    faults: list[dict[str, Any]] = []
    stopped: list[dict[str, Any]] = []

    for slot in sorted(slots, key=lambda s: s.cpu):
        cpu = slot.cpu
        exitcode = slot.proc.exitcode
        payload = slot.payload

        # A worker that explicitly reported an error is a root-cause fault even
        # if the supervisor's immediate shutdown also signalled that slot while
        # its process was finishing the send/exit race.
        if isinstance(payload, dict) and "error" in payload:
            faults.append({
                "cpu": cpu,
                "kind": "worker_error",
                "reason": f"worker 报错: {payload.get('error')}",
                "exitcode": exitcode,
            })
            continue

        # Workers that were still running when another CPU's fault triggered
        # the emergency stop are consequences, not the root cause.
        if slot.supervisor_stopped and payload is None:
            stopped.append({
                "cpu": cpu,
                "exitcode": exitcode,
                "reason": "因本作业其他逻辑 CPU worker 故障，被监督器提前终止",
            })
            continue

        if not isinstance(payload, dict) or "ops" not in payload:
            if slot.recv_error:
                reason = f"结果管道读取失败: {slot.recv_error}"
                kind = "worker_pipe_error"
            elif exitcode is None:
                reason = "worker 超过监督时限仍未退出，也未交回运算数"
                kind = "worker_hang_without_result"
            elif exitcode == 0:
                reason = "worker 正常退出，但退出时没有交回本次运算数"
                kind = "worker_no_result"
            else:
                reason = (
                    f"worker 提前异常退出（{_exit_description(exitcode)}），"
                    "未交回本次运算数"
                )
                kind = "worker_exited_without_result"
            faults.append({"cpu": cpu, "kind": kind,
                           "reason": reason, "exitcode": exitcode})
            continue

        if exitcode is not None and exitcode != 0:
            if slot.supervisor_stopped:
                stopped.append({
                    "cpu": cpu,
                    "exitcode": exitcode,
                    "reason": "已交回结果，但因本作业其他 CPU worker 故障被监督器终止",
                })
            else:
                faults.append({
                    "cpu": cpu,
                    "kind": "worker_abnormal_exit_after_result",
                    "reason": f"已交回运算数，但 worker 未正常退出（{_exit_description(exitcode)}）",
                    "exitcode": exitcode,
                })

    return faults, stopped


def supervise(
    cpus: list[int], duration: float, fault_spec: dict[str, Any] | None
) -> tuple[list[CpuSlot], list[dict[str, Any]], list[dict[str, Any]],
           dict[int, dict[str, Any]], float]:
    """Spawn, supervise, reap and adjudicate all per-CPU workers."""
    slots = _spawn_slots(cpus, duration, fault_spec)
    results: dict[int, dict[str, Any]] = {}
    watch: dict[Connection, CpuSlot] = {slot.conn: slot for slot in slots}

    t0 = time.perf_counter()
    hard_deadline = t0 + max(60.0, float(duration) + 60.0)
    abort = False

    try:
        while not abort:
            now = time.perf_counter()
            if now >= hard_deadline:
                break

            # (a) Non-blocking exit poll.  A worker that has exited without a
            #     collected result is a fault immediately; a result-bearing
            #     worker that later dies non-zero also invalidates the job.
            for slot in slots:
                ec = slot.proc.exitcode
                if ec is None:
                    continue
                if slot.cpu in results:
                    if ec != 0:
                        abort = True
                        break
                    continue
                abort = True
                break
            if abort:
                break

            # (b) Wait for pipe readiness.  A readable pipe carries either the
            #     result payload or EOF (worker gone without sending).
            if watch:
                timeout = min(0.1, max(0.0, hard_deadline - time.perf_counter()))
                ready = conn_wait(list(watch), timeout=timeout) if timeout > 0 else []
                for conn in ready:
                    slot = watch.pop(conn)
                    payload = _recv_payload(conn)
                    if payload is _EOF:
                        slot.payload = None
                        slot.proc.join(timeout=2.0)
                        abort = True
                        break
                    slot.payload = payload
                    if isinstance(payload, dict) and "__recv_error__" in payload:
                        slot.recv_error = payload["__recv_error__"]
                        abort = True
                        break
                    if not isinstance(payload, dict) or "error" in payload \
                            or "ops" not in payload or "cpu" not in payload:
                        abort = True
                        break
                    results[slot.cpu] = payload
            else:
                # All result pipes consumed; children are exiting after send.
                # Pace the exit-poll instead of spinning on waitpid.
                time.sleep(0.02)

            # (c) Normal completion: every CPU delivered and every child reaped.
            if (len(results) == len(slots)
                    and all(slot.proc.exitcode is not None for slot in slots)):
                break
    finally:
        _stop_and_reap(slots, abort=abort, duration=duration)
        for slot in slots:
            try:
                slot.conn.close()
            except Exception:  # noqa: BLE001
                pass

    faults, stopped = _adjudicate(slots)
    wall_elapsed = time.perf_counter() - t0
    return slots, faults, stopped, results, wall_elapsed


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        cpus = sorted({int(part) for part in args.cpus.split(",") if part.strip()})
    except ValueError:
        print(f"bench_worker: invalid --cpus {args.cpus!r}", file=sys.stderr)
        return 2
    if not cpus or args.duration <= 0:
        print("bench_worker: need non-empty --cpus and positive --duration",
              file=sys.stderr)
        return 2

    try:
        fault_spec = resolve_fault_spec(cpus)
    except FaultConfigError as exc:
        print(f"bench_worker: fault injection configuration error: {exc}",
              file=sys.stderr)
        return 2

    # --- start gate: do not run any benchmark until the scheduler says GO ---
    try:
        gate = sys.stdin.readline()
    except Exception as exc:  # pragma: no cover - defensive
        print(f"bench_worker: gate read failed: {exc!r}", file=sys.stderr)
        return GATE_ABORT_EXIT
    if not gate or gate.strip() != GATE_LINE:
        print("bench_worker: start gate not opened (cancelled before dispatch)",
              file=sys.stderr)
        return GATE_ABORT_EXIT

    # Belt-and-suspenders: confirm the mask the scheduler set on us.  The
    # scheduler already verified it via sched_getaffinity(pid); here we only
    # report / fail if something narrowed or changed it.
    try:
        own_mask = sorted(os.sched_getaffinity(0))
    except OSError as exc:
        print(f"bench_worker: cannot read own affinity: {exc}", file=sys.stderr)
        return 3
    if set(own_mask) != set(cpus):
        print(
            f"bench_worker: affinity mismatch before run: expected {cpus}, "
            f"actual {own_mask}",
            file=sys.stderr,
        )
        return 3

    slots, faults, stopped, results, wall_elapsed = supervise(
        cpus, float(args.duration), fault_spec)

    # Defensive final gate: the adjudicator classifies every missing/bad slot;
    # this synthesis only guards against an internal inconsistency so the
    # success path can never index a CPU without a result.
    if not faults and len(results) != len(cpus):
        faults = [
            {
                "cpu": cpu,
                "kind": "adjudication_incomplete",
                "reason": "监督结束后该 CPU 仍未交回有效运算数",
                "exitcode": next(
                    (slot.proc.exitcode for slot in slots if slot.cpu == cpu),
                    None,
                ),
            }
            for cpu in cpus if cpu not in results
        ]

    if faults:
        failure = {
            "benchmark": "cpu-mixed-xorshift-fp-v1",
            "status": "failed",
            "duration_requested_seconds": float(args.duration),
            "wall_elapsed_seconds": round(wall_elapsed, 6),
            "logical_cpus": cpus,
            "failures": faults,
            "stopped_workers": stopped,
            "received_cpus": sorted(results.keys()),
            "missing_cpus": [cpu for cpu in cpus if cpu not in results],
        }
        print(FAILURE_PREFIX + json.dumps(failure, ensure_ascii=False), flush=True)
        detail = "; ".join(f"CPU {f['cpu']}({f['kind']}): {f['reason']}"
                           for f in faults)
        print(f"bench_worker: multi-CPU adjudication failed: {detail}",
              file=sys.stderr, flush=True)
        if stopped:
            print(
                "bench_worker: supervisor stopped sibling workers on CPUs "
                + ",".join(str(item["cpu"]) for item in stopped),
                file=sys.stderr, flush=True,
            )
        return WORKER_FAILURE_EXIT

    # All assigned logical CPUs returned counts AND all workers exited 0:
    # only now may the aggregate score be published.
    per_cpu: list[dict[str, Any]] = []
    for slot in sorted(slots, key=lambda s: s.cpu):
        item = results[slot.cpu]
        per_cpu.append({
            "cpu": slot.cpu,
            "operations": int(item["ops"]),
            "elapsed_seconds": round(float(item.get("elapsed_seconds", 0.0)), 6),
            "bound_cpus": item.get("bound_cpus", []),
            "checksum": item.get("checksum"),
            "exitcode": slot.proc.exitcode,
        })

    total_ops = sum(int(item["operations"]) for item in per_cpu)
    result = {
        "benchmark": "cpu-mixed-xorshift-fp-v1",
        "duration_requested_seconds": float(args.duration),
        "wall_elapsed_seconds": round(wall_elapsed, 6),
        "logical_cpus": cpus,
        "cpu_count_used": len(per_cpu),
        "total_operations": total_ops,
        "ops_per_second": round(total_ops / wall_elapsed, 3) if wall_elapsed > 0 else 0.0,
        "per_cpu": per_cpu,
        "worker_exit_codes": {str(slot.cpu): slot.proc.exitcode for slot in slots},
        "warnings": [],
    }
    print(RESULT_PREFIX + json.dumps(result, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
