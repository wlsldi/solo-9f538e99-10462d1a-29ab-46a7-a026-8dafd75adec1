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
   (see :mod:`app.benchmark`), waits for all of them, aggregates the counts
   and prints exactly one result line on stdout::

       BENCH_RESULT_JSON {"total_operations": ..., "ops_per_second": ..., ...}

Any diagnostics go to stderr.  If stdin reaches EOF / a non-GO line before
the gate, the worker exits with a distinct code and runs nothing.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sys
import time
from typing import Any

from .benchmark import run_cpu_worker

RESULT_PREFIX = "BENCH_RESULT_JSON "
GATE_LINE = "GO"
GATE_ABORT_EXIT = 42


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Built-in CPU benchmark worker")
    parser.add_argument("--duration", type=float, required=True,
                        help="Benchmark wall-clock seconds per CPU")
    parser.add_argument("--cpus", type=str, required=True,
                        help="Comma-separated logical CPU ids to use")
    return parser.parse_args(argv)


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

    ctx = mp.get_context("fork")
    procs: list[mp.Process] = []
    conns: list[Any] = []
    parents: list[Any] = []

    t0 = time.perf_counter()
    for cpu in cpus:
        parent_conn, child_conn = ctx.Pipe(duplex=False)
        proc = ctx.Process(
            target=run_cpu_worker,
            args=(cpu, float(args.duration), child_conn),
            name=f"bench-cpu-{cpu}",
            daemon=False,
        )
        proc.start()
        child_conn.close()
        procs.append(proc)
        parents.append(parent_conn)
        conns.append(parent_conn)

    per_cpu: list[dict[str, Any]] = []
    errors: list[str] = []
    for conn, proc in zip(conns, procs):
        try:
            payload = conn.recv()
        except EOFError:
            payload = None
        except Exception as exc:  # pragma: no cover - defensive
            errors.append(f"cpu worker result error: {exc!r}")
            payload = None
        finally:
            conn.close()
        if payload is None:
            errors.append(f"cpu {proc.name} produced no result (exit={proc.exitcode})")
        elif "error" in payload:
            errors.append(f"cpu {payload.get('cpu')}: {payload['error']}")
        else:
            per_cpu.append(payload)

    # Reap every per-CPU child.  The timeout is generous relative to duration.
    join_timeout = max(30.0, float(args.duration) + 30.0)
    for proc in procs:
        proc.join(timeout=join_timeout)
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=5.0)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=5.0)

    wall_elapsed = time.perf_counter() - t0
    total_ops = sum(int(item["ops"]) for item in per_cpu)
    result = {
        "benchmark": "cpu-mixed-xorshift-fp-v1",
        "duration_requested_seconds": float(args.duration),
        "wall_elapsed_seconds": round(wall_elapsed, 6),
        "logical_cpus": cpus,
        "cpu_count_used": len(per_cpu),
        "total_operations": total_ops,
        "ops_per_second": round(total_ops / wall_elapsed, 3) if wall_elapsed > 0 else 0.0,
        "per_cpu": [
            {
                "cpu": item["cpu"],
                "operations": item["ops"],
                "elapsed_seconds": round(item["elapsed_seconds"], 6),
                "bound_cpus": item.get("bound_cpus", []),
                "checksum": item.get("checksum"),
            }
            for item in sorted(per_cpu, key=lambda x: x["cpu"])
        ],
        "warnings": errors,
    }
    print(RESULT_PREFIX + json.dumps(result, ensure_ascii=False), flush=True)
    if errors and not per_cpu:
        print("bench_worker: all CPU workers failed: " + "; ".join(errors),
              file=sys.stderr, flush=True)
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
