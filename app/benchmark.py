"""Built-in CPU benchmark workload.

Metric definition (stable across the service and the worker subprocess):

* One **operation** (``ops``) is one completed mixed-compute round: a fixed
  block of :data:`INNER_STEPS` 64-bit xorshift mixing steps plus a floating
  point accumulate using a square-root derived value.  The block is
  deliberately compute bound and its result is folded into a checksum so it
  cannot be optimized away.
* Each pinned logical CPU runs its own worker process and counts operations
  for the requested wall-clock duration.
* A job's ``total_operations`` is the sum over all its pinned logical CPUs;
  ``ops_per_second`` is that sum divided by the benchmark phase wall time.

Numbers are relative throughput indicators: they depend on CPU model,
frequency, SMT, and any cgroup CPU quota / throttling imposed on the machine.
"""

from __future__ import annotations

import math
import os
import time
from multiprocessing.connection import Connection

MASK64 = (1 << 64) - 1
INNER_STEPS = 128


def mixed_round(state: int, acc: float) -> tuple[int, float]:
    """One benchmark operation: deterministic integer mixing + FP work."""
    x = state & MASK64
    fp_seed = math.sqrt((x & 0xFFFF) + 1.0)
    for _ in range(INNER_STEPS):
        # xorshift64* style mixing with masking to keep 64-bit semantics.
        x ^= (x << 13) & MASK64
        x ^= x >> 7
        x ^= (x << 17) & MASK64
        x &= MASK64
        acc = acc * 0.999999999 + fp_seed * 1e-12 + (x & 0xFF) * 1e-9
    return x, acc


def run_cpu_worker(cpu: int, duration_seconds: float, conn: Connection) -> None:
    """Pin this process to ``cpu`` and run the benchmark for ``duration`` s.

    Runs in a forked child process.  The result is sent back over ``conn``
    as a JSON-serialisable dict.
    """
    try:
        os.sched_setaffinity(0, {cpu})
        bound = sorted(os.sched_getaffinity(0))
    except OSError as exc:  # pragma: no cover - environment dependent
        conn.send({"cpu": cpu, "error": f"pin failed: {exc}", "bound": []})
        conn.close()
        return

    t0 = time.perf_counter()
    deadline = t0 + max(0.05, duration_seconds)
    state = (0x9E3779B97F4A7C15 ^ (cpu * 0xBF58476D1CE4E5B9)) & MASK64
    acc = 0.0
    ops = 0
    while True:
        state, acc = mixed_round(state, acc)
        ops += 1
        if time.perf_counter() >= deadline:
            break
    elapsed = time.perf_counter() - t0
    conn.send(
        {
            "cpu": cpu,
            "ops": ops,
            "elapsed_seconds": elapsed,
            "bound_cpus": bound,
            "checksum": (state & MASK64, round(acc, 12)),
        }
    )
    conn.close()
