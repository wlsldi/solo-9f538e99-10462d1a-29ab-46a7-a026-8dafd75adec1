"""Process-level regression tests for multi-CPU result adjudication.

These tests spawn the real ``python -m app.bench_worker`` entry point -- the
exact child the FastAPI manager spawns -- bind its outer process to the
assigned CPU set (as the manager does before opening the GO gate), and then
verify the all-or-nothing rule:

* every assigned logical CPU returns a count AND its worker exits 0  ->
  one BENCH_RESULT_JSON line, rc=0, full aggregate;
* any worker early-exits / errors / returns nothing / crashes        ->
  one BENCH_FAILURE_JSON line naming the faulty CPU(s), rc=1, no score;
* a fault on the last-started CPU is detected promptly and the sibling
  workers are stopped instead of waiting for the full duration;
* no ``app.bench_worker`` process (including forked per-CPU workers) is
  left behind.

The failure classes are driven through the ``BENCH_FAULT_*`` verification
hooks in :mod:`app.bench_worker`; one test additionally SIGKILLs a real
per-CPU child from outside, reproducing the original reported incident.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from app.bench_worker import (
    FAILURE_PREFIX,
    RESULT_PREFIX,
    FaultConfigError,
    resolve_fault_spec,
)

ROOT = Path(__file__).resolve().parent.parent
PYTHON = sys.executable
WORKER_MODULE = "app.bench_worker"


def extract_line(stdout: str, prefix: str) -> dict | None:
    for line in stdout.splitlines():
        line = line.strip()
        if line.startswith(prefix):
            return json.loads(line[len(prefix):].strip())
    return None


def _proc_children(ppid: int) -> list[int]:
    children: list[int] = []
    for proc_dir in Path("/proc").iterdir():
        if not proc_dir.name.isdigit():
            continue
        try:
            stat_text = (proc_dir / "stat").read_text()
            rest = stat_text[stat_text.rindex(")") + 2:]
            fields = rest.split()
            if int(fields[1]) == ppid:  # ppid
                children.append(int(proc_dir.name))
        except (OSError, ValueError, IndexError):
            continue
    return children


def _cpu_affinity(pid: int) -> str | None:
    try:
        for line in (Path(f"/proc/{pid}/status")).read_text().splitlines():
            if line.startswith("Cpus_allowed_list:"):
                return line.split(":", 1)[1].strip()
    except OSError:
        return None
    return None


def _leftover_bench_workers() -> list[str]:
    leftovers: list[str] = []
    for proc_dir in Path("/proc").iterdir():
        if not proc_dir.name.isdigit():
            continue
        try:
            cmdline = (proc_dir / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", errors="replace")
        except OSError:
            continue
        if WORKER_MODULE in cmdline and "test_worker_adjudication" not in cmdline:
            leftovers.append(f"{proc_dir.name}: {cmdline[:120]}")
    return leftovers


def run_bench_worker(cpus: list[int], duration: float,
                      env_extra: dict[str, str] | None = None,
                      timeout: float = 60.0) -> tuple[subprocess.CompletedProcess, str, str, float]:
    env = {**os.environ, "PYTHONUNBUFFERED": "1"}
    if env_extra:
        env.update(env_extra)
    started = time.monotonic()
    proc = subprocess.Popen(
        [PYTHON, "-m", WORKER_MODULE,
         "--duration", f"{duration:g}",
         "--cpus", ",".join(str(c) for c in cpus)],
        cwd=str(ROOT),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    # The scheduler binds the outer child before GO; mirror that here so the
    # worker's own affinity self-check accepts the requested CPU set.
    os.sched_setaffinity(proc.pid, set(cpus))
    assert sorted(os.sched_getaffinity(proc.pid)) == sorted(cpus)
    try:
        stdout_b, stderr_b = proc.communicate(input=b"GO\n", timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        raise
    elapsed = time.monotonic() - started
    return (
        proc,
        stdout_b.decode("utf-8", errors="replace"),
        stderr_b.decode("utf-8", errors="replace"),
        elapsed,
    )


class FaultSpecResolutionTests(unittest.TestCase):
    def test_no_env_means_no_fault(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(resolve_fault_spec([0, 1, 2, 3]))

    def test_exact_cpu_target(self) -> None:
        with patch.dict(os.environ, {"BENCH_FAULT_CPU": "2"}, clear=True):
            spec = resolve_fault_spec([0, 1, 2, 3])
            self.assertEqual(spec["cpu"], 2)
            self.assertEqual(spec["mode"], "early_exit")

    def test_index_last_targets_final_cpu(self) -> None:
        with patch.dict(os.environ, {"BENCH_FAULT_CPU_INDEX": "last"}, clear=True):
            spec = resolve_fault_spec([4, 5, 6, 7])
            self.assertEqual(spec["cpu"], 7)

    def test_index_and_cpu_out_of_range_raise(self) -> None:
        with patch.dict(os.environ, {"BENCH_FAULT_CPU": "9"}, clear=True):
            with self.assertRaises(FaultConfigError):
                resolve_fault_spec([0, 1])
        with patch.dict(os.environ, {"BENCH_FAULT_CPU_INDEX": "4"}, clear=True):
            with self.assertRaises(FaultConfigError):
                resolve_fault_spec([0, 1, 2, 3])
        with patch.dict(os.environ,
                        {"BENCH_FAULT_CPU": "0", "BENCH_FAULT_MODE": "bogus"},
                        clear=True):
            with self.assertRaises(FaultConfigError):
                resolve_fault_spec([0, 1])


class HealthyMultiCpuTests(unittest.TestCase):
    def test_all_cpus_return_and_exit_zero_then_full_aggregate(self) -> None:
        cpus = [0, 1, 2, 3]
        proc, out, err, elapsed = run_bench_worker(cpus, duration=0.6)
        self.assertEqual(proc.returncode, 0, msg=f"stderr={err}\nstdout={out}")
        result = extract_line(out, RESULT_PREFIX)
        self.assertIsNotNone(result, msg=f"missing result line: {err}")
        self.assertIsNone(extract_line(out, FAILURE_PREFIX))
        assert result is not None
        self.assertEqual(result["logical_cpus"], cpus)
        self.assertEqual(result["cpu_count_used"], 4)
        per_cpu = result["per_cpu"]
        self.assertEqual({item["cpu"] for item in per_cpu}, set(cpus))
        for item in per_cpu:
            self.assertGreater(item["operations"], 0)
            self.assertEqual(item["exitcode"], 0, msg=item)
        self.assertEqual(
            result["total_operations"],
            sum(item["operations"] for item in per_cpu),
        )
        self.assertGreater(result["ops_per_second"], 0)
        self.assertEqual(result["warnings"], [])
        # The benchmark really ran for the requested wall duration.
        self.assertGreaterEqual(elapsed, 0.5)
        time.sleep(0.3)  # let process-group teardown settle
        self.assertEqual(_leftover_bench_workers(), [])


class SingleWorkerFaultTests(unittest.TestCase):
    """Each failure class must fail the whole job with CPU + reason."""

    def _assert_failure(
        self,
        cpus: list[int],
        env_extra: dict[str, str],
        expected_cpu: int,
        expected_kind: str,
        max_elapsed: float,
    ) -> dict:
        proc, out, err, elapsed = run_bench_worker(
            cpus, duration=3.0, env_extra=env_extra)
        self.assertEqual(
            proc.returncode, 1,
            msg=f"expected rc=1; stderr={err}\nstdout={out}",
        )
        failure = extract_line(out, FAILURE_PREFIX)
        self.assertIsNotNone(failure, msg=f"no failure line; stderr={err}\nstdout={out}")
        self.assertIsNone(extract_line(out, RESULT_PREFIX),
                          msg="a failed adjudication must not publish a result line")
        assert failure is not None
        faults = failure["failures"]
        self.assertTrue(faults, msg=f"failure payload without faults: {failure}")
        root = next((f for f in faults if f.get("cpu") == expected_cpu), None)
        self.assertIsNotNone(root, msg=f"no fault for cpu {expected_cpu}: {faults}")
        self.assertEqual(root["kind"], expected_kind, msg=root)
        self.assertTrue(root.get("reason"))
        self.assertIn(expected_cpu, failure["missing_cpus"])
        # Prompt detection + sibling stop: must finish well before duration.
        self.assertLess(
            elapsed, max_elapsed,
            msg=f"fault handling took {elapsed:.2f}s (max {max_elapsed}); "
                f"stderr={err}",
        )
        time.sleep(0.3)
        leftovers = _leftover_bench_workers()
        self.assertEqual(leftovers, [], msg=f"leftover workers: {leftovers}")
        print(f"\n  [fault] cpu={expected_cpu} kind={expected_kind} "
              f"elapsed={elapsed:.2f}s rc={proc.returncode} "
              f"stopped={[s['cpu'] for s in failure.get('stopped_workers', [])]}")
        print(f"  [fault] reason: {root['reason']}")
        return failure

    def test_early_exit_on_last_started_cpu_is_fast_and_stops_siblings(self) -> None:
        # Index 'last' => the highest CPU id, which is also the last process
        # the supervisor spawns.  It exits at 0.2s while the others would run
        # for 3s; the job must be adjudicated failed within ~2.5s.
        failure = self._assert_failure(
            cpus=[0, 1, 2, 3],
            env_extra={
                "BENCH_FAULT_CPU_INDEX": "last",
                "BENCH_FAULT_MODE": "early_exit",
                "BENCH_FAULT_DELAY_SECONDS": "0.2",
                "BENCH_FAULT_EXIT_CODE": "7",
            },
            expected_cpu=3,
            expected_kind="worker_exited_without_result",
            max_elapsed=2.5,
        )
        root = next(f for f in failure["failures"] if f["cpu"] == 3)
        self.assertEqual(root["exitcode"], 7)
        self.assertIn("退出码 7", root["reason"])
        stopped_cpus = {item["cpu"] for item in failure["stopped_workers"]}
        self.assertEqual(stopped_cpus, {0, 1, 2})

    def test_error_payload_marks_cpu_and_reason(self) -> None:
        failure = self._assert_failure(
            cpus=[0, 1, 2],
            env_extra={
                "BENCH_FAULT_CPU": "1",
                "BENCH_FAULT_MODE": "error",
                "BENCH_FAULT_DELAY_SECONDS": "0.1",
            },
            expected_cpu=1,
            expected_kind="worker_error",
            max_elapsed=2.5,
        )
        root = next(f for f in failure["failures"] if f["cpu"] == 1)
        self.assertIn("报错", root["reason"])
        self.assertEqual({item["cpu"] for item in failure["stopped_workers"]}, {0, 2})

    def test_normal_exit_without_result_is_failure(self) -> None:
        self._assert_failure(
            cpus=[0, 1, 2, 3],
            env_extra={
                "BENCH_FAULT_CPU": "2",
                "BENCH_FAULT_MODE": "no_result",
                "BENCH_FAULT_DELAY_SECONDS": "0.1",
            },
            expected_cpu=2,
            expected_kind="worker_no_result",
            max_elapsed=2.5,
        )

    def test_crash_with_uncaught_exception_is_abnormal_exit(self) -> None:
        proc, out, err, elapsed = run_bench_worker(
            [0, 1, 2], duration=3.0,
            env_extra={
                "BENCH_FAULT_CPU": "2",
                "BENCH_FAULT_MODE": "crash",
                "BENCH_FAULT_DELAY_SECONDS": "0.1",
            })
        self.assertEqual(proc.returncode, 1, msg=err)
        failure = extract_line(out, FAILURE_PREFIX)
        self.assertIsNotNone(failure)
        assert failure is not None
        root = next(f for f in failure["failures"] if f["cpu"] == 2)
        self.assertEqual(root["kind"], "worker_exited_without_result")
        self.assertEqual(root["exitcode"], 1)
        self.assertIn("Traceback", err)
        self.assertLess(elapsed, 2.5)
        time.sleep(0.3)
        self.assertEqual(_leftover_bench_workers(), [])

    def test_external_sigkill_of_one_cpu_worker_reproduces_reported_incident(self) -> None:
        """The original bug: kill one pinned CPU worker mid-run externally.

        Old code published the other three CPUs' counts with rc=0; the fixed
        supervisor must fail fast with CPU 3 named and stop the survivors.
        """
        cpus = [0, 1, 2, 3]
        env = {**os.environ, "PYTHONUNBUFFERED": "1"}
        t0 = time.monotonic()
        proc = subprocess.Popen(
            [PYTHON, "-m", WORKER_MODULE, "--duration", "3",
             "--cpus", ",".join(map(str, cpus))],
            cwd=str(ROOT), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, env=env,
        )
        os.sched_setaffinity(proc.pid, set(cpus))
        killed: dict[str, int | float | None] = {"pid": None, "t": None}

        def killer() -> None:
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline and killed["pid"] is None:
                for child in _proc_children(proc.pid):
                    if _cpu_affinity(child) == "3":
                        time.sleep(0.2)
                        try:
                            os.kill(child, signal.SIGKILL)
                            killed["pid"] = child
                            killed["t"] = time.monotonic() - t0
                        except ProcessLookupError:
                            pass
                        break
                time.sleep(0.05)

        thread = threading.Thread(target=killer, daemon=True)
        thread.start()
        try:
            out_b, err_b = proc.communicate(input=b"GO\n", timeout=40)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        elapsed = time.monotonic() - t0
        thread.join(timeout=2)

        self.assertIsNotNone(killed["pid"], msg="test harness failed to find cpu3 worker")
        self.assertEqual(proc.returncode, 1)
        out = out_b.decode("utf-8", errors="replace")
        err = err_b.decode("utf-8", errors="replace")
        self.assertIsNone(extract_line(out, RESULT_PREFIX))
        failure = extract_line(out, FAILURE_PREFIX)
        self.assertIsNotNone(failure, msg=f"stderr={err}")
        assert failure is not None
        root = next(f for f in failure["failures"] if f["cpu"] == 3)
        self.assertEqual(root["exitcode"], -9)
        self.assertIn("SIGKILL", root["reason"])
        # Detection + teardown right after the kill (~0.4s), not at 3s.
        self.assertLess(elapsed, 2.5, msg=f"elapsed={elapsed:.2f}s")
        self.assertGreater(elapsed, 0.2)
        time.sleep(0.3)
        self.assertEqual(_leftover_bench_workers(), [])
        print(f"\n  [external-kill] killed pid={killed['pid']} at t={killed['t']:.2f}s "
              f"job failed at t={elapsed:.2f}s")


if __name__ == "__main__":
    unittest.main(verbosity=2)
