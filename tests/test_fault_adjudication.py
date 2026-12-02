"""Manager-level regression: a faulty multi-CPU job fails through the API
path with the faulting CPU named and an empty score, its whole group is
reaped and the whole cores are released; a later healthy job dispatches on
the freed cores exactly as before.

Uses the real JobManager + real ``app.bench_worker`` child (only the topology
sysfs is synthetic), and drives the worker fault via the BENCH_FAULT_* hooks
inherited through the manager's child environment.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from pathlib import Path

from app.manager import JobManager
from app.topology import discover_topology
from tests.fake_sysfs import build_pair_topology

FAULT_ENV_KEYS = (
    "BENCH_FAULT_CPU",
    "BENCH_FAULT_CPU_INDEX",
    "BENCH_FAULT_MODE",
    "BENCH_FAULT_DELAY_SECONDS",
    "BENCH_FAULT_EXIT_CODE",
)


class FaultAdjudicationManagerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        # Two whole cores: sibling pairs (0,1) and (2,3), one NUMA node.
        build_pair_topology(root, [(0, 1), (2, 3)])
        self.topo = discover_topology(root, affinity_cpus={0, 1, 2, 3})
        self.mgr = JobManager(self.topo)
        self._saved_env = {k: os.environ.get(k) for k in FAULT_ENV_KEYS}

    async def asyncTearDown(self) -> None:
        for key, value in self._saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        self._tmp.cleanup()

    async def _await_runners(self, timeout: float = 45.0) -> None:
        tasks = list(self.mgr._runner_tasks)
        self.assertTrue(tasks, "expected a runner task")
        await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)

    async def test_faulty_multicpu_job_fails_naming_cpu_then_healthy_job_runs(self) -> None:
        # Fault the LAST assigned logical CPU of a 2-physical-core job
        # (lease cpus == [0,1,2,3], last started worker is cpu 3).
        os.environ["BENCH_FAULT_CPU_INDEX"] = "last"
        os.environ["BENCH_FAULT_MODE"] = "early_exit"
        os.environ["BENCH_FAULT_DELAY_SECONDS"] = "0.2"
        os.environ["BENCH_FAULT_EXIT_CODE"] = "7"

        job = self.mgr.create_job(
            duration_seconds=3.0, physical_cores=2, name="fault-multi-cpu")
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "starting")
        self.assertEqual(job.lease.cpus, [0, 1, 2, 3])

        await self._await_runners()

        # The job is failed through the normal manager adjudication path...
        self.assertEqual(job.state, "failed",
                         msg=f"state={job.state} reason={job.failure_reason} "
                             f"events={[e['event'] for e in job.events]}")
        # ...score stays empty (no partial aggregate is published)...
        self.assertIsNone(job.ops_per_second)
        self.assertIsNone(job.total_operations)
        self.assertIsNone(job.elapsed_seconds)
        # ...and the reason names the faulty CPU and the cause.
        self.assertIsNotNone(job.failure_reason)
        self.assertIn("逻辑 CPU 3", job.failure_reason)
        self.assertIn("worker_exited_without_result", job.failure_reason)
        self.assertIn("退出码 7", job.failure_reason)

        events = [e["event"] for e in job.events]
        self.assertIn("worker_adjudication_failed", events)
        self.assertIn("child_reaped", events)
        self.assertIn("process_group_reaped", events)
        self.assertIn("cores_released", events)
        # Reap -> whole-group quiesce -> release ordering is strict.
        self.assertLess(events.index("child_reaped"),
                        events.index("process_group_reaped"))
        self.assertLess(events.index("process_group_reaped"),
                        events.index("cores_released"))
        # The explicit failure terminal event carries the failed state/reason.
        terminal_events = [e for e in job.events if e["event"] == "terminal"]
        self.assertTrue(terminal_events)
        self.assertEqual(terminal_events[-1]["detail"]["state"], "failed")
        self.assertEqual(job.state, "failed")

        # Whole cores are returned only after the group is reaped.
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

        # Remove the injection: a later job with a free core must dispatch
        # and run to a real success on the released whole core.
        for key in FAULT_ENV_KEYS:
            os.environ.pop(key, None)

        healthy = self.mgr.create_job(
            duration_seconds=0.5, physical_cores=1, name="after-fault-probe")
        self.mgr._schedule_pending()
        self.assertEqual(healthy.state, "starting")
        await self._await_runners()

        self.assertEqual(healthy.state, "succeeded",
                         msg=f"state={healthy.state} reason={healthy.failure_reason} "
                             f"events={[e['event'] for e in healthy.events]}")
        self.assertIsNotNone(healthy.ops_per_second)
        self.assertGreater(healthy.ops_per_second, 0.0)
        self.assertEqual(healthy.total_operations,
                         healthy.result["total_operations"])
        # Best-fit ordering hands the first whole core (cpus 0,1) to the probe.
        self.assertEqual(healthy.lease.cpus, [0, 1])
        adjudicated = next(
            e for e in healthy.events if e["event"] == "worker_result_adjudicated")
        self.assertEqual(adjudicated["detail"]["received_cpus"], [0, 1])
        self.assertTrue(adjudicated["detail"]["all_workers_exited_zero"])
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
