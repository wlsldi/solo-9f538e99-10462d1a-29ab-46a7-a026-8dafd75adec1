"""Scheduler lifecycle rules that can be exercised in-process without HTTP.

These tests use a synthetic 2-core / 4-CPU topology but still spawn the real
``app.bench_worker`` child for the dispatch/cancel path, so binding, the start
gate, process-group kill, reaping and core release are all exercised.
"""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from app.manager import JobManager
from app.topology import discover_topology
from tests.fake_sysfs import build_pair_topology


class SchedulerRulesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        # Two whole cores: pairs (0,1) and (2,3), one NUMA node.
        build_pair_topology(root, [(0, 1), (2, 3)])
        self.topo = discover_topology(root, affinity_cpus={0, 1, 2, 3})
        self.mgr = JobManager(self.topo)

    async def asyncTearDown(self) -> None:
        self._tmp.cleanup()

    async def test_queued_cancel_settles_and_never_dispatches(self) -> None:
        job = self.mgr.create_job(duration_seconds=1.0, physical_cores=1)
        self.assertIn(job.id, self.mgr._queue)

        cancelled, accepted = self.mgr.request_cancel(job.id)
        self.assertTrue(accepted)
        self.assertEqual(cancelled.state, "cancelled")
        self.assertNotIn(job.id, self.mgr._queue)

        # A later scheduler scan must not resurrect a cancelled queued job.
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "cancelled")
        self.assertIsNone(job.lease)
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

        # Cancelling an already-terminal job is not "accepted" again.
        _job2, accepted2 = self.mgr.request_cancel(job.id)
        self.assertFalse(accepted2)

    async def test_oversize_request_is_rejected_at_scan(self) -> None:
        job = self.mgr.create_job(duration_seconds=1.0, physical_cores=3)
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "failed")
        self.assertTrue(job.failure_reason)
        self.assertIn("整核", job.failure_reason)
        self.assertEqual(self.mgr._queue, [])
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

    async def test_cancel_immediately_after_dispatch_releases_after_reap(self) -> None:
        job = self.mgr.create_job(duration_seconds=0.25, physical_cores=2,
                                  name="inproc-race")
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "starting")
        self.assertIsNotNone(job.lease)
        self.assertEqual(job.lease.cpus, [0, 1, 2, 3])

        # Cancel before the runner reaches the gate; the flag is observed at
        # the post-bind checkpoint and GO is never written.
        _j, accepted = self.mgr.request_cancel(job.id)
        self.assertTrue(accepted)

        tasks = list(self.mgr._runner_tasks)
        self.assertTrue(tasks)
        await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True), timeout=30)

        self.assertEqual(job.state, "cancelled")
        events = [e["event"] for e in job.events]
        self.assertIn("affinity_bound", events)
        self.assertIn("cancel_before_gate", events)
        self.assertNotIn("start_gate_opened", events)
        self.assertIn("child_reaped", events)
        self.assertIn("cores_released", events)
        # Release happened strictly after reap.
        ts_reap = next(e["ts"] for e in job.events if e["event"] == "child_reaped")
        ts_release = next(e["ts"] for e in job.events if e["event"] == "cores_released")
        self.assertLessEqual(ts_reap, ts_release + 1e-6)
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

    async def test_gate_checkpoint_observes_preset_cancel(self) -> None:
        job = self.mgr.create_job(duration_seconds=1.0, physical_cores=1)
        job.cancel_event.set()
        self.assertTrue(await self.mgr._startup_gate_cancelled(job))

    async def test_cancel_while_running_settles_after_reap_and_release(self) -> None:
        """Regression: cancel winning the exit-vs-cancel wait while the child
        is still running must still end in state=cancelled, with the terminal
        event logged AFTER child_reaped/cores_released."""
        job = self.mgr.create_job(duration_seconds=30.0, physical_cores=1,
                                  name="inproc-run-cancel")
        self.mgr._schedule_pending()
        for _ in range(300):
            if job.state == "running":
                break
            await asyncio.sleep(0.01)
        self.assertEqual(job.state, "running", msg=f"state={job.state} events={[e['event'] for e in job.events]}")

        _j, accepted = self.mgr.request_cancel(job.id)
        self.assertTrue(accepted)

        tasks = list(self.mgr._runner_tasks)
        self.assertTrue(tasks)
        await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True), timeout=30)

        self.assertEqual(job.state, "cancelled")
        events = [e["event"] for e in job.events]
        self.assertIn("cancel_during_run", events)
        self.assertIn("child_reaped", events)
        self.assertIn("cores_released", events)
        self.assertLess(events.index("child_reaped"), events.index("cores_released"))
        self.assertEqual(events[-1], "terminal")
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)
        # No benchmark result was recorded for the cancelled long job.
        self.assertIsNone(job.ops_per_second)


if __name__ == "__main__":
    unittest.main(verbosity=2)
