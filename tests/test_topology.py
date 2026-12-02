"""Unit tests for CPU list parsing, topology discovery and core allocation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app.topology import CoreAllocator, discover_topology, parse_cpu_list
from tests.fake_sysfs import build_pair_topology


class ParseCpuListTests(unittest.TestCase):
    def test_ranges_and_lists(self):
        self.assertEqual(parse_cpu_list("0-3"), {0, 1, 2, 3})
        self.assertEqual(parse_cpu_list("0,2,4-5"), {0, 2, 4, 5})
        self.assertEqual(parse_cpu_list(" 10-11 , 0 "), {0, 10, 11})
        self.assertEqual(parse_cpu_list(None), set())
        self.assertEqual(parse_cpu_list(""), set())
        self.assertEqual(parse_cpu_list(b"6-7"), {6, 7})


class TopologyDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def _machine_like(self):
        # AMD Ryzen-like: 6 physical cores, contiguous sibling pairs.
        return build_pair_topology(
            self.root,
            [(0, 1), (2, 3), (4, 5), (6, 7), (8, 9), (10, 11)],
        )

    def test_full_affinity_makes_all_six_whole_cores_eligible(self):
        sys_root = self._machine_like()
        topo = discover_topology(sys_root, affinity_cpus=set(range(12)))
        self.assertEqual(topo.online_cpus, frozenset(range(12)))
        self.assertEqual(len(topo.nodes[0]), 6)
        self.assertEqual(len(topo.eligible[0]), 6)
        self.assertEqual(topo.ineligible, [])
        # Every allocated unit must be a sibling pair.
        for core in topo.eligible[0]:
            self.assertEqual(len(core.logical_cpus), 2)

    def test_partial_sibling_mask_makes_no_whole_core_eligible(self):
        sys_root = self._machine_like()
        # Only the first thread of each pair is allowed -> no complete core.
        mask = {0, 2, 4, 6, 8, 10}
        topo = discover_topology(sys_root, affinity_cpus=mask)
        self.assertEqual(topo.eligible_core_total, 0)
        self.assertEqual(len(topo.ineligible), 6)
        self.assertTrue(all("亲和掩码" in item["reason"] for item in topo.ineligible))

    def test_mask_covers_two_complete_cores(self):
        sys_root = self._machine_like()
        topo = discover_topology(sys_root, affinity_cpus={0, 1, 2, 3})
        self.assertEqual(len(topo.eligible[0]), 2)
        eligible_cpus = {c for core in topo.eligible[0] for c in core.logical_cpus}
        self.assertEqual(eligible_cpus, {0, 1, 2, 3})
        self.assertEqual(len(topo.ineligible), 4)

    def test_multi_numa_capacity_is_per_node(self):
        root = build_pair_topology(
            self.root / "multi",
            [(0, 1), (2, 3), (4, 5), (6, 7)],
            node_of_cpu={0: 0, 1: 0, 2: 0, 3: 0,
                         4: 1, 5: 1, 6: 1, 7: 1},
        )
        topo = discover_topology(root, affinity_cpus=set(range(8)))
        self.assertEqual({n: len(c) for n, c in topo.eligible.items()}, {0: 2, 1: 2})
        alloc = CoreAllocator(topo)
        self.assertTrue(alloc.capacity_exists(2))
        self.assertFalse(alloc.capacity_exists(3))
        self.assertFalse(alloc.capacity_exists(5))

        lease = alloc.allocate("job-1", 2)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.numa_node, 0)  # tie -> lowest node id
        self.assertEqual(lease.cpus, [0, 1, 2, 3])
        self.assertEqual(alloc.free_core_count(0), 0)
        self.assertEqual(alloc.free_core_count(1), 2)
        alloc.release(lease)
        self.assertTrue(lease.released)
        self.assertEqual(alloc.free_core_count(0), 2)
        # Double release is a no-op.
        alloc.release(lease)
        self.assertEqual(alloc.free_core_count(0), 2)

    def test_best_fit_picks_node_with_least_spare(self):
        root = build_pair_topology(
            self.root / "bestfit",
            [(0, 1), (2, 3), (4, 5), (6, 7), (8, 9), (10, 11)],
            node_of_cpu={**{c: 0 for c in range(0, 6)},
                         **{c: 1 for c in range(6, 12)}},
        )
        topo = discover_topology(root, affinity_cpus=set(range(12)))
        alloc = CoreAllocator(topo)
        # Node0 has 3 cores, node1 has 3 cores. Reserve one core on node0 so
        # it has 2 free vs node1's 3; a 2-core request should best-fit node0.
        first = alloc.allocate("holder", 1)
        assert first is not None and first.numa_node == 0
        lease = alloc.allocate("job", 2)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.numa_node, 0)
        alloc.release(lease)
        alloc.release(first)

    def test_allocate_returns_none_when_only_busy(self):
        sys_root = self._machine_like()
        topo = discover_topology(sys_root, affinity_cpus={0, 1, 2, 3})
        alloc = CoreAllocator(topo)
        lease = alloc.allocate("big", 2)
        self.assertIsNotNone(lease)
        # No free whole core left even though capacity exists.
        self.assertIsNone(alloc.allocate("waiting", 1))
        alloc.release(lease)
        self.assertIsNotNone(alloc.allocate("again", 1))


if __name__ == "__main__":
    unittest.main(verbosity=2)
