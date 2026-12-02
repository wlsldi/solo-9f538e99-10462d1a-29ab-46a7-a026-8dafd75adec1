"""CPU / NUMA topology discovery and whole-core allocation.

The scheduler's allocation unit is a *whole physical core* inside one NUMA
node.  A physical core is only considered allocatable when **every online
logical CPU belonging to that core is present in the service process's
affinity mask** (``os.sched_getaffinity``).  Cores that cannot be assembled
from the mask are simply not offered to jobs; a request that exceeds the
eligible capacity of every NUMA node is rejected at dispatch time.

The sysfs reading / parsing helpers are pure-ish and accept a synthetic
``sys_root`` so the rules can be unit tested without touching the real
machine topology.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

DEFAULT_SYS_ROOT = Path("/sys")


def parse_cpu_list(text: str | bytes | None) -> set[int]:
    """Parse a kernel CPU list such as ``0-1,3,5-7`` into a set of ints."""
    if text is None:
        return set()
    if isinstance(text, bytes):
        text = text.decode("ascii", errors="replace")
    cpus: set[int] = set()
    for chunk in text.strip().split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo_s, hi_s = chunk.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if lo > hi:
                lo, hi = hi, lo
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(chunk))
    return cpus


def _read(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii", errors="replace")
    except (OSError, ValueError):
        return None


@dataclass(frozen=True)
class PhysicalCore:
    """One physical core (the scheduling unit)."""

    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: tuple[int, ...]

    @property
    def key(self) -> tuple[int, int, int]:
        return (self.numa_node, self.package_id, self.core_id)

    def to_dict(self) -> dict:
        return {
            "numa_node": self.numa_node,
            "package_id": self.package_id,
            "core_id": self.core_id,
            "logical_cpus": list(self.logical_cpus),
        }


@dataclass
class Topology:
    online_cpus: frozenset[int]
    affinity_cpus: frozenset[int]
    # numa node id -> every physical core discovered on that node
    nodes: dict[int, list[PhysicalCore]] = field(default_factory=dict)
    # numa node id -> cores that satisfy the full-sibling-in-mask rule
    eligible: dict[int, list[PhysicalCore]] = field(default_factory=dict)
    ineligible: list[dict] = field(default_factory=list)

    @property
    def eligible_core_total(self) -> int:
        return sum(len(cores) for cores in self.eligible.values())

    def max_eligible_per_node(self) -> int:
        return max((len(c) for c in self.eligible.values()), default=0)

    def bound_summary(self) -> dict:
        return {
            "online_cpus": sorted(self.online_cpus),
            "service_affinity_cpus": sorted(self.affinity_cpus),
            "numa_nodes": [
                {
                    "numa_node": node,
                    "physical_cores": len(self.nodes.get(node, [])),
                    "eligible_whole_cores": len(self.eligible.get(node, [])),
                    "cores": [c.to_dict() for c in self.nodes.get(node, [])],
                }
                for node in sorted(self.nodes)
            ],
            "ineligible_cores": self.ineligible,
        }


def discover_topology(
    sys_root: Path | str = DEFAULT_SYS_ROOT,
    affinity_cpus: Iterable[int] | None = None,
) -> Topology:
    """Discover topology from ``sys_root`` (normally ``/sys``).

    ``affinity_cpus`` defaults to the calling process's current affinity mask.
    """
    root = Path(sys_root)
    cpu_root = root / "devices" / "system" / "cpu"
    node_root = root / "devices" / "system" / "node"

    online = parse_cpu_list(_read(cpu_root / "online"))
    if not online:  # pragma: no cover - fallback for weird environments
        online = set(range(os.cpu_count() or 1))

    if affinity_cpus is None:
        try:
            affinity = frozenset(os.sched_getaffinity(0))
        except (AttributeError, OSError):  # pragma: no cover - non-Linux
            affinity = frozenset(online)
    else:
        affinity = frozenset(affinity_cpus)

    # --- map logical CPU -> NUMA node via node/nodeN/cpulist ---
    cpu_to_node: dict[int, int] = {}
    node_dirs: list[Path] = []
    if node_root.is_dir():
        node_dirs = sorted(
            p for p in node_root.glob("node[0-9]*") if p.is_dir()
        )
    for ndir in node_dirs:
        try:
            node_id = int(ndir.name[4:])
        except ValueError:
            continue
        cpus = parse_cpu_list(_read(ndir / "cpulist"))
        for cpu in cpus:
            cpu_to_node[cpu] = node_id
    for cpu in online:
        cpu_to_node.setdefault(cpu, 0)

    # --- group logical CPUs into physical cores ---
    cores_by_key: dict[tuple[int, int, int], PhysicalCore] = {}
    for cpu in sorted(online):
        topo_dir = cpu_root / f"cpu{cpu}" / "topology"
        pkg_s = _read(topo_dir / "physical_package_id")
        core_s = _read(topo_dir / "core_id")
        sib_s = _read(topo_dir / "thread_siblings_list")

        package_id = int(pkg_s.strip()) if pkg_s and pkg_s.strip().lstrip("-").isdigit() else 0
        core_id = int(core_s.strip()) if core_s and core_s.strip().lstrip("-").isdigit() else cpu
        siblings = parse_cpu_list(sib_s)
        if not siblings:
            # No topology file (e.g. synthetic/minimal sysfs): treat the CPU
            # itself as a one-thread core.
            siblings = {cpu}
        # Canonical member set is the kernel's thread_siblings_list, restricted
        # to online CPUs (the kernel list already only contains present ones).
        members = tuple(sorted(siblings & online)) or (cpu,)
        numa_node = cpu_to_node.get(cpu, 0)
        key = (numa_node, package_id, core_id)
        if key not in cores_by_key:
            cores_by_key[key] = PhysicalCore(
                numa_node=numa_node,
                package_id=package_id,
                core_id=core_id,
                logical_cpus=members,
            )

    nodes: dict[int, list[PhysicalCore]] = {}
    for core in cores_by_key.values():
        nodes.setdefault(core.numa_node, []).append(core)
    for node_cores in nodes.values():
        node_cores.sort(key=lambda c: (c.core_id, c.logical_cpus))

    # Every NUMA node that has CPUs gets an entry even if sysfs node dirs miss.
    for node in sorted(set(cpu_to_node.values())):
        nodes.setdefault(node, [])

    topo = Topology(
        online_cpus=frozenset(online),
        affinity_cpus=frozenset(affinity),
        nodes=nodes,
    )

    # --- eligibility: whole core must be fully inside the service mask ---
    for node, node_cores in sorted(nodes.items()):
        for core in node_cores:
            missing_online = [c for c in core.logical_cpus if c not in online]
            missing_mask = [c for c in core.logical_cpus if c not in affinity]
            if not missing_online and not missing_mask:
                topo.eligible.setdefault(node, []).append(core)
            else:
                reasons = []
                if missing_online:
                    reasons.append(f"离线逻辑CPU {missing_online}")
                if missing_mask:
                    reasons.append(
                        f"同核兄弟线程 {missing_mask} 不在服务进程亲和掩码 "
                        f"{sorted(affinity)} 内"
                    )
                topo.ineligible.append(
                    {
                        **core.to_dict(),
                        "reason": "; ".join(reasons),
                    }
                )
    for node_cores in topo.eligible.values():
        node_cores.sort(key=lambda c: (c.core_id, c.logical_cpus))

    return topo


@dataclass
class CoreLease:
    """A reservation of whole cores for one job."""

    job_id: str
    numa_node: int
    cores: list[PhysicalCore]
    released: bool = False

    @property
    def cpus(self) -> list[int]:
        out: list[int] = []
        for core in self.cores:
            out.extend(core.logical_cpus)
        return sorted(set(out))

    def to_dict(self) -> dict:
        return {
            "numa_node": self.numa_node,
            "cores": [c.to_dict() for c in self.cores],
            "bound_cpus": self.cpus,
        }


class CoreAllocator:
    """Tracks free whole cores per NUMA node.

    All state is mutated from the single asyncio event-loop thread, so no
    locking is needed.  A lease is returned to the pool only by
    :meth:`release`, which the job runner calls *after* the benchmark child
    has exited and been reaped.
    """

    def __init__(self, topology: Topology):
        self.topology = topology
        self.free: dict[int, set[tuple[int, int, int]]] = {
            node: {c.key for c in cores} for node, cores in topology.eligible.items()
        }
        self._cores_by_key: dict[tuple[int, int, int], PhysicalCore] = {
            c.key: c
            for cores in topology.eligible.values()
            for c in cores
        }
        self.held_by_job: dict[str, CoreLease] = {}

    def free_core_count(self, node: int) -> int:
        return len(self.free.get(node, set()))

    def free_snapshot(self) -> dict[int, list[dict]]:
        return {
            node: [self._cores_by_key[k].to_dict() for k in sorted(keys)]
            for node, keys in sorted(self.free.items())
        }

    def capacity_exists(self, physical_cores: int) -> bool:
        """True if some NUMA node can ever host that many whole cores."""
        return any(len(cores) >= physical_cores for cores in self.topology.eligible.values())

    def capacity_report(self, physical_cores: int) -> str:
        counts = {
            node: len(self.topology.eligible.get(node, []))
            for node in sorted(self.topology.nodes)
        }
        return (
            f"请求 {physical_cores} 个物理整核，但各 NUMA 节点在服务进程亲和掩码内"
            f"可凑出的整核数为 {counts}；没有任何同一 NUMA 节点能提供 "
            f"{physical_cores} 个全部满足『同核在线逻辑CPU均在掩码内』的整核"
        )

    def allocate(self, job_id: str, physical_cores: int) -> CoreLease | None:
        """Reserve ``physical_cores`` free whole cores on one NUMA node.

        Returns ``None`` when no single node currently has enough *free*
        eligible cores (the job should stay queued).  Uses best-fit among
        fitting nodes (fewest currently-free cores that still fit, tie broken
        by NUMA id) and deterministic core ordering.
        """
        candidates: list[tuple[int, int]] = []
        for node, keys in self.free.items():
            if len(keys) >= physical_cores:
                candidates.append((len(keys), node))
        if not candidates:
            return None
        _, node = min(candidates, key=lambda item: (item[0], item[1]))
        chosen_keys = sorted(self.free[node])[:physical_cores]
        self.free[node].difference_update(chosen_keys)
        cores = [self._cores_by_key[k] for k in chosen_keys]
        lease = CoreLease(job_id=job_id, numa_node=node, cores=cores)
        self.held_by_job[job_id] = lease
        return lease

    def release(self, lease: CoreLease) -> None:
        if lease.released:
            return
        lease.released = True
        for core in lease.cores:
            self.free.setdefault(lease.numa_node, set()).add(core.key)
        self.held_by_job.pop(lease.job_id, None)
