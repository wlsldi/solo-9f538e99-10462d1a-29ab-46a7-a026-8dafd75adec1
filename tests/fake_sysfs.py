"""Helpers that build synthetic /sys trees for topology unit tests."""

from __future__ import annotations

from pathlib import Path


def write_file(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="ascii")


def build_pair_topology(root: Path, pairs: list[tuple[int, int]],
                        node_of_cpu: dict[int, int] | None = None,
                        package_id: int = 0) -> Path:
    """Create a sysfs tree where each (lo, hi) pair is one physical core."""
    cpu_root = root / "devices" / "system" / "cpu"
    node_root = root / "devices" / "system" / "node"
    all_cpus = sorted({c for pair in pairs for c in pair})
    write_file(cpu_root / "online", ",".join(_ranges(all_cpus)))

    core_index = 0
    for lo, hi in pairs:
        for cpu in (lo, hi):
            topo = cpu_root / f"cpu{cpu}" / "topology"
            write_file(topo / "physical_package_id", str(package_id))
            write_file(topo / "core_id", str(core_index))
            write_file(topo / "thread_siblings_list", f"{lo}-{hi}")
        core_index += 1

    node_of_cpu = node_of_cpu or {c: 0 for c in all_cpus}
    nodes: dict[int, list[int]] = {}
    for cpu, node in node_of_cpu.items():
        nodes.setdefault(node, []).append(cpu)
    for node, cpus in sorted(nodes.items()):
        write_file(node_root / f"node{node}" / "cpulist",
                   ",".join(_ranges(sorted(cpus))))
    return root


def _ranges(cpus: list[int]) -> list[str]:
    if not cpus:
        return []
    ranges: list[str] = []
    start = prev = cpus[0]
    for c in cpus[1:]:
        if c == prev + 1:
            prev = c
            continue
        ranges.append(f"{start}-{prev}" if start != prev else str(start))
        start = prev = c
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ranges
