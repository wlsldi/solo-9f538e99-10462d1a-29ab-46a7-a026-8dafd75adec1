"""Job lifecycle management and whole-core scheduling.

Concurrency model
-----------------
Everything runs in one asyncio event loop (uvicorn runs a single worker).
Core allocation / queue mutation are synchronous sections, so the scheduler
and HTTP handlers never race inside an allocation.  Each job owns one
benchmark child process (spawned in its own process group) and a runner task
that drives:

    queued -> starting (cores reserved, child spawned, affinity bound and
             verified, start gate closed) -> running (GO sent)
          -> succeeded | failed | cancelled

Invariants enforced here:

* A job is only ever assigned whole cores from ONE NUMA node, and only cores
  whose full sibling set lies inside the service affinity mask.
* The benchmark is told to start (``GO``) only after ``sched_setaffinity``
  succeeded and was read back equal to the requested mask, and after a final
  cancellation check.
* Cancellation accepted while ``starting`` sets a flag/event; the gate is
  never opened afterwards (the startup delay loop and the post-bind checkpoint
  both observe it).
* Cores stay reserved until the child has been signalled (SIGTERM then
  SIGKILL), exited and been reaped via ``proc.wait()``.  Only then is the
  lease returned to the allocator and the scheduler woken.
* The queue is scanned in submission order but *any* job that currently fits
  the free cores is dispatched; a head job that cannot fit does not block
  smaller jobs behind it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import settings
from .models import JobOut
from .topology import CoreLease, CoreAllocator, Topology, discover_topology

logger = logging.getLogger("cpu_sched.manager")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TERMINAL_STATES = {"succeeded", "cancelled", "failed"}


class BindError(RuntimeError):
    """Raised when spawning or affinity-binding the benchmark child fails."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class Job:
    id: str
    duration_seconds: float
    physical_cores: int
    name: str | None = None
    state: str = "queued"
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_requested: bool = False
    lease: CoreLease | None = None
    proc: asyncio.subprocess.Process | None = None
    pid: int | None = None
    ops_per_second: float | None = None
    total_operations: int | None = None
    elapsed_seconds: float | None = None
    result: dict[str, Any] | None = None
    failure_reason: str | None = None
    created_at: str = field(default_factory=_now_iso)
    started_at: str | None = None
    finished_at: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)

    def add_event(self, event: str, detail: dict[str, Any] | None = None) -> None:
        self.events.append({"ts": time.time(), "event": event, "detail": detail or {}})
        logger.info("job=%s %s %s", self.id, event, detail or "")


class JobManager:
    def __init__(self, topology: Topology | None = None) -> None:
        self.topology = topology or discover_topology()
        self.allocator = CoreAllocator(self.topology)
        self._jobs: dict[str, Job] = {}
        self._queue: list[str] = []
        self._wake = asyncio.Event()
        self._scheduler_task: asyncio.Task | None = None
        self._runner_tasks: set[asyncio.Task] = set()
        self._closing = False

    # ------------------------------------------------------------------ lifespan
    async def start(self) -> None:
        self._scheduler_task = asyncio.create_task(self._scheduler_loop(), name="scheduler")
        logger.info(
            "scheduler started: online=%s affinity=%s eligible_whole_cores=%d nodes=%s",
            sorted(self.topology.online_cpus),
            sorted(self.topology.affinity_cpus),
            self.topology.eligible_core_total,
            {n: len(c) for n, c in self.topology.eligible.items()},
        )

    async def aclose(self) -> None:
        self._closing = True
        self._wake.set()
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            try:
                await self._scheduler_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        for job in self._jobs.values():
            if job.state not in TERMINAL_STATES:
                job.cancel_requested = True
                job.cancel_event.set()
        if self._runner_tasks:
            await asyncio.wait_for(
                asyncio.gather(*list(self._runner_tasks), return_exceptions=True),
                timeout=max(15.0, settings.cancel_grace_seconds + 10.0),
            )

    # ------------------------------------------------------------------ queries
    def get(self, job_id: str) -> Job:
        try:
            return self._jobs[job_id]
        except KeyError as exc:
            raise KeyError(job_id) from exc

    def list_jobs(self) -> list[Job]:
        return [self._jobs[jid] for jid in reversed(self._jobs)]

    def counts(self) -> tuple[int, int]:
        active = sum(1 for j in self._jobs.values() if j.state in {"starting", "running"})
        queued = sum(1 for j in self._jobs.values() if j.state == "queued")
        return active, queued

    def topology_out(self) -> dict[str, Any]:
        free = self.allocator.free_snapshot()
        nodes = []
        for node, cores in sorted(self.topology.nodes.items()):
            nodes.append(
                {
                    "numa_node": node,
                    "physical_cores": len(cores),
                    "eligible_whole_cores": len(self.topology.eligible.get(node, [])),
                    "free_whole_cores": len(free.get(node, [])),
                    "cores": [c.to_dict() for c in cores],
                }
            )
        return {
            "online_cpus": sorted(self.topology.online_cpus),
            "service_affinity_cpus": sorted(self.topology.affinity_cpus),
            "eligible_whole_core_total": self.topology.eligible_core_total,
            "nodes": nodes,
            "ineligible_cores": self.topology.ineligible,
        }

    def to_out(self, job: Job, include_events: bool = False) -> JobOut:
        from .models import AllocatedCore, JobEvent

        cores = [AllocatedCore(**c.to_dict()) for c in job.lease.cores] if job.lease else []
        return JobOut(
            id=job.id,
            name=job.name,
            duration_seconds=job.duration_seconds,
            physical_cores=job.physical_cores,
            state=job.state,  # type: ignore[arg-type]
            cancel_requested=job.cancel_requested,
            numa_node=job.lease.numa_node if job.lease else None,
            allocated_cores=cores,
            bound_cpus=job.lease.cpus if job.lease else [],
            pid=job.pid,
            ops_per_second=job.ops_per_second,
            total_operations=job.total_operations,
            elapsed_seconds=job.elapsed_seconds,
            failure_reason=job.failure_reason,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            events=[JobEvent(**e) for e in job.events] if include_events else [],
        )

    # ------------------------------------------------------------------ submit
    def create_job(self, duration_seconds: float, physical_cores: int,
                   name: str | None = None) -> Job:
        if len(self._jobs) >= settings.max_jobs:
            raise RuntimeError(f"作业记录数已达上限 {settings.max_jobs}，请先清理历史作业")
        job = Job(
            id=uuid.uuid4().hex[:12],
            duration_seconds=float(duration_seconds),
            physical_cores=int(physical_cores),
            name=name,
        )
        self._jobs[job.id] = job
        self._queue.append(job.id)
        job.add_event(
            "accepted",
            {
                "duration_seconds": job.duration_seconds,
                "physical_cores": job.physical_cores,
                "name": job.name,
            },
        )
        self._wake.set()
        return job

    # ------------------------------------------------------------------ cancel
    def request_cancel(self, job_id: str) -> tuple[Job, bool]:
        job = self.get(job_id)
        if job.state in TERMINAL_STATES:
            return job, False
        if not job.cancel_requested:
            job.add_event("cancel_requested", {"from_state": job.state})
        job.cancel_requested = True
        job.cancel_event.set()
        if job.state == "queued":
            # Never allocated anything: settle immediately and drop the queue
            # entry so the scheduler cannot dispatch it later.
            try:
                self._queue.remove(job.id)
            except ValueError:
                pass
            job.state = "cancelled"
            job.finished_at = _now_iso()
            job.failure_reason = "作业在排队等待阶段被取消：未分配整核、未启动跑分"
            job.add_event("cancelled_while_queued")
            job.add_event("terminal", {"state": "cancelled"})
            self._wake.set()
        return job, True

    # ------------------------------------------------------------------ scheduler
    async def _scheduler_loop(self) -> None:
        while not self._closing:
            try:
                await asyncio.wait_for(self._wake.wait(),
                                       timeout=settings.scheduler_tick_seconds)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            try:
                self._schedule_pending()
            except Exception:  # noqa: BLE001 - scheduler must survive
                logger.exception("scheduler scan failed")

    def _schedule_pending(self) -> None:
        """One scan of the queue; dispatch every job that currently fits."""
        pending = list(self._queue)
        self._queue.clear()
        for job_id in pending:
            job = self._jobs.get(job_id)
            if job is None or job.state != "queued":
                continue
            if job.cancel_requested:
                job.state = "cancelled"
                job.finished_at = _now_iso()
                job.failure_reason = "取消已受理，作业不再派工"
                job.add_event("terminal", {"state": "cancelled"})
                continue

            n = job.physical_cores
            if not self.allocator.capacity_exists(n):
                # The request can never be assembled from eligible whole cores
                # on any single NUMA node -> reject dispatch with a reason.
                job.state = "failed"
                job.failure_reason = self.allocator.capacity_report(n)
                job.finished_at = _now_iso()
                job.add_event("dispatch_rejected", {"reason": job.failure_reason})
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
                continue

            lease = self.allocator.allocate(job_id, n)
            if lease is None:
                # Cores are busy right now; stay queued.  Later jobs are still
                # scanned so smaller jobs with enough free cores can start.
                self._queue.append(job_id)
                continue

            job.lease = lease
            job.state = "starting"
            job.add_event("cores_allocated", lease.to_dict())
            task = asyncio.create_task(self._run_job(job_id), name=f"job-{job_id}")
            self._runner_tasks.add(task)
            task.add_done_callback(self._runner_tasks.discard)

    # ------------------------------------------------------------------ runner
    async def _run_job(self, job_id: str) -> None:
        job = self._jobs[job_id]
        try:
            await self._execute_job(job)
        except asyncio.CancelledError:
            job.add_event("runner_task_cancelled")
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("job %s failed with unexpected error", job_id)
            if job.state not in TERMINAL_STATES:
                job.state = "failed"
                job.failure_reason = f"调度器内部错误: {type(exc).__name__}: {exc}"
                job.finished_at = _now_iso()
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
        finally:
            # THE release point: kill if needed, wait for the child to exit and
            # be reaped, and only then return the cores to the pool.
            await self._reap_and_release(job)
            self._wake.set()

    async def _execute_job(self, job: Job) -> None:
        assert job.lease is not None
        cpus = job.lease.cpus
        cmd = [
            sys.executable,
            "-m",
            "app.bench_worker",
            "--duration",
            f"{job.duration_seconds:g}",
            "--cpus",
            ",".join(str(c) for c in cpus),
        ]
        job.add_event("child_spawning", {"command": cmd, "cwd": str(PROJECT_ROOT)})
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(PROJECT_ROOT),
                start_new_session=True,  # own process group for group kill
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        except OSError as exc:
            raise BindError(f"启动内置基准子进程失败: {exc!r}") from exc

        job.proc = proc
        job.pid = proc.pid
        job.add_event("child_spawned", {"pid": proc.pid})

        # ---- bind the child BEFORE any benchmark code is allowed to run ----
        try:
            os.sched_setaffinity(proc.pid, set(cpus))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核失败 sched_setaffinity(pid={proc.pid}, cpus={cpus}): {exc}"
            ) from exc
        try:
            actual = sorted(os.sched_getaffinity(proc.pid))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(f"绑核校验失败 sched_getaffinity(pid={proc.pid}): {exc}") from exc
        if actual != sorted(cpus):
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核校验不一致: 期望逻辑CPU {sorted(cpus)}，子进程实际掩码 {actual}"
            )
        job.add_event(
            "affinity_bound",
            {"pid": proc.pid, "bound_cpus": actual, "verified": True},
        )

        # Drain pipes concurrently so a verbose child can never block.
        stdout_task = asyncio.create_task(proc.stdout.read())  # type: ignore[union-attr]
        stderr_task = asyncio.create_task(proc.stderr.read())  # type: ignore[union-attr]

        # ---- cancellable startup window (gate still closed) ----
        if await self._startup_gate_cancelled(job):
            # Terminal state is settled by _reap_and_release in _run_job's
            # finally, AFTER kill -> reap -> release; so a poller never sees
            # 'cancelled' while the cores are still reserved.
            job.failure_reason = (
                "取消在启动阶段受理：绑核虽已就绪，开始闸门未开启，跑分未派发"
            )
            job.add_event("cancel_before_gate", {"bound_cpus": cpus})
            return

        # ---- open the gate: benchmark may start now ----
        try:
            assert proc.stdin is not None
            proc.stdin.write(b"GO\n")
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError, RuntimeError) as exc:
            job.add_event("gate_write_error", {"error": repr(exc)})
        job.add_event("start_gate_opened", {"pid": proc.pid})
        job.state = "running"
        job.started_at = _now_iso()
        job.add_event(
            "benchmark_running",
            {"bound_cpus": cpus, "duration_seconds": job.duration_seconds},
        )

        # ---- run until the benchmark exits or cancel is accepted ----
        exited = await self._wait_exit_or_cancel(proc, job.cancel_event)

        if job.cancel_requested and not exited:
            job.failure_reason = "作业运行中被取消，基准进程组将被终止并回收"
            job.add_event("cancel_during_run", {"pid": proc.pid})
            # The finally block performs SIGTERM/SIGKILL + reap + release and
            # then settles job.state = cancelled.
            return

        if job.cancel_requested:
            # Cancel raced with natural exit; the accepted cancel wins the
            # terminal state, which the finally settles after reaping.
            job.failure_reason = job.failure_reason or "作业结束时刻取消已受理"
            job.add_event("cancel_after_exit_race", {"returncode": proc.returncode})
            return

        stdout_text, stderr_text = await self._drain_outputs(stdout_task, stderr_task)

        # The benchmark supervisor reports a structured adjudication failure
        # when ANY assigned logical-CPU worker failed / errored / returned no
        # count.  This takes precedence over the bare return-code path so the
        # API can name the faulty CPU(s) and the reason; the score stays null.
        worker_failure = self._parse_worker_failure_line(stdout_text)
        if worker_failure is not None:
            reason = self._failure_reason_from_worker_failure(
                worker_failure, proc.returncode, stderr_text)
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event(
                "worker_adjudication_failed",
                {"failure": worker_failure, "returncode": proc.returncode},
            )
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        rc = proc.returncode
        if rc is not None and rc != 0:
            reason = self._failure_reason_from_output(rc, stderr_text, stdout_text)
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("benchmark_exited", {"returncode": rc})
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        result = self._parse_result_line(stdout_text)
        if result is None:
            tail = self._tail(stderr_text, 2000)
            reason = "基准子进程已退出但未返回有效的结果行"
            if tail:
                reason += f"；stderr 摘要: {tail}"
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        # Defense-in-depth: a success result is accepted ONLY when every CPU
        # this job was bound to has a count from a normally-exited worker.
        # The fixed bench_worker already enforces this all-or-nothing rule;
        # this check keeps the API from ever publishing a partial aggregate
        # if a future worker variant / older child violates the protocol.
        completeness_problems = self._result_completeness_problems(result, cpus)
        if completeness_problems:
            reason = (
                "多 CPU 跑分结果完整性判定失败，总成绩留空："
                + "；".join(completeness_problems)
            )
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event(
                "worker_result_incomplete",
                {"problems": completeness_problems, "result": result},
            )
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        job.result = result
        job.total_operations = int(result.get("total_operations") or 0)
        job.ops_per_second = float(result.get("ops_per_second") or 0.0)
        job.elapsed_seconds = float(result.get("wall_elapsed_seconds") or 0.0)
        warnings = result.get("warnings") or []
        if warnings:
            job.add_event("benchmark_warnings", {"warnings": warnings})
        per_cpu = result.get("per_cpu") or []
        job.add_event(
            "worker_result_adjudicated",
            {
                "expected_cpus": cpus,
                "received_cpus": sorted(
                    int(item["cpu"]) for item in per_cpu
                    if isinstance(item, dict) and item.get("cpu") is not None
                ),
                "per_cpu": [
                    {
                        "cpu": item.get("cpu"),
                        "operations": item.get("operations"),
                        "exitcode": item.get("exitcode"),
                    }
                    for item in per_cpu if isinstance(item, dict)
                ],
                "all_workers_exited_zero": all(
                    item.get("exitcode") in (None, 0)
                    for item in per_cpu if isinstance(item, dict)
                ),
            },
        )
        job.state = "succeeded"
        job.finished_at = _now_iso()
        job.add_event(
            "benchmark_finished",
            {
                "returncode": rc,
                "ops_per_second": job.ops_per_second,
                "total_operations": job.total_operations,
                "elapsed_seconds": job.elapsed_seconds,
                "logical_cpus": result.get("logical_cpus"),
                "cpu_count_used": result.get("cpu_count_used"),
            },
        )
        job.add_event("terminal", {"state": "succeeded"})

    async def _startup_gate_cancelled(self, job: Job) -> bool:
        """Check cancellation at the post-bind / pre-GO checkpoint and during
        the optional configurable startup delay."""
        if job.cancel_event.is_set():
            return True
        delay = settings.startup_gate_delay_seconds
        if delay <= 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(job.cancel_event.wait(),
                                       timeout=min(0.02, remaining))
                return True  # cancel event became set
            except asyncio.TimeoutError:
                continue

    @staticmethod
    async def _wait_exit_or_cancel(proc: asyncio.subprocess.Process,
                                   cancel_event: asyncio.Event) -> bool:
        """Return True if the child exited first, False if cancel fired first."""
        exit_task = asyncio.create_task(proc.wait())
        cancel_task = asyncio.create_task(cancel_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {exit_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED
            )
            return exit_task in done and proc.returncode is not None
        finally:
            for task in (exit_task, cancel_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(exit_task, cancel_task, return_exceptions=True)

    async def _drain_outputs(self, stdout_task: asyncio.Task,
                             stderr_task: asyncio.Task) -> tuple[str, str]:
        try:
            stdout_b = await asyncio.wait_for(
                stdout_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stdout_b = b""
        try:
            stderr_b = await asyncio.wait_for(
                stderr_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stderr_b = b""
        return (
            stdout_b.decode("utf-8", errors="replace") if stdout_b else "",
            stderr_b.decode("utf-8", errors="replace") if stderr_b else "",
        )

    async def _await_process_group_quiesced(
        self, job: Job, proc: asyncio.subprocess.Process
    ) -> None:
        """Wait until the benchmark's whole process group is gone.

        The group leader is the ``bench_worker`` child; its per-logical-CPU
        workers are in the same group (``start_new_session=True``).  Zombies
        (already exited, awaiting reaping) hold no CPU and are treated as
        quiesced; a still-running member after the short wait gets SIGKILLed
        group-wide.  This runs BEFORE the core lease is released.
        """
        pgid = proc.pid
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        escalated = False
        while True:
            members, live_members = self._process_group_state(pgid)
            if not members or not live_members:
                break
            if loop.time() >= deadline:
                logger.error(
                    "job %s process group pgid=%s still has live members after "
                    "quiesce wait; escalating SIGKILL", job.id, pgid,
                )
                job.add_event("process_group_kill_escalation", {"pgid": pgid})
                self._signal_group(proc, signal.SIGKILL)
                escalated = True
                await asyncio.sleep(0.5)
                break
            await asyncio.sleep(0.05)
        _members, live_after = self._process_group_state(pgid)
        job.add_event(
            "process_group_reaped",
            {"pgid": pgid, "escalated_sigkill": escalated,
             "live_members_remaining": live_after},
        )

    @staticmethod
    def _process_group_state(pgid: int) -> tuple[bool, bool]:
        """Scan /proc for the group.

        Returns ``(any_member, any_live_member)``; zombie processes count as
        members but not live.  Falls back to ``killpg(0)`` when /proc is
        unavailable.
        """
        any_member = False
        any_live = False
        try:
            for proc_dir in Path("/proc").iterdir():
                if not proc_dir.name.isdigit():
                    continue
                try:
                    stat_text = (proc_dir / "stat").read_text()
                    rest = stat_text[stat_text.rindex(")") + 2:]
                    fields = rest.split()
                    state = fields[0]
                    pgrp = int(fields[2])
                except (OSError, ValueError, IndexError):
                    continue
                if pgrp != pgid:
                    continue
                any_member = True
                if state != "Z":
                    any_live = True
        except OSError:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                return False, False
            except OSError:
                return True, True
            return True, True
        return any_member, any_live

    # ------------------------------------------------------------------ reap
    def _signal_group(self, proc: asyncio.subprocess.Process, sig: int) -> None:
        try:
            os.killpg(proc.pid, sig)
            return
        except ProcessLookupError:
            return
        except OSError:
            pass
        try:
            proc.send_signal(sig)
        except Exception:  # noqa: BLE001
            logger.debug("send_signal(%s) failed for pid %s", sig, proc.pid)

    async def _reap_and_release(self, job: Job) -> None:
        proc = job.proc
        if proc is not None:
            if proc.returncode is None:
                self._signal_group(proc, signal.SIGTERM)
                try:
                    await asyncio.wait_for(
                        proc.wait(), timeout=settings.cancel_grace_seconds)
                except asyncio.TimeoutError:
                    job.add_event("kill_escalation", {"signal": "SIGKILL"})
                    self._signal_group(proc, signal.SIGKILL)
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=10.0)
                    except asyncio.TimeoutError:
                        logger.error(
                            "job %s child pid %s still alive after SIGKILL",
                            job.id, proc.pid,
                        )
            # proc.wait() has returned => the direct child is exited and
            # reaped by the event-loop child watcher.
            job.add_event(
                "child_reaped",
                {"pid": proc.pid, "returncode": proc.returncode},
            )
            # The per-CPU workers live in the same process group.  The fixed
            # bench_worker stops and joins them before it exits on a fault,
            # but wait explicitly for the whole group to quiesce before the
            # cores are returned to the allocator.
            await self._await_process_group_quiesced(job, proc)

        if job.lease is not None and not job.lease.released:
            cpus = job.lease.cpus
            node = job.lease.numa_node
            self.allocator.release(job.lease)
            job.add_event(
                "cores_released",
                {"numa_node": node, "bound_cpus": cpus},
            )

        # Settle the terminal state LAST, after the child has been reaped and
        # the lease returned to the allocator.  Normal success/failure paths
        # already set their terminal state inside _execute_job; cancellation
        # paths arrive here still active and are settled exactly now.
        if job.state not in TERMINAL_STATES:
            if job.cancel_requested:
                job.state = "cancelled"
                job.failure_reason = job.failure_reason or (
                    "作业被取消：基准进程组已终止并回收，所领整核已释放"
                )
            else:
                job.state = "failed"
                job.failure_reason = job.failure_reason or "作业结束但未记录终态"
            job.finished_at = _now_iso()
            job.add_event(
                "terminal",
                {"state": job.state, "reason": job.failure_reason},
            )
        elif job.finished_at is None:
            job.finished_at = _now_iso()

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _tail(text: str, limit: int = 2000) -> str:
        text = text.strip()
        if len(text) <= limit:
            return text
        return "..." + text[-limit:]

    def _failure_reason_from_output(self, rc: int, stderr_text: str,
                                    stdout_text: str) -> str:
        tail = self._tail(stderr_text, 1500)
        if not tail:
            result_hint = self._parse_result_line(stdout_text)
            if result_hint and result_hint.get("warnings"):
                tail = "; ".join(result_hint["warnings"])[:1500]
        reason = f"基准子进程异常退出（returncode={rc}）"
        if tail:
            reason += f"；stderr: {tail}"
        return reason

    @staticmethod
    def _parse_result_line(stdout_text: str) -> dict[str, Any] | None:
        for line in stdout_text.splitlines():
            line = line.strip()
            if line.startswith("BENCH_RESULT_JSON "):
                payload = line[len("BENCH_RESULT_JSON "):].strip()
                try:
                    data = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict):
                    return data
        return None

    @staticmethod
    def _parse_worker_failure_line(stdout_text: str) -> dict[str, Any] | None:
        for line in stdout_text.splitlines():
            line = line.strip()
            if line.startswith("BENCH_FAILURE_JSON "):
                payload = line[len("BENCH_FAILURE_JSON "):].strip()
                try:
                    data = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict) and isinstance(data.get("failures"), list):
                    return data
        return None

    def _failure_reason_from_worker_failure(
        self,
        failure: dict[str, Any],
        rc: int | None,
        stderr_text: str,
    ) -> str:
        """Build the user-facing failure reason naming the faulty CPU(s)."""
        parts: list[str] = []
        for item in failure.get("failures") or []:
            if not isinstance(item, dict):
                continue
            cpu = item.get("cpu")
            kind = item.get("kind") or "worker_fault"
            reason = item.get("reason") or kind
            exitcode = item.get("exitcode")
            code_hint = "" if exitcode is None else f"（worker exitcode={exitcode}）"
            parts.append(f"逻辑 CPU {cpu} 的 worker 故障[{kind}]{code_hint}: {reason}")
        stopped = failure.get("stopped_workers") or []
        stopped_cpus = [
            item.get("cpu") for item in stopped if isinstance(item, dict)
        ]
        if stopped_cpus:
            parts.append(
                "监督器已在故障发现后立即终止本作业其余 worker"
                f"（逻辑 CPU {', '.join(str(c) for c in stopped_cpus)}）并回收全组进程"
            )
        missing = failure.get("missing_cpus") or []
        if missing:
            parts.append(f"未交回运算数的逻辑 CPU: {', '.join(map(str, missing))}")
        if not parts:
            parts.append("基准 worker 报告多 CPU 结果判定失败但未给出明细")
        reason = "多 CPU 跑分结果判定未通过：任一分配的逻辑 CPU 未完整交回运算数或其 worker 未正常退出，" \
                 "本作业判定失败、总成绩留空。明细 —— " + "；".join(parts)
        if rc not in (None, 0):
            reason += f"；基准入口进程退出码 {rc}"
        tail = self._tail(stderr_text, 800)
        if tail:
            reason += f"；stderr 摘要: {tail}"
        return reason

    @staticmethod
    def _result_completeness_problems(result: dict[str, Any],
                                      expected_cpus: list[int]) -> list[str]:
        """Return a list of protocol/completeness problems for a success line.

        Empty list means every assigned CPU contributed a result from a
        normally-exited worker and the aggregate may be published.
        """
        expected = sorted(int(c) for c in expected_cpus)
        problems: list[str] = []

        reported = result.get("logical_cpus")
        if reported is not None and sorted(int(c) for c in reported) != expected:
            problems.append(
                f"结果行 logical_cpus={sorted(int(c) for c in reported)} "
                f"与作业绑定 CPU {expected} 不一致"
            )

        per_cpu = result.get("per_cpu")
        entries = [item for item in (per_cpu or []) if isinstance(item, dict)]
        by_cpu: dict[int, dict[str, Any]] = {}
        for item in entries:
            try:
                by_cpu[int(item["cpu"])] = item
            except (KeyError, TypeError, ValueError):
                problems.append(f"per_cpu 条目缺少合法 cpu 字段: {item!r}"[:200])

        missing = [cpu for cpu in expected if cpu not in by_cpu]
        if missing:
            problems.append(f"以下分配的逻辑 CPU 未交回本次运算数: {missing}")
        extra = [cpu for cpu in by_cpu if cpu not in expected]
        if extra:
            problems.append(f"结果中出现未分配的逻辑 CPU: {sorted(extra)}")

        used = result.get("cpu_count_used")
        if used is not None and int(used) != len(expected):
            problems.append(
                f"cpu_count_used={used} 与应到 worker 数 {len(expected)} 不一致"
            )

        bad_exit = [
            item.get("cpu") for item in entries
            if item.get("exitcode") is not None and int(item.get("exitcode")) != 0
        ]
        if bad_exit:
            problems.append(f"以下 CPU 的 worker 未正常退出(exitcode!=0): {bad_exit}")

        total = result.get("total_operations")
        if total is not None and int(total) < 0:
            problems.append(f"total_operations 为负数: {total}")
        return problems
