"""Runtime configuration, overridable via environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class Settings:
    # Benchmark duration bounds (seconds).
    min_duration_seconds: float = 0.25
    max_duration_seconds: float = 3600.0
    # Requested physical core count bounds.
    min_physical_cores: int = 1
    max_physical_cores: int = 256
    # Safety cap on retained job records.
    max_jobs: int = 1000
    # Delay between successful affinity verification and opening the start
    # gate.  Default 0 in production; the self-test uses e.g. 250 ms to make
    # the "cancel during startup, after bind ready but before dispatch" race
    # deterministic.
    startup_gate_delay_ms: int = 0
    # Grace period for SIGTERM -> SIGKILL when cancelling a benchmark.
    cancel_grace_seconds: float = 5.0
    # How long to wait for drained output pipes after child exit.
    output_drain_timeout_seconds: float = 10.0
    # Poll interval for the scheduler wake fallback (seconds).
    scheduler_tick_seconds: float = 0.25

    @property
    def startup_gate_delay_seconds(self) -> float:
        return max(0.0, self.startup_gate_delay_ms) / 1000.0


settings = Settings(
    min_duration_seconds=_env_float("BENCH_MIN_DURATION_SECONDS", 0.25),
    max_duration_seconds=_env_float("BENCH_MAX_DURATION_SECONDS", 3600.0),
    min_physical_cores=_env_int("BENCH_MIN_PHYSICAL_CORES", 1),
    max_physical_cores=_env_int("BENCH_MAX_PHYSICAL_CORES", 256),
    max_jobs=_env_int("JOB_MAX_RECORDS", 1000),
    startup_gate_delay_ms=_env_int("JOB_STARTUP_GATE_DELAY_MS", 0),
    cancel_grace_seconds=_env_float("JOB_CANCEL_GRACE_SECONDS", 5.0),
)
