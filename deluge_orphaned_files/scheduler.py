"""Internal cron scheduler: keep the container alive and run the CLI on a schedule.

This module is the Docker ENTRYPOINT. Behaviour depends on the environment:

- ``CRON_SCHEDULE`` unset/empty: one-shot mode. The process is replaced
  (``exec``) by ``python -m deluge_orphaned_files.cli <args>`` — identical to
  running the CLI directly, so manual/docker-run usage is unchanged.
- ``CRON_SCHEDULE`` set (5-field cron expression): daemon mode. The CLI is run
  as a subprocess once per cron fire, forever. ``RUN_ON_STARTUP`` (default
  ``true``) additionally runs it once immediately, mirroring the old
  "container start == run" behaviour of the external cron setup.
- ``CRON_JOBS`` (optional, daemon mode only): additional jobs, each
  ``<cron expression> | <CLI arguments>``, separated by ``;`` or newlines. They
  run in the same thread as the main job, see ``parse_cron_jobs``. Setting
  ``CRON_JOBS`` without ``CRON_SCHEDULE`` is a configuration error.

Cron expressions are evaluated in container local time (the ``TZ`` env var),
using timezone-aware datetimes so DST transitions shift fire times with the
wall clock. Jobs never overlap: they run one at a time. Each job computes its
next fire only after its own run finishes, so a run that overruns its slot
skips that job's missed fire(s) instead of queuing a catch-up. A different job
whose fire passed meanwhile runs once, right after the run in progress; its
several missed fires collapse into that one run. Jobs due at the same instant
run in configured order, the main job first.

A heartbeat file (``HEARTBEAT_PATH``) is refreshed while waiting and while a
child run is in progress. After each run the scheduler records its outcome
(exit code, consecutive-failure streak) in a status file (``STATUS_PATH``).
Failure streaks are tracked per job; the status file's ``consecutive_failures``
is the largest streak over all jobs, so one persistently failing job makes the
container unhealthy even while the others succeed. The Docker HEALTHCHECK
(``healthcheck()`` below) combines both: fresh heartbeat and fewer than two
consecutive failed runs. This module deliberately does not import ``.settings``
or ``.cli``: it must start (and report config errors) even when the CLI's own
configuration is missing, and child processes give each run a fresh
interpreter (no leaked state, memory, or half-open Deluge sessions).
"""

import json
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, List, Optional, Sequence, Tuple

from croniter import CroniterBadDateError, croniter
from loguru import logger

CLI_MODULE = "deluge_orphaned_files.cli"
DEFAULT_HEARTBEAT_PATH = "/tmp/delugeof-heartbeat"
DEFAULT_STATUS_PATH = "/tmp/delugeof-last-run.json"
# Long sleeps are sliced so SIGTERM is honoured and the heartbeat stays fresh
# without busy-waiting.
WAIT_SLICE_SECONDS = 30.0
# After forwarding SIGTERM to a running child, escalate to SIGKILL once the
# child's own shutdown has had this long.
CHILD_TERM_GRACE_SECONDS = 10.0

_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"0", "false", "no", "off"}
# Placeholder fire time until run() computes the real first fires.
_UNSCHEDULED = datetime.min.replace(tzinfo=timezone.utc)


def parse_bool(value: Optional[str], default: bool) -> bool:
    """Parse an env-var boolean; unrecognised values fall back to ``default``."""
    if value is None or not value.strip():
        return default
    normalised = value.strip().lower()
    if normalised in _TRUE_VALUES:
        return True
    if normalised in _FALSE_VALUES:
        return False
    logger.warning("Unrecognised boolean value {!r}; using default {}", value, default)
    return default


def validate_schedule(expression: str) -> None:
    """Raise ``ValueError`` if ``expression`` is not a valid cron schedule that fires at least once.

    croniter also takes 6 fields, where the last one means seconds; that would run a job every second.
    """
    if not croniter.is_valid(expression) or not (expression.startswith("@") or len(expression.split()) == 5):
        raise ValueError(f"invalid cron expression: {expression!r} (expected 5 fields: minute hour day month weekday)")
    try:
        next_run(expression, _local_now())
    except CroniterBadDateError:
        raise ValueError(f"cron expression never fires: {expression!r}") from None


def parse_cron_jobs(text: str) -> List[Tuple[str, List[str]]]:
    """Parse ``CRON_JOBS`` into ``(cron expression, CLI arguments)`` pairs.

    Entries are separated by ``;`` or newlines; blank entries are ignored. Each
    entry is split on its FIRST ``|`` into the cron expression and the CLI
    arguments, which are split with ``shlex.split`` (so quotes and backslashes
    work). A quoted ``;`` inside arguments is not supported: every ``;`` ends an
    entry. Raises ``ValueError`` naming the first bad entry.
    """
    jobs: List[Tuple[str, List[str]]] = []
    for raw_entry in text.replace("\n", ";").split(";"):
        entry = raw_entry.strip()
        if not entry:
            continue
        expression, separator, arguments = entry.partition("|")
        if not separator:
            raise ValueError(f"entry {entry!r} has no '|' between the cron expression and the CLI arguments")
        expression = expression.strip()
        try:
            validate_schedule(expression)
        except ValueError as exc:
            raise ValueError(f"entry {entry!r}: {exc}") from None
        try:
            argv = shlex.split(arguments)
        except ValueError as exc:
            raise ValueError(f"entry {entry!r}: cannot parse CLI arguments: {exc}") from None
        if not argv:
            raise ValueError(f"entry {entry!r} has no CLI arguments")
        jobs.append((expression, argv))
    return jobs


def next_run(expression: str, after: datetime) -> datetime:
    """Return the first cron fire strictly after ``after`` (tz-aware in, tz-aware out)."""
    return croniter(expression, after).get_next(datetime)


def _local_now() -> datetime:
    return datetime.now().astimezone()


@dataclass
class Job:
    """One cron schedule with its CLI arguments and its own run bookkeeping."""

    expression: str
    argv: List[str]
    next_fire: datetime = _UNSCHEDULED
    last_exit_code: Optional[int] = None
    last_finished_at: Optional[str] = None
    consecutive_failures: int = 0


class Scheduler:
    """Run the main job (``expression`` + ``argv``) and ``extra_jobs`` once per cron fire until stopped."""

    def __init__(
        self,
        expression: str,
        argv: Sequence[str],
        *,
        run_on_startup: bool = True,
        notify_on_startup: bool = False,
        runner: Optional[Callable[[Sequence[str]], int]] = None,
        now_fn: Callable[[], datetime] = _local_now,
        sleep_fn: Optional[Callable[[float], None]] = None,
        heartbeat_path: Optional[str] = DEFAULT_HEARTBEAT_PATH,
        status_path: Optional[str] = DEFAULT_STATUS_PATH,
        max_runs: Optional[int] = None,
        extra_jobs: Sequence[Tuple[str, Sequence[str]]] = (),
    ) -> None:
        validate_schedule(expression)
        self._jobs = [Job(expression, list(argv))]
        for extra_expression, extra_argv in extra_jobs:
            validate_schedule(extra_expression)
            self._jobs.append(Job(extra_expression, list(extra_argv)))
        self._run_on_startup = run_on_startup
        self._notify_on_startup = notify_on_startup
        self._runner = runner if runner is not None else self._run_child
        self._now_fn = now_fn
        self._heartbeat_path = Path(heartbeat_path) if heartbeat_path else None
        self._status_path = Path(status_path) if status_path else None
        self._max_runs = max_runs
        self._stop = threading.Event()
        # Default sleeper is the stop event itself: sleep ends the instant
        # shutdown is requested. Tests inject a fake-clock sleeper.
        self._sleep_fn = sleep_fn if sleep_fn is not None else self._stop.wait
        self._stop_at: Optional[float] = None
        self._child: Optional[subprocess.Popen] = None
        self._runs_completed = 0

    # -- lifecycle ---------------------------------------------------------

    def stop(self) -> None:
        """Request shutdown: wake any wait and terminate a running child."""
        if not self._stop.is_set():
            logger.info("Shutdown requested; stopping scheduler")
            self._stop_at = time.monotonic()
            self._stop.set()
        child = self._child
        if child is not None and child.poll() is None:
            child.terminate()

    def run(self) -> int:
        main_job = self._jobs[0]
        logger.info(
            "Scheduler started: CRON_SCHEDULE={!r} run_on_startup={} notify_on_startup={} args={}",
            main_job.expression,
            self._run_on_startup,
            self._notify_on_startup,
            main_job.argv,
        )
        for job in self._jobs[1:]:
            logger.info("Additional CRON_JOBS job: schedule={!r} args={}", job.expression, job.argv)
        self._touch_heartbeat()
        if self._run_on_startup:
            for job in self._jobs:
                self._run_job(job, "startup")
        # Fires are computed from when the startup runs finished: a slot that
        # passed during startup is skipped rather than run again right after.
        now = self._now_fn()
        for job in self._jobs:
            job.next_fire = next_run(job.expression, now)
        while not self._stop.is_set() and not self._max_runs_reached():
            job = self._next_due_job()
            logger.info("Next scheduled run{} at {}", self._job_tag(job), job.next_fire.isoformat())
            if not self._wait_until(job.next_fire):
                break
            self._run_job(job, "scheduled")
            job.next_fire = next_run(job.expression, self._now_fn())
        logger.info("Scheduler stopped after {} run(s)", self._runs_completed)
        return 0

    # -- internals ---------------------------------------------------------

    def _max_runs_reached(self) -> bool:
        return self._max_runs is not None and self._runs_completed >= self._max_runs

    def _next_due_job(self) -> Job:
        """Earliest fire wins. ``min`` keeps the first of equal keys, so ties go to configured order."""
        return min(self._jobs, key=lambda job: job.next_fire)

    def _job_tag(self, job: Job) -> str:
        """Identify a job in logs; nothing is added while the main job is the only one."""
        if len(self._jobs) == 1:
            return ""
        return f" [{job.expression} | {' '.join(job.argv)}]"

    def _run_job(self, job: Job, kind: str) -> None:
        if self._stop.is_set() or self._max_runs_reached():
            return
        self._touch_heartbeat()
        argv = list(job.argv)
        # A startup run happens on every container recreate; by default it must
        # not also send a report (opt in with NOTIFY_ON_STARTUP=true). The CLI
        # remains the single place that decides what --no-notify silences.
        if kind == "startup" and not self._notify_on_startup and "--no-notify" not in argv:
            argv.append("--no-notify")
        logger.info("Starting {} run{}: {} -m {} {}", kind, self._job_tag(job), sys.executable, CLI_MODULE, " ".join(argv))
        started = time.monotonic()
        try:
            exit_code = self._runner(argv)
        except Exception as exc:  # the scheduler must outlive a broken run
            logger.exception("Runner raised unexpectedly: {}", exc)
            exit_code = -1
        self._runs_completed += 1
        job.consecutive_failures = 0 if exit_code == 0 else job.consecutive_failures + 1
        job.last_exit_code = exit_code
        job.last_finished_at = self._now_fn().isoformat()
        self._write_status(job)
        self._touch_heartbeat()
        elapsed = time.monotonic() - started
        if exit_code == 0:
            logger.info("{} run{} finished OK in {:.1f}s", kind.capitalize(), self._job_tag(job), elapsed)
        else:
            logger.error(
                "{} run{} failed with exit code {} after {:.1f}s; scheduler continues",
                kind.capitalize(),
                self._job_tag(job),
                exit_code,
                elapsed,
            )

    def _run_child(self, argv: Sequence[str]) -> int:
        proc = subprocess.Popen([sys.executable, "-m", CLI_MODULE, *argv])
        self._child = proc
        try:
            while True:
                try:
                    return proc.wait(timeout=WAIT_SLICE_SECONDS)
                except subprocess.TimeoutExpired:
                    self._touch_heartbeat()
                    if self._stop.is_set() and self._stop_at is not None and time.monotonic() - self._stop_at > CHILD_TERM_GRACE_SECONDS and proc.poll() is None:
                        logger.warning("Child did not exit on SIGTERM; sending SIGKILL")
                        proc.kill()
        finally:
            self._child = None

    def _wait_until(self, target: datetime) -> bool:
        """Sleep until ``target``; return False if shutdown was requested."""
        while not self._stop.is_set():
            remaining = (target - self._now_fn()).total_seconds()
            if remaining <= 0:
                return True
            self._touch_heartbeat()
            self._sleep_fn(min(remaining, WAIT_SLICE_SECONDS))
        return False

    def _touch_heartbeat(self) -> None:
        if self._heartbeat_path is None:
            return
        try:
            self._heartbeat_path.touch()
        except OSError as exc:
            logger.warning("Could not update heartbeat {}: {}", self._heartbeat_path, exc)

    def _write_status(self, job: Job) -> None:
        """Record the outcome of ``job``'s latest run for the HEALTHCHECK (atomic replace)."""
        if self._status_path is None:
            return
        payload = {
            "last_exit_code": job.last_exit_code,
            "last_finished_at": job.last_finished_at,
            "consecutive_failures": max(other.consecutive_failures for other in self._jobs),
            "runs_completed": self._runs_completed,
        }
        if len(self._jobs) > 1:
            payload["jobs"] = [
                {
                    "schedule": other.expression,
                    "args": other.argv,
                    "last_exit_code": other.last_exit_code,
                    "last_finished_at": other.last_finished_at,
                    "consecutive_failures": other.consecutive_failures,
                }
                for other in self._jobs
            ]
        try:
            tmp_path = self._status_path.with_suffix(".tmp")
            tmp_path.write_text(json.dumps(payload))
            os.replace(tmp_path, self._status_path)
        except OSError as exc:
            logger.warning("Could not update status file {}: {}", self._status_path, exc)


def healthcheck(
    *,
    heartbeat_path: Optional[str] = None,
    status_path: Optional[str] = None,
    max_heartbeat_age_seconds: float = 180.0,
    max_consecutive_failures: int = 2,
    now: Optional[float] = None,
) -> int:
    """Docker HEALTHCHECK probe: 0 healthy, 1 unhealthy.

    Healthy means the scheduler is alive (heartbeat fresh) *and* runs are not
    persistently failing (fewer than ``max_consecutive_failures`` non-zero exits
    in a row for every job, per the status file the scheduler writes after each
    run). A missing heartbeat file means one-shot mode — nothing idle to
    supervise, so healthy. A missing/corrupt status file proves no failures, so
    it never flaps the container unhealthy by itself.
    """
    heartbeat = Path(heartbeat_path or os.environ.get("HEARTBEAT_PATH") or DEFAULT_HEARTBEAT_PATH)
    if not heartbeat.exists():
        return 0
    current = time.time() if now is None else now
    try:
        if current - heartbeat.stat().st_mtime >= max_heartbeat_age_seconds:
            return 1
    except OSError:
        return 1

    status = Path(status_path or os.environ.get("STATUS_PATH") or DEFAULT_STATUS_PATH)
    try:
        data = json.loads(status.read_text())
        if int(data.get("consecutive_failures") or 0) >= max_consecutive_failures:
            return 1
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return 0


def main(argv: Optional[Sequence[str]] = None, environ: Optional[dict] = None) -> int:
    args: List[str] = list(sys.argv[1:] if argv is None else argv)
    env = os.environ if environ is None else environ
    expression = (env.get("CRON_SCHEDULE") or "").strip()

    try:
        extra_jobs = parse_cron_jobs(env.get("CRON_JOBS") or "")
    except ValueError as exc:
        logger.error("CRON_JOBS: {}", exc)
        return 2
    if extra_jobs and not expression:
        logger.error("CRON_JOBS defines {} job(s) but CRON_SCHEDULE is not set; the main job needs CRON_SCHEDULE", len(extra_jobs))
        return 2

    if not expression:
        # One-shot mode: become the CLI process (keeps today's PID-1, signal
        # and exit-code behaviour for manual runs byte-for-byte).
        logger.info("CRON_SCHEDULE not set; running CLI once")
        os.execvpe(sys.executable, [sys.executable, "-m", CLI_MODULE, *args], env)
        return 127  # exec only returns on failure; keeps type-checkers honest

    try:
        validate_schedule(expression)
    except ValueError as exc:
        logger.error("CRON_SCHEDULE: {}", exc)
        return 2

    scheduler = Scheduler(
        expression,
        args,
        run_on_startup=parse_bool(env.get("RUN_ON_STARTUP"), default=True),
        notify_on_startup=parse_bool(env.get("NOTIFY_ON_STARTUP"), default=False),
        heartbeat_path=env.get("HEARTBEAT_PATH") or DEFAULT_HEARTBEAT_PATH,
        status_path=env.get("STATUS_PATH") or DEFAULT_STATUS_PATH,
        extra_jobs=extra_jobs,
    )
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: scheduler.stop())
    return scheduler.run()


if __name__ == "__main__":
    sys.exit(main())
