"""Tests for the internal cron scheduler (daemon mode).

The invariants that matter operationally: fires happen at wall-clock cron
times (DST included), a failed or overrunning run never kills or duplicates
the schedule, shutdown during the idle wait exits promptly, and the
no-CRON_SCHEDULE path execs the CLI exactly like the old one-shot container.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import pytest

from deluge_orphaned_files import scheduler
from deluge_orphaned_files.scheduler import Scheduler, healthcheck, next_run, parse_bool, parse_cron_jobs, validate_schedule

UTC = timezone.utc


class FakeClock:
    """Deterministic clock: sleep() just advances the visible time."""

    def __init__(self, start: datetime) -> None:
        self.t = start

    def now(self) -> datetime:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += timedelta(seconds=seconds)


class RecordingRunner:
    def __init__(
        self,
        clock: FakeClock,
        *,
        exit_codes=(0,),
        run_duration: timedelta = timedelta(0),
        exit_code_for: Optional[Callable[[list[str]], int]] = None,
    ) -> None:
        self._clock = clock
        self._exit_codes = list(exit_codes)
        self._run_duration = run_duration
        self._exit_code_for = exit_code_for
        self.calls: list[tuple[datetime, list[str]]] = []

    def __call__(self, argv) -> int:
        self.calls.append((self._clock.now(), list(argv)))
        self._clock.t += self._run_duration
        if self._exit_code_for is not None:
            return self._exit_code_for(list(argv))
        if self._exit_codes:
            return self._exit_codes.pop(0)
        return 0


def make_scheduler(clock: FakeClock, runner, tmp_path, **kwargs) -> Scheduler:
    kwargs.setdefault("heartbeat_path", str(tmp_path / "heartbeat"))
    kwargs.setdefault("status_path", str(tmp_path / "status.json"))
    return Scheduler(
        kwargs.pop("expression", "0 * * * *"),
        ["--sqlite", "--force"],
        runner=runner,
        now_fn=clock.now,
        sleep_fn=clock.sleep,
        **kwargs,
    )


# -- cron math ---------------------------------------------------------------


def test_next_run_is_strictly_after():
    """Landing exactly on a fire time must not re-fire for that same minute."""
    after = datetime(2026, 1, 1, 1, 0, tzinfo=UTC)
    assert next_run("0 1 * * *", after) == datetime(2026, 1, 2, 1, 0, tzinfo=UTC)


def test_next_run_supports_steps():
    after = datetime(2026, 1, 1, 0, 7, tzinfo=UTC)
    assert next_run("*/15 * * * *", after) == datetime(2026, 1, 1, 0, 15, tzinfo=UTC)


def test_next_run_keeps_wall_clock_across_dst():
    """A 12:00 job stays at 12:00 local when the UTC offset changes."""
    try:
        from zoneinfo import ZoneInfo

        paris = ZoneInfo("Europe/Paris")
    except Exception:
        pytest.skip("tzdata for Europe/Paris unavailable")
    after = datetime(2026, 3, 28, 12, 0, tzinfo=paris)  # CET (+01), day before spring-forward
    nxt = next_run("0 12 * * *", after)
    assert (nxt.day, nxt.hour, nxt.minute) == (29, 12, 0)
    assert nxt.utcoffset() == timedelta(hours=2)  # CEST


@pytest.mark.parametrize("expression", ["0 5 * * * *", "0 0 31 2 *"], ids=["six-fields-means-seconds", "never-fires"])
def test_validate_schedule_rejects_unusable_schedules(expression):
    with pytest.raises(ValueError, match="cron expression"):
        validate_schedule(expression)


def test_validate_schedule_rejects_garbage():
    with pytest.raises(ValueError, match="invalid cron expression"):
        validate_schedule("not a cron")


def test_parse_bool_spellings_and_default():
    assert parse_bool("true", False) is True
    assert parse_bool("Off", True) is False
    assert parse_bool("1", False) is True
    assert parse_bool(None, True) is True
    assert parse_bool("banana", False) is False


# -- scheduler loop ------------------------------------------------------------


def test_startup_run_then_hourly_fires(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=3)

    assert sched.run() == 0
    times = [when for when, _ in runner.calls]
    assert times == [
        datetime(2026, 1, 1, 0, 30, tzinfo=UTC),  # startup
        datetime(2026, 1, 1, 1, 0, tzinfo=UTC),  # scheduled
        datetime(2026, 1, 1, 2, 0, tzinfo=UTC),  # scheduled
    ]
    argvs = [argv for _, argv in runner.calls]
    assert argvs[0] == ["--sqlite", "--force", "--no-notify"]  # startup runs are silent by default
    assert all(argv == ["--sqlite", "--force"] for argv in argvs[1:])


def test_startup_run_notifies_when_opted_in(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, notify_on_startup=True, max_runs=1)

    assert sched.run() == 0
    assert runner.calls[0][1] == ["--sqlite", "--force"]


def test_without_startup_run_first_fire_is_the_schedule(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=False, max_runs=1)

    sched.run()
    assert [when for when, _ in runner.calls] == [datetime(2026, 1, 1, 1, 0, tzinfo=UTC)]


def test_failed_runs_do_not_stop_the_schedule(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock, exit_codes=[1, 7, 0])
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=3)

    assert sched.run() == 0
    assert len(runner.calls) == 3


def test_overrunning_run_skips_missed_fire_without_catch_up(tmp_path):
    """A 90-minute run on an hourly schedule skips the missed hour, never overlaps."""
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock, run_duration=timedelta(minutes=90))
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=False, max_runs=2)

    sched.run()
    times = [when for when, _ in runner.calls]
    assert times == [datetime(2026, 1, 1, 1, 0, tzinfo=UTC), datetime(2026, 1, 1, 3, 0, tzinfo=UTC)]


def test_stop_during_idle_wait_exits_without_firing(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    holder: list[Scheduler] = []

    def stopping_sleep(seconds: float) -> None:
        holder[0].stop()
        clock.sleep(seconds)

    sched = Scheduler(
        "0 * * * *",
        [],
        run_on_startup=False,
        runner=runner,
        now_fn=clock.now,
        sleep_fn=stopping_sleep,
        heartbeat_path=str(tmp_path / "heartbeat"),
    )
    holder.append(sched)

    assert sched.run() == 0
    assert runner.calls == []


def test_heartbeat_file_is_touched(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=1)

    sched.run()
    assert (tmp_path / "heartbeat").exists()


def _read_status(tmp_path):
    return json.loads((tmp_path / "status.json").read_text())


def test_status_file_tracks_consecutive_failures(tmp_path):
    """The Docker HEALTHCHECK needs run outcomes, not just liveness."""
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock, exit_codes=(1, 1))
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=2)

    assert sched.run() == 0
    status = _read_status(tmp_path)
    assert status["last_exit_code"] == 1
    assert status["consecutive_failures"] == 2
    assert status["runs_completed"] == 2
    assert status["last_finished_at"].startswith("2026-01-01")


def test_status_file_resets_failure_streak_on_success(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock, exit_codes=(3, 0))
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=2)

    assert sched.run() == 0
    status = _read_status(tmp_path)
    assert status["last_exit_code"] == 0
    assert status["consecutive_failures"] == 0


# -- healthcheck -----------------------------------------------------------------


def _touch_with_age(path, age_seconds: float) -> None:
    path.write_text("")
    past = time.time() - age_seconds
    os.utime(path, (past, past))


def test_healthcheck_matrix(tmp_path):
    heartbeat = tmp_path / "heartbeat"
    status = tmp_path / "status.json"

    # One-shot mode: no heartbeat file, nothing idle to supervise.
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 0

    # Fresh heartbeat, no completed run yet.
    _touch_with_age(heartbeat, 0)
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 0

    # One failed run is tolerated; two in a row fail the check.
    status.write_text(json.dumps({"consecutive_failures": 1}))
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 0
    status.write_text(json.dumps({"consecutive_failures": 2}))
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 1

    # A corrupt status file must not flap the container unhealthy.
    status.write_text("not json")
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 0

    # Stale heartbeat: scheduler itself is stuck.
    _touch_with_age(heartbeat, 10_000)
    assert healthcheck(heartbeat_path=str(heartbeat), status_path=str(status)) == 1


# -- entrypoint dispatch ---------------------------------------------------------


def test_main_without_schedule_execs_cli_once(monkeypatch):
    """No CRON_SCHEDULE == old one-shot container: replace process with the CLI."""
    exec_calls = []
    monkeypatch.setattr(scheduler.os, "execvpe", lambda file, argv, env: exec_calls.append((file, argv)))

    result = scheduler.main(["--sqlite", "--force"], environ={})

    assert exec_calls == [(sys.executable, [sys.executable, "-m", "deluge_orphaned_files.cli", "--sqlite", "--force"])]
    assert result == 127  # only reached because the fake exec returned


def test_main_with_invalid_schedule_exits_2():
    """A typo'd schedule must fail loudly at startup, not idle forever."""
    assert scheduler.main([], environ={"CRON_SCHEDULE": "61 * * * *"}) == 2


# -- multiple jobs (CRON_JOBS) ---------------------------------------------------

MAIN_ARGS = ["--sqlite", "--force"]
EXTRA_ARGS = ["--apply-stuck-repairs"]


def test_two_jobs_interleave_on_their_own_schedules(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 10, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(
        clock,
        runner,
        tmp_path,
        expression="0 * * * *",
        run_on_startup=False,
        max_runs=4,
        extra_jobs=[("15 * * * *", EXTRA_ARGS)],
    )

    assert sched.run() == 0
    assert runner.calls == [
        (datetime(2026, 1, 1, 0, 15, tzinfo=UTC), EXTRA_ARGS),
        (datetime(2026, 1, 1, 1, 0, tzinfo=UTC), MAIN_ARGS),
        (datetime(2026, 1, 1, 1, 15, tzinfo=UTC), EXTRA_ARGS),
        (datetime(2026, 1, 1, 2, 0, tzinfo=UTC), MAIN_ARGS),
    ]


def test_jobs_due_at_the_same_instant_run_in_configured_order(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=False, max_runs=2, extra_jobs=[("0 * * * *", EXTRA_ARGS)])

    sched.run()
    assert runner.calls == [
        (datetime(2026, 1, 1, 1, 0, tzinfo=UTC), MAIN_ARGS),
        (datetime(2026, 1, 1, 1, 0, tzinfo=UTC), EXTRA_ARGS),
    ]


def test_job_due_during_a_long_run_runs_once_afterwards_and_own_missed_fires_are_skipped(tmp_path):
    """Main runs 01:00-02:30. Extra's 01:10 and 02:10 fires collapse into one run at 02:30;
    main's 02:00 fire is skipped, and its 03:00 fire collapses into one run at 04:00."""
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock, run_duration=timedelta(minutes=90))
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=False, max_runs=4, extra_jobs=[("10 * * * *", EXTRA_ARGS)])

    sched.run()
    assert runner.calls == [
        (datetime(2026, 1, 1, 1, 0, tzinfo=UTC), MAIN_ARGS),
        (datetime(2026, 1, 1, 2, 30, tzinfo=UTC), EXTRA_ARGS),
        (datetime(2026, 1, 1, 4, 0, tzinfo=UTC), MAIN_ARGS),
        (datetime(2026, 1, 1, 5, 30, tzinfo=UTC), EXTRA_ARGS),
    ]


def test_startup_runs_every_job_once_in_configured_order_without_notify(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=4, extra_jobs=[("45 * * * *", EXTRA_ARGS)])

    sched.run()
    assert runner.calls == [
        (datetime(2026, 1, 1, 0, 30, tzinfo=UTC), [*MAIN_ARGS, "--no-notify"]),
        (datetime(2026, 1, 1, 0, 30, tzinfo=UTC), [*EXTRA_ARGS, "--no-notify"]),
        (datetime(2026, 1, 1, 0, 45, tzinfo=UTC), EXTRA_ARGS),
        (datetime(2026, 1, 1, 1, 0, tzinfo=UTC), MAIN_ARGS),
    ]


def test_one_always_failing_job_is_reported_even_while_the_other_succeeds(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 10, tzinfo=UTC))
    runner = RecordingRunner(clock, exit_code_for=lambda argv: 1 if argv == MAIN_ARGS else 0)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=False, max_runs=4, extra_jobs=[("30 * * * *", EXTRA_ARGS)])

    sched.run()
    # Order: extra 00:30 ok, main 01:00 fails, extra 01:30 ok, main 02:00 fails.
    status = _read_status(tmp_path)
    assert status["consecutive_failures"] == 2  # extra's successes do not reset main's streak
    assert status["last_exit_code"] == 1
    assert status["jobs"] == [
        {
            "schedule": "0 * * * *",
            "args": MAIN_ARGS,
            "last_exit_code": 1,
            "last_finished_at": "2026-01-01T02:00:00+00:00",
            "consecutive_failures": 2,
        },
        {
            "schedule": "30 * * * *",
            "args": EXTRA_ARGS,
            "last_exit_code": 0,
            "last_finished_at": "2026-01-01T01:30:00+00:00",
            "consecutive_failures": 0,
        },
    ]
    assert healthcheck(heartbeat_path=str(tmp_path / "heartbeat"), status_path=str(tmp_path / "status.json")) == 1


def test_status_file_keeps_flat_keys_without_extra_jobs(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    runner = RecordingRunner(clock)
    sched = make_scheduler(clock, runner, tmp_path, run_on_startup=True, max_runs=1)

    sched.run()
    assert set(_read_status(tmp_path)) == {"last_exit_code", "last_finished_at", "consecutive_failures", "runs_completed"}


def test_stop_during_a_job_prevents_later_due_jobs(tmp_path):
    clock = FakeClock(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))
    recorder = RecordingRunner(clock)
    holder: list[Scheduler] = []

    def stopping_runner(argv) -> int:
        holder[0].stop()
        return recorder(argv)

    sched = make_scheduler(clock, stopping_runner, tmp_path, run_on_startup=False, extra_jobs=[("0 * * * *", EXTRA_ARGS)])
    holder.append(sched)

    assert sched.run() == 0
    assert [argv for _, argv in recorder.calls] == [MAIN_ARGS]


def test_parse_cron_jobs_splits_on_semicolons_and_newlines_and_honours_quotes():
    text = "15 5 * * * | --apply-tracker-rejected-removals ; 45 5 * * * | --apply-stuck-repairs\n" "\n" "  0 6 * * 1 | --label 'my label' --note \"a b\"  \n" ";"
    assert parse_cron_jobs(text) == [
        ("15 5 * * *", ["--apply-tracker-rejected-removals"]),
        ("45 5 * * *", ["--apply-stuck-repairs"]),
        ("0 6 * * 1", ["--label", "my label", "--note", "a b"]),
    ]


def test_parse_cron_jobs_splits_on_first_pipe_only():
    assert parse_cron_jobs("0 1 * * * | --filter a|b") == [("0 1 * * *", ["--filter", "a|b"])]


def test_parse_cron_jobs_blank_text_means_no_extra_jobs():
    assert parse_cron_jobs("") == []
    assert parse_cron_jobs(" ;\n  \n;") == []


@pytest.mark.parametrize(
    "entry",
    [
        "15 5 * * *",  # no '|'
        "61 * * * * | --apply-stuck-repairs",  # invalid cron expression
        "15 5 * * * |   ",  # no CLI arguments
        "15 5 * * * | --label 'unclosed",  # unparsable arguments
    ],
)
def test_parse_cron_jobs_rejects_bad_entry_and_names_it(entry):
    with pytest.raises(ValueError, match=re.escape(entry.strip())):
        parse_cron_jobs(f"0 * * * * | --ok ; {entry}")


@pytest.mark.parametrize(
    "env",
    [
        {"CRON_SCHEDULE": "0 * * * *", "CRON_JOBS": "15 5 * * *"},
        {"CRON_SCHEDULE": "0 * * * *", "CRON_JOBS": "61 * * * * | --apply-stuck-repairs"},
        {"CRON_SCHEDULE": "0 * * * *", "CRON_JOBS": "15 5 * * * |   "},
        {"CRON_SCHEDULE": "0 * * * *", "CRON_JOBS": "15 5 * * * | --label 'unclosed"},
        {"CRON_JOBS": "15 5 * * * | --apply-stuck-repairs"},
        {"CRON_SCHEDULE": "   ", "CRON_JOBS": "15 5 * * * | --apply-stuck-repairs"},
    ],
)
def test_main_rejects_bad_cron_jobs_before_anything_runs(monkeypatch, env):
    def must_not_run(*_args, **_kwargs):
        raise AssertionError("nothing may run on a configuration error")

    monkeypatch.setattr(scheduler.Scheduler, "run", must_not_run)
    monkeypatch.setattr(scheduler.os, "execvpe", must_not_run)

    assert scheduler.main([], environ=env) == 2
