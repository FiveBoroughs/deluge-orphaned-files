"""Behaviour tests for pending-action execution outcomes.

The (successful, failed, skipped) tuple feeds the CLI's exit-code contract,
so the distinction between a deliberate cancellation (torrent no longer
exists — routine churn) and a real execution error matters: only the latter
may count as failed.
"""

from __future__ import annotations

import sqlite3

import pytest

from deluge_orphaned_files.logic.pending_actions import (
    ActionType,
    execute_pending_actions,
    get_pending_relabel_torrent_ids,
    init_pending_actions_schema,
    register_pending_action,
)


def _status(db_path, action_id):
    with sqlite3.connect(str(db_path)) as conn:
        return conn.execute("SELECT status FROM pending_actions WHERE id = ?", (action_id,)).fetchone()[0]


def test_not_found_relabel_cancellation_is_skipped_not_failed(tmp_path):
    db_path = tmp_path / "pending.db"
    init_pending_actions_schema(db_path)
    gone = register_pending_action(db_path, "gone.mkv", ActionType.RELABEL, waiting_period_days=0, scan_id="1")
    broken = register_pending_action(db_path, "broken.mkv", ActionType.RELABEL, waiting_period_days=0, scan_id="1")

    def relabel(file_path, action_params):
        return (False, "not_found") if file_path == "gone.mkv" else (False, "error")

    successful, failed, skipped = execute_pending_actions(db_path, relabel, lambda path: True)

    assert (successful, failed, skipped) == (0, 1, 1)
    assert _status(db_path, gone) == "cancelled"
    assert _status(db_path, broken) == "pending"


@pytest.mark.parametrize("first_succeeds", [True, False])
def test_second_due_relabel_is_dropped_only_after_the_first_succeeds(tmp_path, first_succeeds):
    db_path = tmp_path / "pending.db"
    init_pending_actions_schema(db_path)
    first, second = (
        register_pending_action(db_path, path, ActionType.RELABEL, waiting_period_days=0, action_params='{"label": "disposal"}', scan_id="1", torrent_hash="aa11") for path in ("one.mkv", "two.mkv")
    )
    attempts = []

    def relabel(file_path, action_params):
        attempts.append(file_path)
        return (True, None) if first_succeeds or file_path == "two.mkv" else (False, "error")

    counts = execute_pending_actions(db_path, relabel, lambda path: True)

    if first_succeeds:
        assert (attempts, counts) == (["one.mkv"], (1, 0, 1))
        assert (_status(db_path, first), _status(db_path, second)) == ("completed", "cancelled")
    else:
        assert (attempts, counts) == (["one.mkv", "two.mkv"], (1, 1, 0))
        assert (_status(db_path, first), _status(db_path, second)) == ("pending", "completed")


def test_waiting_relabels_are_found_under_every_executed_spelling(tmp_path):
    db_path = tmp_path / "pending.db"
    init_pending_actions_schema(db_path)
    with sqlite3.connect(str(db_path)) as conn:
        conn.executemany(
            "INSERT INTO pending_actions (torrent_id, file_path, proposed_action, size_human, scan_id_identified, action_due_at, status) VALUES (?, 'f.mkv', ?, '1 GB', 1, '2020-01-01 00:00:00', ?)",
            [("a", "relabel", "pending"), ("b", " Label as disposal", "pending"), ("c", "RELABEL", "pending"), ("d", "delete", "pending"), ("e", "relabel", "completed")],
        )

    assert get_pending_relabel_torrent_ids(db_path) == {"a", "b", "c"}
