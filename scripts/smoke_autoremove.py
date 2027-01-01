#!/usr/bin/env python3
"""
Smoke test for deluge_orphaned_files.logic.autoremove

Creates a temporary SQLite DB with minimal schema and data, and runs
process_autoremove_labeling in both dry-run and live modes (hash mode, no Deluge
inventory) to verify the candidate torrent is queued exactly once.
"""

from __future__ import annotations

import sys
import sqlite3
from pathlib import Path


def ensure_tmp_db(db_path: Path, scan_id: int) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(str(db_path)) as conn:
        cur = conn.cursor()
        # Minimal schema to satisfy _get_autoremove_candidates
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS orphaned_files (
                id INTEGER PRIMARY KEY,
                path TEXT NOT NULL,
                torrent_id TEXT,
                size INTEGER,
                size_human TEXT,
                label TEXT,
                source TEXT,
                status TEXT
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS file_scan_history (
                file_id INTEGER,
                scan_id INTEGER
            );
            """
        )

        # Reset any existing rows for id=1
        cur.execute("DELETE FROM orphaned_files WHERE id = 1;")
        cur.execute("DELETE FROM file_scan_history WHERE file_id = 1;")

        # Insert a single candidate file from torrents source without the target label
        cur.execute(
            """
            INSERT INTO orphaned_files (id, path, torrent_id, size, size_human, label, source, status)
            VALUES (1, ?, 'aaaa1111', 104857600, '100 MB', NULL, 'torrents', 'active');
            """,
            ("Movies/Movie.Title.2020/Movie.Title.2020.mkv",),
        )
        cur.execute(
            "INSERT INTO file_scan_history (file_id, scan_id) VALUES (1, ?);",
            (scan_id,),
        )
        conn.commit()


def main() -> int:
    # Ensure package root is importable when running from scripts/
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

    from deluge_orphaned_files.logic.autoremove import process_autoremove_labeling
    from deluge_orphaned_files.logic.pending_actions import init_pending_actions_schema

    db_path = Path(".tmp/smoke.sqlite")
    scan_id = 123
    ensure_tmp_db(db_path, scan_id)
    init_pending_actions_schema(db_path)

    # Start from a clean slate for pending actions
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("DELETE FROM pending_actions;")
        conn.commit()

    stats_dry = process_autoremove_labeling(
        scan_id=scan_id,
        db_path=db_path,
        dry_run=True,
        target_label_prefix="autoremove",
        relabel_delay_days=3,
    )

    print("SMOKE_STATS_DRY:", stats_dry)

    # Clear pending actions then run a live (non-dry) pass
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("DELETE FROM pending_actions;")
        conn.commit()

    stats_live = process_autoremove_labeling(
        scan_id=scan_id,
        db_path=db_path,
        dry_run=False,
        target_label_prefix="autoremove",
        relabel_delay_days=3,
    )

    with sqlite3.connect(str(db_path)) as conn:
        pending_rows = conn.execute("SELECT torrent_id, file_path FROM pending_actions ORDER BY torrent_id").fetchall()

    print("SMOKE_STATS_LIVE:", stats_live)
    print("SMOKE_PENDING:", pending_rows)

    # Expect the candidate queued once, and nothing else
    ok_stats = stats_dry.get("labels_applied", 0) == 1 and stats_live.get("errors", 1) == 0
    hashes = [row[0] for row in pending_rows]
    ok_pending = hashes == ["aaaa1111"]
    return 0 if ok_stats and ok_pending else 1


if __name__ == "__main__":
    raise SystemExit(main())
