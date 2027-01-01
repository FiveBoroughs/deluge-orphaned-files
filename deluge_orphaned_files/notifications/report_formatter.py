"""Generate human-readable reports from scan data stored in SQLite."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Optional

from loguru import logger
from prettytable import PrettyTable

from .. import __version__

__all__ = ["format_scan_results"]


def format_scan_results(db_path: Path, *, scan_id: Optional[int] = None, limit: int = 1) -> str:  # noqa: C901 – long but straightforward
    """Return a formatted text table of the latest or specific scan.

    Args:
        db_path: Path to the SQLite database.
        scan_id: If given, show that specific scan; otherwise shows the most recent scan.
        limit: How many recent scans to look back if scan_id is None (currently only the first is used).

    Returns:
        str: Formatted text report containing scan information and result tables.
    """
    if not db_path.exists():
        return f"SQLite database not found at {db_path}"

    try:
        with sqlite3.connect(str(db_path)) as conn:
            cursor = conn.cursor()

            if scan_id is None:
                cursor.execute(
                    "SELECT id FROM scan_results ORDER BY created_at DESC LIMIT ?;",
                    (limit,),
                )
                rows = cursor.fetchall()
                if not rows:
                    return "No scan results found in database."
                scan_id = rows[0][0]

            cursor.execute(
                "SELECT host, base_path, scan_start, scan_end FROM scan_results WHERE id = ?;",
                (scan_id,),
            )
            scan_info = cursor.fetchone()
            if not scan_info:
                return f"No scan found with ID {scan_id}."

            host, base_path, scan_start, scan_end = scan_info

            cursor.execute(
                """
                SELECT path, label, size_human, source
                FROM orphaned_files
                WHERE id IN (
                    SELECT file_id FROM file_scan_history WHERE scan_id = ?
                )
                AND include_in_report = 1
                ORDER BY
                    CASE WHEN source = 'local_torrent_folder' THEN 1
                         WHEN source = 'torrents' THEN 2
                         WHEN source = 'media' THEN 3
                         ELSE 4 END,
                    CASE WHEN label LIKE 'other%' THEN 'z' || label ELSE label END,
                    size DESC;
                """,
                (scan_id,),
            )
            files = cursor.fetchall()

    except sqlite3.Error as exc:
        logger.error("SQLite error while formatting scan results: {}", exc)
        return f"Error retrieving scan results: {exc}"

    if not files:
        return f"No files to report for scan ID {scan_id}."

    table = PrettyTable(field_names=["Path", "Label", "Size", "Source"])
    table.align = "l"
    # Optionally limit path column width for readability
    try:
        table.max_width["Path"] = 80  # adjust as needed
    except Exception:  # noqa: BLE001 – ignore if prettytable version lacks max_width
        pass

    for path, label, size_human, source in files:
        table.add_row([path, label or "", size_human, source])

    header_lines = [
        f"Scan ID: {scan_id}",
        f"Version: {__version__}",
        f"Host: {host}",
        f"Base Path: {base_path}",
        f"Scan Start: {scan_start}",
        f"Scan End: {scan_end}",
        "",
    ]

    return "\n".join(header_lines) + table.get_string()
