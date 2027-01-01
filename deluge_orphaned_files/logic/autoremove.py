"""Auto-remove labelling: queue the disposal label for torrents whose content has left the media library.

Queuing only records intent. The relabel runs later, and the caller's relabel blocker re-checks
the torrent against Deluge and the library before the label is applied.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from .content_index import FileId, LibraryIndex, TorrentContent
from .pending_actions import ActionType, get_pending_relabel_torrent_ids, register_pending_action

__all__ = ["Retirement", "assess_retirement", "process_autoremove_labeling"]


class Retirement(Enum):
    """Whether a torrent's content has left the media library."""

    READY = auto()  # no eligible file is in the library and the torrent has finished
    IN_LIBRARY = auto()  # at least one file of the torrent is still hardlinked in the library
    UNKNOWN = auto()  # the evidence is incomplete; nothing may be concluded


@dataclass(frozen=True)
class _ScanRow:
    """A torrent-source row of the scan. Its file identity is the key it is indexed under."""

    file_id: int
    path: str
    torrent_id: str | None
    size: int | None
    size_human: str | None


def assess_retirement(content: TorrentContent, library: LibraryIndex) -> Tuple[Retirement, str]:
    """Return whether a torrent's content may be retired, with the reason.

    Any problem with the inventory or an empty eligible set is UNKNOWN. A file of the torrent still in the library, eligible or not, is IN_LIBRARY.
    A separate library file of exactly the same size as an eligible file is UNKNOWN: it is probably a copy of it, and a broken
    copy (right size, no data) would leave the torrent holding the only real one.
    """
    if content.problem is not None:
        return Retirement.UNKNOWN, content.problem
    if not content.files:
        return Retirement.UNKNOWN, "no eligible files"
    for rel_path, identity in [*sorted(content.files.items()), *sorted(content.other_files.items())]:
        library_path = library.paths.get(identity)
        if library_path is not None:
            return Retirement.IN_LIBRARY, f"'{rel_path}' is still in the library at '{library_path}'"
    for rel_path, size in sorted(content.sizes.items()):
        library_path = library.by_size.get(size)
        if library_path is not None:
            return Retirement.UNKNOWN, f"'{rel_path}' has the same size as a separate library file, '{library_path}'"
    if not content.is_finished:
        return Retirement.UNKNOWN, "torrent has not finished downloading"
    return Retirement.READY, "no eligible file is in the library"


def process_autoremove_labeling(
    db_path: str | Path,
    scan_id: int,
    target_label_prefix: str,
    relabel_delay_days: int,
    dry_run: bool = True,
    *,
    contents: Optional[Dict[str, TorrentContent]] = None,
    library: Optional[LibraryIndex] = None,
    torrent_root: Optional[Path] = None,
) -> Dict[str, Any]:
    """Queue `target_label_prefix` for torrents whose content has left the media library.

    Hash mode (`contents` is None) queues one relabel per torrent among the scan's candidates.
    Inode mode (`contents` given) queues a torrent only when it owns an orphaned file, `assess_retirement`
    finds it READY, and it is not already labelled or waiting for a relabel.

    Args:
        db_path: Path to the SQLite database.
        scan_id: ID of the scan to process.
        target_label_prefix: Disposal label (config.deluge_autoremove_label).
        relabel_delay_days: Days a queued relabel waits before execution (config.relabel_action_delay_days).
        dry_run: If True, log what would be queued and write nothing.
        contents: Deluge inventory keyed by torrent id, from content_index.load_torrent_contents.
        library: Library files, from content_index.load_library_index. Required with `contents`.
        torrent_root: Local torrent root that the scan's paths are relative to. Required with `contents`.

    Returns:
        Statistics about the labelling operation.

    Raises:
        ValueError: If `contents` is given without `library` or `torrent_root`.
    """
    if contents is not None and (library is None or torrent_root is None):
        raise ValueError("Inode labelling needs the library index and the torrent root")

    db_path = Path(db_path)
    stats = {
        "torrents_processed": 0,
        "labels_applied": 0,
        "content_groups_found": 0,
        "cross_seed_groups_coordinated": 0,
        "errors": 0,
        "dry_run": dry_run,
    }

    try:
        pending = get_pending_relabel_torrent_ids(db_path)
        if contents is None:
            _label_candidates(db_path, scan_id, target_label_prefix, relabel_delay_days, dry_run, pending, stats)
        else:
            _label_by_content(
                db_path,
                scan_id,
                target_label_prefix,
                relabel_delay_days,
                dry_run,
                pending,
                stats,
                contents=contents,
                library=library,
                torrent_root=torrent_root,
            )
    except Exception as exc:
        logger.error("Error during auto-remove labeling process: {}", exc)
        stats["errors"] += 1

    logger.info(
        "Auto-remove labeling {}: {} torrents examined, {} labels {}, {} errors",
        "dry-run completed" if dry_run else "completed",
        stats["torrents_processed"],
        stats["labels_applied"],
        "would be queued" if dry_run else "queued",
        stats["errors"],
    )
    return stats


def _label_candidates(
    db_path: Path,
    scan_id: int,
    target_label_prefix: str,
    relabel_delay_days: int,
    dry_run: bool,
    pending: set[str],
    stats: Dict[str, Any],
) -> None:
    """Hash mode: queue one relabel per torrent among the scan's candidates."""
    for candidate in _get_autoremove_candidates(db_path, scan_id, target_label_prefix):
        torrent_id = candidate["torrent_id"]
        stats["torrents_processed"] += 1
        if torrent_id in pending:
            logger.debug("Relabel already waiting for torrent {}; not queuing it again", torrent_id[:8])
            continue
        if _queue_relabel(
            db_path,
            scan_id,
            target_label_prefix,
            relabel_delay_days,
            dry_run,
            torrent_id=torrent_id,
            label=candidate["current_label"],
            path=candidate["file_path"],
            file_id=candidate["file_id"],
            source="torrents",
            file_size=candidate["file_size"],
            size_human=candidate["size_human"],
        ):
            stats["labels_applied"] += 1
            pending.add(torrent_id)
        else:
            stats["errors"] += 1


def _label_by_content(
    db_path: Path,
    scan_id: int,
    target_label_prefix: str,
    relabel_delay_days: int,
    dry_run: bool,
    pending: set[str],
    stats: Dict[str, Any],
    *,
    contents: Dict[str, TorrentContent],
    library: Optional[LibraryIndex],
    torrent_root: Optional[Path],
) -> None:
    """Inode mode: queue each torrent that owns an orphaned file whose content has left the library.

    A torrent owns an orphaned file when one of its eligible files has the same identity on disk.
    It is queued under its own smallest owned path, so the choice does not depend on dict order.
    """
    rows_by_identity = _index_scan_rows(db_path, scan_id, torrent_root)
    owners_by_identity: Dict[FileId, int] = {}

    for torrent_id, content in contents.items():
        owned = [identity for identity in set(content.files.values()) if identity in rows_by_identity]
        if not owned:
            continue
        for identity in owned:
            owners_by_identity[identity] = owners_by_identity.get(identity, 0) + 1
        stats["torrents_processed"] += 1

        if content.label.lower().startswith(target_label_prefix.lower()):
            logger.debug("Torrent {} already labelled '{}'", torrent_id[:8], content.label)
            continue
        retirement, reason = assess_retirement(content, library)
        if retirement is Retirement.IN_LIBRARY:
            logger.info("Not labelling torrent {}: {}", torrent_id[:8], reason)
            continue
        if retirement is Retirement.UNKNOWN:
            logger.warning("Not labelling torrent {}: {}", torrent_id[:8], reason)
            continue
        if torrent_id in pending:
            logger.debug("Relabel already waiting for torrent {}; not queuing it again", torrent_id[:8])
            continue

        chosen = min((row for identity in owned for row in rows_by_identity[identity]), key=lambda row: row.path)
        same_torrent = chosen.torrent_id == torrent_id
        if _queue_relabel(
            db_path,
            scan_id,
            target_label_prefix,
            relabel_delay_days,
            dry_run,
            torrent_id=torrent_id,
            label=content.label,
            path=min(path for path, identity in content.files.items() if identity in rows_by_identity),
            file_id=chosen.file_id if same_torrent else None,
            source="torrents" if same_torrent else "cross_seed",
            file_size=chosen.size,
            size_human=chosen.size_human,
        ):
            stats["labels_applied"] += 1
            pending.add(torrent_id)
        else:
            stats["errors"] += 1

    stats["content_groups_found"] = len(owners_by_identity)
    stats["cross_seed_groups_coordinated"] = sum(1 for count in owners_by_identity.values() if count >= 2)


def _index_scan_rows(db_path: Path, scan_id: int, torrent_root: Optional[Path]) -> Dict[FileId, List[_ScanRow]]:
    """Map the file identity of each scan row to the rows that name it. Rows whose file cannot be stat'ed are skipped."""
    rows_by_identity: Dict[FileId, List[_ScanRow]] = {}
    for file_id, path, torrent_id, size, size_human in _get_scan_torrent_rows(db_path, scan_id):
        try:
            stat_result = os.stat(torrent_root / path)
        except OSError as exc:
            logger.warning("Cannot stat '{}' to identify its content; skipping it: {}", path, exc)
            continue
        identity = (stat_result.st_dev, stat_result.st_ino)
        rows_by_identity.setdefault(identity, []).append(_ScanRow(file_id, path, torrent_id, size, size_human))
    return rows_by_identity


def _get_scan_torrent_rows(db_path: Path, scan_id: int) -> List[Tuple[int, str, Optional[str], Optional[int], Optional[str]]]:
    """Return the active torrent-source rows of the scan. Database errors propagate to the caller."""
    with closing(sqlite3.connect(str(db_path))) as conn:
        return conn.execute(
            """
            SELECT DISTINCT of.id, of.path, of.torrent_id, of.size, of.size_human
            FROM orphaned_files of
            JOIN file_scan_history fsh ON of.id = fsh.file_id
            WHERE fsh.scan_id = ?
                AND of.source = 'torrents'
                AND of.status = 'active'
            ORDER BY of.path
            """,
            (scan_id,),
        ).fetchall()


def _queue_relabel(
    db_path: Path,
    scan_id: int,
    target_label_prefix: str,
    relabel_delay_days: int,
    dry_run: bool,
    *,
    torrent_id: str,
    label: Optional[str],
    path: str,
    file_id: Optional[int],
    source: str,
    file_size: Optional[int],
    size_human: Optional[str],
) -> bool:
    """Register one relabel for a torrent. Returns False when registration fails."""
    if dry_run:
        logger.info("DRY RUN: Would queue '{}' for torrent {} ({}): {}", target_label_prefix, torrent_id, label or "none", path)
        return True
    try:
        register_pending_action(
            db_path=db_path,
            file_path=path,
            action_type=ActionType.RELABEL,
            waiting_period_days=relabel_delay_days,
            action_params=json.dumps({"torrent_id": torrent_id, "label": target_label_prefix, "current_label": label}),
            scan_id=str(scan_id),
            orphaned_file_id=file_id,
            torrent_hash=torrent_id,
            file_size=file_size,
            source=source,
            size_human=size_human,
            current_label=label or None,
        )
    except Exception as exc:
        logger.error("Error queuing label '{}' for torrent {} (file: {}): {}", target_label_prefix, torrent_id[:8], path, exc)
        return False
    logger.info("Queued label '{}' for torrent {} (file: {}). Previous label: '{}'", target_label_prefix, torrent_id[:8], path, label or "none")
    return True


def _get_autoremove_candidates(db_path: Path, scan_id: int, target_label_prefix: str) -> List[Dict[str, Any]]:
    """Get candidate files for auto-remove labeling from the database.

    Args:
        db_path: Path to the SQLite database.
        scan_id: ID of the scan to process.
        target_label_prefix: Label prefix to exclude (files already labeled).

    Returns:
        List of candidate files with their metadata.
    """
    candidates = []

    try:
        with sqlite3.connect(str(db_path)) as conn:
            cursor = conn.cursor()

            # Query for files that are candidates for labeling
            # Only include files from torrents source that don't already have the target label
            cursor.execute(
                """
                SELECT DISTINCT
                    of.id as file_id,
                    of.path,
                    of.torrent_id,
                    of.size,
                    of.size_human,
                    of.label as current_label
                FROM orphaned_files of
                JOIN file_scan_history fsh ON of.id = fsh.file_id
                WHERE fsh.scan_id = ?
                    AND of.source = 'torrents'
                    AND of.status = 'active'
                    AND of.torrent_id IS NOT NULL
                    AND (
                        of.label IS NULL
                        OR NOT INSTR(LOWER(of.label), LOWER(?)) > 0
                    )
                ORDER BY of.path
                """,
                (scan_id, target_label_prefix),
            )

            for row in cursor.fetchall():
                candidates.append(
                    {
                        "file_id": row[0],
                        "file_path": row[1],
                        "torrent_id": row[2],
                        "file_size": row[3],
                        "size_human": row[4],
                        "current_label": row[5],
                    }
                )

        logger.debug("Found {} candidate files for auto-remove labeling", len(candidates))

    except sqlite3.Error as exc:
        logger.error("Database error getting auto-remove candidates: {}", exc)

    return candidates
