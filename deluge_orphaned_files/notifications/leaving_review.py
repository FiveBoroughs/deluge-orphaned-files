"""Summarise the torrents waiting for a relabel: one line per film or episode, with the reason and the date.

Radarr and Sonarr say what each release is and whether the library has a file for it. The review only
informs the reader. It changes nothing in the queue, and a failed lookup shows up as a reason.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

import requests
from loguru import logger

from ..logic.content_index import TorrentContent
from ..logic.library_duplicates import _CROSS_SEED_SUFFIX

if TYPE_CHECKING:
    from ..settings import AppConfig

__all__ = ["build_leaving_review"]

_EPISODE = re.compile(r"\bS\d{1,2}(?:E\d|\b)", re.IGNORECASE)
_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class _PendingRow:
    torrent_id: str | None
    path: str
    label: str | None
    action: str
    due: str
    is_new: bool  # queued by the scan being reported


@dataclass(frozen=True)
class _Title:
    key: tuple  # equal for every release of one film or episode
    name: str
    reason: str
    needs_check: bool  # nothing confirms that the library can do without this torrent


@dataclass
class _Line:
    title: _Title
    dues: list[str] = field(default_factory=list)
    is_new: bool = False


def build_leaving_review(db_path: Path, config: AppConfig, *, scan_id: int | None = None, contents: Mapping[str, TorrentContent] | None = None) -> str:
    """Return the review text for the relabels now pending.

    Args:
        db_path: Path to the SQLite database.
        config: Supplies the disposal label, LIBRARY_LABELS and the Radarr and Sonarr connections.
        scan_id: Scan whose additions are listed as new; the latest scan when None.
        contents: Deluge inventory by torrent id, for current names and labels. Without it the queued path and label are used.
    """
    try:
        rows, leftovers = _read_queue(db_path, scan_id)
    except sqlite3.Error as exc:
        logger.error("SQLite error while reading the relabel queue for the report: {}", exc)
        return "The list of torrents waiting to leave could not be read."

    lookup = _Lookup(config)
    lines: dict[tuple, _Line] = {}
    for row in rows:
        content = contents.get(row.torrent_id) if contents and row.torrent_id else None
        name = (content.name if content else "") or PurePosixPath(row.path).name
        if row.action == "relabel":
            title = lookup.describe(name, (content.label if content else "") or row.label or "")
        else:
            title = _Title((row.action, row.path), name, f"queued for '{row.action}', not for a relabel", True)
        line = lines.setdefault(title.key, _Line(title))
        line.dues.append(row.due)
        line.is_new = line.is_new or row.is_new

    return "\n".join(_render(lines.values(), config.deluge_autoremove_label, leftovers))


def _read_queue(db_path: Path, scan_id: int | None) -> tuple[list[_PendingRow], tuple[int, int, int]]:
    """Return the pending rows, and the count, bytes and number marked for deletion of the scan's files that have no torrent."""
    if not db_path.exists():
        return [], (0, 0, 0)
    with closing(sqlite3.connect(str(db_path))) as conn:
        tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if scan_id is None and "scan_results" in tables:
            scan_id = conn.execute("SELECT MAX(id) FROM scan_results").fetchone()[0]
        rows = []
        if "pending_actions" in tables:
            # Tracker removals have their own command and keep the files.
            rows = [
                _PendingRow(torrent_id, path, label, action, str(due), identified == scan_id)
                for torrent_id, path, label, action, due, identified in conn.execute(
                    """
                    SELECT torrent_id, file_path, current_label, proposed_action, action_due_at, scan_id_identified
                    FROM pending_actions
                    WHERE status = 'pending' AND proposed_action != 'remove_tracker_rejected'
                    ORDER BY action_due_at, file_path
                    """
                )
            ]
        leftovers = (0, 0, 0)
        if {"orphaned_files", "file_scan_history"} <= tables:
            leftovers = conn.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(size), 0), COALESCE(SUM(status = 'marked_for_deletion'), 0) FROM orphaned_files
                WHERE source = 'local_torrent_folder' AND include_in_report = 1
                    AND id IN (SELECT file_id FROM file_scan_history WHERE scan_id = ?)
                """,
                (scan_id,),
            ).fetchone()
    return rows, leftovers


def _render(lines: Any, target_label: str, leftovers: tuple[int, int, int]) -> list[str]:
    ordered = sorted(lines, key=lambda line: (min(line.dues), line.title.name.casefold()))
    if ordered:
        torrents = sum(len(line.dues) for line in ordered)
        text = [f"{_count(torrents, 'torrent')} ({_count(len(ordered), 'title')}) waiting to move to '{target_label}'."]
    else:
        text = [f"Nothing is waiting to move to '{target_label}'."]
    for heading, section in (
        ("CHECK THESE", [line for line in ordered if line.title.needs_check]),
        ("NEW IN THIS SCAN", [line for line in ordered if line.is_new and not line.title.needs_check]),
        ("ALREADY WAITING", [line for line in ordered if not line.is_new and not line.title.needs_check]),
    ):
        if section:
            text += ["", f"{heading} ({len(section)})"]
            text += [f"- {line.title.name}: {line.title.reason} [{_count(len(line.dues), 'torrent')}, {_dates(line.dues)}]" for line in section]
    count, size, marked = leftovers
    if count:
        text += ["", f"FILES WITHOUT A TORRENT ({count})", f"{_gigabytes(size)} in the torrent folder, {marked} marked for deletion. The full report lists them."]
    return text


def _count(number: int, noun: str) -> str:
    return f"{number} {noun}" if number == 1 else f"{number} {noun}s"


def _gigabytes(size: int) -> str:
    return f"{size / 1024**3:.1f} GB"


def _dates(dues: list[str]) -> str:
    first, last = _day(min(dues)), _day(max(dues))
    return first if first == last else f"{first} to {last}"


def _day(due: str) -> str:
    try:
        day = date.fromisoformat(due[:10])
    except ValueError:
        return due
    return f"{day:%b} {day.day}"


class _Lookup:
    """Describe releases through the Radarr and Sonarr title parsers; an app that fails once is not asked again."""

    def __init__(self, config: AppConfig) -> None:
        self._labels = config.library_labels
        self._connections = {"Radarr": (config.radarr_url, config.radarr_api_key), "Sonarr": (config.sonarr_url, config.sonarr_api_key)}
        self._failed: set[str] = set()
        self._known: dict[tuple[str, str], _Title] = {}

    def describe(self, name: str, label: str) -> _Title:
        if label.removesuffix(_CROSS_SEED_SUFFIX) not in self._labels:
            return _unknown(name, f"not checked, label '{label}' is not in LIBRARY_LABELS" if label else "not checked, it has no label")
        app = "Sonarr" if _EPISODE.search(name) else "Radarr"
        title = self._known.get((app, name))
        if title is None:
            title = self._known[app, name] = self._ask(app, name)
        return title

    def _ask(self, app: str, name: str) -> _Title:
        url, api_key = self._connections[app]
        if not url or not api_key:
            return _unknown(name, f"not checked, {app} is not configured")
        if app not in self._failed:
            try:
                # Redirects are not followed, so the API key is only ever sent to the configured URL.
                response = requests.get(f"{url.rstrip('/')}/api/v3/parse", params={"title": name}, headers={"X-Api-Key": api_key}, timeout=_TIMEOUT_SECONDS, allow_redirects=False)
                if response.status_code != 200:
                    raise ValueError(f"HTTP {response.status_code}")
                return (_episode_title if app == "Sonarr" else _movie_title)(name, response.json())
            except requests.RequestException as exc:
                logger.warning("{} could not be read for the report: {}", app, type(exc).__name__)  # the message may hold the URL
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                logger.warning("{} gave an unusable answer for the report: {}", app, exc)
            self._failed.add(app)
        return _unknown(name, f"not checked, {app} could not be read")


def _unknown(name: str, reason: str) -> _Title:
    return _Title(("unknown", re.sub(r"[\W_]+", "", name).casefold()), name, reason, True)


def _movie_title(name: str, body: dict[str, Any]) -> _Title:
    movie = body.get("movie")
    if not movie:
        parsed = body.get("parsedMovieInfo") or {}
        title = parsed.get("primaryMovieTitle")
        return _unknown(f"{title} ({parsed.get('year')})" if title else name, "not found in Radarr")
    key, title = ("movie", movie["id"]), f"{movie['title']} ({movie['year']})"
    if movie["movieFileId"]:
        held = movie["movieFile"]
        release = " ".join(part for part in (held["quality"]["quality"]["name"], held.get("releaseGroup")) if part)
        return _Title(key, title, f"library has {release}, {_gigabytes(held['size'])}", False)
    if movie["monitored"]:
        return _Title(key, title, "still wanted, but the library has no file", True)
    return _Title(key, title, "no longer monitored, no file in the library", False)


def _episode_title(name: str, body: dict[str, Any]) -> _Title:
    parsed, series, episodes = body.get("parsedEpisodeInfo") or {}, body.get("series"), body.get("episodes") or []
    code = ""
    if parsed:
        code = f" S{parsed['seasonNumber']:02d}" + "".join(f"E{number:02d}" for number in parsed["episodeNumbers"])
    if not series:
        return _unknown(f"{parsed['seriesTitle']}{code}" if parsed else name, "not found in Sonarr")
    key, title = ("series", series["id"], code), f"{series['title']}{code}"
    if not episodes:
        return _Title(key, title, "episode not found in Sonarr", True)
    held = sum(episode["hasFile"] for episode in episodes)
    if held == len(episodes):
        return _Title(key, title, "library has another version", False)
    library = f"library has {held} of {len(episodes)} episodes" if held else "the library has no file"
    if series["monitored"] and any(episode["monitored"] and not episode["hasFile"] for episode in episodes):
        return _Title(key, title, f"still wanted, but {library}", True)
    return _Title(key, title, f"no longer monitored, {library}", False)
