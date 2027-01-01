"""Index Deluge torrent contents and the media library by file identity.

Torrent files and library files meet only by ``FileId = (st_dev, st_ino)``, so a
hardlink in the library and its copy in the torrent tree compare equal. A torrent
whose ``problem`` is set must not be acted on: every uncertainty is recorded as a
problem rather than skipped, because retiring a torrent whose data still lives in
the library would delete that data.
"""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NoReturn, Protocol

from loguru import logger

from ..scanning.file_scanner import should_process_file
from .orphan_finder import _blacklisted_subfolder
from .stuck_repair import _to_local

__all__ = ["ContentIndexError", "FileId", "LibraryIndex", "TorrentContent", "load_library_index", "load_torrent_contents"]

FileId = tuple[int, int]  # (st_dev, st_ino)

BUSY_STATES = frozenset({"Downloading", "Checking", "Moving", "Allocating"})
STATUS_FIELDS = ["name", "label", "state", "save_path", "is_finished", "seeding_time", "move_completed", "files", "file_priorities"]
_REQUIRED: Any = object()


class ContentIndexError(RuntimeError):
    """The Deluge inventory or the library could not be read completely; nothing may be decided from it."""


class ContentConfig(Protocol):  # pragma: no cover – structural type
    deluge_torrent_base_remote_folder: str
    local_torrent_base_local_folder: Path
    local_media_base_local_folder: Path
    min_file_size_mb: int
    extensions_blacklist: list[str]
    local_subfolders_blacklist: list[str]
    sqlite_cache_path: Path


class _RpcClient(Protocol):  # pragma: no cover – structural type
    def call(self, method: str, *args: Any) -> Any: ...


class _Malformed(ValueError):
    """One torrent's status cannot be interpreted; the message becomes its problem text."""


@dataclass(frozen=True)
class TorrentContent:
    torrent_id: str
    name: str
    label: str  # "" when unlabelled
    state: str  # Deluge state, e.g. "Seeding"
    save_path: str  # path as Deluge sees it
    is_finished: bool
    seeding_time: int  # seconds
    move_completed: bool
    files: dict[str, FileId]  # eligible files only: path relative to the torrent root -> identity
    sizes: dict[str, int]  # size on disk in bytes of each path in files
    problem: str | None  # why nothing may be concluded about this torrent, else None
    other_files: dict[str, FileId] = field(default_factory=dict)  # present under the root but not in files: path relative to the root -> identity


@dataclass(frozen=True)
class LibraryIndex:
    """Every regular file of the media library. Paths are relative to the media root; the smallest one names a shared key."""

    paths: dict[FileId, str]
    by_size: dict[int, str]  # size in bytes -> path


class _StatCache:
    """Stat each local path once per load and resolve each parent directory once; many torrents share the same files."""

    def __init__(self, local_root: Path) -> None:
        self._root = Path(os.path.realpath(local_root))
        self._results: dict[Path, os.stat_result | OSError] = {}
        self._parent_inside: dict[Path, bool] = {}

    def stat(self, path: Path) -> os.stat_result | OSError:
        result = self._results.get(path)
        if result is None:
            try:
                result = os.stat(path)
            except OSError as exc:
                result = exc
            self._results[path] = result
        return result

    def escapes_root(self, path: Path) -> bool:
        """True when the parent directory of *path*, or *path* itself if it is a symlink, resolves outside the torrent root."""
        parent = path.parent
        inside = self._parent_inside.get(parent)
        if inside is None:
            inside = Path(os.path.realpath(parent)).is_relative_to(self._root)
            self._parent_inside[parent] = inside
        if not inside:
            return True
        return os.path.islink(path) and not Path(os.path.realpath(path)).is_relative_to(self._root)


def load_torrent_contents(client: _RpcClient, config: ContentConfig) -> dict[str, TorrentContent]:
    """Describe every torrent in Deluge, recording per-torrent problems instead of raising.

    Raises ContentIndexError when the inventory itself is unavailable, empty, or has
    undecodable torrent ids.
    """
    inventory = _fetch_inventory(client)
    remote_root = os.path.normpath(config.deluge_torrent_base_remote_folder)
    local_root = Path(config.local_torrent_base_local_folder)
    stats = _StatCache(local_root)

    contents: dict[str, TorrentContent] = {}
    for torrent_id, raw in inventory.items():
        try:
            contents[torrent_id] = _describe_torrent(torrent_id, raw, config, remote_root, local_root, stats)
        except _Malformed as exc:
            contents[torrent_id] = _unusable(torrent_id, str(exc))
    logger.info("Indexed {} torrents, {} with problems", len(contents), sum(c.problem is not None for c in contents.values()))
    return contents


def load_library_index(config: ContentConfig) -> LibraryIndex:
    """Index every regular file under the media root by identity and by size, with no size, extension or subfolder filter.

    When several library paths share an identity or a size, the lexicographically smallest path is kept. Directory symlinks
    are followed. Each directory is walked once: one reached again through another path
    (a symlink to it, or a cycle) is pruned, so files beneath it are named by the path it
    was first reached through, in sorted order. Dangling file symlinks are ignored. Raises
    ContentIndexError on any listing or stat failure, on an empty library, or when the media
    root and the torrent root are on different filesystems (identities could then never match).
    """
    media_root = os.fspath(config.local_media_base_local_folder)
    torrent_root = os.fspath(config.local_torrent_base_local_folder)
    try:
        media_st = os.stat(media_root)
        torrent_dev = os.stat(torrent_root).st_dev
    except OSError as exc:
        raise ContentIndexError(f"library or torrent root cannot be read: {exc}") from exc
    if media_st.st_dev != torrent_dev:
        raise ContentIndexError(f"media root and torrent root are on different devices ({media_st.st_dev} vs {torrent_dev})")

    visited: set[FileId] = {(media_st.st_dev, media_st.st_ino)}
    index: dict[FileId, str] = {}
    by_size: dict[int, str] = {}
    for root, dirs, names in os.walk(media_root, followlinks=True, onerror=_raise_listing_error):
        dirs.sort()  # deterministic traversal, so the path that first reaches a directory is stable
        dirs[:] = [name for name in dirs if _first_visit(os.path.join(root, name), visited)]
        rel_dir = os.path.relpath(root, media_root)
        for name in names:
            path = os.path.join(root, name)
            try:
                st = os.stat(path)
            except FileNotFoundError:
                continue  # dangling symlink, or removed during the walk
            except OSError as exc:
                raise ContentIndexError(f"cannot stat library file {path}: {exc}") from exc
            if not stat.S_ISREG(st.st_mode):
                continue
            relative = name if rel_dir == os.curdir else os.path.join(rel_dir, name)
            identity = (st.st_dev, st.st_ino)
            held = index.get(identity)
            if held is None or relative < held:
                index[identity] = relative
            held = by_size.get(st.st_size)
            if held is None or relative < held:
                by_size[st.st_size] = relative

    if not index:
        raise ContentIndexError(f"library {media_root} contains no files")
    logger.info("Indexed {} library files under {}", len(index), media_root)
    return LibraryIndex(index, by_size)


def _raise_listing_error(exc: OSError) -> NoReturn:
    raise ContentIndexError(f"cannot list library directory: {exc}") from exc


def _first_visit(path: str, visited: set[FileId]) -> bool:
    """Record a library directory's identity; False when it was already reached through another path."""
    try:
        st = os.stat(path)
    except OSError as exc:
        raise ContentIndexError(f"cannot stat library directory {path}: {exc}") from exc
    identity = (st.st_dev, st.st_ino)
    if identity in visited:
        return False
    visited.add(identity)
    return True


def _fetch_inventory(client: _RpcClient) -> dict[str, Any]:
    try:
        raw = client.call("core.get_torrents_status", {}, STATUS_FIELDS)
    except Exception as exc:  # noqa: BLE001 – any transport or RPC failure leaves the inventory unknown
        raise ContentIndexError(f"Deluge torrent status request failed: {exc}") from exc
    if not isinstance(raw, dict) or not raw:
        raise ContentIndexError("Deluge returned an empty or non-dict torrent inventory")
    try:
        return {_decode(torrent_id): status for torrent_id, status in raw.items()}
    except _Malformed as exc:
        raise ContentIndexError(f"torrent id {exc}") from exc


def _decode(value: Any) -> Any:
    """Decode bytes to str at every depth; undecodable text makes the payload malformed."""
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _Malformed("contains undecodable text") from exc
    if isinstance(value, dict):
        return {_decode(k): _decode(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):  # the RPC decoder returns sequences as tuples
        return [_decode(v) for v in value]
    return value


def _field(fields: dict[str, Any], key: str, kind: type, default: Any = _REQUIRED) -> Any:
    value = fields.get(key, default)
    if value is _REQUIRED or not isinstance(value, kind):
        raise _Malformed(f"{key} is missing or malformed")
    return value


def _file_entry(entry: Any) -> tuple[str, int]:
    if not isinstance(entry, dict):
        raise _Malformed("file list is malformed")
    path, size = entry.get("path"), entry.get("size")
    if not isinstance(path, str) or not path or not isinstance(size, int):
        raise _Malformed("file list is malformed")
    return path, size


def _reported_stat(size: int) -> os.stat_result:
    """Stand-in stat carrying Deluge's reported size; should_process_file reads only st_size."""
    return os.stat_result((0, 0, 0, 0, 0, 0, size, 0, 0, 0))


def _unverifiable(st: os.stat_result | OSError) -> str:
    if isinstance(st, FileNotFoundError):
        return "missing"
    if isinstance(st, OSError):
        return f"cannot be stat'ed: {st}"
    return "not a regular file"


def _describe_torrent(torrent_id: str, raw: Any, config: ContentConfig, remote_root: str, local_root: Path, stats: _StatCache) -> TorrentContent:
    """Describe one torrent. Raises _Malformed when its status cannot be interpreted at all."""
    fields = _decode(raw)
    if not isinstance(fields, dict):
        raise _Malformed("torrent status is not a mapping")
    name = _field(fields, "name", str)
    label = _field(fields, "label", str, default="")
    state = _field(fields, "state", str)
    save_path = _field(fields, "save_path", str)
    is_finished = _field(fields, "is_finished", bool)
    seeding_time = _field(fields, "seeding_time", int)
    move_completed = _field(fields, "move_completed", bool)
    files = _field(fields, "files", list)
    priorities = _field(fields, "file_priorities", list)
    if not files:
        raise _Malformed("file list is empty")
    if len(priorities) != len(files) or not all(isinstance(p, int) for p in priorities):
        raise _Malformed("file priorities do not match the file list")

    problem: str | None = f"torrent is {state}" if state in BUSY_STATES else None
    eligible: dict[str, FileId] = {}
    sizes: dict[str, int] = {}
    elsewhere: dict[str, FileId] = {}
    for entry, priority in zip(files, priorities):
        path, size = _file_entry(entry)
        remote = os.path.normpath(os.path.join(save_path, path))
        local = _to_local(remote, remote_root, local_root)
        if priority <= 0:
            # Deluge deletes unwanted files too, so one still present on disk must protect its library copy.
            if local is None:
                continue
            relative = str(local.relative_to(local_root))
            st = stats.stat(local)
            if isinstance(st, os.stat_result):
                if stat.S_ISREG(st.st_mode):
                    elsewhere[relative] = (st.st_dev, st.st_ino)
            elif not isinstance(st, FileNotFoundError):
                problem = problem or f"unwanted file cannot be verified, {relative}: {_unverifiable(st)}"
            continue
        if local is None:
            problem = problem or f"wanted file is outside the torrent root: {path}"
            continue
        relative = str(local.relative_to(local_root))
        if _blacklisted_subfolder(relative, config.local_subfolders_blacklist):
            problem = problem or f"wanted file is in a blacklisted subfolder: {relative}"
            continue
        if stats.escapes_root(local):
            problem = problem or f"file resolves outside the torrent root: {relative}"
            continue
        st = stats.stat(local)
        if isinstance(st, os.stat_result) and stat.S_ISREG(st.st_mode):
            identity = (st.st_dev, st.st_ino)
            if should_process_file(local, st, config):
                eligible[relative] = identity
                sizes[relative] = st.st_size
                continue
            elsewhere[relative] = identity  # present under the root but rejected by the filter
            if should_process_file(local, _reported_stat(size), config):
                problem = problem or f"file is smaller on disk than in Deluge: {relative}"
        elif should_process_file(local, _reported_stat(size), config):
            problem = problem or f"eligible file cannot be verified, {relative}: {_unverifiable(st)}"

    if problem is None and not eligible:
        problem = "no eligible files"
    return TorrentContent(
        torrent_id=torrent_id,
        name=name,
        label=label,
        state=state,
        save_path=save_path,
        is_finished=is_finished,
        seeding_time=seeding_time,
        move_completed=move_completed,
        files=eligible,
        sizes=sizes,
        problem=problem,
        other_files=elsewhere,
    )


def _unusable(torrent_id: str, reason: str) -> TorrentContent:
    return TorrentContent(
        torrent_id=torrent_id,
        name="",
        label="",
        state="",
        save_path="",
        is_finished=False,
        seeding_time=0,
        move_completed=False,
        files={},
        sizes={},
        problem=reason,
    )
