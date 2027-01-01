"""Relabel duplicate torrents that share library files so each content keeps one base label.

Radarr and Sonarr watch a base label such as ``moviecat``. When several torrents hold the same
library files and carry that label, the extra ones stall in the import queue. They move to
``<base>.cross-seed``, which the apps ignore. Anything uncertain is left as it is.

Functions:
    run_library_duplicates: Plan (dry run) or apply the relabelling; False when it could not complete.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

import requests
from loguru import logger

from .content_index import ContentIndexError, FileId, TorrentContent, load_library_index, load_torrent_contents

if TYPE_CHECKING:
    from deluge_client import DelugeRPCClient

    from ..settings import AppConfig

__all__ = ["run_library_duplicates"]

_RPC_LOGGER = logging.getLogger("deluge_client.client")
_CROSS_SEED_SUFFIX = ".cross-seed"
_RELABEL_STATES = frozenset({"Seeding", "Paused"})
_IMPORT_BLOCKED = "importBlocked"
_QUEUE_PAGE_SIZE = 250
_QUEUE_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class _Group:
    """Torrents with the same files: the keeper keeps the base label, the others move to the cross-seed label."""

    keeper: TorrentContent
    demoted: tuple[TorrentContent, ...]


def _cross_seed_label(base: str) -> str:
    return base + _CROSS_SEED_SUFFIX


def _text(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def _field(status: object, key: str) -> object:
    # deluge-client returns byte keys; decoded clients use str keys.
    if not isinstance(status, dict):
        return None
    return status.get(key, status.get(key.encode()))


def _is_count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _top_folder(path: str) -> str:
    return PurePosixPath(path).parts[0]


def _under_folder(torrent: TorrentContent, folder: str) -> bool:
    return all(_top_folder(path) == folder for path in torrent.files)


def _is_candidate(torrent: TorrentContent, base: str, folder: str, library: dict[FileId, str]) -> bool:
    """True for a finished, problem-free torrent labelled exactly base whose every eligible file is in the library under folder."""
    if torrent.label != base or torrent.problem is not None or not torrent.is_finished or torrent.state not in _RELABEL_STATES or not torrent.files:
        return False
    for file_id in torrent.files.values():
        library_path = library.get(file_id)
        if library_path is None or _top_folder(library_path) != folder:
            return False
    return True


def _is_active(torrent_id: str, queues: dict[str, bool]) -> bool:
    return queues.get(torrent_id.upper()) is False


def _keeper_rank(torrent: TorrentContent, folder: str, queues: dict[str, bool]) -> tuple[bool, bool, int, str]:
    """Sort key for the keeper, smallest first: not STUCK, files under the folder, highest seeding time, smallest id."""
    return (queues.get(torrent.torrent_id.upper()) is True, not _under_folder(torrent, folder), -torrent.seeding_time, torrent.torrent_id)


def _queue_record(item: object) -> tuple[int, str | None, bool] | None:
    """Return (record id, upper-case download id or None, import-blocked) for one queue record; None when malformed."""
    if not isinstance(item, dict):
        return None
    record_id = item.get("id")
    if not isinstance(record_id, int) or isinstance(record_id, bool):
        return None
    download_id = item.get("downloadId")
    if download_id is not None and (not isinstance(download_id, str) or not download_id):
        return None
    return record_id, (download_id.upper() if download_id else None), item.get("trackedDownloadState") == _IMPORT_BLOCKED


def _parse_queue_page(body: object) -> tuple[int, list] | None:
    if not isinstance(body, dict):
        return None
    total, items = body.get("totalRecords"), body.get("records")
    if not _is_count(total) or not isinstance(items, list):
        return None
    return total, items


def _read_queue(app: str, base_url: str, api_key: str, include_unknown: str) -> list[tuple[str | None, bool]] | None:
    """Return every record of one queue, or None when any page is missing, inconsistent or malformed, or a record id repeats.

    Redirects are not followed, so the API key is only ever sent to base_url itself.
    """
    endpoint = f"{base_url.rstrip('/')}/api/v3/queue"
    records: list[tuple[str | None, bool]] = []
    seen_ids: set[int] = set()
    total: int | None = None
    page = 1
    while True:
        try:
            response = requests.get(
                endpoint,
                params={"page": page, "pageSize": _QUEUE_PAGE_SIZE, include_unknown: "true"},
                headers={"X-Api-Key": api_key},
                timeout=_QUEUE_TIMEOUT_SECONDS,
                allow_redirects=False,
            )
            if response.status_code != 200:
                logger.error("{} queue request failed with HTTP {}; stopping without further writes.", app, response.status_code)
                return None
            body = response.json()
        except (requests.RequestException, ValueError) as exc:
            logger.error("Could not read the {} queue ({}); stopping without further writes.", app, type(exc).__name__)
            return None
        parsed = _parse_queue_page(body)
        if parsed is None or (total is not None and parsed[0] != total):
            logger.error("{} queue page {} is malformed or changed while being read; stopping without further writes.", app, page)
            return None
        total, items = parsed
        if len(items) != min(_QUEUE_PAGE_SIZE, total - len(records)):
            logger.error("{} queue page {} is short or inconsistent; stopping without further writes.", app, page)
            return None
        for item in items:
            record = _queue_record(item)
            if record is None:
                logger.error("{} queue contains a malformed record; stopping without further writes.", app)
                return None
            record_id, download_id, blocked = record
            if record_id in seen_ids:
                logger.error("{} queue repeats record id {} across pages; stopping without further writes.", app, record_id)
                return None
            seen_ids.add(record_id)
            records.append((download_id, blocked))
        if len(records) == total:
            return records
        page += 1


def _read_queue_states(config: AppConfig) -> dict[str, bool] | None:
    """Map each queued torrent's upper-case hash to True (STUCK: every record import-blocked) or False (ACTIVE).

    Returns None when either queue cannot be read completely.
    """
    queues: dict[str, bool] = {}
    for app, base_url, api_key, include_unknown in (
        ("Radarr", config.radarr_url, config.radarr_api_key, "includeUnknownMovieItems"),
        ("Sonarr", config.sonarr_url, config.sonarr_api_key, "includeUnknownSeriesItems"),
    ):
        records = _read_queue(app, base_url, api_key, include_unknown)
        if records is None:
            return None
        for download_id, blocked in records:
            if download_id is not None:
                queues[download_id] = queues.get(download_id, True) and blocked
    return queues


def _plan(
    contents: dict[str, TorrentContent],
    library: dict[FileId, str],
    labels: dict[str, str],
    queues: dict[str, bool],
) -> list[_Group]:
    """Group base-labelled torrents by their exact file set and pick a keeper; groups with an active member are left out."""
    groups: list[_Group] = []
    for base, folder in labels.items():
        by_files: dict[frozenset[FileId], list[TorrentContent]] = {}
        for torrent in sorted(contents.values(), key=lambda t: t.torrent_id):
            if _is_candidate(torrent, base, folder, library):
                by_files.setdefault(frozenset(torrent.files.values()), []).append(torrent)
        for members in by_files.values():
            if len(members) < 2:
                continue
            if any(_is_active(torrent.torrent_id, queues) for torrent in members):
                logger.warning("Leaving {} alone: a torrent with the same files is still active in a queue", ", ".join(t.torrent_id for t in members))
                continue
            keeper = min(members, key=lambda t: _keeper_rank(t, folder, queues))
            groups.append(_Group(keeper, tuple(torrent for torrent in members if torrent is not keeper)))
    return groups


def _existing_labels(client: DelugeRPCClient) -> set[str] | None:
    try:
        labels = client.label.get_labels()
    except Exception as exc:
        logger.error("Could not list Deluge labels ({}); nothing changed.", type(exc).__name__)
        return None
    if not isinstance(labels, (list, tuple)):  # the RPC decoder returns sequences as tuples
        logger.error("Deluge returned an unexpected label list; nothing changed.")
        return None
    return {name for label in labels if (name := _text(label)) is not None}


def _still_planned(client: DelugeRPCClient, torrent: TorrentContent) -> bool:
    """True when Deluge still reports the label, state and save path the plan was made from."""
    try:
        status = client.core.get_torrent_status(torrent.torrent_id, ["label", "state", "save_path"])
    except Exception:
        return False
    current = (_text(_field(status, "label")), _text(_field(status, "state")), _text(_field(status, "save_path")))
    return current == (torrent.label, torrent.state, torrent.save_path)


def _relabel(client: DelugeRPCClient, torrent_id: str, new_label: str) -> bool:
    """Clear move_completed, set the label, then read both back; clear move_completed again if the label re-armed it.

    Disarming first means an interruption never leaves a relabelled torrent with a move still armed. False (after logging)
    when Deluge does not confirm the label and move_completed, or a call raises.
    """
    try:
        client.core.set_torrent_options([torrent_id], {"move_completed": False})
        client.label.set_torrent(torrent_id, new_label)
        status = client.core.get_torrent_status(torrent_id, ["label", "move_completed"])
        if _text(_field(status, "label")) == new_label and _field(status, "move_completed") is True:
            # Setting a label can re-apply its options, so disarm once more and confirm again.
            client.core.set_torrent_options([torrent_id], {"move_completed": False})
            status = client.core.get_torrent_status(torrent_id, ["label", "move_completed"])
    except Exception as exc:
        logger.error("Relabel of {} failed ({}); stopping without further writes.", torrent_id, type(exc).__name__)
        return False
    if _text(_field(status, "label")) != new_label or _field(status, "move_completed") is not False:
        logger.error("Deluge did not confirm the relabel of {}; stopping without further writes.", torrent_id)
        return False
    return True


def _dry_run(groups: list[_Group]) -> bool:
    for group in groups:
        for torrent in group.demoted:
            logger.info(
                "[DRY RUN] Would relabel {} from {} to {}; keeper {} stays on {}",
                torrent.torrent_id,
                torrent.label,
                _cross_seed_label(group.keeper.label),
                group.keeper.torrent_id,
                group.keeper.label,
            )
    logger.info("[DRY RUN] Library duplicates: {} group(s), {} torrent(s) would be relabelled.", len(groups), sum(len(g.demoted) for g in groups))
    return True


def _apply(
    config: AppConfig,
    client: DelugeRPCClient,
    contents: dict[str, TorrentContent],
    library: dict[FileId, str],
) -> bool:
    """Re-plan from fresh labels and queues, then write group by group, re-reading the queues before each group.

    False as soon as a queue read or a write is not confirmed; a group whose member is now active is skipped.
    """
    existing = _existing_labels(client)
    if existing is None:
        return False

    queues = _read_queue_states(config)
    if queues is None:
        return False
    planned = _plan(contents, library, config.library_labels, queues)
    missing = sorted({_cross_seed_label(group.keeper.label) for group in planned} - existing)
    if missing:
        logger.error("Deluge has no label {}; nothing changed.", ", ".join(missing))
        return False

    relabelled = skipped = 0
    for group in planned:
        keeper = group.keeper
        current_queues = _read_queue_states(config)
        if current_queues is None:
            logger.error("Could not re-read the queues before the group of keeper {}; stopping without further writes.", keeper.torrent_id)
            return False
        if any(_is_active(torrent.torrent_id, current_queues) for torrent in (keeper, *group.demoted)):
            logger.warning("Skipping group of keeper {}: a torrent with the same files is now active in a queue.", keeper.torrent_id)
            skipped += len(group.demoted)
            continue
        new_label = _cross_seed_label(keeper.label)
        for index, torrent in enumerate(group.demoted):
            if not _still_planned(client, keeper):
                logger.warning("Skipping the rest of group of keeper {}: could not confirm the keeper still matches the plan.", keeper.torrent_id)
                skipped += len(group.demoted) - index
                break
            if not _still_planned(client, torrent):
                logger.warning("Skipping {}: could not confirm it still matches the plan.", torrent.torrent_id)
                skipped += 1
                continue
            if not _relabel(client, torrent.torrent_id, new_label):
                return False
            logger.info("Relabelled {} from {} to {}; keeper {} stays on {}", torrent.torrent_id, torrent.label, new_label, keeper.torrent_id, keeper.label)
            relabelled += 1
    logger.info("Library duplicates: {} group(s), {} torrent(s) relabelled, {} skipped.", len(planned), relabelled, skipped)
    return True


def _relabel_duplicates(config: AppConfig, client: DelugeRPCClient, queues: dict[str, bool], *, apply: bool) -> bool:
    try:
        contents = load_torrent_contents(client, config)
        library = load_library_index(config).paths
    except ContentIndexError as exc:
        logger.error("Could not index Deluge torrents and the library; nothing changed: {}", exc)
        return False

    groups = _plan(contents, library, config.library_labels, queues)
    if not apply:
        return _dry_run(groups)
    if not groups:
        logger.info("Library duplicates: 0 group(s), 0 torrent(s) relabelled.")
        return True
    return _apply(config, client, contents, library)


def _missing_settings(config: AppConfig) -> list[str]:
    checks = (
        ("LIBRARY_LABELS", config.library_labels),
        ("RADARR_URL", config.radarr_url),
        ("RADARR_API_KEY", config.radarr_api_key),
        ("SONARR_URL", config.sonarr_url),
        ("SONARR_API_KEY", config.sonarr_api_key),
    )
    return [name for name, value in checks if not value]


def run_library_duplicates(config: AppConfig, *, apply: bool) -> bool:
    """Relabel duplicate base-labelled torrents to ``<base>.cross-seed`` so one torrent per content keeps the base label.

    A dry run (``apply=False``) only logs the planned changes. Returns False, after logging why, when the run could not
    complete; in that case nothing has been written.
    """
    missing = _missing_settings(config)
    if missing:
        logger.error("Library duplicate cleanup needs {}; nothing changed.", ", ".join(missing))
        return False
    queues = _read_queue_states(config)
    if queues is None:
        return False

    from deluge_client import DelugeRPCClient

    # deluge-client debug logging can print the raw login reply.
    rpc_logging_disabled = _RPC_LOGGER.disabled
    _RPC_LOGGER.disabled = True
    try:
        client = DelugeRPCClient(
            host=config.deluge_host,
            port=config.deluge_port,
            username=config.deluge_username,
            password=config.deluge_password,
            # Do not replay label or option writes automatically after reconnecting.
            automatic_reconnect=False,
        )
        client.connect()
    except Exception:
        logger.error("Could not connect to Deluge for library duplicate cleanup.")
        return False
    finally:
        _RPC_LOGGER.disabled = rpc_logging_disabled

    try:
        return _relabel_duplicates(config, client, queues, apply=apply)
    finally:
        try:
            client.disconnect()
        except Exception:
            logger.warning("Could not disconnect from Deluge after library duplicate cleanup.")
