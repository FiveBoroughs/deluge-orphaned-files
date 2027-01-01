"""Inode-mode auto-remove labelling: which torrents get a relabel queued, and the relabel blocker at execution time.

Torrent files and library files are real files on tmp_path; hardlinks are made with os.link so that
identities are real inodes. The Deluge inventory is built by hand as TorrentContent values, and the
end-to-end test serves the same inventory through a fake Deluge RPC client.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from deluge_orphaned_files import cli as cli_module
from deluge_orphaned_files.deluge import client as deluge_wrapper
from deluge_orphaned_files.logic.autoremove import process_autoremove_labeling
from deluge_orphaned_files.logic.content_index import ContentIndexError, FileId, LibraryIndex, TorrentContent
from deluge_orphaned_files.logic.pending_actions import ActionType, execute_pending_actions, init_pending_actions_schema, register_pending_action
from deluge_orphaned_files.settings import AppConfig

SCAN_ID = 7
TARGET = "autoremove"
DELAY_DAYS = 3
TORRENTS = {"T_IN": "in", "T_UNK": "unk", "T_READY": "ready"}
RUN_ARGS = ["--sqlite", "--use-inodes", "--apply-autoremove-labels", "--execute-pending-actions", "--force", "--no-notify", "--no-progress"]
_NOTIFICATION_ENV = ("SMTP_HOST", "SMTP_USERNAME", "SMTP_PASSWORD", "SMTP_FROM_ADDR", "SMTP_TO_ADDRS", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID")


@pytest.fixture()
def cli():
    return cli_module


@pytest.fixture()
def config(tmp_path, monkeypatch):
    """A validated AppConfig rooted in tmp_path, independent of the host .env."""
    (tmp_path / "torrents").mkdir()
    (tmp_path / "media").mkdir()
    env = {
        "DELUGE_HOST": "localhost",
        "DELUGE_PORT": "58846",
        "DELUGE_USERNAME": "test",
        "DELUGE_PASSWORD": "test",
        "DELUGE_TORRENT_BASE_REMOTE_FOLDER": "/data/torrents",
        "DELUGE_AUTOREMOVE_LABEL": TARGET,
        "LOCAL_TORRENT_BASE_LOCAL_FOLDER": str(tmp_path / "torrents"),
        "LOCAL_MEDIA_BASE_LOCAL_FOLDER": str(tmp_path / "media"),
        "MIN_FILE_SIZE_MB": "0",
        "OUTPUT_FILE": str(tmp_path / "orphaned_files.json"),
        "APP_SQLITE_CACHE_PATH": str(tmp_path / "orphaned_files.db"),
        "APP_LOG_DIR": str(tmp_path / "logs"),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    for key in _NOTIFICATION_ENV:
        monkeypatch.delenv(key, raising=False)
    return AppConfig(_env_file=None)


@pytest.fixture()
def db(tmp_path) -> Path:
    path = tmp_path / "state.sqlite"
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript(
            """
            CREATE TABLE orphaned_files (
                id INTEGER PRIMARY KEY,
                path TEXT NOT NULL,
                torrent_id TEXT,
                size INTEGER,
                size_human TEXT,
                label TEXT,
                source TEXT,
                status TEXT
            );
            CREATE TABLE file_scan_history (file_id INTEGER, scan_id INTEGER);
            """
        )
    init_pending_actions_schema(path)
    return path


@pytest.fixture()
def due_relabels(db, tmp_path):
    """Three relabels queued while their content was out of the library, then due, with the content moved since.

    Returns the database and the blocker built from the inventory at execution time: T_IN's file is now
    in the library, T_UNK's inventory has a problem, and T_READY is untouched.
    """
    root = tmp_path / "torrents"
    identities: dict[str, FileId] = {}
    for file_id, (torrent_id, folder) in enumerate(TORRENTS.items(), start=1):
        rel = f"{folder}/{folder}.mkv"
        _write(root / rel, folder)
        identities[torrent_id] = _identity(root / rel)
        _add_orphan(db, file_id, rel, torrent_id)

    queued_contents = {torrent_id: _content(torrent_id, {f"{folder}/{folder}.mkv": identities[torrent_id]}) for torrent_id, folder in TORRENTS.items()}
    _label(db, root, queued_contents)
    _set_due(db, "2020-01-01 00:00:00")

    execution_contents = {
        "T_IN": _content("T_IN", {"in/in.mkv": identities["T_IN"]}),
        "T_UNK": _content("T_UNK", {"unk/unk.mkv": identities["T_UNK"]}, problem="inventory page 2 failed"),
        "T_READY": _content("T_READY", {"ready/ready.mkv": identities["T_READY"]}),
    }
    library = LibraryIndex({identities["T_IN"]: "Movies/In.Movie/in.mkv"}, {})
    return db, cli_module._relabel_blocker(execution_contents, library, TARGET)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def _identity(path: Path) -> FileId:
    stat = os.stat(path)
    return (stat.st_dev, stat.st_ino)


def _content(
    torrent_id: str,
    files: dict[str, FileId],
    *,
    label: str = "",
    problem: str | None = None,
    is_finished: bool = True,
) -> TorrentContent:
    return TorrentContent(
        torrent_id=torrent_id,
        name=f"Torrent {torrent_id}",
        label=label,
        state="Seeding",
        save_path="/data/torrents",
        is_finished=is_finished,
        seeding_time=0,
        move_completed=False,
        files=files,
        sizes={path: 10 for path in files},
        problem=problem,
    )


def _add_orphan(db: Path, file_id: int, rel_path: str, torrent_id: str | None, label: str | None = None) -> None:
    with closing(sqlite3.connect(db)) as conn:
        conn.execute(
            "INSERT INTO orphaned_files (id, path, torrent_id, size, size_human, label, source, status) VALUES (?, ?, ?, 10, '10 B', ?, 'torrents', 'active')",
            (file_id, rel_path, torrent_id, label),
        )
        conn.execute("INSERT INTO file_scan_history (file_id, scan_id) VALUES (?, ?)", (file_id, SCAN_ID))
        conn.commit()


def _fetch(db: Path, sql: str) -> list[tuple]:
    with closing(sqlite3.connect(db)) as conn:
        return conn.execute(sql).fetchall()


def _queued(db: Path) -> list[str]:
    return [row[0] for row in _fetch(db, "SELECT torrent_id FROM pending_actions WHERE status = 'pending' ORDER BY torrent_id")]


def _statuses(db: Path) -> dict[str, str]:
    return dict(_fetch(db, "SELECT torrent_id, status FROM pending_actions"))


def _set_due(db: Path, when: str) -> None:
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE pending_actions SET action_due_at = ?", (when,))
        conn.commit()


def _label(db: Path, torrent_root: Path, contents: dict[str, TorrentContent], library: dict[FileId, str] | None = None) -> dict:
    return process_autoremove_labeling(
        db_path=db,
        scan_id=SCAN_ID,
        target_label_prefix=TARGET,
        relabel_delay_days=DELAY_DAYS,
        dry_run=False,
        contents=contents,
        library=LibraryIndex(library or {}, {}),
        torrent_root=torrent_root,
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_each_torrent_sharing_the_content_gets_one_relabel(db, tmp_path, reverse):
    root = tmp_path / "torrents"
    _write(root / "a" / "x.mkv", "shared")
    (root / "b").mkdir()
    (root / "c").mkdir()
    os.link(root / "a" / "x.mkv", root / "b" / "x.mkv")
    os.link(root / "a" / "x.mkv", root / "c" / "renamed.mkv")
    identity = _identity(root / "a" / "x.mkv")
    # The scan keeps one row per physical file, here naming the torrent that already has the disposal label.
    _add_orphan(db, 1, "a/x.mkv", "D", label=TARGET)

    items = [
        ("P1", _content("P1", {"a/x.mkv": identity}, label="movies")),
        ("P2", _content("P2", {"b/x.mkv": identity}, label="movies.cross-seed")),
        ("P3", _content("P3", {"c/renamed.mkv": identity})),
        ("D", _content("D", {"a/x.mkv": identity}, label=TARGET)),
    ]
    if reverse:
        items.reverse()

    stats = _label(db, root, dict(items))

    assert _fetch(db, "SELECT torrent_id, file_path, action_details FROM pending_actions ORDER BY torrent_id") == [
        ("P1", "a/x.mkv", TARGET),
        ("P2", "b/x.mkv", TARGET),
        ("P3", "c/renamed.mkv", TARGET),
    ]
    assert stats["labels_applied"] == 3


def test_row_without_torrent_id_still_finds_its_owner(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "n" / "orphan.mkv", "orphan")
    _add_orphan(db, 1, "n/orphan.mkv", None)

    stats = _label(db, root, {"P4": _content("P4", {"n/orphan.mkv": _identity(root / "n" / "orphan.mkv")})})

    assert _queued(db) == ["P4"]
    assert stats["labels_applied"] == 1


def test_renamed_hardlink_is_owned_by_its_torrent(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "r" / "original.mkv", "renamed")
    os.link(root / "r" / "original.mkv", root / "r" / "renamed.mkv")
    _add_orphan(db, 1, "r/original.mkv", "P5")

    _label(db, root, {"P5": _content("P5", {"r/renamed.mkv": _identity(root / "r" / "renamed.mkv")})})

    assert _queued(db) == ["P5"]


def test_same_filename_on_another_inode_is_not_owned(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "s" / "same.mkv", "one")
    _write(root / "t" / "same.mkv", "two")
    _add_orphan(db, 1, "s/same.mkv", "P6")

    _label(
        db,
        root,
        {
            "P6": _content("P6", {"s/same.mkv": _identity(root / "s" / "same.mkv")}),
            "P7": _content("P7", {"t/same.mkv": _identity(root / "t" / "same.mkv")}),
        },
    )

    assert _queued(db) == ["P6"]


def test_pack_with_a_library_file_is_not_queued(db, tmp_path):
    root = tmp_path / "torrents"
    media = tmp_path / "media"
    _write(root / "pack" / "a.mkv", "orphan")
    _write(root / "pack" / "b.mkv", "kept")
    (media / "Movies").mkdir(parents=True)
    os.link(root / "pack" / "b.mkv", media / "Movies" / "b.mkv")
    _add_orphan(db, 1, "pack/a.mkv", "P8")

    library = {_identity(media / "Movies" / "b.mkv"): "Movies/b.mkv"}
    contents = {"P8": _content("P8", {"pack/a.mkv": _identity(root / "pack" / "a.mkv"), "pack/b.mkv": _identity(root / "pack" / "b.mkv")})}
    _label(db, root, contents, library)

    assert _queued(db) == []


def test_single_file_torrent_in_library_is_not_queued(db, tmp_path):
    root = tmp_path / "torrents"
    media = tmp_path / "media"
    _write(root / "solo" / "solo.mkv", "solo")
    (media / "Movies").mkdir(parents=True)
    os.link(root / "solo" / "solo.mkv", media / "Movies" / "solo.mkv")
    identity = _identity(root / "solo" / "solo.mkv")
    _add_orphan(db, 1, "solo/solo.mkv", "P12")

    _label(db, root, {"P12": _content("P12", {"solo/solo.mkv": identity})}, {identity: "Movies/solo.mkv"})

    assert _queued(db) == []


def test_unfinished_torrent_is_not_queued(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "unfin" / "unfin.mkv", "partial")
    _add_orphan(db, 1, "unfin/unfin.mkv", "P13")

    _label(db, root, {"P13": _content("P13", {"unfin/unfin.mkv": _identity(root / "unfin" / "unfin.mkv")}, is_finished=False)})

    assert _queued(db) == []


def test_torrent_with_inventory_problem_is_not_queued(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "u" / "u.mkv", "unknown")
    _add_orphan(db, 1, "u/u.mkv", "P9")

    _label(db, root, {"P9": _content("P9", {"u/u.mkv": _identity(root / "u" / "u.mkv")}, problem="inventory page truncated")})

    assert _queued(db) == []


def test_second_run_keeps_one_row_and_its_due_date(db, tmp_path):
    root = tmp_path / "torrents"
    _write(root / "x" / "movie.mkv", "movie")
    identity = _identity(root / "x" / "movie.mkv")
    _add_orphan(db, 1, "x/movie.mkv", "P10")
    register_pending_action(
        db_path=db,
        file_path="other/elsewhere.mkv",
        action_type=ActionType.RELABEL,
        waiting_period_days=DELAY_DAYS,
        action_params=json.dumps({"torrent_id": "P11", "label": TARGET, "current_label": ""}),
        scan_id=str(SCAN_ID),
        torrent_hash="P11",
    )
    contents = {
        "P10": _content("P10", {"x/movie.mkv": identity}),
        "P11": _content("P11", {"x/movie.mkv": identity}),
    }

    _label(db, root, contents)
    _set_due(db, "2030-06-01 12:00:00")
    stats = _label(db, root, contents)

    assert _fetch(db, "SELECT torrent_id, file_path, status, action_due_at FROM pending_actions ORDER BY torrent_id") == [
        ("P10", "x/movie.mkv", "pending", "2030-06-01 12:00:00"),
        ("P11", "other/elsewhere.mkv", "pending", "2030-06-01 12:00:00"),
    ]
    assert stats["labels_applied"] == 0


def test_blocker_cancels_moved_content_holds_unknown_and_applies_ready(due_relabels):
    db, blocker = due_relabels
    applied: list[str] = []

    def apply_relabel(file_path, action_params):
        applied.append(file_path)
        return True

    counts = execute_pending_actions(
        db_path=db,
        apply_relabel_callback=apply_relabel,
        delete_file_callback=lambda path: True,
        dry_run=False,
        relabel_blocker=blocker,
    )

    assert counts == (1, 0, 2)
    assert applied == ["ready/ready.mkv"]
    assert _statuses(db) == {"T_IN": "cancelled", "T_UNK": "pending", "T_READY": "completed"}


def test_dry_run_neither_applies_labels_nor_changes_rows(due_relabels):
    db, blocker = due_relabels
    applied: list[str] = []

    def apply_relabel(file_path, action_params):
        applied.append(file_path)
        return True

    execute_pending_actions(
        db_path=db,
        apply_relabel_callback=apply_relabel,
        delete_file_callback=lambda path: True,
        dry_run=True,
        relabel_blocker=blocker,
    )

    assert applied == []
    assert _statuses(db) == {"T_IN": "pending", "T_UNK": "pending", "T_READY": "pending"}


def _run_main(cli, config, monkeypatch, argv):
    monkeypatch.setattr(cli, "load_config", lambda: config)
    monkeypatch.setattr("sys.argv", ["deluge-orphaned-files", *argv])
    return cli.main()


def test_unreadable_inventory_exits_partial_and_decides_nothing(cli, config, tmp_path, monkeypatch):
    import deluge_client

    config.sqlite_cache_path = tmp_path / "index.db"
    config.smtp_host = None
    config.telegram_bot_token = None

    class _FakeDelugeClient:
        connected = True

        def __init__(self, **kwargs):
            pass

        def connect(self):
            pass

        def disconnect(self):
            pass

    labelled: list[dict] = []
    executed: list[dict] = []

    def _unreadable_inventory(client, config):
        raise ContentIndexError("inventory truncated")

    def _record_labelling(**kwargs):
        labelled.append(kwargs)
        return {"errors": 0}

    def _record_execution(**kwargs):
        executed.append(kwargs)
        return (0, 0, 0)

    monkeypatch.setattr(deluge_client, "DelugeRPCClient", _FakeDelugeClient)
    monkeypatch.setattr(cli, "find_orphaned_files", lambda **kwargs: 7)
    monkeypatch.setattr(cli, "load_torrent_contents", _unreadable_inventory)
    monkeypatch.setattr(cli, "process_autoremove_labeling", _record_labelling)
    monkeypatch.setattr(cli, "execute_pending_actions", _record_execution)
    monkeypatch.setattr(cli, "_process_deletion_cycle", lambda **kwargs: None)
    monkeypatch.setattr(cli, "_format_scan_results", lambda *a, **k: "table")

    assert _run_main(cli, config, monkeypatch, ["--sqlite", "--use-inodes", "--execute-pending-actions", "--force"]) == 3
    assert labelled == []
    assert executed == []


def _torrent_spec(files: list[str], label: str) -> dict:
    return {
        "name": "Torrent",
        "label": label,
        "state": "Seeding",
        "save_path": "/data/torrents",
        "is_finished": True,
        "seeding_time": 0,
        "move_completed": False,
        "files": files,
    }


def _wire(spec: dict, field: str):
    """Encode one requested status field the way deluge-client returns it with decode_utf8 off."""
    if field == "files":
        return tuple({b"index": index, b"path": path.encode(), b"size": 10} for index, path in enumerate(spec["files"]))
    if field == "file_priorities":
        return tuple(1 for _ in spec["files"])
    value = spec[field]
    return value.encode() if isinstance(value, str) else value


def _fake_deluge_client(torrents: dict[str, dict], writes: list[tuple[str, str]]):
    """A stand-in for DelugeRPCClient that serves the inventory and records label writes."""

    class FakeDelugeRPCClient:
        def __init__(self, host, port, username, password, decode_utf8=False, **kwargs):
            self.connected = False
            self.core = SimpleNamespace(get_torrent_status=self._get_torrent_status)
            self.label = SimpleNamespace(set_torrent=self._set_torrent)

        def connect(self):
            self.connected = True

        def disconnect(self):
            self.connected = False

        def call(self, method, filter_args, fields):
            assert method == "core.get_torrents_status"
            return {torrent_id.encode(): {field.encode(): _wire(spec, field) for field in fields} for torrent_id, spec in torrents.items()}

        def _get_torrent_status(self, torrent_id, keys):
            return {b"name": torrents[torrent_id]["name"].encode()} if torrent_id in torrents else {}

        def _set_torrent(self, torrent_id, label):
            writes.append((torrent_id, label))
            torrents[torrent_id]["label"] = label

    return FakeDelugeRPCClient


def test_same_size_library_copy_holds_the_torrent_until_it_is_gone(cli, config, tmp_path, monkeypatch):
    import deluge_client

    torrent_root = tmp_path / "torrents"
    media = tmp_path / "media"
    _write(torrent_root / "a" / "x.mkv", "0123456789")
    _write(media / "Movies" / "other.mkv", "a different size")
    hollow = media / "Movies" / "renamed.mkv"
    torrents = {"P1": _torrent_spec(["a/x.mkv"], "movies")}
    writes: list[tuple[str, str]] = []
    fake = _fake_deluge_client(torrents, writes)
    monkeypatch.setattr(deluge_client, "DelugeRPCClient", fake)
    monkeypatch.setattr(deluge_wrapper, "DelugeRPCClient", fake)

    _write(hollow, "\0" * 10)
    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0
    assert _queued(config.sqlite_cache_path) == []

    hollow.unlink()
    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0
    assert _queued(config.sqlite_cache_path) == ["P1"]

    # The copy comes back after queuing: the due relabel waits instead of being applied or cancelled.
    _set_due(config.sqlite_cache_path, "2020-01-01 00:00:00")
    _write(hollow, "\0" * 10)
    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0
    assert writes == []
    assert _statuses(config.sqlite_cache_path) == {"P1": "pending"}

    hollow.unlink()
    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0
    assert writes == [("P1", TARGET)]


@pytest.mark.parametrize("library_hardlink", [False, True])
def test_end_to_end_second_run_relabels_only_content_still_outside_the_library(cli, config, tmp_path, monkeypatch, library_hardlink):
    import deluge_client

    torrent_root = tmp_path / "torrents"
    media = tmp_path / "media"
    _write(torrent_root / "a" / "x.mkv", "0123456789")
    (torrent_root / "b").mkdir()
    (torrent_root / "c").mkdir()
    os.link(torrent_root / "a" / "x.mkv", torrent_root / "b" / "x.mkv")
    os.link(torrent_root / "a" / "x.mkv", torrent_root / "c" / "renamed.mkv")
    _write(torrent_root / "e" / "e.mkv", "a different size")
    (media / "Movies").mkdir(parents=True)
    os.link(torrent_root / "e" / "e.mkv", media / "Movies" / "e.mkv")

    # D is listed first so that P1 is the last owner of a/x.mkv: the scan takes the orphan row's torrent and label from it.
    torrents = {
        "D": _torrent_spec(["a/x.mkv"], TARGET),
        "P1": _torrent_spec(["a/x.mkv"], "movies"),
        "P2": _torrent_spec(["b/x.mkv"], "movies.cross-seed"),
        "P3": _torrent_spec(["c/renamed.mkv"], ""),
        "E": _torrent_spec(["e/e.mkv"], "movies"),
    }
    writes: list[tuple[str, str]] = []
    fake = _fake_deluge_client(torrents, writes)
    monkeypatch.setattr(deluge_client, "DelugeRPCClient", fake)
    monkeypatch.setattr(deluge_wrapper, "DelugeRPCClient", fake)

    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0
    assert _queued(config.sqlite_cache_path) == ["P1", "P2", "P3"]
    assert writes == []

    _set_due(config.sqlite_cache_path, "2020-01-01 00:00:00")
    if library_hardlink:
        os.link(torrent_root / "a" / "x.mkv", media / "Movies" / "x.mkv")

    assert _run_main(cli, config, monkeypatch, RUN_ARGS) == 0

    if library_hardlink:
        assert writes == []
        assert _statuses(config.sqlite_cache_path) == {"P1": "cancelled", "P2": "cancelled", "P3": "cancelled"}
    else:
        assert sorted(writes) == [("P1", TARGET), ("P2", TARGET), ("P3", TARGET)]
        assert _statuses(config.sqlite_cache_path) == {"P1": "completed", "P2": "completed", "P3": "completed"}
    assert (torrent_root / "a" / "x.mkv").exists()
    assert (torrent_root / "b" / "x.mkv").exists()
    assert (torrent_root / "c" / "renamed.mkv").exists()
    assert (media / "Movies" / "e.mkv").exists()
