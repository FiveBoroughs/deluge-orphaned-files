"""Library duplicate cleanup against fake Deluge and Radarr/Sonarr endpoints, with real files and hardlinks.

The content index runs for real. Only the Deluge client and the HTTP queue endpoints are faked.
"""

from __future__ import annotations

import os
from itertools import islice
from pathlib import Path
from types import SimpleNamespace

import deluge_client
import pytest
import requests
from pydantic import ValidationError

from deluge_orphaned_files.logic import library_duplicates
from deluge_orphaned_files.logic.library_duplicates import run_library_duplicates
from deluge_orphaned_files.settings import AppConfig

REMOTE = "/remote/torrents"
RADARR = "http://radarr.invalid"
SONARR = "http://sonarr.invalid"
MOVIE = "movies/Film.2020/Film.mkv"
BIG = 2 * 1024 * 1024  # above min_file_size_mb=1, so eligible by size
WRITE_METHODS = ("label.set_torrent", "core.set_torrent_options")


def _hash(n: int) -> str:
    return f"{n:040X}"


def _wire(value):
    """Encode a status value the way deluge-client returns it: bytes keys and strings, sequences as tuples."""
    if isinstance(value, str):
        return value.encode()
    if isinstance(value, dict):
        return {key.encode(): _wire(item) for key, item in value.items()}
    if isinstance(value, list):
        return tuple(_wire(item) for item in value)
    return value


class FakeDeluge:
    """Deluge RPC client stand-in; replies use bytes keys and bytes strings, as with decode_utf8=False."""

    def __init__(
        self,
        torrents,
        *,
        known_labels=None,
        ignore_label_writes=frozenset(),
        rearm_move_completed=frozenset(),
        fail_option_writes=False,
        after_label_write=None,
    ):
        self.torrents = {tid: dict(fields) for tid, fields in torrents.items()}
        base = {fields["label"] for fields in torrents.values() if fields["label"]}
        self.known_labels = known_labels if known_labels is not None else base | {label + ".cross-seed" for label in base}
        self.ignore_label_writes = ignore_label_writes
        self.rearm_move_completed = rearm_move_completed
        self.fail_option_writes = fail_option_writes
        self.after_label_write = after_label_write
        self.calls: list[tuple] = []
        self.core = self
        self.label = self

    def call(self, method, *args):
        return getattr(self, method.rsplit(".", 1)[-1])(*args)

    def connect(self):
        self.calls.append(("connect",))

    def disconnect(self):
        self.calls.append(("disconnect",))

    def get_torrents_status(self, filters, fields):
        self.calls.append(("core.get_torrents_status",))
        return {tid.encode(): _wire(status) for tid, status in self.torrents.items()}

    def get_torrent_status(self, torrent_id, fields):
        self.calls.append(("core.get_torrent_status", torrent_id, tuple(fields)))
        return {key.encode(): _wire(self.torrents[torrent_id][key]) for key in fields}

    def set_torrent_options(self, torrent_ids, options):
        self.calls.append(("core.set_torrent_options", tuple(torrent_ids), dict(options)))
        if self.fail_option_writes:
            raise RuntimeError("option write refused")
        for tid in torrent_ids:
            self.torrents[tid].update(options)

    def get_labels(self):
        self.calls.append(("label.get_labels",))
        return tuple(label.encode() for label in sorted(self.known_labels))

    def set_torrent(self, torrent_id, label):
        self.calls.append(("label.set_torrent", torrent_id, label))
        if torrent_id not in self.ignore_label_writes:
            self.torrents[torrent_id]["label"] = label
            if torrent_id in self.rearm_move_completed:
                self.torrents[torrent_id]["move_completed"] = True
        if self.after_label_write is not None:
            self.after_label_write(self, torrent_id)


class FakeResponse:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


def _with_ids(records):
    """Give each queue record a unique integer id (its 1-based position) unless it already has one."""
    return [{"id": position, **record} for position, record in enumerate(records, start=1)]


class FakeArrs:
    """requests.get stand-in for the Radarr and Sonarr queue endpoints, paged by the requested pageSize."""

    def __init__(self, radarr=(), sonarr=()):
        self.queues = {RADARR: _with_ids(radarr), SONARR: _with_ids(sonarr)}
        self.handlers = {}
        self.requests: list[str] = []
        self.allow_redirects: list[bool] = []

    def get(self, url, *, params, headers, timeout, allow_redirects):
        self.requests.append(url)
        self.allow_redirects.append(allow_redirects)
        base = url.removesuffix("/api/v3/queue")
        if base in self.handlers:
            return self.handlers[base](params["page"], params["pageSize"])
        size = params["pageSize"]
        records = self.queues[base]
        start = (params["page"] - 1) * size
        return FakeResponse(200, {"totalRecords": len(records), "records": list(islice(records, start, start + size))})


def blocked(torrent_id):
    return {"downloadId": torrent_id, "trackedDownloadState": "importBlocked"}


def active(torrent_id):
    return {"downloadId": torrent_id, "trackedDownloadState": "downloading"}


def record(files, *, save_path=REMOTE, label="moviecat", state="Seeding", seeding_time=1000, move_completed=True):
    """Deluge status as the content index reads it; files are (path relative to save_path, size) pairs."""
    return {
        "name": "Film",
        "label": label,
        "state": state,
        "save_path": save_path,
        "is_finished": True,
        "seeding_time": seeding_time,
        "move_completed": move_completed,
        "files": [{"path": path, "size": size} for path, size in files],
        "file_priorities": [1] * len(files),
    }


def make_config(tmp_path: Path, **overrides) -> SimpleNamespace:
    (tmp_path / "torrents").mkdir(exist_ok=True)
    (tmp_path / "media").mkdir(exist_ok=True)
    values = {
        "deluge_host": "deluge.invalid",
        "deluge_port": 58846,
        "deluge_username": "user",
        "deluge_password": "secret",
        "deluge_torrent_base_remote_folder": REMOTE,
        "local_torrent_base_local_folder": tmp_path / "torrents",
        "local_media_base_local_folder": tmp_path / "media",
        "min_file_size_mb": 1,
        "extensions_blacklist": [".nfo", ".txt"],
        "local_subfolders_blacklist": [],
        "deluge_autoremove_label": "autoremove",
        "sqlite_cache_path": tmp_path / "cache.db",
        "relabel_action_delay_days": 7,
        "library_labels": {"moviecat": "movies"},
        "radarr_url": RADARR,
        "radarr_api_key": "radarr-key",
        "sonarr_url": SONARR,
        "sonarr_api_key": "sonarr-key",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def sparse_file(path: Path, size: int = BIG) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return path


def add_library_file(config, library_rel: str) -> None:
    sparse_file(config.local_media_base_local_folder / library_rel)


def place(config, n: int, library_rels, *, under_movies: bool = False, **fields):
    """Hard-link each library file into torrent n and return (torrent id, Deluge status).

    By default torrent n is saved under REMOTE/t<n>, so its files sit under t<n>/ locally.
    under_movies saves it at REMOTE, so its files sit under movies/ locally.
    """
    save_path = REMOTE if under_movies else f"{REMOTE}/t{n}"
    files = []
    for library_rel in library_rels:
        deluge_rel = library_rel if under_movies else library_rel.removeprefix("movies/")
        local_rel = deluge_rel if under_movies else f"t{n}/{deluge_rel}"
        target = config.local_torrent_base_local_folder / local_rel
        target.parent.mkdir(parents=True, exist_ok=True)
        os.link(config.local_media_base_local_folder / library_rel, target)
        files.append((deluge_rel, BIG))
    return _hash(n), record(files, save_path=save_path, **fields)


def run_job(monkeypatch, config, fake: FakeDeluge, arrs: FakeArrs, *, apply: bool = True) -> bool:
    monkeypatch.setattr(deluge_client, "DelugeRPCClient", lambda **kwargs: fake)
    monkeypatch.setattr(requests, "get", arrs.get)
    return run_library_duplicates(config, apply=apply)


def writes(fake: FakeDeluge) -> list[tuple]:
    return [call for call in fake.calls if call[0] in WRITE_METHODS]


def label_map(fake: FakeDeluge) -> dict[str, str]:
    return {tid: fields["label"] for tid, fields in fake.torrents.items()}


@pytest.mark.parametrize(
    ("specs", "keeper"),
    [
        pytest.param([(1, 100, False, False), (2, 900, False, False)], 2, id="longest-seeding-keeps"),
        pytest.param([(1, 900, False, False), (2, 100, True, False)], 2, id="files-under-folder-beat-seeding-time"),
        pytest.param([(1, 900, False, True), (2, 100, False, False)], 2, id="stuck-loses-to-seeding-time"),
        pytest.param([(1, 900, True, True), (2, 100, False, False)], 2, id="stuck-loses-to-folder"),
        pytest.param([(2, 500, False, False), (1, 500, False, False)], 1, id="equal-ranks-smallest-id-keeps"),
    ],
)
def test_keeper_follows_rank_order(monkeypatch, tmp_path, specs, keeper):
    """Each spec is (torrent number, seeding time, files under the folder, STUCK in the Radarr queue)."""
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict(place(config, n, [MOVIE], under_movies=under, seeding_time=seeding) for n, seeding, under, _stuck in specs))
    arrs = FakeArrs(radarr=[blocked(_hash(n)) for n, _seeding, _under, stuck in specs if stuck])

    assert run_job(monkeypatch, config, fake, arrs) is True

    demoted = [_hash(n) for n, *_ in specs if n != keeper]
    assert label_map(fake) == {**{_hash(keeper): "moviecat"}, **{tid: "moviecat.cross-seed" for tid in demoted}}


def test_relabel_disarms_move_completed_then_sets_label_then_reads_back(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    expected = [
        ("core.set_torrent_options", (_hash(1),), {"move_completed": False}),
        ("label.set_torrent", _hash(1), "moviecat.cross-seed"),
    ]
    assert writes(fake) == expected
    readback = fake.calls.index(("core.get_torrent_status", _hash(1), ("label", "move_completed")))
    assert readback > fake.calls.index(expected[-1])
    assert fake.torrents[_hash(1)]["move_completed"] is False


def test_unconfirmed_relabel_stops_all_further_writes(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(
        dict([place(config, 9, [MOVIE], seeding_time=1000), place(config, 1, [MOVIE], seeding_time=100), place(config, 2, [MOVIE], seeding_time=100)]),
        ignore_label_writes=frozenset({_hash(1)}),
    )

    assert run_job(monkeypatch, config, fake, FakeArrs()) is False

    assert [call for call in fake.calls if call[0] == "label.set_torrent"] == [("label.set_torrent", _hash(1), "moviecat.cross-seed")]
    assert fake.torrents[_hash(2)]["label"] == "moviecat"


def test_dry_run_writes_nothing(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, FakeArrs(), apply=False) is True

    assert writes(fake) == []
    assert label_map(fake) == before


def test_queue_is_read_across_pages(monkeypatch, tmp_path):
    monkeypatch.setattr(library_duplicates, "_QUEUE_PAGE_SIZE", 2)
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 1, [MOVIE], seeding_time=900), place(config, 2, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs(radarr=[blocked(_hash(90)), blocked(_hash(91)), blocked(_hash(1))])

    assert run_job(monkeypatch, config, fake, arrs) is True

    assert label_map(fake) == {_hash(1): "moviecat.cross-seed", _hash(2): "moviecat"}


def _unreachable(page, size):
    raise requests.ConnectionError("queue endpoint is down")


UNREADABLE_QUEUES = {
    "http-500": lambda page, size: FakeResponse(500, {}),
    "unreachable": _unreachable,
    "invalid-json": lambda page, size: FakeResponse(200, ValueError("not json")),
    "short-page": lambda page, size: FakeResponse(200, {"totalRecords": 2, "records": [{"id": 1, **blocked(_hash(90))}]}),
    "missing-records": lambda page, size: FakeResponse(200, {"totalRecords": 1}),
    "malformed-record": lambda page, size: FakeResponse(200, {"totalRecords": 1, "records": ["not a record"]}),
    "non-text-download-id": lambda page, size: FakeResponse(200, {"totalRecords": 1, "records": [{"id": 1, "downloadId": 7}]}),
    "missing-id": lambda page, size: FakeResponse(200, {"totalRecords": 1, "records": [blocked(_hash(90))]}),
    "bool-id": lambda page, size: FakeResponse(200, {"totalRecords": 1, "records": [{"id": True, **blocked(_hash(90))}]}),
    "redirect": lambda page, size: FakeResponse(302, {"totalRecords": 0, "records": []}),
}


@pytest.mark.parametrize("url", [RADARR, SONARR])
@pytest.mark.parametrize("handler", list(UNREADABLE_QUEUES.values()), ids=list(UNREADABLE_QUEUES))
def test_unreadable_queue_changes_nothing(monkeypatch, tmp_path, url, handler):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs()
    arrs.handlers[url] = handler
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, arrs) is False

    assert writes(fake) == []
    assert label_map(fake) == before


def test_queue_total_changing_between_pages_changes_nothing(monkeypatch, tmp_path):
    monkeypatch.setattr(library_duplicates, "_QUEUE_PAGE_SIZE", 1)
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs()
    arrs.handlers[RADARR] = lambda page, size: FakeResponse(200, {"totalRecords": page + 1, "records": [{"id": 1, **blocked(_hash(90))}]})
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, arrs) is False

    assert writes(fake) == []
    assert label_map(fake) == before


@pytest.mark.parametrize("entry", [active(_hash(1)), {"downloadId": _hash(1)}], ids=["downloading", "no-state"])
def test_active_queue_entry_freezes_its_group(monkeypatch, tmp_path, entry):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, FakeArrs(radarr=[entry])) is True

    assert writes(fake) == []
    assert label_map(fake) == before


@pytest.mark.parametrize(
    ("field", "value"),
    [("library_labels", {}), ("radarr_url", None), ("radarr_api_key", ""), ("sonarr_url", None), ("sonarr_api_key", None)],
)
def test_missing_settings_abort_before_any_network_call(monkeypatch, tmp_path, field, value):
    config = make_config(tmp_path, **{field: value})
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs()

    assert run_job(monkeypatch, config, fake, arrs) is False

    assert arrs.requests == []
    assert fake.calls == []


def test_missing_cross_seed_label_changes_nothing(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(
        dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]),
        known_labels={"moviecat"},
    )
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, FakeArrs()) is False

    assert writes(fake) == []
    assert label_map(fake) == before


def test_same_name_and_size_on_another_inode_is_not_grouped(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    first, second = "movies/Film.2020/Film.mkv", "movies/Film.2020b/Film.mkv"
    add_library_file(config, first)
    add_library_file(config, second)
    fake = FakeDeluge(dict([place(config, 2, [first], seeding_time=900), place(config, 1, [second], seeding_time=100)]))

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert writes(fake) == []


def test_pack_and_single_file_are_not_grouped(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    ep1, ep2 = "movies/Pack.2020/ep1.mkv", "movies/Pack.2020/ep2.mkv"
    add_library_file(config, ep1)
    add_library_file(config, ep2)
    fake = FakeDeluge(dict([place(config, 1, [ep1, ep2], seeding_time=900), place(config, 2, [ep1], seeding_time=100)]))

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert writes(fake) == []


def test_torrent_with_a_file_outside_the_library_is_ignored(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    torrents = dict([place(config, 1, [MOVIE], seeding_time=900), place(config, 2, [MOVIE], seeding_time=100)])
    tid, odd = place(config, 3, [MOVIE])
    sparse_file(config.local_torrent_base_local_folder / "t3" / "Film.2020" / "Extra.mkv")
    odd["files"].append({"path": "Film.2020/Extra.mkv", "size": BIG})
    odd["file_priorities"].append(1)
    torrents[tid] = odd
    fake = FakeDeluge(torrents)

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert label_map(fake) == {_hash(1): "moviecat", _hash(2): "moviecat.cross-seed", _hash(3): "moviecat"}


def test_torrents_outside_the_base_label_are_never_changed(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    specs = [
        (1, 100, "moviecat"),
        (2, 900, "moviecat"),
        (3, 500, "moviecat.cross-seed"),
        (4, 500, "autoremove"),
        (5, 500, "othercat"),
        (6, 500, ""),
    ]
    fake = FakeDeluge(dict(place(config, n, [MOVIE], label=label, seeding_time=seeding) for n, seeding, label in specs))

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert label_map(fake) == {
        _hash(1): "moviecat.cross-seed",
        _hash(2): "moviecat",
        _hash(3): "moviecat.cross-seed",
        _hash(4): "autoremove",
        _hash(5): "othercat",
        _hash(6): "",
    }


def test_single_base_torrent_is_left_alone(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 1, [MOVIE], seeding_time=100)]))

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert writes(fake) == []


def load_app_config(monkeypatch, tmp_path: Path, library_labels: str | None) -> AppConfig:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "torrents").mkdir(exist_ok=True)
    (tmp_path / "media").mkdir(exist_ok=True)
    env = {
        "DELUGE_HOST": "deluge.invalid",
        "DELUGE_PORT": "58846",
        "DELUGE_USERNAME": "user",
        "DELUGE_PASSWORD": "secret",
        "DELUGE_TORRENT_BASE_REMOTE_FOLDER": REMOTE,
        "LOCAL_TORRENT_BASE_LOCAL_FOLDER": str(tmp_path / "torrents"),
        "LOCAL_MEDIA_BASE_LOCAL_FOLDER": str(tmp_path / "media"),
        "OUTPUT_FILE": str(tmp_path / "out.json"),
        "APP_SQLITE_CACHE_PATH": str(tmp_path / "cache.db"),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    if library_labels is None:
        monkeypatch.delenv("LIBRARY_LABELS", raising=False)
    else:
        monkeypatch.setenv("LIBRARY_LABELS", library_labels)
    return AppConfig()


def test_library_labels_parse_label_folder_pairs(monkeypatch, tmp_path):
    config = load_app_config(monkeypatch, tmp_path, " moviecat = movies , tvcat=shows ")

    assert config.library_labels == {"moviecat": "movies", "tvcat": "shows"}


@pytest.mark.parametrize("raw", [None, "", "   "], ids=["unset", "empty", "blank"])
def test_blank_or_unset_library_labels_is_empty(monkeypatch, tmp_path, raw):
    assert load_app_config(monkeypatch, tmp_path, raw).library_labels == {}


@pytest.mark.parametrize(
    "raw",
    [
        "moviecat",
        "moviecat=",
        "=movies",
        "a=b=c",
        "moviecat=movies,moviecat=films",
        "moviecat.cross-seed=movies",
        "moviecat=movies,",
        "moviecat=movies,,othercat=shows",
        "moviecat=a/b",
        "moviecat=..",
        "moviecat=.",
        "moviecat=a\\b",
    ],
)
def test_malformed_library_labels_are_rejected(monkeypatch, tmp_path, raw):
    with pytest.raises(ValidationError):
        load_app_config(monkeypatch, tmp_path, raw)


@pytest.mark.parametrize(
    ("raw", "autoremove"),
    [("OtherCat=movies", "othercat"), ("moviecat=movies", "MovieCat.Cross-Seed")],
    ids=["base-is-disposal-label", "cross-seed-is-disposal-label"],
)
def test_library_label_colliding_with_disposal_label_is_rejected(monkeypatch, tmp_path, raw, autoremove):
    monkeypatch.setenv("DELUGE_AUTOREMOVE_LABEL", autoremove)
    with pytest.raises(ValidationError):
        load_app_config(monkeypatch, tmp_path, raw)


def test_queue_requests_never_follow_redirects(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs()

    assert run_job(monkeypatch, config, fake, arrs) is True

    assert arrs.allow_redirects
    assert set(arrs.allow_redirects) == {False}


def test_repeated_queue_record_id_across_pages_changes_nothing(monkeypatch, tmp_path):
    monkeypatch.setattr(library_duplicates, "_QUEUE_PAGE_SIZE", 1)
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]))
    arrs = FakeArrs()
    arrs.handlers[RADARR] = lambda page, size: FakeResponse(200, {"totalRecords": 2, "records": [{"id": 1, **blocked(_hash(90))}]})
    before = label_map(fake)

    assert run_job(monkeypatch, config, fake, arrs) is False

    assert writes(fake) == []
    assert label_map(fake) == before


def test_member_turning_active_between_groups_skips_only_that_group(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    other = "movies/Other.2021/Other.mkv"
    add_library_file(config, MOVIE)
    add_library_file(config, other)
    arrs = FakeArrs()
    fake = FakeDeluge(
        dict(
            [
                place(config, 1, [MOVIE], seeding_time=100),
                place(config, 2, [MOVIE], seeding_time=900),
                place(config, 3, [other], seeding_time=100),
                place(config, 4, [other], seeding_time=900),
            ]
        ),
        after_label_write=lambda deluge, torrent_id: arrs.queues[RADARR].append({"id": 99, **active(_hash(3))}),
    )

    assert run_job(monkeypatch, config, fake, arrs) is True

    assert label_map(fake) == {_hash(1): "moviecat.cross-seed", _hash(2): "moviecat", _hash(3): "moviecat", _hash(4): "moviecat"}


def test_keeper_label_change_after_first_demotion_stops_the_group(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(
        dict([place(config, 9, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100), place(config, 2, [MOVIE], seeding_time=100)]),
        after_label_write=lambda deluge, torrent_id: deluge.torrents[_hash(9)].update(label="elsewhere"),
    )

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    assert [call for call in fake.calls if call[0] == "label.set_torrent"] == [("label.set_torrent", _hash(1), "moviecat.cross-seed")]
    assert label_map(fake) == {_hash(1): "moviecat.cross-seed", _hash(2): "moviecat", _hash(9): "elsewhere"}


def test_label_that_rearms_move_completed_is_disarmed_again_and_verified(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(
        dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]),
        rearm_move_completed=frozenset({_hash(1)}),
    )

    assert run_job(monkeypatch, config, fake, FakeArrs()) is True

    disarm = ("core.set_torrent_options", (_hash(1),), {"move_completed": False})
    assert writes(fake) == [disarm, ("label.set_torrent", _hash(1), "moviecat.cross-seed"), disarm]
    assert fake.calls.count(("core.get_torrent_status", _hash(1), ("label", "move_completed"))) == 2
    assert fake.torrents[_hash(1)]["label"] == "moviecat.cross-seed"
    assert fake.torrents[_hash(1)]["move_completed"] is False


def test_failed_option_write_never_reaches_the_label_write(monkeypatch, tmp_path):
    config = make_config(tmp_path)
    add_library_file(config, MOVIE)
    fake = FakeDeluge(
        dict([place(config, 2, [MOVIE], seeding_time=900), place(config, 1, [MOVIE], seeding_time=100)]),
        fail_option_writes=True,
    )

    assert run_job(monkeypatch, config, fake, FakeArrs()) is False

    assert [call for call in fake.calls if call[0] == "label.set_torrent"] == []
    assert label_map(fake) == {_hash(1): "moviecat", _hash(2): "moviecat"}
