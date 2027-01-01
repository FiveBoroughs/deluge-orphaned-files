from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from deluge_orphaned_files.logic.autoremove import Retirement, assess_retirement
from deluge_orphaned_files.logic.content_index import ContentIndexError, load_library_index, load_torrent_contents

REMOTE = "/remote/torrents"
BIG = 2 * 1024 * 1024  # above min_file_size_mb=1, so eligible by size


class FakeClient:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error

    def call(self, method, *args):
        if self.error is not None:
            raise self.error
        return self.result


def make_config(tmp_path: Path):
    (tmp_path / "torrents").mkdir()
    (tmp_path / "media").mkdir()
    return SimpleNamespace(
        deluge_torrent_base_remote_folder=REMOTE,
        local_torrent_base_local_folder=tmp_path / "torrents",
        local_media_base_local_folder=tmp_path / "media",
        min_file_size_mb=1,
        extensions_blacklist=[".nfo", ".txt"],
        local_subfolders_blacklist=["music"],
    )


def make_file(path: Path, size: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return path


def link_into_library(config, source: Path, relative: str) -> Path:
    target = config.local_media_base_local_folder / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    os.link(source, target)
    return target


def identity(path: Path) -> tuple[int, int]:
    st = os.stat(path)
    return st.st_dev, st.st_ino


def status(files, priorities=None, **overrides):
    """Deluge status as the real client returns it: bytes keys and values, sequences as tuples."""
    entries = tuple({b"index": i, b"path": path.encode(), b"size": size} for i, (path, size) in enumerate(files))
    fields = {
        "name": b"Film",
        "label": b"films",
        "state": b"Seeding",
        "save_path": REMOTE.encode(),
        "is_finished": True,
        "seeding_time": 86400,
        "move_completed": False,
        "files": entries,
        "file_priorities": tuple(priorities) if priorities is not None else (1,) * len(files),
    }
    fields.update(overrides)
    return {key.encode(): value for key, value in fields.items()}


@pytest.fixture
def config(tmp_path):
    return make_config(tmp_path)


def test_eligible_hardlinked_file_is_identified_and_matches_library(config):
    source = make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    link_into_library(config, source, "Films/Film.mkv")
    contents = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)
    library = load_library_index(config)

    torrent = contents["aa11"]
    assert torrent.problem is None
    assert (torrent.torrent_id, torrent.name, torrent.label, torrent.state) == ("aa11", "Film", "films", "Seeding")
    assert (torrent.save_path, torrent.is_finished, torrent.seeding_time, torrent.move_completed) == (REMOTE, True, 86400, False)
    assert torrent.files == {"Film/Film.mkv": identity(source)}
    assert library.paths[identity(source)] == "Films/Film.mkv"


def test_absent_label_defaults_to_empty_string(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    raw = status([("Film/Film.mkv", BIG)])
    del raw[b"label"]
    assert load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"].label == ""


def test_missing_eligible_file_is_problem(config):
    contents = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)
    assert contents["aa11"].problem is not None
    assert contents["aa11"].files == {}


def test_missing_ineligible_file_is_not_a_problem(config):
    source = make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    client = FakeClient({b"aa11": status([("Film/Film.mkv", BIG), ("Film/Film.srt", 3)])})
    torrent = load_torrent_contents(client, config)["aa11"]
    assert torrent.problem is None
    assert torrent.files == {"Film/Film.mkv": identity(source)}


def test_non_regular_eligible_entry_is_problem(config):
    (config.local_torrent_base_local_folder / "Film" / "Film.mkv").mkdir(parents=True)
    assert load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"].problem is not None


def test_stat_failure_on_eligible_file_is_problem(config, monkeypatch):
    source = make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    real_stat = os.stat

    def failing_stat(path, *args, **kwargs):
        if str(path) == str(source):
            raise PermissionError(13, "denied", str(source))
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(os, "stat", failing_stat)
    assert load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"].problem is not None


def test_unwanted_file_is_ignored_even_when_outside_root(config):
    source = make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    client = FakeClient({b"aa11": status([("Film/Film.mkv", BIG), ("../escape.mkv", BIG)], priorities=[1, 0])})
    torrent = load_torrent_contents(client, config)["aa11"]
    assert torrent.problem is None
    assert torrent.files == {"Film/Film.mkv": identity(source)}


def test_unwanted_files_never_make_torrent_eligible(config):
    client = FakeClient({b"aa11": status([("Film/Film.mkv", BIG), ("Film/Film.srt", 3)], priorities=[0, 1])})
    torrent = load_torrent_contents(client, config)["aa11"]
    assert torrent.problem is not None
    assert torrent.files == {}


def test_no_eligible_files_is_problem(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.srt", 3)
    assert load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.srt", 3)])}), config)["aa11"].problem is not None


def test_wanted_file_outside_torrent_root_is_problem(config):
    assert load_torrent_contents(FakeClient({b"aa11": status([("../escape.mkv", BIG)])}), config)["aa11"].problem is not None


@pytest.mark.parametrize("path", ["music/Track/track.mkv", "music_unpackerred/track.mkv"])
def test_wanted_file_in_blacklisted_subfolder_is_problem(config, path):
    assert load_torrent_contents(FakeClient({b"aa11": status([(path, BIG)])}), config)["aa11"].problem is not None


@pytest.mark.parametrize("state", [b"Downloading", b"Checking", b"Moving", b"Allocating"])
def test_busy_torrent_is_problem_even_with_intact_files(config, state):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    raw = status([("Film/Film.mkv", BIG)], state=state)
    assert load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"].problem is not None


def test_paused_torrent_with_intact_files_is_not_problem(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    raw = status([("Film/Film.mkv", BIG)], state=b"Paused")
    assert load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"].problem is None


def test_missing_or_empty_file_list_is_problem_and_torrent_is_kept(config):
    missing = status([("Film/Film.mkv", BIG)])
    del missing[b"files"]
    contents = load_torrent_contents(FakeClient({b"aa11": missing, b"bb22": status([], priorities=[])}), config)
    assert set(contents) == {"aa11", "bb22"}
    assert contents["aa11"].problem is not None
    assert contents["bb22"].problem is not None


@pytest.mark.parametrize("priorities", [[1, 1], []])
def test_priorities_not_matching_files_is_problem(config, priorities):
    raw = status([("Film/Film.mkv", BIG)], priorities=priorities)
    assert load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"].problem is not None


def test_undecodable_file_path_is_problem(config):
    raw = status([("Film/Film.mkv", BIG)])
    raw[b"files"][0][b"path"] = b"Film/\xff.mkv"
    assert load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"].problem is not None


@pytest.mark.parametrize(
    "result, error",
    [({}, None), ([], None), ({b"\xff\xfe": status([("Film/Film.mkv", BIG)])}, None), (None, ConnectionError("down"))],
)
def test_unusable_inventory_raises(config, result, error):
    with pytest.raises(ContentIndexError):
        load_torrent_contents(FakeClient(result, error), config)


@pytest.mark.parametrize("relative", ["Film/Film.nfo", "Film/extras/bonus.mkv"])
def test_ineligible_library_file_is_other_file_and_counts_as_in_library(config, relative):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    source = make_file(config.local_torrent_base_local_folder / relative, BIG)
    link_into_library(config, source, f"Films/{Path(relative).name}")
    torrent = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG), (relative, BIG)])}), config)["aa11"]
    assert torrent.problem is None
    assert torrent.other_files == {relative: identity(source)}
    retirement, _ = assess_retirement(torrent, load_library_index(config))
    assert retirement is Retirement.IN_LIBRARY


def test_present_unwanted_file_is_other_file_and_counts_as_in_library(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    source = make_file(config.local_torrent_base_local_folder / "Film" / "Extra.mkv", BIG)
    link_into_library(config, source, "Films/Extra.mkv")
    raw = status([("Film/Film.mkv", BIG), ("Film/Extra.mkv", BIG)], priorities=[1, 0])
    torrent = load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"]
    assert torrent.problem is None
    assert torrent.other_files == {"Film/Extra.mkv": identity(source)}
    retirement, _ = assess_retirement(torrent, load_library_index(config))
    assert retirement is Retirement.IN_LIBRARY


def test_absent_unwanted_file_is_ignored(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", BIG)
    raw = status([("Film/Film.mkv", BIG), ("Film/Gone.mkv", BIG)], priorities=[1, 0])
    torrent = load_torrent_contents(FakeClient({b"aa11": raw}), config)["aa11"]
    assert torrent.problem is None
    assert torrent.other_files == {}


def test_wanted_file_smaller_on_disk_than_reported_is_problem(config):
    make_file(config.local_torrent_base_local_folder / "Film" / "Film.mkv", 3)
    torrent = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"]
    assert torrent.problem is not None
    assert torrent.files == {}


def test_wanted_file_under_directory_symlink_leaving_root_is_problem(config):
    outside = config.local_torrent_base_local_folder.parent / "outside"
    make_file(outside / "Film.mkv", BIG)
    os.symlink(str(outside), str(config.local_torrent_base_local_folder / "Film"), target_is_directory=True)
    torrent = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"]
    assert torrent.problem is not None
    assert torrent.files == {}


def test_wanted_file_under_directory_symlink_staying_in_root_is_not_problem(config):
    torrents = config.local_torrent_base_local_folder
    source = make_file(torrents / "Real" / "Film.mkv", BIG)
    os.symlink(str(torrents / "Real"), str(torrents / "Film"), target_is_directory=True)
    torrent = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"]
    assert torrent.problem is None
    assert torrent.files == {"Film/Film.mkv": identity(source)}


def test_wanted_file_symlink_to_file_outside_root_is_problem(config):
    outside = make_file(config.local_torrent_base_local_folder.parent / "outside" / "Film.mkv", BIG)
    film = config.local_torrent_base_local_folder / "Film" / "Film.mkv"
    film.parent.mkdir()
    os.symlink(str(outside), str(film))
    torrent = load_torrent_contents(FakeClient({b"aa11": status([("Film/Film.mkv", BIG)])}), config)["aa11"]
    assert torrent.problem is not None
    assert torrent.files == {}


def test_library_index_includes_tiny_blacklisted_and_subfolder_files(config):
    media = config.local_media_base_local_folder
    tiny = {name: make_file(media / name, 3) for name in ["small.mkv", "notes.nfo", "music/track.flac"]}
    index = load_library_index(config).paths
    assert index[identity(tiny["small.mkv"])] == "small.mkv"
    assert index[identity(tiny["notes.nfo"])] == "notes.nfo"
    assert index[identity(tiny["music/track.flac"])] == "music/track.flac"


def test_library_index_keeps_lexicographically_smallest_hardlink_path(config):
    media = config.local_media_base_local_folder
    source = make_file(media / "Zed" / "film.mkv", 3)
    link_into_library(config, source, "Alpha/film.mkv")
    assert load_library_index(config).paths[identity(source)] == "Alpha/film.mkv"


def test_library_index_follows_directory_symlink_to_directory_outside_media(config):
    media = config.local_media_base_local_folder
    elsewhere = make_file(config.local_torrent_base_local_folder.parent / "elsewhere" / "x.mkv", 3)
    os.symlink(str(elsewhere.parent), str(media / "Alias"), target_is_directory=True)
    assert load_library_index(config).paths == {identity(elsewhere): "Alias/x.mkv"}


def test_library_index_terminates_on_directory_symlink_cycle(config):
    media = config.local_media_base_local_folder
    real = make_file(media / "Real" / "x.mkv", 3)
    os.symlink(str(media), str(media / "Real" / "Loop"), target_is_directory=True)
    assert load_library_index(config).paths == {identity(real): "Real/x.mkv"}


def test_library_index_ignores_dangling_symlink(config):
    media = config.local_media_base_local_folder
    real = make_file(media / "x.mkv", 3)
    os.symlink(str(media / "gone.mkv"), str(media / "dangling.mkv"))
    assert set(load_library_index(config).paths) == {identity(real)}


def test_empty_library_raises(config):
    with pytest.raises(ContentIndexError):
        load_library_index(config)


def test_missing_library_root_raises(config):
    config.local_media_base_local_folder.rmdir()
    with pytest.raises(ContentIndexError):
        load_library_index(config)


def test_unreadable_library_subdirectory_raises(config, monkeypatch):
    media = config.local_media_base_local_folder
    make_file(media / "Locked" / "x.mkv", 3)
    real_scandir = os.scandir
    locked = str(media / "Locked")

    def failing_scandir(path="."):
        if str(path) == locked:
            raise PermissionError(13, "denied", locked)
        return real_scandir(path)

    monkeypatch.setattr(os, "scandir", failing_scandir)
    with pytest.raises(ContentIndexError):
        load_library_index(config)
