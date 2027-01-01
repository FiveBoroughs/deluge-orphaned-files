"""The review of torrents waiting for a relabel, against a real queue database and fake Radarr/Sonarr answers."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest
import requests

from deluge_orphaned_files.logic.pending_actions import init_pending_actions_schema
from deluge_orphaned_files.notifications.leaving_review import build_leaving_review

OLD_SCAN, SCAN = 6, 7
RADARR, SONARR = "http://radarr.invalid", "http://sonarr.invalid"


def make_config(**overrides):
    fields = {
        "deluge_autoremove_label": "disposal",
        "library_labels": {"films": "movies", "shows": "tv"},
        "radarr_url": RADARR,
        "radarr_api_key": "radarr-key",
        "sonarr_url": SONARR,
        "sonarr_api_key": "sonarr-key",
    }
    return SimpleNamespace(**{**fields, **overrides})


def movie(title, *, monitored=True, held=None):
    body = {"id": sum(map(ord, title)), "title": title, "year": 2020, "monitored": monitored, "hasFile": None, "movieFileId": 0}
    if held:
        body.update(movieFileId=9, movieFile={"size": 3 * 1024**3, "releaseGroup": held, "quality": {"quality": {"name": "WEBDL-1080p"}}})
    return {"movie": body, "parsedMovieInfo": {"primaryMovieTitle": title, "year": 2020}}


def season(title, held, *, monitored=True):
    return {
        "series": {"id": 4, "title": title, "monitored": monitored},
        "parsedEpisodeInfo": {"seriesTitle": title, "seasonNumber": 1, "episodeNumbers": []},
        "episodes": [{"hasFile": has_file, "monitored": True} for has_file in held],
    }


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "state.sqlite"
    init_pending_actions_schema(path)
    return path


@pytest.fixture()
def apps(monkeypatch):
    """Serve parse answers by release name. A name without an answer is unknown to the app; an exception is raised."""
    answers: dict = {}
    calls: list = []

    def get(url, *, params, headers, timeout, allow_redirects):
        calls.append((url, params["title"], headers["X-Api-Key"]))
        answer = answers.get(params["title"], {})
        if isinstance(answer, Exception):
            raise answer
        status, body = answer if isinstance(answer, tuple) else (200, answer)
        return SimpleNamespace(status_code=status, json=lambda: body)

    monkeypatch.setattr(requests, "get", get)
    return SimpleNamespace(answers=answers, calls=calls)


def queue(db, name, *, label="films", due="2027-01-05 04:30:00", scan=SCAN, action="relabel", torrent_id=None):
    with closing(sqlite3.connect(db)) as conn:
        conn.execute(
            "INSERT INTO pending_actions (torrent_id, file_path, current_label, proposed_action, size_human, scan_id_identified, action_due_at) VALUES (?, ?, ?, ?, '1 GB', ?, ?)",
            (torrent_id, f"movies/{name}", label, action, scan, due),
        )
        conn.commit()


def sections(review: str) -> dict[str, list[str]]:
    """Map each heading word to its lines; the text before the first heading is under ''."""
    found: dict[str, list[str]] = {"": []}
    current = ""
    for line in review.splitlines():
        if line and line.split(" (")[0].isupper():
            current = line.split(" (")[0]
            found[current] = []
        elif line:
            found[current].append(line)
    return found


def test_releases_of_one_film_share_a_line_with_the_reason_and_the_date_range(db, apps):
    for name, label, due in (("Film.A.mkv", "films", "2027-01-05 04:30:00"), ("Film A B.mkv", "films.cross-seed", "2027-01-02 04:30:00"), ("Film.A.mkv", "films", "2027-01-05 04:30:00")):
        apps.answers[name] = movie("Film", held="GRP")
        queue(db, name, label=label, due=due)

    found = sections(build_leaving_review(db, make_config(), scan_id=SCAN))

    assert found[""] == ["3 torrents (1 title) waiting to move to 'disposal'."]
    assert found["NEW IN THIS SCAN"] == ["- Film (2020): library has WEBDL-1080p GRP, 3.0 GB [3 torrents, Jan 2 to Jan 5]"]
    assert len(apps.calls) == 2  # one question per release name


def test_titles_nothing_can_vouch_for_come_first(db, apps):
    apps.answers.update({"wanted.mkv": movie("Wanted"), "gone.mkv": movie("Gone", monitored=False), "kept.mkv": movie("Kept", held="GRP")})
    apps.answers["unknown.mkv"] = {"parsedMovieInfo": {"primaryMovieTitle": "Unknown", "year": 2021}}
    for name in ("wanted.mkv", "gone.mkv", "kept.mkv", "unknown.mkv"):
        queue(db, name, scan=OLD_SCAN if name == "gone.mkv" else SCAN)

    found = sections(build_leaving_review(db, make_config(), scan_id=SCAN))

    assert list(found) == ["", "CHECK THESE", "NEW IN THIS SCAN", "ALREADY WAITING"]
    assert found["CHECK THESE"] == [
        "- Unknown (2021): not found in Radarr [1 torrent, Jan 5]",
        "- Wanted (2020): still wanted, but the library has no file [1 torrent, Jan 5]",
    ]
    assert found["NEW IN THIS SCAN"] == ["- Kept (2020): library has WEBDL-1080p GRP, 3.0 GB [1 torrent, Jan 5]"]
    assert found["ALREADY WAITING"] == ["- Gone (2020): no longer monitored, no file in the library [1 torrent, Jan 5]"]


@pytest.mark.parametrize(
    "held, series_monitored, heading, reason",
    [
        ([True, True], True, "NEW IN THIS SCAN", "library has another version"),
        ([True, False], True, "CHECK THESE", "still wanted, but library has 1 of 2 episodes"),
        ([False, False], True, "CHECK THESE", "still wanted, but the library has no file"),
        ([False, False], False, "NEW IN THIS SCAN", "no longer monitored, the library has no file"),
        ([], True, "CHECK THESE", "episode not found in Sonarr"),
    ],
)
def test_series_are_judged_by_the_episodes_the_release_holds(db, apps, held, series_monitored, heading, reason):
    apps.answers["Show.S01.mkv"] = season("Show", held, monitored=series_monitored)
    queue(db, "Show.S01.mkv", label="shows")

    found = sections(build_leaving_review(db, make_config(), scan_id=SCAN))

    assert found[heading] == [f"- Show S01: {reason} [1 torrent, Jan 5]"]
    assert apps.calls == [(f"{SONARR}/api/v3/parse", "Show.S01.mkv", "sonarr-key")]


@pytest.mark.parametrize("answer", [requests.ConnectionError("http://user:secret@radarr.invalid"), (401, {}), (200, ["not", "a", "mapping"]), (200, {"movie": {"id": 1}})])
def test_unusable_app_is_asked_once_and_its_torrents_need_a_check(db, apps, answer):
    apps.answers.update({"a.mkv": answer, "b.mkv": movie("B", held="GRP"), "Show.S01.mkv": season("Show", [True])})
    queue(db, "a.mkv")
    queue(db, "b.mkv")
    queue(db, "Show.S01.mkv", label="shows")

    review = build_leaving_review(db, make_config(), scan_id=SCAN)

    found = sections(review)
    assert found["CHECK THESE"] == [f"- {name}: not checked, Radarr could not be read [1 torrent, Jan 5]" for name in ("a.mkv", "b.mkv")]
    assert found["NEW IN THIS SCAN"] == ["- Show S01: library has another version [1 torrent, Jan 5]"]
    assert [name for _, name, _ in apps.calls] == ["Show.S01.mkv", "a.mkv"]
    assert "secret" not in review


def test_labels_no_app_manages_are_never_looked_up(db, apps):
    queue(db, "Match.mkv", label="sports")
    queue(db, "Bare.mkv", label=None)

    found = sections(build_leaving_review(db, make_config(), scan_id=SCAN))

    assert found["CHECK THESE"] == [
        "- Bare.mkv: not checked, it has no label [1 torrent, Jan 5]",
        "- Match.mkv: not checked, label 'sports' is not in LIBRARY_LABELS [1 torrent, Jan 5]",
    ]
    assert apps.calls == []


def test_current_deluge_name_and_label_replace_the_queued_ones(db, apps):
    apps.answers["Film.2020-GRP"] = movie("Film", held="GRP")
    queue(db, "file-inside.mkv", label=None, torrent_id="aa")

    review = build_leaving_review(db, make_config(), scan_id=SCAN, contents={"aa": SimpleNamespace(name="Film.2020-GRP", label="films")})

    assert sections(review)["NEW IN THIS SCAN"] == ["- Film (2020): library has WEBDL-1080p GRP, 3.0 GB [1 torrent, Jan 5]"]


def test_tracker_removals_are_left_out_and_other_actions_need_a_check(db, apps):
    queue(db, "tracker.mkv", action="remove_tracker_rejected")
    assert build_leaving_review(db, make_config(), scan_id=SCAN) == "Nothing is waiting to move to 'disposal'."

    queue(db, "legacy.mkv", action="delete")
    assert sections(build_leaving_review(db, make_config(), scan_id=SCAN))["CHECK THESE"] == ["- legacy.mkv: queued for 'delete', not for a relabel [1 torrent, Jan 5]"]


def test_files_without_a_torrent_are_counted(db, apps):
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript(
            f"""
            CREATE TABLE orphaned_files (id INTEGER PRIMARY KEY, size INTEGER, source TEXT, include_in_report INTEGER, status TEXT);
            CREATE TABLE file_scan_history (file_id INTEGER, scan_id INTEGER);
            INSERT INTO orphaned_files VALUES
                (1, {1024**3}, 'local_torrent_folder', 1, 'active'), (2, {1024**3}, 'local_torrent_folder', 1, 'marked_for_deletion'),
                (3, 5, 'media', 1, 'active'), (4, 5, 'local_torrent_folder', 1, 'marked_for_deletion');
            INSERT INTO file_scan_history VALUES (1, {SCAN}), (2, {SCAN}), (3, {SCAN}), (4, {OLD_SCAN});
            """
        )
        conn.commit()

    found = sections(build_leaving_review(db, make_config(), scan_id=SCAN))
    assert found["FILES WITHOUT A TORRENT"] == ["2.0 GB in the torrent folder, 1 marked for deletion. The full report lists them."]
