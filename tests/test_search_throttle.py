"""A scan must not flood Sonarr's command queue.

Sonarr runs three commands at a time. A scan used to queue one EpisodeSearch
per series at SEARCH_RATE_LIMIT, which starved Sonarr's own download tracking
and imports for hours. The scan now defers a series' search while Sonarr is
busy, and the deferred episodes are searched on a later scan.
"""

from datetime import timedelta

import pytest

from src.db.database import init_db, get_db
from src.db import models
from src.scanner.engine import RateLimiter, SonarrSearchThrottle, _scan_with_sonarr

from tests.fakes import FakeSonarr, FakePlex, base_cfg, sonarr_episode, sonarr_file


@pytest.fixture
async def db(tmp_path):
    db_path = str(tmp_path / "babel_test.db")
    await init_db(db_path)
    conn = await get_db(db_path)
    yield conn
    await conn.close()


async def run_scan(db, cfg, sonarr, plex):
    scan_id = await models.start_scan_log(db)
    rate_limiter = RateLimiter(int(cfg.get("SEARCH_RATE_LIMIT", 1000)))
    cooldown = timedelta(days=int(cfg.get("SEARCH_COOLDOWN_DAYS", 7)))
    target_lang = cfg.get("TARGET_LANGUAGE", "eng")
    return await _scan_with_sonarr(db, cfg, sonarr, plex, rate_limiter, cooldown, target_lang, scan_id)


def sub_only_library(pending_commands=()):
    """Two series, each with one Japanese-only (sub-only) episode."""
    series = [
        {"id": 1, "title": "Show A", "path": "/media/show-a", "poster_url": None},
        {"id": 2, "title": "Show B", "path": "/media/show-b", "poster_url": None},
    ]
    episodes = {
        1: [sonarr_episode(101, 1, 1, "Ep1")],
        2: [sonarr_episode(201, 1, 1, "Ep1")],
    }
    files = {
        1: [sonarr_file(101, "/media/show-a/e1.mkv", 1000)],
        2: [sonarr_file(201, "/media/show-b/e1.mkv", 1000)],
    }
    tracks = {
        "/media/show-a/e1.mkv": [{"language": "jpn", "codec": "aac"}],
        "/media/show-b/e1.mkv": [{"language": "jpn", "codec": "aac"}],
    }
    sonarr = FakeSonarr(series, episodes, files, pending_commands=pending_commands)
    return sonarr, FakePlex(tracks)


BUSY_SEARCHES = [
    {"name": "EpisodeSearch", "status": "started"},
    {"name": "EpisodeSearch", "status": "queued"},
]


@pytest.mark.asyncio
async def test_free_queue_searches_every_series(db):
    sonarr, plex = sub_only_library()
    result = await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == [[101], [201]]
    assert result["searches_triggered"] == 2


@pytest.mark.asyncio
async def test_pending_searches_defer_and_next_scan_picks_them_up(db):
    sonarr, plex = sub_only_library(pending_commands=BUSY_SEARCHES)
    result = await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == []
    assert result["searches_triggered"] == 0
    # Deferred, not searched: no search record, so the cooldown does not
    # hold the episodes back once Sonarr is free.
    assert await models.get_last_search_time(db, 101) is None
    # Monitoring is not a Sonarr command and still happens.
    assert sonarr.monitored_calls

    sonarr.pending_commands = []
    result = await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == [[101], [201]]
    assert result["searches_triggered"] == 2


@pytest.mark.asyncio
async def test_sonarr_task_waiting_for_a_slot_defers(db):
    sonarr, plex = sub_only_library(pending_commands=[
        {"name": "RefreshMonitoredDownloads", "status": "queued"},
    ])
    await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == []


@pytest.mark.asyncio
async def test_running_sonarr_tasks_do_not_defer(db):
    # Sonarr's own tasks that already hold a slot are normal background work.
    sonarr, plex = sub_only_library(pending_commands=[
        {"name": "RssSync", "status": "started"},
        {"name": "EpisodeSearch", "status": "started"},
    ])
    await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == [[101], [201]]


@pytest.mark.asyncio
async def test_unreadable_queue_defers(db):
    sonarr, plex = sub_only_library(pending_commands=None)
    await run_scan(db, base_cfg(), sonarr, plex)
    assert sonarr.searched_ids == []


@pytest.mark.asyncio
async def test_zero_disables_the_check(db):
    sonarr, plex = sub_only_library(pending_commands=BUSY_SEARCHES * 10)
    await run_scan(db, base_cfg(SONARR_MAX_PENDING_SEARCHES=0), sonarr, plex)
    assert sonarr.searched_ids == [[101], [201]]
    assert sonarr.pending_reads == 0


@pytest.mark.asyncio
async def test_throttle_caches_reads_until_a_search_is_sent():
    sonarr = FakeSonarr(pending_commands=[])
    now = [0.0]
    throttle = SonarrSearchThrottle(sonarr, max_pending=2, clock=lambda: now[0])

    assert await throttle.busy() is None
    assert await throttle.busy() is None
    assert sonarr.pending_reads == 1

    # A search Babel just sent must count on the very next check.
    sonarr.pending_commands = BUSY_SEARCHES
    throttle.note_search_sent()
    assert "2 searches already pending" in await throttle.busy()
    assert sonarr.pending_reads == 2

    # Otherwise the cached answer is reused until it is CACHE_SECONDS old.
    sonarr.pending_commands = []
    now[0] = SonarrSearchThrottle.CACHE_SECONDS - 1
    assert await throttle.busy() is not None
    now[0] = SonarrSearchThrottle.CACHE_SECONDS + 1
    assert await throttle.busy() is None
