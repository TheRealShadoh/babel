import asyncio
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from src.config import get_settings, get_effective_settings, normalize_language, translate_path, cfg_bool
from src.scanner.sonarr import SonarrClient
from src.scanner.media_server import client_label, create_media_group
from src.scanner import ffprobe
from src.db.database import get_db
from src.db import models

logger = logging.getLogger(__name__)

# Scan state (lock/cancel flag/progress dict/Plex client ref) is process-global,
# not per-request or DB-backed. This is correct for Babel's single-worker
# deployment model (see Dockerfile CMD — one uvicorn process, no --workers)
# but would need to move into the DB or a shared store before running with
# multiple worker processes, since each worker would get its own copy and
# `is_scan_running()`/progress polling would only see its own worker's state.
_scan_lock = asyncio.Lock()
_scan_cancel = asyncio.Event()
# Whichever media-server client (Plex or Jellyfin) the running scan is using.
_plex_client_ref = None

# Set synchronously the moment a scan is requested, before the task that will
# run it has been scheduled. _scan_lock alone is not enough for callers that
# only create a task: two requests arriving in the same tick both see an
# unlocked lock and both schedule a scan.
_scan_requested = False

# Live scan progress — read by the UI for real-time updates
_scan_progress = {
    "phase": "",          # "indexing_plex", "scanning", "idle"
    "current_series": "",
    "series_index": 0,
    "series_total": 0,
    "episodes_checked": 0,
    "dubbed_found": 0,
    "sub_only_found": 0,
    "searches_triggered": 0,
    "last_log": "",
}


def get_scan_progress() -> dict:
    return dict(_scan_progress)


def request_scan_cancel():
    """Signal the running scan to stop after the current series."""
    _scan_cancel.set()
    # Also cancel the media client's in-flight library walk
    if _plex_client_ref is not None:
        _plex_client_ref._cancel.set()


def is_scan_running() -> bool:
    return _scan_lock.locked() or _scan_requested


def reserve_scan() -> bool:
    """Claim the right to start a scan. Returns False if one is already claimed.

    Synchronous on purpose: the caller can rely on the reservation having
    taken effect before it yields to the event loop.
    """
    global _scan_requested
    if _scan_lock.locked() or _scan_requested:
        return False
    _scan_requested = True
    return True


def release_scan_reservation() -> None:
    global _scan_requested
    _scan_requested = False


class RateLimiter:
    def __init__(self, max_per_minute: int):
        self.interval = 60.0 / max_per_minute if max_per_minute > 0 else 0
        self._last_call = 0.0

    async def wait(self):
        now = time.monotonic()
        elapsed = now - self._last_call
        if elapsed < self.interval:
            await asyncio.sleep(self.interval - elapsed)
        self._last_call = time.monotonic()


class SonarrSearchThrottle:
    """Hold scan searches back while Sonarr's command queue is busy.

    RateLimiter only paces how fast Babel *sends* searches; it never looks at
    whether Sonarr has worked through the earlier ones. Sonarr runs three
    commands at a time and an indexer search can take many minutes, so a
    full scan used to queue hundreds of EpisodeSearch commands and starve
    Sonarr's own download tracking, imports and RSS sync for hours.

    busy() returns a reason to defer, or None when it is fine to search. A
    deferred series gets no search record, so the next scan picks it up
    again; nothing is lost, it is only spread out.
    """

    CACHE_SECONDS = 30.0

    def __init__(self, sonarr, max_pending: int, clock=time.monotonic):
        self.sonarr = sonarr
        self.max_pending = max_pending
        self._clock = clock
        self._pending: list[dict] | None = None
        self._read_at: float | None = None

    def note_search_sent(self) -> None:
        """Re-read the queue next time: it now holds the search just sent."""
        self._read_at = None

    async def busy(self) -> str | None:
        if self.max_pending <= 0:
            return None
        now = self._clock()
        if self._read_at is None or now - self._read_at >= self.CACHE_SECONDS:
            self._pending = await self.sonarr.get_pending_commands()
            self._read_at = now
        pending = self._pending
        if pending is None:
            return "Sonarr's command queue could not be read"
        searches = [c for c in pending if c["name"].endswith("Search")]
        if len(searches) >= self.max_pending:
            return f"{len(searches)} searches already pending in Sonarr"
        waiting = sorted({
            c["name"] for c in pending
            if c["status"] == "queued" and not c["name"].endswith("Search")
        })
        if waiting:
            return "Sonarr's own tasks are waiting for a slot (" + ", ".join(waiting) + ")"
        return None


@dataclass
class ScanStats:
    """Mutable running totals for one scan pass.

    Replaces the previous pattern of threading ~9 int counters through
    function parameters — since ints are immutable in Python those
    parameters were always reset to 0 on every call and never actually
    accumulated across the call boundary.
    """

    episodes_checked: int = 0
    episodes_seen: int = 0
    searches_triggered: int = 0
    searches_deferred: int = 0
    errors: int = 0
    undetermined: int = 0
    dubbed_found: int = 0
    sub_only_found: int = 0
    missing_found: int = 0
    skipped_unchanged: int = 0
    plex_cache_hits: int = 0
    plex_fresh_lookups: int = 0
    upgrades_succeeded: int = 0
    upgrades_failed: int = 0
    monitored: int = 0
    status_changed: bool = False
    successful_upgrades: list = field(default_factory=list)


def _parse_sonarr_time(value) -> datetime | None:
    """Sonarr's ISO timestamps and SQLite's CURRENT_TIMESTAMP, both as aware UTC."""
    if not value:
        return None
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


async def check_download_status() -> dict:
    """Check Sonarr queue and history for episodes Babel searched.

    For each pending upgrade_tracking record:
    1. Check Sonarr queue -- is it downloading?
    2. Check Sonarr history -- was it grabbed? imported? failed?

    Returns summary: {"checked": N, "downloading": N, "grabbed": N,
                       "imported": N, "failed": N, "no_results": N}
    """
    cfg = await get_effective_settings()
    db_path = cfg.get("DB_PATH", get_settings().DB_PATH)
    db = await get_db(db_path)

    summary = {
        "checked": 0,
        "downloading": 0,
        "grabbed": 0,
        "imported": 0,
        "failed": 0,
        "no_results": 0,
    }

    try:
        if not cfg.get("SONARR_URL") or not cfg.get("SONARR_API_KEY"):
            logger.warning("check_download_status: Sonarr not configured")
            return summary

        sonarr = SonarrClient(cfg["SONARR_URL"], cfg["SONARR_API_KEY"])
        try:
            pending = await models.get_pending_upgrades(db)
            if not pending:
                return summary

            # Build a set of episode IDs we care about
            pending_episode_ids = {r["episode_id"] for r in pending}

            # Fetch queue once and index by episodeId
            queue_items = await sonarr.get_queue()
            queue_by_episode: dict[int, dict] = {}
            for item in queue_items:
                eid = item.get("episodeId")
                if eid and eid in pending_episode_ids:
                    queue_by_episode[eid] = item

            for record in pending:
                episode_id = record["episode_id"]
                summary["checked"] += 1

                # 1. Check queue
                if episode_id in queue_by_episode:
                    qi = queue_by_episode[episode_id]
                    state = qi.get("trackedDownloadState", "").lower()
                    status = qi.get("trackedDownloadStatus", "").lower()
                    if state == "importing" or status == "completed":
                        dl_status = "importing"
                    elif state == "downloading" or status == "ok":
                        dl_status = "downloading"
                        summary["downloading"] += 1
                    else:
                        dl_status = "downloading"
                        summary["downloading"] += 1
                    await models.update_download_status(db, episode_id, dl_status)
                    if dl_status != "importing":
                        continue

                # 2. Check history for this episode — only events since the
                # search was made. The episode already has a file, so its
                # original import is always in history; taking that as the
                # answer marked every search "imported".
                history = await sonarr.get_history_for_episode(episode_id)
                since = _parse_sonarr_time(record.get("triggered_at"))
                history = [
                    e for e in history
                    if since is None or (_parse_sonarr_time(e.get("date")) or since) >= since
                ]
                if not history:
                    await models.update_download_status(db, episode_id, "no_results")
                    summary["no_results"] += 1
                    continue

                # Find the most relevant recent event
                resolved = False
                for event in history:
                    event_type = event.get("eventType", "")
                    if event_type == "downloadFolderImported":
                        await models.update_download_status(db, episode_id, "imported")
                        summary["imported"] += 1
                        resolved = True
                        break
                    elif event_type == "downloadFailed":
                        await models.update_download_status(db, episode_id, "failed")
                        summary["failed"] += 1
                        resolved = True
                        break
                    elif event_type == "grabbed":
                        await models.update_download_status(db, episode_id, "grabbed")
                        summary["grabbed"] += 1
                        resolved = True
                        break

                if not resolved:
                    await models.update_download_status(db, episode_id, "no_results")
                    summary["no_results"] += 1

        finally:
            await sonarr.close()
    finally:
        await db.close()

    logger.info(
        "Download status check: %d checked, %d downloading, %d grabbed, %d imported, %d failed, %d no_results",
        summary["checked"], summary["downloading"], summary["grabbed"],
        summary["imported"], summary["failed"], summary["no_results"],
    )
    return summary


async def resolve_stuck_imports() -> dict:
    """Find and resolve stuck Sonarr imports for Babel-tracked episodes.

    Safeguards:
    - Only acts on episodes Babel searched for (in upgrade_tracking)
    - Only items stuck for 30+ minutes
    - First attempts re-scan, then blocklist+re-search as last resort
    """
    cfg = await get_effective_settings()
    if not cfg_bool(cfg.get("AUTO_RESOLVE_IMPORTS")):
        return {"checked": 0, "resolved": 0, "skipped": 0}

    # Simulates the categorization and logs what would happen, without
    # calling any Sonarr mutating endpoint — useful for verifying the
    # message-pattern heuristics against a real queue before trusting them
    # to remove/blocklist things automatically.
    dry_run = cfg_bool(cfg.get("STUCK_IMPORT_DRY_RUN"), default=False)
    dry_prefix = "[DRY RUN] " if dry_run else ""

    db_path = cfg.get("DB_PATH", get_settings().DB_PATH)
    db = await get_db(db_path)
    summary = {"checked": 0, "resolved": 0, "retried": 0, "skipped": 0, "unmatched": 0}

    try:
        if not cfg.get("SONARR_URL") or not cfg.get("SONARR_API_KEY"):
            return summary

        sonarr = SonarrClient(cfg["SONARR_URL"], cfg["SONARR_API_KEY"])
        try:
            stuck = await sonarr.get_stuck_imports(min_age_minutes=30)
            if not stuck:
                return summary

            # Get all Babel-tracked episode IDs
            pending = await models.get_pending_upgrades(db)
            tracked_episode_ids = {r["episode_id"] for r in pending}

            for item in stuck:
                summary["checked"] += 1
                ep_id = item.get("episode_id")

                if ep_id not in tracked_episode_ids:
                    summary["skipped"] += 1
                    continue

                # Collect all error messages for this item
                all_messages = " ".join(
                    msg.get("title", "") + " " + " ".join(msg.get("messages", []))
                    for msg in item.get("status_messages", [])
                ).lower()
                qid = item.get("queue_id")

                # Category 1: Already imported / not an upgrade / sample — remove from queue
                is_already_imported = "already imported" in all_messages
                is_not_upgrade = "not a custom format upgrade" in all_messages or "not an upgrade" in all_messages
                is_sample = "sample" in all_messages and len(all_messages) < 30
                is_no_files = "no files found are eligible" in all_messages
                is_executable = "executable file" in all_messages

                if qid and (is_already_imported or is_no_files):
                    # Safe to just remove — already have it or nothing to import
                    if not dry_run:
                        await sonarr.remove_from_queue(qid, blocklist=False)
                    summary["resolved"] += 1
                    logger.info("%sRemoved (already imported/empty): %s", dry_prefix, item["title"][:80])
                    continue

                if qid and is_not_upgrade:
                    # Sonarr grabbed something worse than what we have — remove, don't blocklist
                    # (the release itself isn't bad, just not better than current)
                    if not dry_run:
                        await sonarr.remove_from_queue(qid, blocklist=False)
                    summary["resolved"] += 1
                    logger.info("%sRemoved (not an upgrade): %s", dry_prefix, item["title"][:80])
                    continue

                if qid and (is_sample or is_executable):
                    # Bad release — blocklist and re-search
                    if not dry_run:
                        await sonarr.remove_from_queue(qid, blocklist=True)
                        if ep_id:
                            await sonarr.search_episodes([ep_id])
                    summary["resolved"] += 1
                    logger.info("%sBlocklisted (sample/exe) and re-searched: %s", dry_prefix, item["title"][:80])
                    continue

                # Category 2: ID mismatch — force manual import
                is_id_mismatch = "matched to series by id" in all_messages or "grab history" in all_messages
                if is_id_mismatch and qid and item.get("series_id"):
                    if dry_run:
                        summary["resolved"] += 1
                        logger.info("%sWould force-import (ID mismatch): %s", dry_prefix, item["title"][:80])
                        continue
                    ep_ids = [ep_id] if ep_id else []
                    success = await sonarr.force_manual_import(
                        qid, item["series_id"], ep_ids
                    )
                    if success:
                        summary["resolved"] += 1
                        logger.info("Force-imported (ID mismatch): %s", item["title"][:80])
                        continue

                # Category 3: Episode number mismatch — try manual import
                is_episode_mismatch = "was unexpected" in all_messages
                if is_episode_mismatch and qid and item.get("series_id"):
                    if dry_run:
                        summary["resolved"] += 1
                        logger.info("%sWould force-import (episode mismatch): %s", dry_prefix, item["title"][:80])
                        continue
                    ep_ids = [ep_id] if ep_id else []
                    success = await sonarr.force_manual_import(
                        qid, item["series_id"], ep_ids
                    )
                    if success:
                        summary["resolved"] += 1
                        logger.info("Force-imported (episode mismatch): %s", item["title"][:80])
                        continue

                # Category 4: Fallback — retry import scan
                if item.get("output_path"):
                    if dry_run:
                        summary["retried"] += 1
                        logger.info("%sWould retry import: %s", dry_prefix, item["title"][:80])
                        continue
                    success = await sonarr.retry_import(item["output_path"])
                    if success:
                        summary["retried"] += 1
                        logger.info("Retried import: %s", item["title"][:80])
                        continue

                # None of the known message patterns matched and there was no
                # output path to retry — log the raw messages so new Sonarr
                # wording (version/locale changes) can be recognized instead
                # of silently doing nothing.
                summary["unmatched"] += 1
                logger.warning(
                    "Stuck import not resolved (unrecognized status): %s — %s",
                    item["title"][:80], all_messages[:300],
                )

        finally:
            await sonarr.close()
    except Exception:
        logger.warning("Stuck import resolution failed", exc_info=True)
    finally:
        await db.close()

    if summary["checked"] > 0:
        logger.info(
            "Stuck imports: %d checked, %d retried, %d blocklisted+re-searched, %d skipped (not Babel-tracked), %d unmatched",
            summary["checked"], summary["retried"], summary["resolved"], summary["skipped"], summary["unmatched"],
        )
    return summary


async def run_scan() -> dict:
    """Run one scan pass. At most one may be in flight at a time."""
    global _scan_requested
    if _scan_lock.locked():
        _scan_requested = False
        return {"status": "skipped", "reason": "scan already in progress"}
    async with _scan_lock:
        # Cleared inside the lock so a stop requested against the running scan
        # can never be discarded by a second caller that is about to be
        # rejected anyway.
        _scan_cancel.clear()
        _scan_requested = False
        try:
            return await _execute_scan()
        finally:
            _scan_progress.update(phase="idle", current_series="", last_log="")


async def _execute_scan() -> dict:
    cfg = await get_effective_settings()
    db_path = cfg.get("DB_PATH", get_settings().DB_PATH)
    db = await get_db(db_path)
    scan_id = await models.start_scan_log(db)
    target_lang = cfg.get("TARGET_LANGUAGE", "eng")

    try:
        # Determine what's available
        sonarr = None
        if cfg.get("SONARR_URL") and cfg.get("SONARR_API_KEY"):
            sonarr = SonarrClient(cfg["SONARR_URL"], cfg["SONARR_API_KEY"])
            sonarr_ok, sonarr_msg = await sonarr.test_connection()
            if not sonarr_ok:
                # Do NOT fall back to media-server-only mode. That mode keys
                # series by the media server's own IDs and reconciles against
                # them, so running it over a Sonarr-keyed library treats every
                # Sonarr row as an orphan and deletes it — search history and
                # upgrade records included. A Sonarr that is down is a pass
                # that cannot run, not a different kind of library.
                await sonarr.close()
                msg = (
                    f"Sonarr is configured but unreachable ({sonarr_msg}). "
                    "Not scanning: a media-server-only pass would reconcile the "
                    "library against the wrong IDs. Will retry."
                )
                logger.warning(msg)
                await models.complete_scan_log(db, scan_id, 0, 0, 1, "failed", msg)
                return {"status": "failed", "error": msg, "retryable": True}

        global _plex_client_ref
        media = create_media_group(cfg)
        if media is not None:
            _plex_client_ref = media
            media_ok, media_msg = await media.test_connection()
            if media_ok:
                logger.info("Media server(s): %s", media_msg)
            else:
                # test_connection already dropped the unreachable members, so
                # reaching here means every configured server is down.
                logger.warning("No media server reachable: %s", media_msg)
                await media.close()
                media = None
                _plex_client_ref = None
        plex = media

        if not sonarr and not plex:
            msg = (
                "Neither Sonarr nor a media server (Plex/Jellyfin) is reachable. "
                "Configure at least one in Settings."
            )
            logger.error(msg)
            await models.complete_scan_log(db, scan_id, 0, 0, 1, "failed", msg)
            return {"status": "failed", "error": msg, "retryable": True}

        rate_limiter = RateLimiter(int(cfg.get("SEARCH_RATE_LIMIT", 5)))
        cooldown = timedelta(days=int(cfg.get("SEARCH_COOLDOWN_DAYS", 7)))

        try:
            if sonarr:
                return await _scan_with_sonarr(
                    db, cfg, sonarr, plex, rate_limiter, cooldown, target_lang, scan_id,
                )
            else:
                return await _scan_media_server_only(
                    db, cfg, plex, target_lang, scan_id,
                )
        finally:
            if sonarr:
                await sonarr.close()
            if plex:
                await plex.close()

    except Exception as e:
        logger.exception("Scan failed: %s", e)
        await models.complete_scan_log(
            db, scan_id, 0, 0, 1, "failed", str(e)
        )
        return {"status": "failed", "error": str(e)}
    finally:
        _plex_client_ref = None
        await db.close()


async def _load_ignore_patterns(db) -> list[str]:
    """Load all ignored path patterns from DB."""
    rows = await models.get_ignored_paths(db)
    return [r["pattern"].lower() for r in rows]


def _is_ignored(path: str, patterns: list[str]) -> bool:
    """Check if a path matches any ignored pattern (case-insensitive substring)."""
    if not path or not patterns:
        return False
    path_lower = path.lower()
    return any(p in path_lower for p in patterns)


async def _ensure_plex_index(plex, ignore_patterns: list[str]) -> None:
    """Build the media server's path index the first time it's actually needed.

    Building it eagerly before every scan meant crawling (and reload()-ing)
    every episode in the whole media library even on cycles where nothing
    changed and the DB cache satisfied every episode — a common steady
    state. Deferring to first use means a scan that touches nothing new
    skips the crawl entirely.
    """
    if plex is None or plex.is_indexed():
        return
    label = client_label(plex)
    logger.info("Building %s audio track index (this may take a minute)...", label)
    _scan_progress.update(phase="indexing_plex", last_log=f"Building {label} audio track index...")
    plex_count = await plex.build_index(ignored_patterns=ignore_patterns)
    logger.info("%s index ready: %d episode files indexed", label, plex_count)
    _scan_progress.update(phase="scanning", last_log=f"{label} index ready: {plex_count} files")
    samples = plex.get_sample_paths(3)
    if samples:
        logger.info("Sample %s paths: %s", label, samples)


async def _scan_media_server_only(db, cfg, plex, target_lang, scan_id) -> dict:
    """Scan using the media server(s) as the sole data source (no Sonarr)."""
    label = client_label(plex)
    logger.info("=" * 60)
    logger.info("SCAN STARTED — %s-only mode (Sonarr unavailable)", label)
    logger.info("Target language: %s", target_lang)
    logger.info("=" * 60)

    ignore_patterns = await _load_ignore_patterns(db)
    if ignore_patterns:
        logger.info("Ignore patterns: %s", ignore_patterns)

    logger.info("Scanning %s library for all shows and audio tracks...", label)

    _scan_progress.update(
        phase="indexing_plex", series_index=0, series_total=0,
        last_log=f"Reading the {label} library...",
    )
    plex_series = await plex.get_library_data(target_lang)
    if not plex_series:
        # Either the server genuinely has no shows or the read failed; both
        # look the same from here, and neither justifies deleting the library.
        msg = f"{label} returned no shows — aborting scan without touching stored data."
        logger.error(msg)
        await models.complete_scan_log(db, scan_id, 0, 0, 1, "failed", msg)
        return {"status": "failed", "error": msg}

    # Filter out ignored paths
    if ignore_patterns:
        before = len(plex_series)
        plex_series = [s for s in plex_series if not _is_ignored(s.get("path", ""), ignore_patterns)]
        skipped = before - len(plex_series)
        if skipped:
            logger.info("Skipped %d shows matching ignore patterns", skipped)

    total_series = len(plex_series)
    logger.info("Found %d shows with episodes in %s", total_series, label)

    episodes_checked = 0
    dubbed_found = 0
    sub_only_found = 0
    undetermined = 0
    status_changed = False
    plex_series_ids = set()
    cancelled = False

    for i, series in enumerate(plex_series, 1):
        if _scan_cancel.is_set():
            logger.info("Scan cancelled at series %d/%d", i, total_series)
            cancelled = True
            break

        _scan_progress.update(
            phase="scanning",
            current_series=series["title"],
            series_index=i,
            series_total=total_series,
        )

        # Use the media server's own key as a stable numeric ID (offset to
        # avoid collision with Sonarr IDs)
        series_id = -(abs(series["plex_key"]) + 1000000)
        plex_series_ids.add(series_id)
        await models.upsert_series(
            db, series_id, series["title"], series.get("path"),
            poster_url=series.get("poster_url"), commit=False,
        )

        series_dubbed = 0
        series_sub = 0
        series_unknown = 0
        episode_ids = set()

        for ep in series["episodes"]:
            # Use Plex's own ratingKey as a stable ID (negated to avoid collision with Sonarr IDs)
            ep_id = -(abs(ep["plex_key"]) + 1000000)
            episode_ids.add(ep_id)

            await models.upsert_episode(
                db, ep_id, series_id,
                ep["season"], ep["episode"],
                ep["title"], ep["file_path"], ep["file_size"],
                commit=False,
            )

            # Store audio tracks
            if ep["audio_tracks"]:
                await models.replace_audio_tracks(db, ep_id, ep["audio_tracks"], commit=False)

            status = ep["dub_status"]
            await models.update_episode_status(db, ep_id, status, commit=False)
            episodes_checked += 1

            if status == "DUBBED":
                series_dubbed += 1
                dubbed_found += 1
            elif status == "SUB_ONLY":
                series_sub += 1
                sub_only_found += 1
            else:
                series_unknown += 1
                undetermined += 1

        await models.delete_episodes_not_in(
            db, series_id, episode_ids, commit=False, allow_empty=True
        )
        if await models.update_series_counts(db, series_id, commit=False):
            status_changed = True
        await db.commit()

        total_eps = len(series["episodes"])
        if total_eps > 0:
            dub_pct = int(series_dubbed / total_eps * 100)
            status_icon = "✅" if series_dubbed == total_eps else ("🟡" if series_dubbed > 0 else "🔴")
            logger.info(
                "[%d/%d] %s %s — %d eps (%d dubbed, %d sub-only) %d%% dubbed",
                i, total_series, status_icon, series["title"],
                total_eps, series_dubbed, series_sub, dub_pct,
            )
            _scan_progress.update(
                episodes_checked=episodes_checked,
                dubbed_found=dubbed_found,
                sub_only_found=sub_only_found,
                last_log=f"[{i}/{total_series}] {series['title']} — {dub_pct}% dubbed",
            )

    if cancelled:
        pass
    elif getattr(plex, "partial", False):
        logger.warning(
            "Skipping orphan cleanup — the %s library read was incomplete, so a "
            "missing show may just be one that failed to load.", label,
        )
    else:
        # Only this mode's own rows are candidates for pruning. Sonarr-keyed
        # rows (positive IDs) belong to a different pass and must survive here
        # even if Sonarr happens to be down right now.
        await models.delete_series_not_in(db, plex_series_ids, only_negative_ids=True)
    await models.complete_scan_log(
        db, scan_id, episodes_checked, 0, 0,
        "cancelled" if cancelled else "completed",
        episodes_seen=episodes_checked, undetermined=undetermined,
    )
    _scan_progress.update(phase="idle", current_series="", last_log="")

    logger.info("=" * 60)
    logger.info("SCAN %s (%s-only)", "CANCELLED" if cancelled else "COMPLETE", label)
    logger.info("  Shows found:      %d", total_series)
    logger.info("  Episodes checked: %d", episodes_checked)
    logger.info("  Dubbed:           %d", dubbed_found)
    logger.info("  Sub-only:         %d", sub_only_found)
    logger.info("  Undetermined:     %d", undetermined)
    logger.info("  Note: Sonarr searches disabled (Sonarr not connected)")
    logger.info("=" * 60)

    # Plex collection management
    if cfg_bool(cfg.get("AUTO_COLLECTIONS_PLEX")):
        try:
            all_series_data = await models.get_all_series(db)
            coll_result = await plex.sync_collections(
                all_series_data, changed=status_changed
            )
            if not coll_result.get("skipped"):
                logger.info(
                    "%s collections synced: %d shows updated",
                    label, coll_result["collections_updated"],
                )
        except Exception:
            logger.warning("%s collection sync failed", label, exc_info=True)

    # Discord notifications
    webhook_url = cfg.get("DISCORD_WEBHOOK_URL", "")
    if webhook_url:
        from src.notifications import notify_scan_complete
        return_stats = {
            "episodes_checked": episodes_checked,
            "dubbed": dubbed_found,
            "sub_only": sub_only_found,
            "searches_triggered": 0,
        }
        await notify_scan_complete(webhook_url, return_stats)

    return {
        "status": "completed",
        "mode": "+".join(getattr(plex, "kinds", ["plex"])) + "_only",
        "episodes_checked": episodes_checked,
        "searches_triggered": 0,
        "dubbed": dubbed_found,
        "sub_only": sub_only_found,
        "undetermined": undetermined,
        "errors": 0,
    }


async def _media_audio_tracks(media, file_path: str, cfg: dict) -> list[dict] | None:
    """Look up one file's audio tracks on the media server(s).

    A MediaServerGroup translates the Sonarr path per member and tags each
    track with the server it came from — its path_target is None to say so.
    A bare client still needs both done for it.
    """
    target = getattr(media, "path_target", "plex")
    if target is None:
        return await media.get_audio_tracks(file_path)

    tracks = await media.get_audio_tracks(translate_path(file_path, target, cfg))
    if tracks is not None:
        for track in tracks:
            track["language"] = normalize_language(track["language"])
            track["source"] = target
    return tracks


async def _classify_episode_audio(
    db, ep, plex, cfg, target_lang, ignore_patterns,
    file_changed, existing_ep, file_path, file_size, stats: ScanStats,
) -> str:
    """Determine DUBBED/SUB_ONLY/UNKNOWN for one episode.

    Checks the DB cache first (unless the file changed, in which case the
    cache is known-stale), then Plex, then falls back to ffprobe. Updates
    the audio_tracks table and *stats* as a side effect. Returns the new
    dub_status string.
    """
    tracks = None
    tracks_from_cache = False

    if file_changed:
        # File changed — the previous audio_tracks row no longer applies.
        if plex:
            await _ensure_plex_index(plex, ignore_patterns)
            tracks = await _media_audio_tracks(plex, file_path, cfg)
            if tracks is not None:
                stats.plex_fresh_lookups += 1
        if tracks is None:
            local_path = translate_path(file_path, "local", cfg)
            tracks = await ffprobe.get_audio_tracks(local_path)
            if tracks is not None:
                stats.plex_fresh_lookups += 1
                for t in tracks:
                    t["source"] = "ffprobe"
    else:
        # Normal flow: check cache first, then Plex, then ffprobe.
        if (existing_ep
                and existing_ep["file_size"] == file_size
                and existing_ep["file_path"] == file_path):
            cached_tracks = await models.get_audio_tracks(db, ep["id"])
            if cached_tracks:
                tracks = cached_tracks
                tracks_from_cache = True
                stats.plex_cache_hits += 1

        if tracks is None and plex:
            await _ensure_plex_index(plex, ignore_patterns)
            tracks = await _media_audio_tracks(plex, file_path, cfg)
            if tracks is not None:
                stats.plex_fresh_lookups += 1

        if tracks is None:
            local_path = translate_path(file_path, "local", cfg)
            tracks = await ffprobe.get_audio_tracks(local_path)
            if tracks is not None:
                stats.plex_fresh_lookups += 1
                for t in tracks:
                    t["source"] = "ffprobe"

    if tracks is not None and len(tracks) > 0:
        if not tracks_from_cache:
            await models.replace_audio_tracks(db, ep["id"], tracks, commit=False)
        languages = {t["language"] for t in tracks}
        status = "DUBBED" if target_lang in languages else "SUB_ONLY"
    else:
        # Audio could not be read — the media server does not have it and ffprobe could
        # not reach it. That is a normal outcome for an unmounted library, not
        # a scan error, and counting it as one made every scan look broken.
        status = "UNKNOWN"
        stats.undetermined += 1

    return status


_COMMIT_EVERY = 25


async def _process_series_episodes(
    db, cfg, series, episodes, file_map, plex, cooldown, target_lang,
    ignore_patterns, series_excluded, stats: ScanStats,
) -> dict:
    """Process every episode of one series. Returns per-series counters."""
    series_dubbed = 0
    series_sub = 0
    series_missing = 0
    series_unknown = 0
    series_skipped = 0
    sonarr_episode_ids = set()
    sub_only_to_search = []
    failed_retry_ids = []
    pending_sizes = await models.get_pending_upgrade_sizes(db)

    for index, ep in enumerate(episodes, 1):
        if index % _COMMIT_EVERY == 0:
            # Writes are batched per series for speed, but a long series with
            # slow probes would otherwise hold SQLite's write lock for minutes
            # and every Settings save or webhook in that window would fail
            # with "database is locked". Rows are upserts, so partial commits
            # are safe.
            await db.commit()
        sonarr_episode_ids.add(ep["id"])
        file_info = file_map.get(ep["episodeFileId"]) if ep["hasFile"] else None
        file_path = file_info["path"] if file_info else None
        file_size = file_info["size"] if file_info else None

        existing_ep = await models.get_episode(db, ep["id"])
        await models.upsert_episode(
            db, ep["id"], series["id"],
            ep["seasonNumber"], ep["episodeNumber"],
            ep["title"], file_path, file_size,
            commit=False,
        )

        if existing_ep and (
            existing_ep["file_path"] != file_path or existing_ep["file_size"] != file_size
        ):
            # The cached tracks describe the old file. Forget them now, before
            # any probe: if the new file cannot be read this pass, the next pass
            # would otherwise see matching path/size and trust the stale rows,
            # classifying the new file by the old one's audio forever.
            await models.delete_audio_tracks(db, ep["id"], commit=False)

        if not file_path:
            await models.update_episode_status(db, ep["id"], "MISSING", commit=False)
            series_missing += 1
            stats.missing_found += 1
            continue

        # Skip unchanged episodes
        if (existing_ep
                and existing_ep["file_size"] == file_size
                and existing_ep["file_path"] == file_path
                and existing_ep["dub_status"] not in ("UNKNOWN", "MISSING", None)):
            status = existing_ep["dub_status"]
            stats.skipped_unchanged += 1
            series_skipped += 1
            if status == "DUBBED":
                series_dubbed += 1
                stats.dubbed_found += 1
            elif status == "SUB_ONLY":
                series_sub += 1
                stats.sub_only_found += 1
                if not series_excluded:
                    last_search = await models.get_last_search_time(db, ep["id"])
                    now = datetime.now(timezone.utc)
                    if last_search is None or (now - last_search) > cooldown:
                        sub_only_to_search.append(ep["id"])
            continue

        # Detect if file changed (potential upgrade)
        file_changed = bool(
            existing_ep
            and existing_ep["file_size"] is not None
            and existing_ep["file_size"] != file_size
            and existing_ep["dub_status"] == "SUB_ONLY"
        )
        # An upgrade first seen on a pass that could not read the new file is
        # still unverified: the row is UNKNOWN with the new size already
        # stored, so file_changed is False. Compare against the size recorded
        # when the search was made instead.
        upgrade_to_verify = file_changed or bool(
            existing_ep
            and existing_ep["dub_status"] == "UNKNOWN"
            and ep["id"] in pending_sizes
            and pending_sizes[ep["id"]] is not None
            and pending_sizes[ep["id"]] != file_size
        )

        stats.episodes_checked += 1

        status = await _classify_episode_audio(
            db, ep, plex, cfg, target_lang, ignore_patterns,
            file_changed, existing_ep, file_path, file_size, stats,
        )

        if status == "DUBBED":
            series_dubbed += 1
            stats.dubbed_found += 1
        elif status == "SUB_ONLY":
            series_sub += 1
            stats.sub_only_found += 1
        else:
            series_unknown += 1

        await models.update_episode_status(db, ep["id"], status, commit=False)

        # Upgrade tracking: resolve pending upgrades once the new file is read
        if upgrade_to_verify:
            if status == "DUBBED":
                await models.resolve_upgrade(db, ep["id"], file_size, status, "success", commit=False)
                stats.upgrades_succeeded += 1
                stats.successful_upgrades.append({
                    "series_title": series["title"],
                    "season": ep["seasonNumber"] or 0,
                    "episode": ep["episodeNumber"] or 0,
                    "poster_url": series.get("poster_url"),
                })
                logger.info(
                    "  ✅ Upgrade SUCCESS: %s S%02dE%02d — now dubbed!",
                    series["title"], ep["seasonNumber"] or 0, ep["episodeNumber"] or 0,
                )
            elif status == "UNKNOWN":
                # The new file could not be read this pass (media server has
                # not indexed it yet, or ffprobe cannot reach it). That is not
                # evidence the upgrade failed, so leave the record pending and
                # do not ask Sonarr for yet another release on its account.
                logger.info(
                    "  ⏳ Upgrade unverified: %s S%02dE%02d — new file not readable yet, "
                    "will re-check next scan",
                    series["title"], ep["seasonNumber"] or 0, ep["episodeNumber"] or 0,
                )
            else:
                await models.resolve_upgrade(db, ep["id"], file_size, status, "failed", commit=False)
                stats.upgrades_failed += 1
                # Failed upgrade — force re-search (bypass cooldown)
                failed_retry_ids.append(ep["id"])
                logger.warning(
                    "  ❌ Upgrade FAILED: %s S%02dE%02d — new file still %s, will retry",
                    series["title"], ep["seasonNumber"] or 0, ep["episodeNumber"] or 0, status,
                )

        # Collect sub-only for batch search (normal cooldown)
        if status == "SUB_ONLY" and ep["id"] not in failed_retry_ids and not series_excluded:
            last_search = await models.get_last_search_time(db, ep["id"])
            now = datetime.now(timezone.utc)
            if last_search is None or (now - last_search) > cooldown:
                sub_only_to_search.append(ep["id"])

    return {
        "series_dubbed": series_dubbed,
        "series_sub": series_sub,
        "series_missing": series_missing,
        "series_unknown": series_unknown,
        "series_skipped": series_skipped,
        "sonarr_episode_ids": sonarr_episode_ids,
        "sub_only_to_search": sub_only_to_search,
        "failed_retry_ids": failed_retry_ids,
    }


async def _filter_max_attempts(db, cfg, sub_only_to_search: list[int]) -> list[int]:
    """Drop episodes that hit MAX_SEARCH_ATTEMPTS with no results, so we
    stop re-searching for a dub that plainly isn't showing up."""
    max_search_attempts = int(cfg.get("MAX_SEARCH_ATTEMPTS", 3))
    if max_search_attempts <= 0 or not sub_only_to_search:
        return sub_only_to_search

    filtered = []
    for eid in sub_only_to_search:
        search_count = await models.get_search_count(db, eid)
        if search_count >= max_search_attempts:
            # Only skip if the latest upgrade record shows no_results
            async with db.execute(
                "SELECT download_status FROM upgrade_tracking WHERE episode_id = ? ORDER BY triggered_at DESC LIMIT 1",
                (eid,),
            ) as cur:
                row = await cur.fetchone()
            if row and row["download_status"] == "no_results":
                continue
        filtered.append(eid)

    skipped_max = len(sub_only_to_search) - len(filtered)
    if skipped_max > 0:
        logger.info("  Skipping %d episodes (max search attempts reached)", skipped_max)
    return filtered


# Mirrors the series-purge floor in models.delete_series_not_in: a pass in
# which most of the file-backed library "loses" its files at once is Sonarr
# answering before it is ready, not a real change, and is refused whole.
_FILELESS_FLOOR_ROWS = 10
_FILELESS_FLOOR_FRACTION = 0.5


async def _apply_fileless_series(
    db, fileless: list[tuple[dict, list[dict]]], file_backed_before: int, stats: ScanStats,
) -> bool:
    """Record that *fileless* series now have no files — unless too many did.

    Returns False when the batch was refused, so the caller knows the pass
    did not fully reconcile.
    """
    previously_backed = []
    for series, _episodes in fileless:
        existing = await models.get_series(db, series["id"])
        if existing and (existing.get("total_episodes", 0) - existing.get("missing_count", 0)) > 0:
            previously_backed.append(series["title"])

    if (
        len(previously_backed) > _FILELESS_FLOOR_ROWS
        and len(previously_backed) > file_backed_before * _FILELESS_FLOOR_FRACTION
    ):
        logger.error(
            "Refusing to mark %d of %d file-backed series as having no files in one "
            "pass — Sonarr almost certainly answered before it finished starting. "
            "Their cached statuses are untouched; the next scan will re-check. "
            "First few: %s",
            len(previously_backed), file_backed_before, ", ".join(previously_backed[:5]),
        )
        stats.errors += 1
        return False

    for series, episodes in fileless:
        # Sonarr confirms the series has no files. Drop any episode rows left
        # over from when it did, so a deleted show stops reporting the status
        # its old rows still carry.
        existing_series = await models.get_series(db, series["id"])
        if existing_series and existing_series["dub_status"] == "EMPTY":
            stats.skipped_unchanged += existing_series.get("total_episodes", 0)
        keep_ids = {ep["id"] for ep in episodes}
        await models.delete_episodes_not_in(
            db, series["id"], keep_ids, commit=False, allow_empty=True
        )
        for ep in episodes:
            await models.upsert_episode(
                db, ep["id"], series["id"], ep["seasonNumber"], ep["episodeNumber"],
                ep["title"], None, None, commit=False,
            )
            await models.update_episode_status(db, ep["id"], "MISSING", commit=False)
        if await models.update_series_counts(db, series["id"], commit=False):
            stats.status_changed = True
    await db.commit()
    return True


async def _scan_with_sonarr(db, cfg, sonarr, plex, rate_limiter, cooldown, target_lang, scan_id) -> dict:
    """Full scan using Sonarr as primary data source + media server/ffprobe for audio."""
    stats = ScanStats()

    anime_series = await sonarr.get_anime_series(cfg.get("ANIME_FILTER", "type"))
    if anime_series is None:
        # The listing failed. Reconciling against a list we never received
        # would delete the entire library, so stop here instead.
        msg = "Sonarr series listing failed — aborting scan without touching stored data."
        logger.error(msg)
        await models.complete_scan_log(db, scan_id, 0, 0, 1, "failed", msg)
        return {"status": "failed", "error": msg}

    # Orphan cleanup at the end of the scan is only safe if every series was
    # enumerated successfully. One failed request anywhere below clears this.
    reconcile_ok = True

    # Filter ignored paths
    ignore_patterns = await _load_ignore_patterns(db)
    if ignore_patterns:
        before = len(anime_series)
        anime_series = [s for s in anime_series if not _is_ignored(s.get("path", ""), ignore_patterns)]
        skipped = before - len(anime_series)
        if skipped:
            logger.info("Skipped %d series matching ignore patterns", skipped)

    total_series = len(anime_series)
    scan_warning: str | None = None
    if total_series == 0:
        # Sonarr answered, so this is not a connection failure — the filter
        # simply matched nothing. Recorded on the scan so History and the UI
        # say so instead of showing an empty, unexplained pass.
        scan_warning = (
            f"No Sonarr series matched the Anime Filter "
            f"{cfg.get('ANIME_FILTER', 'type')!r}. Run Diagnostics on the Settings "
            "page to see what Sonarr actually has, then set the filter to 'all' "
            "or 'tag:YourTag'."
        )
        logger.warning(scan_warning)

    logger.info("=" * 60)
    logger.info("SCAN STARTED — %d anime series to process", total_series)
    logger.info("Target language: %s | Cooldown: %d days | Rate limit: %s/min",
                target_lang, int(cfg.get("SEARCH_COOLDOWN_DAYS", 7)),
                cfg.get("SEARCH_RATE_LIMIT", 5))
    logger.info("=" * 60)

    if not plex:
        logger.info("No media server available — will use ffprobe only")

    auto_monitor = cfg_bool(cfg.get("AUTO_MONITOR_DUBS"))
    throttle = SonarrSearchThrottle(sonarr, int(cfg.get("SONARR_MAX_PENDING_SEARCHES", 2)))
    if not auto_monitor:
        logger.info("Auto-monitor is off — Sonarr monitor status will be left alone")

    sonarr_series_ids = set()

    # Series Sonarr reported as having no files this pass. Applied after the
    # loop, once it is known how many there are — see _apply_fileless_series.
    fileless: list[tuple[dict, list[dict]]] = []
    file_backed_before = await models.count_series_with_files(db)

    for i, series in enumerate(anime_series, 1):
        if _scan_cancel.is_set():
            logger.info("Scan cancelled at series %d/%d", i, total_series)
            break

        sonarr_series_ids.add(series["id"])
        _scan_progress.update(
            phase="scanning",
            current_series=series["title"],
            series_index=i,
            series_total=total_series,
        )
        await models.upsert_series(
            db, series["id"], series["title"], series["path"],
            poster_url=series.get("poster_url"), title_slug=series.get("titleSlug"), commit=False,
        )

        series_excluded = await models.is_series_excluded(db, series["id"])

        # Quick check: get episode files first — if none, skip the full episode fetch
        episode_files = await sonarr.get_episode_files(series["id"])
        if episode_files is None:
            logger.warning(
                "Skipping %s — could not read its files from Sonarr", series["title"]
            )
            reconcile_ok = False
            stats.errors += 1
            continue

        episodes = await sonarr.get_episodes(series["id"])
        if episodes is None:
            logger.warning(
                "Skipping %s — could not read its episodes from Sonarr", series["title"]
            )
            reconcile_ok = False
            stats.errors += 1
            continue

        if not episode_files:
            # Sonarr reports no files. That is also exactly what it says for a
            # few seconds after a restart, before its database is loaded, and
            # acting on it then wipes every cached classification the series
            # has. Cross-check against Sonarr's own episode list first, and
            # defer the rest until the whole pass shows how many series this
            # happened to — one show losing its files is a deletion, most of
            # the library "losing" them at once is Sonarr not being ready.
            if any(ep.get("hasFile") for ep in episodes):
                logger.warning(
                    "Skipping %s — Sonarr listed no files but marks %d of its episodes "
                    "as downloaded; treating the answer as transient",
                    series["title"], sum(1 for ep in episodes if ep.get("hasFile")),
                )
                reconcile_ok = False
                stats.errors += 1
                continue
            if not episodes and await models.get_episodes_for_series(db, series["id"]):
                logger.warning(
                    "Skipping %s — Sonarr returned no episodes at all for a series "
                    "Babel has rows for; treating the answer as transient",
                    series["title"],
                )
                reconcile_ok = False
                stats.errors += 1
                continue
            fileless.append((series, episodes))
            continue

        if not episodes:
            # Files without episodes is the mirror of the restart case guarded
            # above: acting on it would delete every episode row of the series.
            logger.warning(
                "Skipping %s — Sonarr listed %d files but no episodes; treating "
                "the answer as transient", series["title"], len(episode_files),
            )
            reconcile_ok = False
            stats.errors += 1
            continue

        stats.episodes_seen += len(episodes)
        file_map = {ef["id"]: ef for ef in episode_files}

        result = await _process_series_episodes(
            db, cfg, series, episodes, file_map, plex, cooldown, target_lang,
            ignore_patterns, series_excluded, stats,
        )

        sub_only_to_search = await _filter_max_attempts(db, cfg, result["sub_only_to_search"])
        failed_retry_ids = result["failed_retry_ids"]

        # Batch Sonarr search — normal cooldown-based
        series_searched = 0
        all_to_search = sub_only_to_search + failed_retry_ids
        if all_to_search:
            # Monitor before searching: an unmonitored episode gets only the
            # one search Babel triggers, while a monitored one stays in
            # Sonarr's own RSS/upgrade cycle until the dub actually shows up.
            if auto_monitor and await sonarr.set_episodes_monitored(all_to_search, True):
                stats.monitored += len(all_to_search)
            defer_reason = await throttle.busy()
            if defer_reason:
                if not stats.searches_deferred:
                    logger.info(
                        "  ⏸ Deferring searches to the next scan: %s", defer_reason,
                    )
                stats.searches_deferred += len(all_to_search)
                success = False
            else:
                await rate_limiter.wait()
                success = await sonarr.search_episodes(all_to_search)
                throttle.note_search_sent()
            if success:
                for eid in all_to_search:
                    await models.add_search_record(db, eid, scan_id=scan_id, commit=False)
                    # Create upgrade tracking record
                    ep_data = await models.get_episode(db, eid)
                    if ep_data:
                        await models.create_upgrade_record(
                            db, eid, series["id"], series["title"],
                            ep_data.get("season_number", 0),
                            ep_data.get("episode_number", 0),
                            ep_data.get("file_size", 0),
                            scan_id=scan_id, commit=False,
                        )
                stats.searches_triggered += len(all_to_search)
                series_searched = len(all_to_search)
                if failed_retry_ids:
                    logger.info(
                        "  🔄 Retry search: %s — %d failed upgrades re-queued",
                        series["title"], len(failed_retry_ids),
                    )
                if sub_only_to_search:
                    logger.info(
                        "  🔍 Batch search: %s — %d sub-only episodes",
                        series["title"], len(sub_only_to_search),
                    )

        await models.delete_episodes_not_in(
            db, series["id"], result["sonarr_episode_ids"], commit=False,
            allow_empty=not episodes,
        )
        if await models.update_series_counts(db, series["id"], commit=False):
            stats.status_changed = True
        await db.commit()

        series_dubbed = result["series_dubbed"]
        series_sub = result["series_sub"]
        series_missing = result["series_missing"]
        series_unknown = result["series_unknown"]
        series_skipped = result["series_skipped"]

        total_eps = len(episodes)
        with_files = total_eps - series_missing
        if with_files > 0:
            dub_pct = int(series_dubbed / with_files * 100) if with_files else 0
            status_icon = "✅" if series_dubbed == with_files else ("🟡" if series_dubbed > 0 else "🔴")
            skip_note = f" | {series_skipped} cached" if series_skipped else ""
            log_line = f"[{i}/{total_series}] {status_icon} {series['title']} — {with_files} eps ({series_dubbed} dubbed, {series_sub} sub-only) {dub_pct}% dubbed"
            logger.info(
                "[%d/%d] %s %s — %d eps (%d dubbed, %d sub-only, %d unknown) %d%% dubbed%s%s",
                i, total_series, status_icon, series["title"],
                with_files, series_dubbed, series_sub, series_unknown, dub_pct,
                f" | {series_searched} searches" if series_searched else "",
                skip_note,
            )
        else:
            log_line = f"[{i}/{total_series}] ⚪ {series['title']} — no downloaded episodes"
            logger.info("[%d/%d] ⚪ %s — no downloaded episodes", i, total_series, series["title"])

        _scan_progress.update(
            episodes_checked=stats.episodes_checked,
            dubbed_found=stats.dubbed_found,
            sub_only_found=stats.sub_only_found,
            searches_triggered=stats.searches_triggered,
            last_log=log_line,
        )

    cancelled = _scan_cancel.is_set()
    if fileless and not cancelled:
        if not await _apply_fileless_series(db, fileless, file_backed_before, stats):
            reconcile_ok = False

    if cancelled:
        logger.info("Skipping orphan cleanup — scan was cancelled before it finished")
    elif not reconcile_ok:
        logger.warning(
            "Skipping orphan cleanup — at least one Sonarr request failed, so the "
            "series list seen this pass is incomplete."
        )
    elif not sonarr_series_ids:
        pass  # nothing matched the filter; already reported above
    else:
        await models.delete_series_not_in(db, sonarr_series_ids)

    status_label = "cancelled" if cancelled else "completed"
    await models.complete_scan_log(
        db, scan_id, stats.episodes_checked, stats.searches_triggered, stats.errors,
        status_label, error_message=scan_warning, episodes_seen=stats.episodes_seen,
        undetermined=stats.undetermined,
    )

    _scan_progress.update(phase="idle", current_series="", last_log="")

    logger.info("=" * 60)
    logger.info("SCAN %s", "CANCELLED" if cancelled else "COMPLETE")
    logger.info("  Series processed:   %d", total_series)
    logger.info("  Episodes seen:      %d", stats.episodes_seen)
    logger.info("  Episodes probed:    %d", stats.episodes_checked)
    logger.info("  Skipped (cached):   %d", stats.skipped_unchanged)
    logger.info("  Dubbed:             %d", stats.dubbed_found)
    logger.info("  Sub-only:           %d", stats.sub_only_found)
    logger.info("  Missing files:      %d", stats.missing_found)
    logger.info("  Searches triggered: %d", stats.searches_triggered)
    if stats.searches_deferred:
        logger.info("  Searches deferred:  %d (Sonarr busy; retried next scan)", stats.searches_deferred)
    logger.info("  Plex cache hits:    %d", stats.plex_cache_hits)
    logger.info("  Fresh lookups:      %d", stats.plex_fresh_lookups)
    if stats.monitored:
        logger.info("  Monitored in Sonarr: %d", stats.monitored)
    if stats.upgrades_succeeded or stats.upgrades_failed:
        logger.info("  Upgrades succeeded: %d", stats.upgrades_succeeded)
        logger.info("  Upgrades failed:    %d (re-queued)", stats.upgrades_failed)
    logger.info("  Undetermined:       %d", stats.undetermined)
    logger.info("  Errors:             %d", stats.errors)
    logger.info("=" * 60)

    # Auto-check download status for pending upgrades
    try:
        dl_summary = await check_download_status()
        if dl_summary["checked"] > 0:
            logger.info("Download status: %d downloading, %d grabbed, %d imported, %d failed, %d no results",
                         dl_summary["downloading"], dl_summary["grabbed"], dl_summary["imported"],
                         dl_summary["failed"], dl_summary["no_results"])
    except Exception:
        logger.warning("Auto download check failed", exc_info=True)

    # Auto-resolve stuck imports
    try:
        import_summary = await resolve_stuck_imports()
        if import_summary["checked"] > 0:
            logger.info("Stuck imports resolved: %d retried, %d blocklisted",
                         import_summary["retried"], import_summary["resolved"])
    except Exception:
        logger.warning("Stuck import resolution failed", exc_info=True)

    # Auto-tag series in Sonarr
    if cfg_bool(cfg.get("AUTO_TAG_SONARR")):
        try:
            # One query instead of one per series, and carry each series'
            # current Sonarr tags so unchanged shows are skipped rather than
            # re-fetched and re-PUT on every scan.
            tags_by_id = {s["id"]: s.get("tags", []) for s in anime_series}
            statuses = []
            async with db.execute(
                "SELECT id, dub_status FROM series "
                "WHERE dub_status IN ('DUBBED', 'PARTIAL', 'SUB_ONLY')"
            ) as cur:
                rows = await cur.fetchall()
            for row in rows:
                if row["id"] not in sonarr_series_ids:
                    continue
                statuses.append({
                    "sonarr_id": row["id"],
                    "dub_status": row["dub_status"],
                    "current_tags": tags_by_id.get(row["id"]),
                })
            if statuses:
                tag_result = await sonarr.sync_dub_tags(statuses)
                logger.info(
                    "Sonarr tags synced: %d tagged, %d unchanged, %d errors",
                    tag_result["tagged"], tag_result.get("skipped", 0), tag_result["errors"],
                )
        except Exception:
            logger.warning("Sonarr tag sync failed", exc_info=True)

    # Media server collection management
    if plex and cfg_bool(cfg.get("AUTO_COLLECTIONS_PLEX")):
        try:
            all_series_data = await models.get_all_series(db)
            coll_result = await plex.sync_collections(
                all_series_data, changed=stats.status_changed
            )
            if not coll_result.get("skipped"):
                logger.info(
                    "%s collections synced: %d shows updated",
                    client_label(plex), coll_result["collections_updated"],
                )
        except Exception:
            logger.warning("Media server collection sync failed", exc_info=True)

    # DB cleanup — prune old records
    try:
        cleaned = await models.cleanup_old_records(db, days=30)
        total_cleaned = sum(cleaned.values())
        if total_cleaned > 0:
            logger.info("DB cleanup: removed %d old records", total_cleaned)
    except Exception:
        logger.warning("DB cleanup failed", exc_info=True)

    # Discord notifications
    webhook_url = cfg.get("DISCORD_WEBHOOK_URL", "")
    if webhook_url:
        from src.notifications import notify_scan_complete, notify_upgrades
        return_stats = {
            "episodes_checked": stats.episodes_checked,
            "dubbed": stats.dubbed_found,
            "sub_only": stats.sub_only_found,
            "searches_triggered": stats.searches_triggered,
            "upgrades_succeeded": stats.upgrades_succeeded,
            "upgrades_failed": stats.upgrades_failed,
        }
        await notify_scan_complete(webhook_url, return_stats)
        await notify_upgrades(webhook_url, stats.successful_upgrades)

    return {
        "status": "completed",
        "warning": scan_warning,
        "episodes_checked": stats.episodes_checked,
        "skipped_unchanged": stats.skipped_unchanged,
        "searches_triggered": stats.searches_triggered,
        "dubbed": stats.dubbed_found,
        "sub_only": stats.sub_only_found,
        "upgrades_succeeded": stats.upgrades_succeeded,
        "upgrades_failed": stats.upgrades_failed,
        "monitored": stats.monitored,
        "errors": stats.errors,
    }
