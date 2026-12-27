"""
Weekly & On-Demand Chart Pre-Warm Seeder for Octa Music Archive (Method 2).
- Collects trending tracks from Shazam Charts, Deezer Chart, Apple Music RSS, and Persian music portals.
- Performs batched Redis archive lookups (get_many_json) to minimize Upstash round-trips.
- Properly archives tracks already in redis_file_cache (direct file_id copy when shazam_key exists,
  or fresh download + 10s Shazam fingerprint when shazam_key is missing).
- Unescapes HTML entities in Persian portal titles, forwards official duration as expected_duration,
  indexes all text/Shazam aliases without inflating stats, and caches Telegram audio file_id for @octadownloaderbot.
- Closes all HTTP/Redis clients cleanly inside main()'s event loop.
- 100% English console logs for clean GitHub Actions & Windows CMD output.
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx

import config as cfg
import music_engine
from downloader import (
    _extract_audio_sample_ffmpeg,
    _recognize_with_shazam,
    close_downloader,
    temp_store,
)
from redis_pool import compute_track_hash, redis_pool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("octa.prewarm")

BOT_TOKEN = cfg.DOWNLOADER_BOT_TOKEN
ARCHIVE_CH = cfg.MUSIC_ARCHIVE_CHANNEL_ID
BRAND_TAG = cfg.DOWNLOADER_BOT_USERNAME or "@octadownloaderbot"

MAX_NEW_TRACKS = max(1, min(int(os.getenv("PREWARM_MAX_TRACKS", "45") or "45"), 200))
UPLOAD_DELAY_SEC = float(os.getenv("PREWARM_UPLOAD_DELAY_SEC", "3.5") or "3.5")

_PERSIAN_CLEAN_RE = re.compile(
    r"(?:دانلود\s*(?:آهنگ|اهنگ|موزیک|ترانه)\s*(?:جدید)?|آهنگ\s*جدید|با\s*کیفیت.*$|mp3|320|128)",
    re.IGNORECASE,
)


@dataclass
class ChartTrack:
    artist: str
    title: str
    shazam_key: str = ""
    cover_url: str = ""
    duration: int = 0
    source: str = ""
    alt_artist: str = ""
    alt_title: str = ""


async def _fetch_shazam_charts() -> List[ChartTrack]:
    tracks: List[ChartTrack] = []
    try:
        from shazamio import Shazam

        shazam = Shazam()
        calls: List[Tuple[str, Any]] = [
            ("shazam_world", shazam.top_world_tracks(limit=40)),
        ]
        if hasattr(shazam, "top_country_tracks"):
            for cc in ("TR", "AE", "US", "GB"):
                calls.append((f"shazam_{cc}", shazam.top_country_tracks(country_code=cc, limit=20)))

        results = await asyncio.wait_for(
            asyncio.gather(*(c[1] for c in calls), return_exceptions=True),
            timeout=25.0,
        )
        for (src_name, _), payload in zip(calls, results):
            if not isinstance(payload, dict):
                continue
            for item in payload.get("tracks") or []:
                if not isinstance(item, dict):
                    continue
                title = str(item.get("title") or "").strip()
                artist = str(item.get("subtitle") or "").strip()
                shz_key = str(item.get("key") or "").strip()
                imgs = item.get("images") or {}
                cover = str(imgs.get("coverarthq") or imgs.get("coverart") or "").strip()
                if title and artist:
                    tracks.append(
                        ChartTrack(
                            artist=artist,
                            title=title,
                            shazam_key=shz_key,
                            cover_url=cover,
                            source=src_name,
                        )
                    )
    except Exception as exc:
        log.warning("Shazam chart fetch skipped: %s", exc)
    log.info("Collected %d candidates from Shazam charts", len(tracks))
    return tracks


async def _fetch_deezer_and_apple_charts(client: httpx.AsyncClient) -> List[ChartTrack]:
    tracks: List[ChartTrack] = []

    # Deezer Global Top 40
    try:
        r = await client.get("https://api.deezer.com/chart/0/tracks?limit=40", timeout=10.0)
        if r.status_code == 200:
            for item in (r.json().get("data") or []):
                title = str(item.get("title") or "").strip()
                artist = str((item.get("artist") or {}).get("name") or "").strip()
                album = item.get("album") or {}
                cover = str(album.get("cover_xl") or album.get("cover_big") or "").strip()
                dur = int(item.get("duration") or 0)
                if title and artist:
                    tracks.append(
                        ChartTrack(
                            artist=artist,
                            title=title,
                            cover_url=cover,
                            duration=dur,
                            source="deezer_chart",
                        )
                    )
    except Exception as exc:
        log.warning("Deezer chart fetch failed: %s", exc)

    # Apple Music RSS Top Songs (US, TR, AE)
    for region in ("us", "tr", "ae"):
        try:
            url = f"https://rss.applemarketingtools.com/api/v2/{region}/music/most-played/25/songs.json"
            r = await client.get(url, timeout=10.0)
            if r.status_code != 200:
                continue
            for item in ((r.json().get("feed") or {}).get("results") or []):
                title = str(item.get("name") or "").strip()
                artist = str(item.get("artistName") or "").strip()
                cover = str(item.get("artworkUrl100") or "").replace("100x100bb", "600x600bb").strip()
                if title and artist:
                    tracks.append(
                        ChartTrack(
                            artist=artist,
                            title=title,
                            cover_url=cover,
                            source=f"apple_{region}",
                        )
                    )
        except Exception as exc:
            log.debug("Apple RSS %s failed: %s", region, exc)

    log.info("Collected %d candidates from Deezer & Apple charts", len(tracks))
    return tracks


async def _fetch_persian_trending(client: httpx.AsyncClient) -> List[ChartTrack]:
    """Fetch fresh Persian hits from popular Persian portals with proper HTML entity unescaping."""
    tracks: List[ChartTrack] = []
    title_pat = re.compile(r"<h2[^>]*>.*?<a[^>]*>([^<]{6,130})</a>", re.DOTALL | re.IGNORECASE)
    portals = (
        ("music-fa", "https://music-fa.com/"),
        ("rozmusic", "https://rozmusic.com/"),
        ("upmusics", "https://upmusics.com/"),
    )

    for pname, url in portals:
        try:
            r = await client.get(url, timeout=10.0)
            if r.status_code != 200 or not r.text:
                continue
            for raw_h in title_pat.findall(r.text)[:25]:
                unescaped = html.unescape(raw_h)
                cleaned = _PERSIAN_CLEAN_RE.sub(" ", unescaped)
                cleaned = re.sub(r"\s+", " ", cleaned).strip(" -–—:|•«»")
                if not cleaned or any(
                    bad in cleaned for bad in ("ریمیکس", "پلی لیست", "گلچین", "آلبوم", "مداحی")
                ):
                    continue
                if " به نام " in cleaned:
                    artist, title = cleaned.split(" به نام ", 1)
                elif " بنام " in cleaned:
                    artist, title = cleaned.split(" بنام ", 1)
                elif " - " in cleaned:
                    artist, title = cleaned.split(" - ", 1)
                elif " – " in cleaned:
                    artist, title = cleaned.split(" – ", 1)
                else:
                    continue
                artist = artist.strip()
                title = title.strip()
                if 2 <= len(artist) <= 45 and 2 <= len(title) <= 55:
                    tracks.append(
                        ChartTrack(
                            artist=artist,
                            title=title,
                            source=f"fa_{pname}",
                            alt_artist=artist,
                            alt_title=title,
                        )
                    )
        except Exception as exc:
            log.debug("Persian portal %s skipped: %s", pname, exc)

    log.info("Collected %d candidates from Persian portals", len(tracks))
    return tracks


def _deduplicate_tracks(all_tracks: List[ChartTrack]) -> List[ChartTrack]:
    """Interleave Persian and international tracks and remove duplicates while preserving best metadata."""
    fa_list = [t for t in all_tracks if t.source.startswith("fa_")]
    intl_list = [t for t in all_tracks if not t.source.startswith("fa_")]

    merged: List[ChartTrack] = []
    max_len = max(len(fa_list), len(intl_list))
    for i in range(max_len):
        if i < len(fa_list):
            merged.append(fa_list[i])
        if i < len(intl_list):
            merged.append(intl_list[i])

    seen_shz: Dict[str, ChartTrack] = {}
    seen_txt: Dict[str, ChartTrack] = {}
    unique: List[ChartTrack] = []

    for tr in merged:
        th = compute_track_hash(tr.artist, tr.title)
        prev = (seen_shz.get(tr.shazam_key) if tr.shazam_key else None) or seen_txt.get(th)
        if prev is not None:
            if not prev.shazam_key and tr.shazam_key:
                prev.shazam_key = tr.shazam_key
                seen_shz[tr.shazam_key] = prev
            if not prev.cover_url and tr.cover_url:
                prev.cover_url = tr.cover_url
            if not prev.duration and tr.duration:
                prev.duration = tr.duration
            continue

        if tr.shazam_key:
            seen_shz[tr.shazam_key] = tr
        seen_txt[th] = tr
        unique.append(tr)
    return unique


async def _batch_lookup_archived(candidates: List[ChartTrack]) -> Dict[str, Dict[str, Any]]:
    """Pre-check all candidate tracks against Redis archive in grouped pipelines."""
    keys: List[str] = []
    for tr in candidates:
        th = compute_track_hash(tr.artist, tr.title)
        keys.append(f"octa:m_arch:txt:{th}")
        if tr.shazam_key:
            keys.append(f"octa:m_arch:shz:{tr.shazam_key}")

    found: Dict[str, Dict[str, Any]] = {}
    chunk_size = 60
    for start in range(0, len(keys), chunk_size):
        chunk = keys[start : start + chunk_size]
        res = await redis_pool.get_many_json(chunk, ram_ttl=3600.0)
        for k, val in res.items():
            if isinstance(val, dict) and val.get("channel_id") and val.get("message_id"):
                found[k] = val
    return found


async def _fingerprint_local_mp3(mp3_path: Path, duration: int) -> Tuple[str, str, str, str]:
    """Run a 10s Shazam check on downloaded MP3 to obtain exact shazam_key."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_pw_", dir=str(temp_store.base_dir)))
    try:
        start_sec = min(25, max(2, duration // 3)) if duration > 18 else 2
        clip = tmp_dir / "clip.mp3"
        ok = await _extract_audio_sample_ffmpeg(
            source_input=str(mp3_path),
            out_mp3=clip,
            start_sec=start_sec,
            duration_sec=10,
        )
        if not ok:
            return "", "", "", ""
        found = await _recognize_with_shazam(clip)
        if found and found.ok:
            return found.shazam_key, found.artist, found.title, found.cover_url
        return "", "", "", ""
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def _fetch_cover_thumb_bytes(
    client: httpx.AsyncClient, cover_url: str
) -> Optional[bytes]:
    """Download album cover and ensure a Telegram-compliant JPEG thumbnail (<= 195 KB)."""
    u = (cover_url or "").strip()
    if not u.startswith(("https://", "http://")):
        return None
    u_opt = (
        u.replace("1000x1000", "250x250")
        .replace("600x600bb", "250x250bb")
        .replace("500x500", "250x250")
    )
    raw: Optional[bytes] = None
    try:
        resp = await client.get(u_opt, timeout=6.0, follow_redirects=True)
        if resp.status_code != 200 and u_opt != u:
            resp = await client.get(u, timeout=6.0, follow_redirects=True)
        if resp.status_code == 200 and 1024 <= len(resp.content) <= 5 * 1024 * 1024:
            raw = resp.content
    except Exception as exc:
        log.debug("Cover thumbnail download skipped: %s", exc)
        return None

    if not raw:
        return None
    if len(raw) <= 195 * 1024 and raw[:2] == b"\xff\xd8":
        return raw

    in_p, out_p = "", ""
    try:
        with tempfile.NamedTemporaryFile(
            suffix=".img", dir=str(temp_store.base_dir), delete=False
        ) as tf:
            tf.write(raw)
            in_p = tf.name
        out_p = f"{in_p}_thumb.jpg"
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-i", in_p,
            "-vf", "scale='min(320,iw)':'min(320,ih)':force_original_aspect_ratio=decrease",
            "-q:v", "4", "-frames:v", "1", out_p,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await asyncio.wait_for(proc.communicate(), timeout=15.0)
        if proc.returncode == 0 and os.path.exists(out_p) and os.path.getsize(out_p) <= 195 * 1024:
            return Path(out_p).read_bytes()
    except Exception as exc:
        log.debug("Cover thumbnail resize skipped: %s", exc)
    finally:
        for p in (in_p, out_p):
            if p and os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass
    return None


async def _upload_audio_to_archive(
    client: httpx.AsyncClient,
    artist: str,
    title: str,
    duration: int,
    file_path: Optional[Path] = None,
    cached_file_id: str = "",
    cover_url: str = "",
) -> Tuple[Optional[int], str]:
    """Upload local MP3 or copy via existing file_id to archive channel. Returns (message_id, audio_file_id)."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio"
    caption = f"🎵 {artist} - {title}".strip(" -")[:1024]
    thumb_bytes = (
        await _fetch_cover_thumb_bytes(client, cover_url)
        if (file_path is not None and not cached_file_id)
        else None
    )

    for attempt in range(3):
        try:
            if cached_file_id:
                resp = await client.post(
                    url,
                    data={
                        "chat_id": str(ARCHIVE_CH),
                        "audio": cached_file_id,
                        "caption": caption,
                        "title": title[:120],
                        "performer": artist[:120] or BRAND_TAG,
                        "duration": str(int(duration or 0)),
                    },
                    timeout=45.0,
                )
            elif file_path and file_path.exists():
                with file_path.open("rb") as fp:
                    files_payload: Dict[str, Any] = {
                        "audio": (file_path.name, fp, "audio/mpeg"),
                    }
                    if thumb_bytes:
                        files_payload["thumbnail"] = ("thumb.jpg", thumb_bytes, "image/jpeg")
                    resp = await client.post(
                        url,
                        data={
                            "chat_id": str(ARCHIVE_CH),
                            "caption": caption,
                            "title": title[:120],
                            "performer": artist[:120] or BRAND_TAG,
                            "duration": str(int(duration or 0)),
                        },
                        files=files_payload,
                        timeout=120.0,
                    )
            else:
                return None, ""

            data = resp.json()
            if isinstance(data, dict) and data.get("ok") and isinstance(data.get("result"), dict):
                res_obj = data["result"]
                mid = int(res_obj.get("message_id") or 0) or None
                audio_fid = str((res_obj.get("audio") or {}).get("file_id") or cached_file_id)
                return mid, audio_fid

            err_code = int((data or {}).get("error_code") or 0)
            if err_code == 429:
                wait_s = int(((data or {}).get("parameters") or {}).get("retry_after") or 10) + 2
                log.warning("Telegram FloodWait: sleeping %ds...", wait_s)
                await asyncio.sleep(wait_s)
                continue

            log.warning("Telegram sendAudio failed: %s", (data or {}).get("description"))
            return None, ""
        except Exception as exc:
            log.warning("Upload attempt %d failed: %s", attempt + 1, exc)
            await asyncio.sleep(2.0)
    return None, ""


async def _index_aliases_and_file_cache(
    arch_ch: int,
    arch_mid: int,
    primary_th: str,
    final_shz: str,
    final_artist: str,
    final_title: str,
    duration: int,
    cover_url: str,
    audio_fid: str,
    source_tag: str,
    extra_pairs: List[Tuple[str, str]],
) -> None:
    """Save alias archive keys (without inflating archive_indexed stat) and dl bot file_id cache."""
    indexed_hashes: Set[str] = {primary_th}
    tasks: List[Any] = []

    for a_name, t_name in extra_pairs:
        if not (a_name or t_name):
            continue
        alias_th = compute_track_hash(a_name, t_name)
        if alias_th in indexed_hashes:
            continue
        indexed_hashes.add(alias_th)
        tasks.append(
            redis_pool.save_music_archive(
                channel_id=arch_ch,
                message_id=arch_mid,
                artist=a_name,
                title=t_name,
                shazam_key=final_shz,
                track_hash=alias_th,
                duration=duration,
                cover_url=cover_url,
                source=f"prewarm_alias:{source_tag}",
            )
        )

    if audio_fid:
        fid_payload = {
            "file_id": audio_fid,
            "artist": final_artist,
            "title": final_title,
            "duration": int(duration or 0),
            "cover_url": cover_url,
        }
        for h in indexed_hashes:
            tasks.append(redis_pool.save_music_file_cache(h, fid_payload, bot_tag="dl"))

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def main() -> None:
    if not BOT_TOKEN or not ARCHIVE_CH:
        log.error("Missing DOWNLOADER_BOT_TOKEN or MUSIC_ARCHIVE_CHANNEL_ID / BRIDGE_CHANNEL_ID")
        raise SystemExit(1)

    if not redis_pool.is_configured:
        log.error("Redis pool is not configured (UPSTASH_REDIS_REST_URL / TOKEN)")
        raise SystemExit(1)

    log.info(
        "=== Octa Chart Pre-Warm Started (max_new=%d, archive_ch=%s) ===",
        MAX_NEW_TRACKS,
        ARCHIVE_CH,
    )

    try:
        async with httpx.AsyncClient(
            http2=False,
            follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/132.0.0.0"},
            timeout=httpx.Timeout(30.0, connect=10.0),
        ) as client:
            shz_list, intl_list, fa_list = await asyncio.gather(
                _fetch_shazam_charts(),
                _fetch_deezer_and_apple_charts(client),
                _fetch_persian_trending(client),
            )
            candidates = _deduplicate_tracks(shz_list + intl_list + fa_list)
            log.info("Total unique chart candidates: %d", len(candidates))

            archived_map = await _batch_lookup_archived(candidates)
            log.info("Batched archive pre-check found %d indexed key(s)", len(archived_map))

            added = 0
            skipped_cached = 0
            failed = 0

            for idx, tr in enumerate(candidates, start=1):
                if added >= MAX_NEW_TRACKS:
                    log.info("Reached MAX_NEW_TRACKS (%d). Stopping cleanly.", MAX_NEW_TRACKS)
                    break

                th = compute_track_hash(tr.artist, tr.title)
                existing = (
                    archived_map.get(f"octa:m_arch:shz:{tr.shazam_key}")
                    if tr.shazam_key
                    else None
                ) or archived_map.get(f"octa:m_arch:txt:{th}")
                if existing:
                    skipped_cached += 1
                    continue

                log.info(
                    "[%d/%d] Downloading (%s): %s - %s",
                    idx,
                    len(candidates),
                    tr.source,
                    tr.artist,
                    tr.title,
                )

                res = await music_engine.resolve_and_download_music(
                    artist=tr.artist,
                    title=tr.title,
                    cover_url=tr.cover_url,
                    shazam_key=tr.shazam_key,
                    bot_tag="dl",
                    brand_tag=BRAND_TAG,
                    expected_duration=tr.duration,
                )

                # If track was only in redis_file_cache without shazam_key, bypass cache to fingerprint & archive it
                if res.ok and res.cached_file_id and not res.archive_channel_id and not (tr.shazam_key or res.shazam_key):
                    res = await music_engine.resolve_and_download_music(
                        artist=tr.artist,
                        title=tr.title,
                        cover_url=tr.cover_url,
                        shazam_key=tr.shazam_key,
                        bot_tag="dl",
                        brand_tag=BRAND_TAG,
                        bypass_cache=True,
                        expected_duration=tr.duration,
                    )

                if not res.ok:
                    failed += 1
                    log.info("  -> Skip (not found): %s", res.error[:80])
                    continue

                # Already archived (discovered via enriched metadata): link raw chart alias without inflating stats
                if res.archive_channel_id and res.archive_message_id:
                    skipped_cached += 1
                    await redis_pool.save_music_archive(
                        channel_id=res.archive_channel_id,
                        message_id=res.archive_message_id,
                        artist=res.artist or tr.artist,
                        title=res.title or tr.title,
                        shazam_key=tr.shazam_key or res.shazam_key,
                        track_hash=th,
                        duration=res.duration or tr.duration,
                        cover_url=res.cover_url or tr.cover_url,
                        source=f"prewarm_alias:{tr.source}",
                    )
                    continue

                try:
                    final_shz = tr.shazam_key or res.shazam_key
                    final_artist = res.artist or tr.artist
                    final_title = res.title or tr.title
                    final_dur = res.duration or tr.duration
                    final_cover = res.cover_url or tr.cover_url

                    # Fast zero-bandwidth archive path: already have valid file_id AND shazam_key
                    if res.cached_file_id and final_shz:
                        arch_mid, audio_fid = await _upload_audio_to_archive(
                            client=client,
                            artist=final_artist,
                            title=final_title,
                            duration=final_dur,
                            cached_file_id=res.cached_file_id,
                        )
                        if arch_mid:
                            await redis_pool.save_music_archive(
                                channel_id=ARCHIVE_CH,
                                message_id=arch_mid,
                                artist=final_artist,
                                title=final_title,
                                shazam_key=final_shz,
                                track_hash=th,
                                duration=final_dur,
                                cover_url=final_cover,
                                source=f"prewarm:{tr.source}",
                            )
                            await _index_aliases_and_file_cache(
                                arch_ch=ARCHIVE_CH,
                                arch_mid=arch_mid,
                                primary_th=th,
                                final_shz=final_shz,
                                final_artist=final_artist,
                                final_title=final_title,
                                duration=final_dur,
                                cover_url=final_cover,
                                audio_fid=audio_fid,
                                source_tag=tr.source,
                                extra_pairs=[(res.artist, res.title)],
                            )
                            added += 1
                            log.info(
                                "  -> [ARCHIVED-FAST #%d] msg_id=%d | shz=%s | %s - %s",
                                added,
                                arch_mid,
                                final_shz,
                                final_artist,
                                final_title,
                            )
                            await asyncio.sleep(UPLOAD_DELAY_SEC)
                            continue

                        # Cached file_id rejected by Telegram; fall back to fresh download
                        res = await music_engine.resolve_and_download_music(
                            artist=tr.artist,
                            title=tr.title,
                            cover_url=tr.cover_url,
                            shazam_key=tr.shazam_key,
                            bot_tag="dl",
                            brand_tag=BRAND_TAG,
                            bypass_cache=True,
                            expected_duration=tr.duration,
                        )
                        if not res.ok:
                            failed += 1
                            continue

                    local_p = Path(res.local_path) if res.local_path else None
                    if not local_p or not local_p.exists():
                        failed += 1
                        continue

                    shz_artist, shz_title, shz_cover = "", "", ""
                    if not final_shz:
                        final_shz, shz_artist, shz_title, shz_cover = await _fingerprint_local_mp3(
                            local_p, final_dur
                        )
                        if final_shz:
                            dup = await redis_pool.lookup_music_archive(shazam_key=final_shz)
                            if dup:
                                skipped_cached += 1
                                await redis_pool.save_music_archive(
                                    channel_id=int(dup["channel_id"]),
                                    message_id=int(dup["message_id"]),
                                    artist=tr.artist,
                                    title=tr.title,
                                    shazam_key=final_shz,
                                    track_hash=th,
                                    duration=final_dur,
                                    cover_url=shz_cover or final_cover,
                                    source=f"prewarm_alias:{tr.source}",
                                )
                                log.info(
                                    "  -> Linked alias to existing archive entry (shz=%s)",
                                    final_shz,
                                )
                                continue

                    final_cover = res.cover_url or shz_cover or tr.cover_url
                    final_artist = res.artist or tr.artist
                    final_title = res.title or tr.title
                    final_dur = res.duration or tr.duration

                    arch_mid, audio_fid = await _upload_audio_to_archive(
                        client=client,
                        file_path=local_p,
                        artist=final_artist,
                        title=final_title,
                        duration=final_dur,
                        cover_url=final_cover,
                    )
                    if not arch_mid:
                        failed += 1
                        continue

                    # Index under primary key (shazam_key + chart text hash)
                    await redis_pool.save_music_archive(
                        channel_id=ARCHIVE_CH,
                        message_id=arch_mid,
                        artist=final_artist,
                        title=final_title,
                        shazam_key=final_shz,
                        track_hash=th,
                        duration=final_dur,
                        cover_url=final_cover,
                        source=f"prewarm:{tr.source}",
                    )

                    # Index enriched & Shazam spelling aliases + dl bot file_id cache
                    await _index_aliases_and_file_cache(
                        arch_ch=ARCHIVE_CH,
                        arch_mid=arch_mid,
                        primary_th=th,
                        final_shz=final_shz,
                        final_artist=final_artist,
                        final_title=final_title,
                        duration=final_dur,
                        cover_url=final_cover,
                        audio_fid=audio_fid,
                        source_tag=tr.source,
                        extra_pairs=[(res.artist, res
