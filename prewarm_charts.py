"""
Weekly & On-Demand Chart Pre-Warm Seeder for Octa Music Archive (Method 2).
- Collects trending tracks from Shazam Charts, Deezer Chart, Apple Music RSS, and Persian music portals.
- Skips tracks already archived in Redis (dual-key: shazam_key + track_hash).
- Downloads & tags via music_engine, fingerprints with Shazam to ensure shazam_key is indexed,
  uploads to MUSIC_ARCHIVE_CHANNEL_ID with album cover thumbnail, and indexes permanently in Redis.
- 100% English console logs for clean GitHub Actions & Windows CMD output.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import tempfile
import time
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
from redis_pool import compute_track_hash, normalize_persian_text, redis_pool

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
    source: str = ""
    alt_artist: str = ""
    alt_title: str = ""


async def _fetch_shazam_charts() -> List[ChartTrack]:
    tracks: List[ChartTrack] = []
    try:
        from shazamio import Shazam

        shazam = Shazam()
        calls = [
            ("shazam_world", shazam.top_world_tracks(limit=40)),
        ]
        if hasattr(shazam, "top_country_tracks"):
            for cc in ("TR", "AE", "US", "GB"):
                calls.append((f"shazam_{cc}", shazam.top_country_tracks(country_code=cc, limit=20)))

        results = await asyncio.gather(*(c[1] for c in calls), return_exceptions=True)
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
                if title and artist:
                    tracks.append(
                        ChartTrack(artist=artist, title=title, cover_url=cover, source="deezer_chart")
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
    """Fetch fresh Persian hits from popular Persian portals and Serper."""
    tracks: List[ChartTrack] = []
    title_pat = re.compile(r"<h2[^>]*>.*?<a[^>]*>([^<]{6,110})</a>", re.DOTALL | re.IGNORECASE)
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
                cleaned = _PERSIAN_CLEAN_RE.sub(" ", raw_h)
                cleaned = re.sub(r"\s+", " ", cleaned).strip(" -–—:|•«»")
                if not cleaned or any(bad in cleaned for bad in ("ریمیکس", "پلی لیست", "گلچین", "آلبوم", "مداحی")):
                    continue
                if " به نام " in cleaned:
                    artist, title = cleaned.split(" به نام ", 1)
                elif " بنام " in cleaned:
                    artist, title = cleaned.split(" بنام ", 1)
                elif " - " in cleaned:
                    artist, title = cleaned.split(" - ", 1)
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
    """Interleave Persian and international tracks and remove duplicates."""
    fa_list = [t for t in all_tracks if t.source.startswith("fa_")]
    intl_list = [t for t in all_tracks if not t.source.startswith("fa_")]

    merged: List[ChartTrack] = []
    max_len = max(len(fa_list), len(intl_list))
    for i in range(max_len):
        if i < len(fa_list):
            merged.append(fa_list[i])
        if i < len(intl_list):
            merged.append(intl_list[i])

    seen_shz: Set[str] = set()
    seen_txt: Set[str] = set()
    unique: List[ChartTrack] = []

    for tr in merged:
        th = compute_track_hash(tr.artist, tr.title)
        if tr.shazam_key and tr.shazam_key in seen_shz:
            continue
        if th in seen_txt:
            continue
        if tr.shazam_key:
            seen_shz.add(tr.shazam_key)
        seen_txt.add(th)
        unique.append(tr)
    return unique


async def _fingerprint_local_mp3(mp3_path: Path, duration: int) -> Tuple[str, str, str, str]:
    """Run a quick 6s Shazam check on downloaded MP3 to obtain exact shazam_key."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_pw_", dir=str(temp_store.base_dir)))
    try:
        start_sec = min(25, max(2, duration // 3)) if duration > 15 else 2
        clip = tmp_dir / "clip.mp3"
        ok = await _extract_audio_sample_ffmpeg(
            source_input=str(mp3_path),
            out_mp3=clip,
            start_sec=start_sec,
            duration_sec=6,
        )
        if not ok:
            return "", "", "", ""
        found = await _recognize_with_shazam(clip)
        if found and found.ok:
            return found.shazam_key, found.artist, found.title, found.cover_url
        return "", "", "", ""
    finally:
        for p in tmp_dir.glob("*"):
            p.unlink(missing_ok=True)
        try:
            tmp_dir.rmdir()
        except OSError:
            pass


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
        with tempfile.NamedTemporaryFile(suffix=".img", dir=str(temp_store.base_dir), delete=False) as tf:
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
    file_path: Path,
    artist: str,
    title: str,
    duration: int,
    cover_url: str = "",
) -> Optional[int]:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio"
    caption = f"🎵 {artist} - {title}".strip(" -")[:1024]
    thumb_bytes = await _fetch_cover_thumb_bytes(client, cover_url)

    for attempt in range(3):
        try:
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
            data = resp.json()
            if data.get("ok") and isinstance(data.get("result"), dict):
                return int(data["result"].get("message_id") or 0) or None

            err_code = int(data.get("error_code") or 0)
            if err_code == 429:
                wait_s = int((data.get("parameters") or {}).get("retry_after") or 10) + 2
                log.warning("Telegram FloodWait: sleeping %ds...", wait_s)
                await asyncio.sleep(wait_s)
                continue

            log.warning("Telegram sendAudio failed: %s", data.get("description"))
            return None
        except Exception as exc:
            log.warning("Upload attempt %d failed: %s", attempt + 1, exc)
            await asyncio.sleep(2.0)
    return None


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

        added = 0
        skipped_cached = 0
        failed = 0

        for idx, tr in enumerate(candidates, start=1):
            if added >= MAX_NEW_TRACKS:
                log.info("Reached MAX_NEW_TRACKS (%d). Stopping cleanly.", MAX_NEW_TRACKS)
                break

            th = compute_track_hash(tr.artist, tr.title)
            existing = await redis_pool.lookup_music_archive(
                shazam_key=tr.shazam_key, track_hash=th
            )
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
            )

            if not res.ok:
                failed += 1
                log.info("  -> Skip (not found): %s", res.error[:80])
                continue

            # If already found inside archive via enriched metadata
            if res.archive_channel_id and res.archive_message_id:
                skipped_cached += 1
                if tr.shazam_key:
                    await redis_pool.save_music_archive(
                        channel_id=res.archive_channel_id,
                        message_id=res.archive_message_id,
                        artist=res.artist or tr.artist,
                        title=res.title or tr.title,
                        shazam_key=tr.shazam_key,
                        track_hash=th,
                        duration=res.duration,
                        cover_url=res.cover_url or tr.cover_url,
                        source=tr.source,
                    )
                continue

            local_p = Path(res.local_path) if res.local_path else None
            if not local_p or not local_p.exists():
                failed += 1
                continue

            try:
                final_shz = tr.shazam_key or res.shazam_key
                shz_artist, shz_title, shz_cover = "", "", ""
                if not final_shz:
                    final_shz, shz_artist, shz_title, shz_cover = await _fingerprint_local_mp3(
                        local_p, res.duration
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
                                duration=res.duration,
                                source=tr.source,
                            )
                            log.info("  -> Linked alias to existing archive entry (shz=%s)", final_shz)
                            continue

                final_cover = res.cover_url or shz_cover or tr.cover_url
                arch_mid = await _upload_audio_to_archive(
                    client=client,
                    file_path=local_p,
                    artist=res.artist or tr.artist,
                    title=res.title or tr.title,
                    duration=res.duration,
                    cover_url=final_cover,
                )
                if not arch_mid:
                    failed += 1
                    continue

                # Index under primary key (shazam_key + official text hash)
                await redis_pool.save_music_archive(
                    channel_id=ARCHIVE_CH,
                    message_id=arch_mid,
                    artist=res.artist or tr.artist,
                    title=res.title or tr.title,
                    shazam_key=final_shz,
                    track_hash=th,
                    duration=res.duration,
                    cover_url=final_cover,
                    source=f"prewarm:{tr.source}",
                )

                # If Shazam returned an English/different spelling (e.g. Persian song), index that alias too
                if shz_artist and shz_title:
                    shz_th = compute_track_hash(shz_artist, shz_title)
                    if shz_th != th:
                        await redis_pool.save_music_archive(
                            channel_id=ARCHIVE_CH,
                            message_id=arch_mid,
                            artist=shz_artist,
                            title=shz_title,
                            shazam_key=final_shz,
                            track_hash=shz_th,
                            duration=res.duration,
                            cover_url=shz_cover or res.cover_url,
                            source=f"prewarm_alias:{tr.source}",
                        )

                added += 1
                log.info(
                    "  -> [ARCHIVED #%d] msg_id=%d | shz=%s | %s - %s",
                    added,
                    arch_mid,
                    final_shz or "none",
                    res.artist or tr.artist,
                    res.title or tr.title,
                )
                await asyncio.sleep(UPLOAD_DELAY_SEC)
            finally:
                if res.temp_file_id:
                    temp_store.delete_file(res.temp_file_id)

    log.info(
        "=== Pre-Warm Done | added=%d | skipped_cached=%d | failed=%d ===",
        added,
        skipped_cached,
        failed,
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        try:
            asyncio.run(close_downloader())
            asyncio.run(music_engine.close_music_engine())
            asyncio.run(redis_pool.close())
        except Exception:
            pass
