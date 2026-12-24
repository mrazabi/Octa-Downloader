"""
موتور پرسرعت جستجو، دانلود چندلایه، تگ‌گذاری ID3 و اتصال به آرشیو دائمی دوکلیدی موزیک:
- لایه ۰: بررسی فوری آرشیو دائمی دوکلیدی (Shazam Key + Artist|Title) و کش file_id در Redis
- لایه ۱: اسکرپ موازی (Parallel) سایت‌های معتبر موزیک فارسی از طریق Serper با چرخش کلید و Cooldown
- لایه ۲: جستجوی فوق‌سریع SoundCloud با yt-dlp (حالت extract_flat)
- لایه ۳: پشتیبان YouTube Audio با yt-dlp (حالت extract_flat + کوکی)
- پشتیبانی کامل از تلاش مجدد ۳ مرحله‌ای «موزیک اشتباه بود؟» با لیست سیاه (excluded_urls) و دور زدن کش اشتباه
- تگ‌گذاری تمیز ID3 + درج کاور رسمی بدون تبلیغات سایت‌های منبع
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import shutil
import tempfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, unquote

import httpx
import yt_dlp

from config import (
    DOWNLOADER_BOT_USERNAME,
    EXTRACTOR_PROXY,
    HTTP_TIMEOUT_SECONDS,
    MAX_MUSIC_BYTES,
    SERPER_API_KEYS,
    YT_COOKIES_B64,
)
from downloader import (
    DEFAULT_BROWSER_UA,
    RecognizedTrack,
    _heavy_semaphore,
    _write_cookie_file,
    temp_store,
)
from redis_pool import compute_track_hash, normalize_persian_text, redis_pool

try:
    from mutagen.mp3 import MP3 as _MutagenMP3
except ImportError:
    _MutagenMP3 = None

log = logging.getLogger("octa.music_engine")

MIN_MUSIC_BYTES = 280 * 1024       # رد کردن صفحات خطا یا فایل‌های ناقص زیر ۲۸۰ کیلوبایت
MIN_DURATION_SEC = 45              # رد کردن پیش‌نمایش‌های ۳۰ ثانیه‌ای
MAX_DURATION_SEC = 780             # رد کردن پادکست‌ها و میکس‌های بالای ۱۳ دقیقه
SERPER_COOLDOWN_SEC = 3600.0

_PERSIAN_CHAR_RE = re.compile(r"[\u0600-\u06FF]")
_MP3_URL_RE = re.compile(r"https?://[^\s\"'<>\\]+?\.mp3(?:\?[^\s\"'<>\\]*)?", re.IGNORECASE)
_JUNK_TITLE_RE = re.compile(
    r"\s*[\(\[](?:official\s*(?:music\s*)?(?:video|audio|lyric\s*video)|lyric\s*video|"
    r"audio|hd|hq|320|128|mp3|full\s*version|original\s*mix)[\)\]]",
    re.IGNORECASE,
)

_PREFERRED_FA_DOMAINS: Tuple[str, ...] = (
    "music-fa.com",
    "musics-fa.com",
    "upmusics.com",
    "rozmusic.com",
    "musicdel.ir",
    "nex1music.ir",
    "golsarmusic.ir",
    "behmusic.com",
    "pop-music.ir",
    "tabanmusic.com",
    "sakhamusic.ir",
    "myahang.com",
    "fazmusic.com",
    "sevilmusics.com",
    "ahanghaa.com",
    "birmusic.ir",
    "irmp3.ir",
)

_BLOCKED_SCRAPE_DOMAINS: Tuple[str, ...] = (
    "youtube.com",
    "youtu.be",
    "instagram.com",
    "spotify.com",
    "music.apple.com",
    "soundcloud.com",
    "aparat.com",
    "wikipedia.org",
    "t.me",
    "telegram.me",
    "genius.com",
    "musixmatch.com",
    "namasha.com",
    "tamasha.com",
)

_music_http: Optional[httpx.AsyncClient] = None
_music_http_loop_id: Optional[int] = None
_serper_rr_index: int = 0
_serper_cooldowns: Dict[str, float] = {}


# =========================================================
# ۱. مدل داده خروجی موزیک و کلاینت HTTP اشتراکی
# =========================================================

@dataclass
class MusicResult:
    ok: bool
    artist: str = ""
    title: str = ""
    shazam_key: str = ""
    track_hash: str = ""
    duration: int = 0
    cover_url: str = ""
    source: str = ""
    source_url: str = ""
    cached_file_id: str = ""
    archive_channel_id: int = 0
    archive_message_id: int = 0
    temp_file_id: str = ""
    temp_url: str = ""
    local_path: str = ""
    filename: str = ""
    size_bytes: int = 0
    error: str = ""

    def display_name(self) -> str:
        if self.artist and self.title:
            return f"{self.artist} - {self.title}"
        return self.title or self.artist or "Music"

    def track_signature(self) -> str:
        if self.shazam_key:
            return f"shz:{self.shazam_key}"
        th = self.track_hash or compute_track_hash(self.artist, self.title)
        return f"txt:{th}"

    def to_public_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d.pop("local_path", None)
        return d


def _get_http() -> httpx.AsyncClient:
    global _music_http, _music_http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _music_http is None or _music_http.is_closed or _music_http_loop_id != loop_id:
        kwargs: Dict[str, Any] = {
            "http2": True,
            "timeout": httpx.Timeout(HTTP_TIMEOUT_SECONDS, connect=8.0),
            "limits": httpx.Limits(max_connections=30, max_keepalive_connections=12),
            "follow_redirects": True,
            "headers": {
                "User-Agent": DEFAULT_BROWSER_UA,
                "Accept-Language": "fa-IR,fa;q=0.9,en-US;q=0.8,en;q=0.7",
            },
        }
        if EXTRACTOR_PROXY:
            kwargs["proxy"] = EXTRACTOR_PROXY
        _music_http = httpx.AsyncClient(**kwargs)
        _music_http_loop_id = loop_id
    return _music_http


async def close_music_engine() -> None:
    global _music_http, _music_http_loop_id
    if _music_http and not _music_http.is_closed:
        try:
            await _music_http.aclose()
        except Exception:
            pass
    _music_http = None
    _music_http_loop_id = None


def _clean_text(s: str) -> str:
    val = _JUNK_TITLE_RE.sub("", (s or "").strip())
    val = re.sub(r"\s+", " ", val).strip(" -_|•")
    return val[:120]


def _normalize_url_key(url: str) -> str:
    return (url or "").strip().lower().rstrip("/")


def _is_excluded(url: str, excluded_urls: Set[str]) -> bool:
    if not url or not excluded_urls:
        return False
    return _normalize_url_key(url) in excluded_urls


# =========================================================
# ۲. تکمیل سریع متادیتا و کاور رسمی (iTunes + Deezer موازی)
# =========================================================

async def _fetch_itunes_meta(term: str) -> Optional[Dict[str, Any]]:
    if not term.strip():
        return None
    try:
        url = f"https://itunes.apple.com/search?term={quote_plus(term)}&media=music&entity=song&limit=3"
        resp = await _get_http().get(url, timeout=4.0)
        if resp.status_code != 200:
            return None
        items = resp.json().get("results") or []
        if not items:
            return None
        top = items[0]
        art = str(top.get("artworkUrl100") or "").replace("100x100bb", "600x600bb")
        return {
            "artist": _clean_text(str(top.get("artistName") or "")),
            "title": _clean_text(str(top.get("trackName") or "")),
            "cover_url": art,
            "duration": int((top.get("trackTimeMillis") or 0) / 1000),
        }
    except Exception:
        return None


async def _fetch_deezer_meta(term: str) -> Optional[Dict[str, Any]]:
    if not term.strip():
        return None
    try:
        url = f"https://api.deezer.com/search?q={quote_plus(term)}&limit=3"
        resp = await _get_http().get(url, timeout=4.0)
        if resp.status_code != 200:
            return None
        items = resp.json().get("data") or []
        if not items:
            return None
        top = items[0]
        album = top.get("album") or {}
        art = str(album.get("cover_xl") or album.get("cover_big") or album.get("cover_medium") or "")
        return {
            "artist": _clean_text(str((top.get("artist") or {}).get("name") or "")),
            "title": _clean_text(str(top.get("title") or "")),
            "cover_url": art,
            "duration": int(top.get("duration") or 0),
        }
    except Exception:
        return None


async def _enrich_cover_and_meta(
    artist: str, title: str, cover_url: str
) -> Tuple[str, str, str, int]:
    """دریافت سریع کاور رسمی در صورت نبود کاور (موازی با تایم‌اوت ۴ ثانیه)."""
    if cover_url and artist and title:
        return artist, title, cover_url, 0

    term = f"{artist} {title}".strip()
    if not term:
        return artist, title, cover_url, 0

    res_it, res_dz = await asyncio.gather(
        _fetch_itunes_meta(term),
        _fetch_deezer_meta(term),
        return_exceptions=True,
    )
    picked = None
    for cand in (res_it, res_dz):
        if isinstance(cand, dict) and (cand.get("cover_url") or cand.get("title")):
            picked = cand
            break

    if not picked:
        return artist, title, cover_url, 0

    return (
        artist or str(picked.get("artist") or ""),
        title or str(picked.get("title") or ""),
        cover_url or str(picked.get("cover_url") or ""),
        int(picked.get("duration") or 0),
    )


# =========================================================
# ۳. لایه ۱: جستجوی Serper با چرخش کلید و اسکرپ موازی سایت‌های فارسی
# =========================================================

def _ordered_serper_keys() -> List[str]:
    global _serper_rr_index
    if not SERPER_API_KEYS:
        return []
    now = time.monotonic()
    n = len(SERPER_API_KEYS)
    start = _serper_rr_index % n
    _serper_rr_index = (_serper_rr_index + 1) % n
    return [
        SERPER_API_KEYS[(start + i) % n]
        for i in range(n)
        if _serper_cooldowns.get(SERPER_API_KEYS[(start + i) % n], 0.0) <= now
    ]


async def _serper_search(query: str, is_persian: bool) -> List[Dict[str, Any]]:
    keys = _ordered_serper_keys()
    if not keys:
        return []
    payload = {
        "q": query,
        "num": 8,
        "gl": "ir" if is_persian else "us",
        "hl": "fa" if is_persian else "en",
    }
    client = _get_http()
    for key in keys:
        try:
            resp = await client.post(
                "https://google.serper.dev/search",
                headers={"X-API-KEY": key, "Content-Type": "application/json"},
                json=payload,
                timeout=8.0,
            )
            if resp.status_code == 200:
                return resp.json().get("organic") or []
            if resp.status_code in (400, 401, 402, 403, 429):
                _serper_cooldowns[key] = time.monotonic() + SERPER_COOLDOWN_SEC
                log.warning("Serper key HTTP %d; paused 1h", resp.status_code)
                continue
        except Exception as exc:
            log.debug("Serper search error: %s", exc)
    return []


def _score_page_url(url: str) -> int:
    low = (url or "").lower()
    if not low.startswith("http"):
        return -100
    if any(b in low for b in _BLOCKED_SCRAPE_DOMAINS):
        return -100
    for idx, dom in enumerate(_PREFERRED_FA_DOMAINS):
        if dom in low:
            return 60 - idx
    return 10


def _score_mp3_url(url: str, want_remix: bool) -> int:
    low = unquote(url).lower()
    if any(bad in low for bad in ("demo", "teaser", "preview", "ringtone", "sample", "30s", "pishvaz")):
        return -100
    if not want_remix and any(r in low for r in ("remix", "ریمیکس", "dj-", "dj_", "live", "concert")):
        return -45
    score = 10
    if "320" in low:
        score += 20
    elif "128" in low:
        score += 14
    return score


async def _scrape_mp3_links_from_page(page_url: str, want_remix: bool) -> List[Tuple[int, str, str]]:
    """استخراج و امتیازدهی لینک‌های MP3 یک صفحه وب."""
    try:
        resp = await _get_http().get(page_url, timeout=6.5)
        if resp.status_code != 200 or not resp.text:
            return []
        found = _MP3_URL_RE.findall(resp.text)
        if not found:
            return []
        seen = set()
        scored: List[Tuple[int, str, str]] = []
        for raw_u in found:
            clean_u = html.unescape(raw_u).strip()
            if clean_u in seen:
                continue
            seen.add(clean_u)
            sc = _score_mp3_url(clean_u, want_remix)
            if sc >= 0:
                scored.append((sc, clean_u, page_url))
        scored.sort(key=lambda x: x[0], reverse=True)
        return scored[:3]
    except Exception:
        return []


async def _download_via_serper_parallel(
    query: str,
    is_persian: bool,
    want_remix: bool,
    out_path: Path,
    excluded_urls: Set[str],
) -> Optional[Tuple[Path, str, str]]:
    """
    جستجوی Serper + اسکرپ موازی ۳ صفحه اول هم‌زمان و دانلود اولین MP3 سالم غیرتکراری.
    خروجی: (path, source_label, mp3_url)
    """
    if not SERPER_API_KEYS or not query.strip():
        return None

    search_q = f"دانلود آهنگ {query} mp3" if is_persian else f"download {query} mp3"
    organic = await _serper_search(search_q, is_persian=is_persian)
    if not organic:
        return None

    pages = sorted(
        [(_score_page_url(str(item.get("link") or "")), str(item.get("link") or "")) for item in organic],
        key=lambda x: x[0],
        reverse=True,
    )
    top_pages = [u for sc, u in pages if sc > 0][:4]
    if not top_pages:
        return None

    # اسکرپ موازی همه صفحات برتر هم‌زمان (~۱ ثانیه به‌جای ۴–۸ ثانیه سریال)
    scraped_batches = await asyncio.gather(
        *(_scrape_mp3_links_from_page(u, want_remix) for u in top_pages),
        return_exceptions=True,
    )

    candidates: List[Tuple[int, str, str]] = []
    seen_mp3 = set()
    for batch in scraped_batches:
        if not isinstance(batch, list):
            continue
        for sc, mp3_u, ref_page in batch:
            norm_u = _normalize_url_key(mp3_u)
            if norm_u in seen_mp3 or _is_excluded(mp3_u, excluded_urls):
                continue
            seen_mp3.add(norm_u)
            candidates.append((sc, mp3_u, ref_page))

    candidates.sort(key=lambda x: x[0], reverse=True)
    client = _get_http()

    for _, mp3_url, ref_page in candidates[:4]:
        try:
            async with client.stream(
                "GET",
                mp3_url,
                headers={"User-Agent": DEFAULT_BROWSER_UA, "Referer": ref_page},
                timeout=httpx.Timeout(22.0, connect=7.0),
            ) as resp:
                if resp.status_code != 200:
                    continue
                ct = (resp.headers.get("content-type") or "").lower()
                if "text/html" in ct:
                    continue
                cl = resp.headers.get("content-length")
                if cl and cl.isdigit() and int(cl) > MAX_MUSIC_BYTES:
                    continue

                written = 0
                head_bytes = b""
                too_big = False
                with out_path.open("wb") as f:
                    async for chunk in resp.aiter_bytes(chunk_size=131072):
                        if not head_bytes:
                            head_bytes = chunk[:8]
                        written += len(chunk)
                        if written > MAX_MUSIC_BYTES:
                            too_big = True
                            break
                        f.write(chunk)

                if too_big or written < MIN_MUSIC_BYTES:
                    out_path.unlink(missing_ok=True)
                    continue

                # بررسی هدر معتبر MP3 (ID3 یا Frame Sync)
                if len(head_bytes) < 3 or not (
                    head_bytes[:3] == b"ID3"
                    or (head_bytes[0] == 0xFF and (head_bytes[1] & 0xE0) == 0xE0)
                ):
                    out_path.unlink(missing_ok=True)
                    continue

                dur = await _probe_duration(out_path)
                if dur > 0 and (dur < MIN_DURATION_SEC or dur > MAX_DURATION_SEC):
                    out_path.unlink(missing_ok=True)
                    continue

                return out_path, "serper_mp3", mp3_url
        except Exception as exc:
            out_path.unlink(missing_ok=True)
            log.debug("Serper MP3 download failed (%s): %s", mp3_url[:70], exc)

    return None


# =========================================================
# ۴. لایه ۲ و ۳: جستجوی فوق‌سریع SoundCloud و YouTube (extract_flat)
# =========================================================

def _ytdlp_flat_search_and_download_sync(
    search_prefix: str,
    query: str,
    target_tokens: Set[str],
    want_remix: bool,
    tmp_dir: Path,
    excluded_urls: Set[str],
) -> Optional[Tuple[Path, str, str]]:
    """
    جستجوی سبک با extract_flat=True (زیر ۱ ثانیه) و دانلود فقط بهترین نتیجه غیرتکراری.
    خروجی: (downloaded_path, thumb_url, webpage_url)
    """
    is_yt = search_prefix.startswith("yt")
    base_opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "extract_flat": "in_playlist",
        "socket_timeout": 12,
        "retries": 2,
        "ignoreerrors": True,
        "cachedir": str(temp_store.base_dir / "ytdlp_cache"),
        "source_address": "0.0.0.0",
    }
    if EXTRACTOR_PROXY:
        base_opts["proxy"] = EXTRACTOR_PROXY
    if is_yt:
        base_opts["js_runtimes"] = {"deno": {}, "node": {}}
        base_opts["remote_components"] = ["ejs:github"]
        if YT_COOKIES_B64:
            cpath = _write_cookie_file("yt", YT_COOKIES_B64)
            if cpath:
                base_opts["cookiefile"] = cpath

    try:
        with yt_dlp.YoutubeDL(base_opts) as ydl:
            info = ydl.extract_info(f"{search_prefix}:{query}", download=False)
        entries = (
            [e for e in (info.get("entries") or []) if isinstance(e, dict)]
            if isinstance(info, dict)
            else []
        )
    except Exception as exc:
        log.debug("yt-dlp flat search (%s) failed: %s", search_prefix, exc)
        return None

    scored_entries: List[Tuple[int, Dict[str, Any], str]] = []
    for entry in entries:
        url = str(entry.get("webpage_url") or entry.get("url") or "").strip()
        if not url:
            vid_id = str(entry.get("id") or "").strip()
            if is_yt and vid_id:
                url = f"https://www.youtube.com/watch?v={vid_id}"
            else:
                continue
        if is_yt and not url.startswith("http"):
            url = f"https://www.youtube.com/watch?v={url}"

        if _is_excluded(url, excluded_urls):
            continue

        dur = int(float(entry.get("duration") or 0))
        if dur > 0 and (dur < MIN_DURATION_SEC or dur > MAX_DURATION_SEC):
            continue

        title_low = str(entry.get("title") or "").lower()
        uploader_low = str(entry.get("uploader") or entry.get("channel") or "").lower()
        combined = f"{title_low} {uploader_low}"

        if not want_remix and any(
            bad in title_low
            for bad in ("remix", "slowed", "reverb", "8d audio", "karaoke", "instrumental", "sped up", "nightcore")
        ):
            continue

        score = sum(3 for tok in target_tokens if len(tok) >= 2 and tok in combined)
        if 110 <= dur <= 400:
            score += 3
        if "official" in title_low or "topic" in uploader_low:
            score += 2
        scored_entries.append((score, entry, url))

    scored_entries.sort(key=lambda x: x[0], reverse=True)
    if not scored_entries:
        return None

    for _, chosen, target_url in scored_entries[:2]:
        out_tmpl = str(tmp_dir / "track.%(ext)s")
        dl_opts = {
            **base_opts,
            "extract_flat": False,
            "format": "bestaudio[ext=mp3][filesize<19M]/bestaudio[ext=m4a][filesize<19M]/bestaudio[filesize<19M]/bestaudio/best",
            "max_filesize": MAX_MUSIC_BYTES,
            "outtmpl": out_tmpl,
        }
        try:
            with yt_dlp.YoutubeDL(dl_opts) as ydl:
                dl_info = ydl.extract_info(target_url, download=True)
            thumb = str((dl_info or {}).get("thumbnail") or chosen.get("thumbnail") or "")
            for p in tmp_dir.iterdir():
                if p.is_file() and p.name.startswith("track.") and p.stat().st_size >= MIN_MUSIC_BYTES:
                    if p.stat().st_size <= MAX_MUSIC_BYTES:
                        return p, thumb, target_url
                    p.unlink(missing_ok=True)
        except Exception as exc:
            log.debug("yt-dlp download (%s) failed: %s", target_url[:60], exc)
            for p in tmp_dir.glob("track.*"):
                p.unlink(missing_ok=True)
            continue

    return None


# =========================================================
# ۵. سنجش مدت، دانلود کاور و بازنویسی تمیز ID3 با ffmpeg
# =========================================================

async def _probe_duration(path: Path) -> int:
    if _MutagenMP3 and path.suffix.lower() == ".mp3":
        try:
            audio = _MutagenMP3(str(path))
            if audio and audio.info and audio.info.length:
                return int(round(audio.info.length))
        except Exception:
            pass
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        val = out.decode("utf-8", "ignore").strip()
        return int(round(float(val))) if val else 0
    except Exception:
        return 0


async def _download_cover_image(cover_url: str, dest_jpg: Path) -> Optional[Path]:
    if not cover_url or not cover_url.startswith(("http://", "https://")):
        return None
    try:
        resp = await _get_http().get(cover_url, timeout=6.0)
        if resp.status_code == 200 and 2048 <= len(resp.content) <= 4 * 1024 * 1024:
            dest_jpg.write_bytes(resp.content)
            return dest_jpg
    except Exception:
        pass
    return None


async def _tag_and_convert_mp3(
    src_path: Path,
    out_mp3: Path,
    title: str,
    artist: str,
    brand_tag: str,
    cover_path: Optional[Path] = None,
) -> bool:
    """پاک‌سازی کامل تگ‌های تبلیغاتی منبع و ثبت تگ‌های تمیز + کاور در یک مرحله ffmpeg."""
    is_mp3 = src_path.suffix.lower() == ".mp3"
    clean_title = (title or "Music").strip()[:120]
    clean_artist = (artist or brand_tag or DOWNLOADER_BOT_USERNAME).strip()[:120]
    clean_album = (brand_tag or DOWNLOADER_BOT_USERNAME).strip()[:120]

    meta_args = [
        "-map_metadata", "-1",
        "-id3v2_version", "3",
        "-metadata", f"title={clean_title}",
        "-metadata", f"artist={clean_artist}",
        "-metadata", f"album={clean_album}",
        "-metadata", f"comment={clean_album}",
    ]

    attempts: List[Tuple[bool, str]] = []
    if cover_path and cover_path.exists():
        if is_mp3:
            attempts.append((True, "copy"))
        attempts.append((True, "libmp3lame"))
    if is_mp3:
        attempts.append((False, "copy"))
    attempts.append((False, "libmp3lame"))

    for use_cover, codec in attempts:
        audio_args = ["-c:a", "copy"] if codec == "copy" else ["-c:a", "libmp3lame", "-b:a", "192k"]
        if use_cover and cover_path:
            cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-i", str(src_path), "-i", str(cover_path),
                "-map", "0:a:0", "-map", "1:v:0",
                *audio_args,
                "-c:v", "mjpeg",
                "-disposition:v:0", "attached_pic",
                *meta_args,
                str(out_mp3),
            ]
        else:
            cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-i", str(src_path),
                "-map", "0:a:0",
                *audio_args,
                *meta_args,
                str(out_mp3),
            ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            await asyncio.wait_for(proc.communicate(), timeout=45.0)
            if proc.returncode == 0 and out_mp3.exists() and out_mp3.stat().st_size >= MIN_MUSIC_BYTES:
                return True
        except Exception as exc:
            log.debug("ffmpeg tag attempt failed (%s/%s): %s", use_cover, codec, exc)
    return False


# =========================================================
# ۶. نقاط ورود اصلی (پشتیبانی کامل از آرشیو دوکلیدی و تلاش مجدد ۳ مرحله‌ای)
# =========================================================

async def resolve_and_download_music(
    artist: str = "",
    title: str = "",
    raw_query: str = "",
    lyrics_query: str = "",
    cover_url: str = "",
    shazam_key: str = "",
    bot_tag: str = "dl",
    brand_tag: str = "",
    retry_step: int = 0,
    excluded_urls: Optional[Set[str]] = None,
    bypass_cache: bool = False,
) -> MusicResult:
    """
    یافتن و آماده‌سازی فایل MP3 تگ‌گذاری‌شده:
    - در حالت عادی ابتدا آرشیو دائمی دوکلیدی (shazam_key + track_hash) و سپس کش file_id را چک می‌کند (<200ms).
    - در حالت retry با bypass_cache=True، کش را دور می‌زند و با حذف excluded_urls فایل جایگزین پیدا می‌کند.
    """
    clean_artist = _clean_text(artist)
    clean_title = _clean_text(title)
    clean_shz = str(shazam_key or "").strip()
    query_text = f"{clean_artist} {clean_title}".strip() or _clean_text(raw_query) or _clean_text(lyrics_query)
    excl = {_normalize_url_key(u) for u in (excluded_urls or set()) if u}

    if not query_text:
        return MusicResult(ok=False, error="عنوان یا کلیدواژه معتبری برای جستجوی موزیک مشخص نیست.")

    track_hash = compute_track_hash(clean_artist, clean_title or query_text)
    final_brand = (brand_tag or DOWNLOADER_BOT_USERNAME).strip()

    # لایه ۰: بررسی فوری آرشیو دائمی دوکلیدی + کش file_id (مگر در حالت رد کردن کش قبلی)
    if not bypass_cache:
        archive_hit = await redis_pool.lookup_music_archive(
            shazam_key=clean_shz, track_hash=track_hash
        )
        if archive_hit:
            arch_ref = f"archive:{archive_hit['channel_id']}:{archive_hit['message_id']}"
            if not _is_excluded(arch_ref, excl):
                return MusicResult(
                    ok=True,
                    artist=str(archive_hit.get("artist") or clean_artist),
                    title=str(archive_hit.get("title") or clean_title or query_text),
                    shazam_key=str(archive_hit.get("shazam_key") or clean_shz),
                    track_hash=track_hash,
                    duration=int(archive_hit.get("duration") or 0),
                    cover_url=str(archive_hit.get("cover_url") or cover_url),
                    source="music_archive",
                    source_url=arch_ref,
                    archive_channel_id=int(archive_hit["channel_id"]),
                    archive_message_id=int(archive_hit["message_id"]),
                )

        fid_hit = await redis_pool.get_music_file_cache(track_hash, bot_tag=bot_tag)
        if fid_hit and fid_hit.get("file_id"):
            fid_ref = f"fid:{bot_tag}:{track_hash}"
            if not _is_excluded(fid_ref, excl):
                return MusicResult(
                    ok=True,
                    artist=str(fid_hit.get("artist") or clean_artist),
                    title=str(fid_hit.get("title") or clean_title or query_text),
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    duration=int(fid_hit.get("duration") or 0),
                    cover_url=str(fid_hit.get("cover_url") or cover_url),
                    source="redis_file_cache",
                    source_url=fid_ref,
                    cached_file_id=str(fid_hit["file_id"]),
                )

    # تکمیل موازی کاور در صورت نیاز
    clean_artist, clean_title, cover_url, est_dur = await _enrich_cover_and_meta(
        clean_artist, clean_title, cover_url
    )
    if not clean_title:
        clean_title = query_text

    is_persian = bool(_PERSIAN_CHAR_RE.search(query_text))
    want_remix = bool(re.search(r"(?:remix|ریمیکس|dj\b)", query_text, re.IGNORECASE))
    tokens = set(re.findall(r"[\w\u0600-\u06ff]+", normalize_persian_text(query_text)))

    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_mus_", dir=str(temp_store.base_dir)))
    try:
        async with _heavy_semaphore:
            raw_audio: Optional[Path] = None
            source_used = ""
            source_url = ""
            extra_thumb = ""

            # لایه ۱: برای آهنگ‌های فارسی (یا در تلاش مجدد) اسکرپ موازی Serper
            if is_persian and SERPER_API_KEYS:
                serper_hit = await _download_via_serper_parallel(
                    query=query_text,
                    is_persian=True,
                    want_remix=want_remix,
                    out_path=tmp_dir / "serper.mp3",
                    excluded_urls=excl,
                )
                if serper_hit:
                    raw_audio, source_used, source_url = serper_hit

            # لایه ۲: SoundCloud (جستجوی فوق‌سریع extract_flat)
            if raw_audio is None:
                sc_hit = await asyncio.to_thread(
                    _ytdlp_flat_search_and_download_sync,
                    "scsearch6",
                    query_text,
                    tokens,
                    want_remix,
                    tmp_dir,
                    excl,
                )
                if sc_hit:
                    raw_audio, extra_thumb, source_url = sc_hit
                    source_used = "soundcloud"

            # لایه ۲.۵: برای آهنگ‌های غیرایرانی شانس Serper
            if raw_audio is None and not is_persian and SERPER_API_KEYS:
                serper_hit = await _download_via_serper_parallel(
                    query=query_text,
                    is_persian=False,
                    want_remix=want_remix,
                    out_path=tmp_dir / "serper_en.mp3",
                    excluded_urls=excl,
                )
                if serper_hit:
                    raw_audio, source_used, source_url = serper_hit

            # لایه ۳: YouTube Audio (جستجوی فوق‌سریع extract_flat)
            if raw_audio is None:
                yt_q = f"{query_text} audio" if retry_step == 0 else f"{query_text} original song"
                yt_hit = await asyncio.to_thread(
                    _ytdlp_flat_search_and_download_sync,
                    "ytsearch6",
                    yt_q,
                    tokens,
                    want_remix,
                    tmp_dir,
                    excl,
                )
                if yt_hit:
                    raw_audio, extra_thumb, source_url = yt_hit
                    source_used = "youtube_audio"

            if raw_audio is None or not raw_audio.exists():
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="فایل کامل و جایگزینی برای این موزیک در منابع پیدا نشد.",
                )

            final_cover_url = cover_url or extra_thumb
            cover_file = await _download_cover_image(final_cover_url, tmp_dir / "cover.jpg")

            fid, final_mp3_path = temp_store.allocate_path(".mp3")
            ok_tag = await _tag_and_convert_mp3(
                src_path=raw_audio,
                out_mp3=final_mp3_path,
                title=clean_title,
                artist=clean_artist,
                brand_tag=final_brand,
                cover_path=cover_file,
            )
            if not ok_tag or not final_mp3_path.exists():
                final_mp3_path.unlink(missing_ok=True)
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="تبدیل و تگ‌گذاری فایل صوتی ناموفق بود.",
                )

            if final_mp3_path.stat().st_size > MAX_MUSIC_BYTES:
                final_mp3_path.unlink(missing_ok=True)
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="حجم فایل صوتی بیش از سقف مجاز است.",
                )

            dur_final = await _probe_duration(final_mp3_path) or est_dur
            safe_fn = re.sub(r'[\\/:*?"<>|]+', "_", f"{clean_artist} - {clean_title}".strip(" -"))[:80]
            safe_fn = safe_fn.strip(" ._") or f"music_{fid}"

            rec = temp_store.register_file(
                path=final_mp3_path,
                media_type="audio",
                filename=f"{safe_fn}.mp3",
                mime_type="audio/mpeg",
                file_id=fid,
            )

            return MusicResult(
                ok=True,
                artist=clean_artist,
                title=clean_title,
                shazam_key=clean_shz,
                track_hash=track_hash,
                duration=dur_final,
                cover_url=final_cover_url,
                source=source_used,
                source_url=source_url,
                temp_file_id=rec.file_id,
                temp_url=rec.signed_url,
                local_path=str(rec.path),
                filename=rec.filename,
                size_bytes=rec.size_bytes,
            )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def download_from_recognized_track(
    recognized: RecognizedTrack,
    bot_tag: str = "dl",
    brand_tag: str = "",
    retry_step: int = 0,
    excluded_urls: Optional[Set[str]] = None,
) -> MusicResult:
    """دانلود یا بازیابی فوری آرشیوی برای خروجی موتور تشخیص موزیک."""
    if not recognized or not recognized.ok:
        return MusicResult(ok=False, error=(recognized.error if recognized else "موزیک شناسایی نشد."))

    bypass = bool(retry_step > 0 and recognized.same_as_excluded)
    return await resolve_and_download_music(
        artist=recognized.artist,
        title=recognized.title,
        lyrics_query=recognized.lyrics_query,
        cover_url=recognized.cover_url,
        shazam_key=recognized.shazam_key,
        bot_tag=bot_tag,
        brand_tag=brand_tag,
        retry_step=retry_step,
        excluded_urls=excluded_urls,
        bypass_cache=bypass,
    )


# نام مستعار جهت سازگاری کامل با Worker API
find_and_prepare_music = resolve_and_download_music
