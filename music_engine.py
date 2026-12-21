"""
موتور جستجو، دانلود، استانداردسازی و تگ‌گذاری کامل موزیک (MP3 زیر ۱۹ مگابایت)
برای هر دو ربات (ربات دانلودر عمومی و Worker API اختصاصی @AIOctabot).

لایه‌های جستجو و تحویل:
- لایه ۰ (آنی): بررسی کش file_id اختصاصی ربات درخواست‌کننده در استخر چنداکانتی Redis
- لایه ۱ (Serper + استخراج مستقیم MP3): ویژه آهنگ‌های فارسی و جستجوی متن شعر (Groq Lyrics) با چرخش کلیدها
- لایه ۲ (SoundCloud via yt-dlp): سریع، پایدار روی آی‌پی دیتاسنتر Railway و بدون محدودیت شدید یوتیوب
- لایه ۳ (YouTube Audio via yt-dlp): پشتیبان جامع برای آهنگ‌های بین‌المللی، ریمیکس‌ها و ترک‌های نایاب

ویژگی کلیدی برای صفر نگه داشتن ترافیک Railway اول:
- خروجی همیشه به فرمت MP3 استاندارد (ID3v2.3 + کاور + برندینگ) و زیر ۱۹ مگابایت تبدیل می‌شود
  تا از طریق لینک موقت امضاشده (Temp URL) توسط سرور تلگرام مستقیم از Railway دوم دریافت شود.
"""

from __future__ import annotations

import asyncio
import html
import logging
import re
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlparse

import aiofiles
import httpx
import yt_dlp
from mutagen.id3 import APIC, COMM, ID3, TALB, TIT2, TPE1
from mutagen.mp3 import MP3

from config import (
    BRAND_NAME,
    DOWNLOADER_BOT_USERNAME,
    DOWNLOAD_TIMEOUT_SECONDS,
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

log = logging.getLogger("octa.music_engine")


# =========================================================
# ۱. الگوها، تنظیمات سایت‌های موزیک و کلاینت HTTP اشتراکی
# =========================================================

_PERSIAN_CHAR_RE = re.compile(r"[\u0600-\u06ff]")
_MP3_URL_RE = re.compile(r"https?://[^\s\"'<>\\]+\.mp3(?:\?[^\s\"'<>\\]*)?", re.IGNORECASE)
_AUDIO_SRC_RE = re.compile(
    r"(?:href|src|data-src)\s*=\s*[\"']([^\"']+\.mp3(?:\?[^\"']*)?)[\"']",
    re.IGNORECASE,
)
_OG_IMAGE_RE = re.compile(
    r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE,
)

# اولویت سایت‌های معتبر موزیک فارسی که لینک مستقیم MP3 سالم و پرسرعت دارند
_TRUSTED_MUSIC_DOMAINS: Tuple[str, ...] = (
    "music-fa.com",
    "musics-fa.com",
    "upmusics.com",
    "nex1music.ir",
    "nex1music.com",
    "pop-music.ir",
    "rozmusic.com",
    "musicdel.ir",
    "tabahang.com",
    "sultanmusic.ir",
    "ahangify.com",
    "golsarmusic.ir",
    "sakhamusic.ir",
    "irsv.upmusics.com",
    "dls.music-fa.com",
)

# کلمات غیرمرتبط در لینک‌های MP3 که نباید به جای نسخه اصلی دانلود شوند
_BAD_MP3_MARKERS: Tuple[str, ...] = (
    "demo",
    "teaser",
    "preview",
    "ringtone",
    "sample",
    "snippet",
    "دمو",
    "تیزر",
    "پیش‌نمایش",
)

# حداکثر مدت مجاز فایل صوتی برای جلوگیری از دانلود پادکست‌ها و میکس‌های ۱ ساعته
_MAX_TRACK_DURATION_SEC = 720  # 12 دقیقه

_serper_key_idx = 0
_music_http: Optional[httpx.AsyncClient] = None
_music_loop_id: Optional[int] = None


def _get_music_http() -> httpx.AsyncClient:
    global _music_http, _music_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _music_http is None or _music_http.is_closed or _music_loop_id != loop_id:
        kwargs: Dict[str, Any] = {
            "http2": True,
            "timeout": httpx.Timeout(HTTP_TIMEOUT_SECONDS, connect=8.0),
            "limits": httpx.Limits(max_connections=30, max_keepalive_connections=10),
            "follow_redirects": True,
            "headers": {"User-Agent": DEFAULT_BROWSER_UA},
        }
        if EXTRACTOR_PROXY:
            kwargs["proxy"] = EXTRACTOR_PROXY
        _music_http = httpx.AsyncClient(**kwargs)
        _music_loop_id = loop_id
    return _music_http


async def close_music_engine() -> None:
    global _music_http, _music_loop_id
    if _music_http and not _music_http.is_closed:
        try:
            await _music_http.aclose()
        except Exception:
            pass
    _music_http = None
    _music_loop_id = None


# =========================================================
# ۲. مدل خروجی استاندارد دانلود موزیک
# =========================================================

@dataclass
class MusicDownloadResult:
    ok: bool
    track_hash: str = ""
    artist: str = ""
    title: str = ""
    duration: int = 0
    size_bytes: int = 0
    source: str = ""          # "redis_cache" | "serper_mp3" | "soundcloud" | "youtube"
    cached_file_id: str = ""  # در صورت وجود کش اختصاصی برای همان bot_tag
    temp_file_id: str = ""
    temp_url: str = ""        # لینک موقت امضاشده (تحویل توسط @AIOctabot با ترافیک صفر)
    local_path: str = ""      # مسیر دیسک محلی (برای آپلود مستقیم توسط ربات دانلودر در صورت نیاز)
    cover_url: str = ""
    filename: str = ""
    error: str = ""

    def display_name(self) -> str:
        if self.artist and self.title:
            return f"{self.artist} - {self.title}"
        return self.title or self.artist or "موزیک"

    def to_public_dict(self) -> Dict[str, Any]:
        """خروجی تمیز JSON برای پاسخ به @AIOctabot (بدون افشای مسیر دیسک سرور)."""
        return {
            "ok": self.ok,
            "track_hash": self.track_hash,
            "artist": self.artist,
            "title": self.title,
            "display_name": self.display_name(),
            "duration": self.duration,
            "size_bytes": self.size_bytes,
            "source": self.source,
            "cached_file_id": self.cached_file_id,
            "temp_file_id": self.temp_file_id,
            "temp_url": self.temp_url,
            "cover_url": self.cover_url,
            "filename": self.filename,
            "error": self.error,
        }


# =========================================================
# ۳. توابع کمکی پاک‌سازی نام فایل و جستجوی چرخشی Serper
# =========================================================

def _is_persian(text: str) -> bool:
    return bool(_PERSIAN_CHAR_RE.search(text or ""))


def _sanitize_filename(artist: str, title: str, brand_tag: str = "") -> str:
    base = f"{artist} - {title}".strip(" -") if (artist and title) else (title or artist or "track")
    base = re.sub(r'[\\/:*?"<>|\r\n]+', " ", base)
    base = re.sub(r"\s+", " ", base).strip()[:75]
    suffix = f" ({brand_tag.lstrip('@')})" if brand_tag else ""
    return f"{base}{suffix}.mp3"


def _parse_artist_title_from_query(raw_query: str) -> Tuple[str, str]:
    q = (raw_query or "").strip()
    for sep in (" - ", " – ", " — ", " | "):
        if sep in q:
            left, right = q.split(sep, 1)
            return left.strip(), right.strip()
    return "", q


def _clean_page_title_to_track(page_title: str) -> Tuple[str, str]:
    """استخراج نام خواننده و آهنگ از عنوان نتایج گوگل (برای حالت تشخیص شعر با Groq)."""
    t = html.unescape(page_title or "").strip()
    # حذف عبارت‌های تبلیغاتی سایت‌های موزیک
    t = re.sub(
        r"(دانلود آهنگ جدید|دانلود آهنگ|متن آهنگ|با کیفیت 320|کیفیت عالی|پخش آنلاین|"
        r"official\s+video|official\s+audio|lyrics|lyric\s+video|mp3|download)",
        " ",
        t,
        flags=re.IGNORECASE,
    )
    # حذف نام سایت پس از | یا - انتهایی
    t = re.split(r"\s*[|•»]\s*", t)[0]
    t = re.sub(r"\s+", " ", t).strip(" -–—:")
    if " به نام " in t:
        parts = t.split(" به نام ", 1)
        return parts[0].strip(), parts[1].strip()
    return _parse_artist_title_from_query(t)


async def _serper_search(query: str, num: int = 8) -> List[Dict[str, Any]]:
    """جستجوی گوگل از طریق Serper با چرخش خودکار کلیدهای تعریف‌شده در Railway."""
    global _serper_key_idx
    if not SERPER_API_KEYS or not query.strip():
        return []

    client = _get_music_http()
    total = len(SERPER_API_KEYS)

    for offset in range(total):
        key = SERPER_API_KEYS[(_serper_key_idx + offset) % total]
        try:
            resp = await client.post(
                "https://google.serper.dev/search",
                headers={
                    "X-API-KEY": key,
                    "Content-Type": "application/json",
                },
                json={
                    "q": query,
                    "num": num,
                    "hl": "fa" if _is_persian(query) else "en",
                },
                timeout=10.0,
            )
            if resp.status_code == 200:
                _serper_key_idx = (_serper_key_idx + offset + 1) % total
                data = resp.json()
                organic = data.get("organic")
                return organic if isinstance(organic, list) else []
            if resp.status_code in (400, 401, 402, 403, 429):
                log.warning("Serper key #%d returned HTTP %d — rotating", (_serper_key_idx + offset) % total, resp.status_code)
                continue
        except Exception as exc:
            log.debug("Serper request failed: %s", exc)
            continue

    return []


def _score_mp3_candidate(url: str) -> int:
    """امتیازدهی به لینک‌های MP3 پیدا شده (اولویت با نسخه کامل 320 و 128، رد کردن دمو)."""
    low = unquote(url).lower()
    score = 0
    if any(bad in low for bad in _BAD_MP3_MARKERS):
        return -100
    if "320" in low:
        score += 30
    elif "128" in low:
        score += 18
    if any(dom in low for dom in _TRUSTED_MUSIC_DOMAINS):
        score += 20
    return score


async def _scrape_mp3_from_webpage(page_url: str) -> Tuple[List[str], str]:
    """استخراج تمام لینک‌های مستقیم MP3 و عکس کاور از صفحه یک سایت موزیک."""
    client = _get_music_http()
    try:
        resp = await client.get(
            page_url,
            headers={"User-Agent": DEFAULT_BROWSER_UA, "Accept-Language": "fa-IR,fa;q=0.9,en;q=0.8"},
            timeout=10.0,
        )
        if resp.status_code != 200 or not resp.text:
            return [], ""
        body = resp.text

        # استخراج کاور آهنگ از og:image
        cover = ""
        m_img = _OG_IMAGE_RE.search(body)
        if m_img:
            cover = urljoin(page_url, html.unescape(m_img.group(1)))

        candidates: List[str] = []
        seen = set()

        for raw_match in _AUDIO_SRC_RE.findall(body) + _MP3_URL_RE.findall(body):
            full = urljoin(page_url, html.unescape(raw_match.strip()))
            if full.startswith(("http://", "https://")) and full not in seen:
                seen.add(full)
                candidates.append(full)

        candidates.sort(key=_score_mp3_candidate, reverse=True)
        good = [u for u in candidates if _score_mp3_candidate(u) > -50]
        return good[:4], cover
    except Exception as exc:
        log.debug("Scrape MP3 failed for %s: %s", page_url, exc)
        return [], ""


async def _stream_download_mp3(
    mp3_url: str,
    dest_path: Path,
    referer: str = "",
) -> bool:
    """دانلود استریمی مستقیم فایل MP3 با بررسی دقیق نوع محتوا (عدم پذیرش HTML) و سقف حجم."""
    client = _get_music_http()
    headers = {"User-Agent": DEFAULT_BROWSER_UA}
    if referer:
        headers["Referer"] = referer

    try:
        async with client.stream(
            "GET",
            mp3_url,
            headers=headers,
            follow_redirects=True,
            timeout=httpx.Timeout(DOWNLOAD_TIMEOUT_SECONDS, connect=10.0),
        ) as resp:
            if resp.status_code not in (200, 206):
                return False
            ct = (resp.headers.get("content-type") or "").lower()
            if "text/html" in ct or "application/json" in ct:
                return False

            cl = resp.headers.get("content-length")
            if cl and cl.isdigit() and int(cl) > (MAX_MUSIC_BYTES + 4 * 1024 * 1024):
                # خیلی بزرگ‌تر از سقف ۱۹ مگابایت است؛ صرف‌نظر کن
                return False

            written = 0
            max_raw = MAX_MUSIC_BYTES + 4 * 1024 * 1024  # اجازه کمی اضافه جهت فشرده‌سازی با ffmpeg
            async with aiofiles.open(dest_path, "wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=131072):
                    written += len(chunk)
                    if written > max_raw:
                        raise ValueError("AUDIO_TOO_LARGE")
                    await f.write(chunk)

            # حداقل ۵۰ کیلوبایت برای یک آهنگ واقعی
            if written < 50 * 1024:
                dest_path.unlink(missing_ok=True)
                return False

            # بررسی هدر باینری (جلوگیری از فایل‌های خطای HTML مخفی)
            head_bytes = dest_path.read_bytes()[:64].lstrip().lower()
            if head_bytes.startswith((b"<!doctype", b"<html", b"<?xml")):
                dest_path.unlink(missing_ok=True)
                return False

            return True
    except Exception as exc:
        dest_path.unlink(missing_ok=True)
        log.debug("MP3 stream download failed for %s: %s", mp3_url, exc)
        return False


# =========================================================
# ۴. لایه ۱: جستجو و دانلود MP3 مستقیم از طریق Serper
# =========================================================

async def _download_via_serper(
    query: str,
    work_dir: Path,
    is_lyrics: bool = False,
) -> Optional[Tuple[Path, str, str, str]]:
    """
    جستجو در گوگل با Serper و دانلود مستقیم MP3 (مناسب آهنگ‌های فارسی و متن شعر).
    خروجی: (mp3_path, cover_url, detected_artist, detected_title)
    """
    if not SERPER_API_KEYS:
        return None

    search_q = (
        f'دانلود آهنگ "{query}" mp3'
        if (is_lyrics and _is_persian(query))
        else (f"دانلود آهنگ {query} mp3" if _is_persian(query) else f"{query} mp3 download")
    )
    results = await _serper_search(search_q, num=8)
    if not results:
        return None

    # اولویت‌بندی سایت‌های معتبر موزیک فارسی
    def _page_rank(item: Dict[str, Any]) -> int:
        link = (item.get("link") or "").lower()
        if link.endswith(".mp3"):
            return 100
        if any(dom in link for dom in _TRUSTED_MUSIC_DOMAINS):
            return 50
        return 10

    ordered = sorted(results, key=_page_rank, reverse=True)

    for item in ordered[:6]:
        link = (item.get("link") or "").strip()
        if not link:
            continue

        page_artist, page_title = _clean_page_title_to_track(item.get("title") or "")

        # حالت الف: خود لینک نتیجه مستقیم فایل MP3 باشد
        if link.lower().split("?", 1)[0].endswith(".mp3") and _score_mp3_candidate(link) > -50:
            dest = work_dir / "serper_direct.mp3"
            if await _stream_download_mp3(link, dest):
                return dest, "", page_artist, page_title

        # حالت ب: اسکرپ لینک‌های MP3 داخل صفحه سایت موزیک
        mp3_links, cover_url = await _scrape_mp3_from_webpage(link)
        for mp3_url in mp3_links:
            dest = work_dir / "serper_scraped.mp3"
            if await _stream_download_mp3(mp3_url, dest, referer=link):
                return dest, cover_url, page_artist, page_title

    return None


# =========================================================
# ۵. لایه ۲ و ۳: جستجو و دانلود صوت از SoundCloud و YouTube با yt-dlp
# =========================================================

def _ytdlp_search_and_download_sync(
    search_prefix: str,
    query: str,
    work_dir: Path,
    use_yt_cookies: bool = False,
) -> Optional[Tuple[Path, Dict[str, Any]]]:
    """
    جستجو و دانلود بهترین فایل صوتی با yt-dlp (SoundCloud یا YouTube) و تبدیل خودکار به MP3.
    """
    opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "format": "bestaudio/best",
        "noplaylist": True,
        "socket_timeout": 15,
        "retries": 2,
        "geo_bypass": True,
        "http_headers": {"User-Agent": DEFAULT_BROWSER_UA},
        "outtmpl": str(work_dir / "track.%(ext)s"),
        "postprocessors": [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }
        ],
    }
    if EXTRACTOR_PROXY:
        opts["proxy"] = EXTRACTOR_PROXY
    if use_yt_cookies and YT_COOKIES_B64:
        cpath = _write_cookie_file("yt", YT_COOKIES_B64)
        if cpath:
            opts["cookiefile"] = cpath

    search_expr = f"{search_prefix}:{query}"
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            # ابتدا استخراج فهرست نتایج برای فیلتر کردن ویدیوهای خیلی طولانی/پادکست‌ها
            info = ydl.extract_info(search_expr, download=False)
            if not isinstance(info, dict):
                return None

            entries = [e for e in (info.get("entries") or []) if isinstance(e, dict)]
            if not entries:
                return None

            # فیلتر کردن زمان (بین ۲۰ ثانیه تا ۱۲ دقیقه) و رد کردن ویدیوهای غیرموسیقی
            chosen: Optional[Dict[str, Any]] = None
            for entry in entries:
                dur = int(float(entry.get("duration") or 0))
                if dur and (dur < 20 or dur > _MAX_TRACK_DURATION_SEC):
                    continue
                chosen = entry
                break
            chosen = chosen or entries[0]

            target_url = chosen.get("webpage_url") or chosen.get("url")
            if not target_url:
                return None

            # دانلود و تبدیل قطعی به MP3
            dl_info = ydl.extract_info(target_url, download=True)
            mp3_candidates = sorted(work_dir.glob("track*.mp3"))
            if not mp3_candidates:
                mp3_candidates = sorted(work_dir.glob("*.mp3"))
            if mp3_candidates and mp3_candidates[0].exists():
                return mp3_candidates[0], (dl_info if isinstance(dl_info, dict) else chosen)
    except Exception as exc:
        log.debug("yt-dlp %s failed for '%s': %s", search_prefix, query, exc)
    return None


async def _download_via_ytdlp_audio(
    query: str,
    work_dir: Path,
    source_kind: str,
) -> Optional[Tuple[Path, str, str, str]]:
    """
    source_kind: "soundcloud" یا "youtube"
    خروجی: (mp3_path, cover_url, artist, title)
    """
    prefix = "scsearch5" if source_kind == "soundcloud" else "ytsearch5"
    q_final = query if source_kind == "soundcloud" else f"{query} official audio"

    async with _heavy_semaphore:
        res = await asyncio.to_thread(
            _ytdlp_search_and_download_sync,
            prefix,
            q_final,
            work_dir,
            source_kind == "youtube",
        )
    if not res:
        return None

    mp3_path, meta = res
    cover_url = str(meta.get("thumbnail") or "")
    artist = str(meta.get("artist") or meta.get("uploader") or meta.get("channel") or "").strip()
    title = str(meta.get("track") or meta.get("title") or "").strip()
    # پاک‌سازی پسوندهای تکراری عنوان در یوتیوب
    title = re.sub(
        r"\s*[\(\[](?:official\s*(?:music\s*)?video|official\s*audio|lyrics?|hd|4k)[\)\]]",
        "",
        title,
        flags=re.IGNORECASE,
    ).strip()
    return mp3_path, cover_url, artist, title


# =========================================================
# ۶. استانداردسازی حجم (<19MB) و ثبت تگ‌های ID3v2.3 + کاور با mutagen
# =========================================================

async def _ensure_valid_mp3_under_limit(src_path: Path, work_dir: Path) -> Tuple[Optional[Path], int]:
    """
    تضمین اینکه فایل یک MP3 سالم و کمتر از MAX_MUSIC_BYTES (۱۹ مگابایت) است.
    در صورت بزرگ بودن یا ناسازگاری فرمت، با ffmpeg مجدداً به MP3 سبک فشرده می‌شود.
    """
    duration_sec = 0
    is_valid_mp3 = False

    try:
        audio = MP3(str(src_path))
        duration_sec = int(round(audio.info.length or 0))
        is_valid_mp3 = True
    except Exception:
        is_valid_mp3 = False

    size_now = src_path.stat().st_size if src_path.exists() else 0

    if is_valid_mp3 and 0 < size_now <= MAX_MUSIC_BYTES:
        return src_path, duration_sec

    # فشرده‌سازی با بیت‌ریت محاسبه‌شده تا فایل حتماً زیر ۱۸.۵ مگابایت بماند
    target_bitrate = "128k"
    if duration_sec > 0:
        max_kbps = int(((MAX_MUSIC_BYTES - 512 * 1024) * 8) / (duration_sec * 1000))
        if max_kbps < 128:
            target_bitrate = f"{max(64, max_kbps)}k"

    reencoded = work_dir / "normalized.mp3"
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-i", str(src_path),
        "-vn",
        "-ar", "44100",
        "-ac", "2",
        "-b:a", target_bitrate,
        "-f", "mp3",
        str(reencoded),
    ]
    try:
        async with _heavy_semaphore:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            await asyncio.wait_for(proc.communicate(), timeout=45.0)
        if proc.returncode == 0 and reencoded.exists() and reencoded.stat().st_size <= MAX_MUSIC_BYTES:
            try:
                audio2 = MP3(str(reencoded))
                duration_sec = int(round(audio2.info.length or duration_sec))
            except Exception:
                pass
            return reencoded, duration_sec
    except Exception as exc:
        log.warning("ffmpeg MP3 normalize failed: %s", exc)

    return None, 0


async def _fetch_cover_bytes(cover_url: str) -> Tuple[Optional[bytes], str]:
    if not cover_url or not cover_url.startswith(("http://", "https://")):
        return None, ""
    try:
        resp = await _get_music_http().get(cover_url, timeout=8.0)
        if resp.status_code != 200 or not resp.content:
            return None, ""
        # سقف ۲ مگابایت برای کاور جهت جلوگیری از سنگین شدن MP3
        if len(resp.content) > 2 * 1024 * 1024:
            return None, ""
        ct = (resp.headers.get("content-type") or "image/jpeg").split(";", 1)[0].strip().lower()
        if ct not in ("image/jpeg", "image/png", "image/jpg"):
            ct = "image/jpeg"
        return resp.content, ("image/jpeg" if ct == "image/jpg" else ct)
    except Exception:
        return None, ""


def _apply_id3_tags_sync(
    mp3_path: Path,
    artist: str,
    title: str,
    brand_tag: str,
    cover_bytes: Optional[bytes],
    cover_mime: str,
) -> None:
    """نوشتن تگ‌های UTF-8 استاندارد ID3v2.3 (نام آهنگ، خواننده، آلبوم برند و کاور)."""
    try:
        audio = MP3(str(mp3_path))
        if audio.tags is None:
            audio.add_tags()
        tags: ID3 = audio.tags

        # پاک کردن تگ‌های تبلیغاتی سایت‌های منبع قبل از نوشتن تگ‌های تمیز خودمان
        tags.delall("COMM")
        tags.delall("WOAR")
        tags.delall("WXXX")

        if title:
            tags.delall("TIT2")
            tags.add(TIT2(encoding=3, text=title))
        if artist:
            tags.delall("TPE1")
            tags.add(TPE1(encoding=3, text=artist))

        album_label = f"{BRAND_NAME} | {brand_tag}" if brand_tag else BRAND_NAME
        tags.delall("TALB")
        tags.add(TALB(encoding=3, text=album_label))
        tags.add(COMM(encoding=3, lang="eng", desc="", text=f"Downloaded by {brand_tag or BRAND_NAME}"))

        if cover_bytes:
            tags.delall("APIC")
            tags.add(
                APIC(
                    encoding=3,
                    mime=cover_mime or "image/jpeg",
                    type=3,  # Front Cover
                    desc="Cover",
                    data=cover_bytes,
                )
            )

        tags.save(str(mp3_path), v2_version=3)
    except Exception as exc:
        log.debug("ID3 tagging skipped due to error: %s", exc)


# =========================================================
# ۷. نقطه ورود اصلی: جستجو، دانلود، تگ‌گذاری و ثبت لینک موقت
# =========================================================

async def resolve_and_download_music(
    artist: str = "",
    title: str = "",
    raw_query: str = "",
    lyrics_query: str = "",
    cover_url: str = "",
    bot_tag: str = "dl",
    brand_tag: str = "",
) -> MusicDownloadResult:
    """
    جستجو و آماده‌سازی کامل فایل MP3 (زیر ۱۹ مگابایت) همراه با لینک موقت امضاشده.

    پارامترها:
    - bot_tag: برچسب ربات درخواست‌کننده ("dl" برای دانلودر، "main" برای @AIOctabot)
               جهت بررسی کش file_id اختصاصی همان ربات در Redis.
    - brand_tag: آیدی ربات جهت درج در تگ ID3 و نام فایل (مثلاً @AIOctabot یا @OctaDLBot).
    """
    clean_artist = (artist or "").strip()
    clean_title = (title or "").strip()
    active_brand = (brand_tag or DOWNLOADER_BOT_USERNAME).strip()

    if not clean_title and raw_query:
        clean_artist, clean_title = _parse_artist_title_from_query(raw_query)

    # حالت خاص: اگر فقط یک خط شعر از Groq Whisper داشتیم و نام آهنگ مشخص نبود
    is_lyrics_mode = False
    if not clean_title and lyrics_query:
        is_lyrics_mode = True
        search_query = lyrics_query.strip()
        # تلاش سریع برای پیدا کردن عنوان اصلی آهنگ از روی متن شعر با Serper
        if SERPER_API_KEYS:
            lyric_hits = await _serper_search(
                f'متن آهنگ "{search_query}"' if _is_persian(search_query) else f'"{search_query}" lyrics',
                num=4,
            )
            if lyric_hits:
                la, lt = _clean_page_title_to_track(lyric_hits[0].get("title") or "")
                if lt:
                    clean_artist, clean_title = la, lt
                    is_lyrics_mode = False
    else:
        search_query = f"{clean_artist} {clean_title}".strip() or raw_query.strip()

    if not search_query:
        return MusicDownloadResult(ok=False, error="عنوانی برای جستجوی موزیک مشخص نشده است.")

    # محاسبه هش یکتای آهنگ و بررسی لایه ۰ (کش Redis اختصاصی همان ربات)
    track_hash = compute_track_hash(clean_artist, clean_title or search_query)

    cached_fid = await redis_pool.get_music_file_cache(track_hash, bot_tag=bot_tag)
    if cached_fid and cached_fid.get("file_id"):
        return MusicDownloadResult(
            ok=True,
            track_hash=track_hash,
            artist=str(cached_fid.get("artist") or clean_artist),
            title=str(cached_fid.get("title") or clean_title or search_query),
            duration=int(cached_fid.get("duration") or 0),
            size_bytes=int(cached_fid.get("size_bytes") or 0),
            source="redis_cache",
            cached_file_id=str(cached_fid["file_id"]),
            cover_url=str(cached_fid.get("cover_url") or cover_url),
            filename=_sanitize_filename(
                str(cached_fid.get("artist") or clean_artist),
                str(cached_fid.get("title") or clean_title or search_query),
                active_brand,
            ),
        )

    # تکمیل کاور یا متادیتا از کش مشترک (در صورت وجود)
    shared_meta = await redis_pool.get_music_meta(track_hash)
    if shared_meta:
        cover_url = cover_url or str(shared_meta.get("cover_url") or "")
        clean_artist = clean_artist or str(shared_meta.get("artist") or "")
        clean_title = clean_title or str(shared_meta.get("title") or "")

    # ایجاد پوشه کاری موقت برای عملیات دانلود و تبدیل
    work_dir = Path(tempfile.mkdtemp(prefix="octa_mus_", dir=str(temp_store.base_dir)))
    try:
        downloaded_path: Optional[Path] = None
        found_source = ""
        found_cover = cover_url

        # لایه ۱: Serper + دانلود مستقیم MP3 (به‌خصوص برای موزیک‌های فارسی و متن شعر)
        if SERPER_API_KEYS and (_is_persian(search_query) or is_lyrics_mode):
            serper_res = await _download_via_serper(search_query, work_dir, is_lyrics=is_lyrics_mode)
            if serper_res:
                downloaded_path, s_cover, s_artist, s_title = serper_res
                found_source = "serper_mp3"
                found_cover = found_cover or s_cover
                clean_artist = clean_artist or s_artist
                clean_title = clean_title or s_title

        # لایه ۲: SoundCloud (سریع، پایدار روی آی‌پی Railway و دارای کیفیت عالی)
        if not downloaded_path:
            sc_res = await _download_via_ytdlp_audio(search_query, work_dir, source_kind="soundcloud")
            if sc_res:
                downloaded_path, sc_cover, sc_artist, sc_title = sc_res
                found_source = "soundcloud"
                found_cover = found_cover or sc_cover
                clean_artist = clean_artist or sc_artist
                clean_title = clean_title or sc_title

        # لایه ۳: Serper برای آهنگ‌های انگلیسی (در صورتی که SoundCloud پیدا نکرد)
        if not downloaded_path and SERPER_API_KEYS and not _is_persian(search_query):
            serper_res = await _download_via_serper(search_query, work_dir, is_lyrics=False)
            if serper_res:
                downloaded_path, s_cover, s_artist, s_title = serper_res
                found_source = "serper_mp3"
                found_cover = found_cover or s_cover
                clean_artist = clean_artist or s_artist
                clean_title = clean_title or s_title

        # لایه ۴: YouTube Audio (پشتیبان نهایی جامع)
        if not downloaded_path:
            yt_res = await _download_via_ytdlp_audio(search_query, work_dir, source_kind="youtube")
            if yt_res:
                downloaded_path, yt_cover, yt_artist, yt_title = yt_res
                found_source = "youtube"
                found_cover = found_cover or yt_cover
                clean_artist = clean_artist or yt_artist
                clean_title = clean_title or yt_title

        if not downloaded_path or not downloaded_path.exists():
            return MusicDownloadResult(
                ok=False,
                track_hash=track_hash,
                artist=clean_artist,
                title=clean_title or search_query,
                error="فایل کامل این موزیک در منابع آنلاین پیدا نشد.",
            )

        # استانداردسازی فرمت MP3 و تضمین حجم زیر ۱۹ مگابایت (سقف HTTP URL تلگرام)
        final_mp3, duration_sec = await _ensure_valid_mp3_under_limit(downloaded_path, work_dir)
        if not final_mp3 or not final_mp3.exists():
            return MusicDownloadResult(
                ok=False,
                track_hash=track_hash,
                artist=clean_artist,
                title=clean_title or search_query,
                error="حجم یا فرمت فایل صوتی قابل پردازش نبود.",
            )

        # دانلود کاور و اعمال تگ‌های ID3v2.3 با برندینگ اختصاصی ربات درخواست‌کننده
        cover_bytes, cover_mime = await _fetch_cover_bytes(found_cover)
        final_title = clean_title or search_query
        await asyncio.to_thread(
            _apply_id3_tags_sync,
            final_mp3,
            clean_artist,
            final_title,
            active_brand,
            cover_bytes,
            cover_mime,
        )

        # به‌روزرسانی هش نهایی در صورت کامل‌تر شدن نام خواننده و آهنگ
        final_hash = compute_track_hash(clean_artist, final_title)
        safe_filename = _sanitize_filename(clean_artist, final_title, active_brand)

        # ثبت در TempMediaStore جهت تولید لینک موقت امضاشده (ترافیک صفر روی Railway اول)
        rec = temp_store.register_file(
            path=final_mp3,
            media_type="audio",
            filename=safe_filename,
            mime_type="audio/mpeg",
        )

        # ذخیره متادیتای مشترک آهنگ در استخر چنداکانتی Redis
        await redis_pool.save_music_meta(
            final_hash,
            {
                "artist": clean_artist,
                "title": final_title,
                "duration": duration_sec,
                "cover_url": found_cover,
                "source": found_source,
            },
        )

        return MusicDownloadResult(
            ok=True,
            track_hash=final_hash,
            artist=clean_artist,
            title=final_title,
            duration=duration_sec,
            size_bytes=rec.size_bytes,
            source=found_source,
            temp_file_id=rec.file_id,
            temp_url=rec.signed_url,
            local_path=str(rec.path),
            cover_url=found_cover,
            filename=safe_filename,
        )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


async def download_from_recognized_track(
    recognized: RecognizedTrack,
    bot_tag: str = "dl",
    brand_tag: str = "",
) -> MusicDownloadResult:
    """پل مستقیم بین خروجی تشخیص موزیک (downloader.py) و موتور دانلود MP3."""
    if not recognized.ok:
        return MusicDownloadResult(
            ok=False,
            error=recognized.error or "موزیکی برای دانلود شناسایی نشد.",
        )
    return await resolve_and_download_music(
        artist=recognized.artist,
        title=recognized.title,
        lyrics_query=recognized.lyrics_query,
        cover_url=recognized.cover_url,
        bot_tag=bot_tag,
        brand_tag=brand_tag,
    )
