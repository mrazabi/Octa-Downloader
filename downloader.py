"""
موتور مرکزی استخراج، دانلود چندلایه، مدیریت لینک‌های موقت امضاشده و تشخیص موزیک (On-Demand).

نسخه کامل نهایی (معماری درخواستی هوشمند + پشتیبانی کامل Deno/EJS و DASH برای یوتیوب):
1. اولویت پست‌های /p/: ig_embed (contextJSON) ← ig_page_sjs ← ig_mirror (eeinstagram اول) ← ig_graphql
2. اولویت ریلزهای /reel/: ig_embed ← ig_mirror (kkinstagram اول) ← ig_page_sjs ← ig_graphql
3. استخراج کامل متادیتای رسمی موزیک از هر سه ساختار JSON اینستاگرام + مدت‌زمان دقیق ویدیو
4. تعیین هوشمند حالت دکمه موزیک (official / detect / none) بر اساس متادیتا و آستانه ۹۰ ثانیه
5. پشتیبانی کامل yt-dlp از Deno/EJS، چرخش پروفایل‌های یوتیوب و ادغام خودکار استریم‌های DASH با ffmpeg
6. سنجش حجم بدون دانلود (HEAD / Range) برای شرط 20MB ویدیو و 5MB عکس
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import html
import json
import logging
import mimetypes
import re
import shutil
import tempfile
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import aiofiles
import httpx
import yt_dlp

from config import (
    ACRCLOUD_ACCESS_KEY,
    ACRCLOUD_ACCESS_SECRET,
    ACRCLOUD_HOST,
    COBALT_API_URLS,
    DOWNLOAD_TIMEOUT_SECONDS,
    EXTRACTOR_PROXY,
    GROQ_API_KEYS,
    HTTP_TIMEOUT_SECONDS,
    IG_COOKIES_B64,
    MAX_CONCURRENT_HEAVY_JOBS,
    MAX_SLIDES_PER_POST,
    MAX_UPLOAD_PHOTO_BYTES,
    MAX_UPLOAD_VIDEO_BYTES,
    PUBLIC_BASE_URL,
    TELEGRAM_URL_PHOTO_MAX_BYTES,
    TELEGRAM_URL_VIDEO_MAX_BYTES,
    TEMP_MEDIA_DIR,
    TEMP_URL_SIGNING_KEY,
    TEMP_URL_TTL_SECONDS,
    YT_COOKIES_B64,
)
from redis_pool import compute_url_hash, normalize_social_url, redis_pool

log = logging.getLogger("octa.downloader")


# =========================================================
# ۱. الگوهای تشخیص لینک، تنظیمات شبکه و آستانه هوشمند موزیک
# =========================================================

# سقف مدت‌زمان (ثانیه) برای نمایش دکمه «تشخیص موزیک» روی ویدیوهای Original Audio
SMART_MUSIC_MAX_DURATION_SEC = 90

SOCIAL_URL_RE = re.compile(
    r"(https?://(?:www\.|m\.|mobile\.|vt\.|vm\.|d\.)?"
    r"(?:instagram\.com|instagr\.am|ddinstagram\.com|kkinstagram\.com|vxinstagram\.com|"
    r"eeinstagram\.com|zzinstagram\.com|"
    r"tiktok\.com|youtube\.com|youtu\.be|x\.com|twitter\.com|fxtwitter\.com|vxtwitter\.com|"
    r"pin\.it|pinterest\.com|aparat\.com|reddit\.com|redd\.it|facebook\.com|fb\.watch|"
    r"threads\.net|threads\.com|soundcloud\.com|vimeo\.com|dailymotion\.com|twitch\.tv)"
    r"[^\s<>\"'\)\]]+)",
    re.IGNORECASE,
)

IG_SHORTCODE_RE = re.compile(
    r"instagram\.com/(?:[^/]+/)?(?:p|reel|reels|tv)/([A-Za-z0-9_-]{5,})",
    re.IGNORECASE,
)

X_STATUS_RE = re.compile(
    r"(?:x|twitter)\.com/([^/]+)/status/(\d+)",
    re.IGNORECASE,
)

DEFAULT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/132.0.0.0 Safari/537.36"
)

TELEGRAM_BOT_UA = "TelegramBot (like TwitterBot)"

TELEGRAM_FRIENDLY_HOSTS = (
    "fbcdn.net",
    "cdninstagram.com",
    "twimg.com",
    "pinimg.com",
    "redd.it",
    "redditmedia.com",
    "aparat.com",
    "cdn.aparat.com",
    "vxinstagram.com",
    "kkinstagram.com",
    "eeinstagram.com",
)

TELEGRAM_UNFRIENDLY_HOSTS = (
    "googlevideo.com",
    "tiktokcdn.com",
    "tiktokv.com",
    "byteoversea.com",
    "ibytedtos.com",
    "muscdn.com",
)

IG_WEB_APP_ID = "936619743392459"
IG_GRAPHQL_DOC_IDS = (
    "8845758582119845",
    "10015901848480474",
    "24368985919464652",
)

_AUTHORITATIVE_IG_EMBED_LAYERS = frozenset(
    {"ig_embed_context_json", "ig_embed_gql_data", "ig_embed_shortcode_media"}
)


def _is_original_audio_label(title: str) -> bool:
    """تشخیص برچسب‌های صدای اصلی/اورجینال که به معنی نبود موزیک رسمی در متادیتا هستند."""
    low = (title or "").strip().lower()
    if not low:
        return True
    return any(
        marker in low
        for marker in (
            "original audio",
            "original sound",
            "صدای اصلی",
            "صوت اصلی",
        )
    )


def determine_music_button_mode(
    has_video: bool, music_title: str, max_video_duration: int
) -> str:
    """
    تصمیم‌گیری هوشمند ۳حالته با مصرف صفر:
    - "official": موزیک رسمی در متادیتای پلتفرم ثبت شده (نمایش «🎵 دانلود موزیک»)
    - "detect": ویدیوی Original Audio کوتاه (≤۹۰ ثانیه یا مدت نامشخص) (نمایش «🎵 تشخیص موزیک»)
    - "none": ویدیوی طولانی بالای ۹۰ ثانیه (مصاحبه/پادکست) یا پست بدون ویدیو و موزیک (مخفی)
    """
    if (music_title or "").strip() and not _is_original_audio_label(music_title):
        return "official"
    if not has_video:
        return "none"
    if max_video_duration > SMART_MUSIC_MAX_DURATION_SEC:
        return "none"
    return "detect"


def _compute_max_video_duration(slides: List["MediaSlide"]) -> int:
    durations = [
        int(s.duration or 0)
        for s in slides
        if s.media_type == "video" and int(s.duration or 0) > 0
    ]
    return max(durations) if durations else 0


# =========================================================
# ۲. مدل‌های داده (ساختار اسلاید، خروجی استخراج و موزیک)
# =========================================================

@dataclass
class MediaSlide:
    index: int
    media_type: str  # "video" یا "photo"
    direct_url: str
    size_bytes: int = 0
    width: int = 0
    height: int = 0
    duration: int = 0
    thumb_url: str = ""
    headers: Dict[str, str] = field(default_factory=dict)
    telegram_direct_safe: bool = False
    needs_bridge: bool = False
    too_large: bool = False
    temp_file_id: str = ""
    temp_url: str = ""
    local_path: str = ""

    def to_public_dict(self) -> Dict[str, Any]:
        return {
            "index": self.index,
            "media_type": self.media_type,
            "direct_url": self.direct_url,
            "size_bytes": self.size_bytes,
            "width": self.width,
            "height": self.height,
            "duration": self.duration,
            "thumb_url": self.thumb_url,
            "telegram_direct_safe": self.telegram_direct_safe,
            "needs_bridge": self.needs_bridge,
            "too_large": self.too_large,
            "temp_file_id": self.temp_file_id,
            "temp_url": self.temp_url,
        }


@dataclass
class ExtractionResult:
    ok: bool
    url: str
    canonical_url: str
    url_hash: str
    platform: str
    source_layer: str = ""
    slides: List[MediaSlide] = field(default_factory=list)
    caption: str = ""
    author: str = ""
    music_artist: str = ""
    music_title: str = ""
    has_video: bool = False
    has_music: bool = False
    max_video_duration: int = 0
    music_button_mode: str = "none"  # "official" | "detect" | "none"
    is_slideshow: bool = False
    error: str = ""
    tried_layers: List[str] = field(default_factory=list)

    def to_public_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "url": self.url,
            "canonical_url": self.canonical_url,
            "url_hash": self.url_hash,
            "platform": self.platform,
            "source_layer": self.source_layer,
            "slides": [s.to_public_dict() for s in self.slides],
            "caption": self.caption,
            "author": self.author,
            "music_artist": self.music_artist,
            "music_title": self.music_title,
            "has_video": self.has_video,
            "has_music": self.has_music,
            "max_video_duration": self.max_video_duration,
            "music_button_mode": self.music_button_mode,
            "is_slideshow": self.is_slideshow,
            "error": self.error,
            "tried_layers": self.tried_layers,
        }


@dataclass
class RecognizedTrack:
    ok: bool
    artist: str = ""
    title: str = ""
    source: str = ""
    lyrics_query: str = ""
    cover_url: str = ""
    shazam_url: str = ""
    error: str = ""

    def display_name(self) -> str:
        if self.artist and self.title:
            return f"{self.artist} - {self.title}"
        return self.title or self.artist or self.lyrics_query

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# =========================================================
# ۳. مدیریت فایل‌های موقت و لینک‌های امضاشده (HMAC Temp URL)
# =========================================================

@dataclass
class TempFileRecord:
    file_id: str
    path: Path
    media_type: str
    filename: str
    mime_type: str
    size_bytes: int
    expires_at: float
    signed_url: str


class TempMediaStore:
    def __init__(self, base_dir: str, signing_key: str, default_ttl: int) -> None:
        self._dir = Path(base_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._key = signing_key.encode("utf-8")
        self._default_ttl = max(60, default_ttl)
        self._records: Dict[str, TempFileRecord] = {}

    @property
    def base_dir(self) -> Path:
        self._dir.mkdir(parents=True, exist_ok=True)
        return self._dir

    def _sign(self, file_id: str, exp: int) -> str:
        msg = f"{file_id}:{exp}".encode("utf-8")
        return hmac.new(self._key, msg, hashlib.sha256).hexdigest()[:32]

    def build_signed_url(self, file_id: str, ext: str, exp: int) -> str:
        if not PUBLIC_BASE_URL:
            return ""
        sig = self._sign(file_id, exp)
        clean_ext = ext.lstrip(".") or "bin"
        return f"{PUBLIC_BASE_URL}/temp/{file_id}.{clean_ext}?exp={exp}&sig={sig}"

    def allocate_path(self, ext: str = ".mp4") -> Tuple[str, Path]:
        self._dir.mkdir(parents=True, exist_ok=True)
        file_id = uuid.uuid4().hex[:20]
        clean_ext = ext if ext.startswith(".") else f".{ext}"
        return file_id, self._dir / f"{file_id}{clean_ext}"

    def register_file(
        self,
        path: Path,
        media_type: str,
        filename: Optional[str] = None,
        mime_type: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
        file_id: Optional[str] = None,
    ) -> TempFileRecord:
        fid = file_id or uuid.uuid4().hex[:20]
        ext = path.suffix.lower() or (
            ".mp4" if media_type == "video" else (".mp3" if media_type == "audio" else ".jpg")
        )

        target_path = self.base_dir / f"{fid}{ext}"
        if path.resolve() != target_path.resolve():
            shutil.move(str(path), str(target_path))

        size_bytes = target_path.stat().st_size if target_path.exists() else 0
        guessed_mime = (
            mime_type or mimetypes.guess_type(target_path.name)[0] or "application/octet-stream"
        )
        safe_name = filename or f"octa_{fid}{ext}"

        ttl = max(60, ttl_seconds or self._default_ttl)
        exp = int(time.time()) + ttl
        signed_url = self.build_signed_url(fid, ext, exp)

        rec = TempFileRecord(
            file_id=fid,
            path=target_path,
            media_type=media_type,
            filename=safe_name,
            mime_type=guessed_mime,
            size_bytes=size_bytes,
            expires_at=float(exp),
            signed_url=signed_url,
        )
        self._records[fid] = rec
        return rec

    def verify_and_get(self, raw_file_id: str, exp: int, sig: str) -> Optional[TempFileRecord]:
        file_id = raw_file_id.split(".", 1)[0].strip()
        if not file_id or not sig:
            return None
        if int(time.time()) > int(exp):
            self.delete_file(file_id)
            return None
        expected = self._sign(file_id, int(exp))
        if not hmac.compare_digest(expected, sig.strip()):
            return None
        rec = self._records.get(file_id)
        if not rec or not rec.path.exists():
            self._records.pop(file_id, None)
            return None
        return rec

    def get_record(self, file_id: str) -> Optional[TempFileRecord]:
        rec = self._records.get(file_id)
        if rec and rec.path.exists():
            return rec
        return None

    def delete_file(self, file_id: str) -> None:
        rec = self._records.pop(file_id, None)
        if rec and rec.path.exists():
            try:
                rec.path.unlink(missing_ok=True)
            except Exception:
                pass

    def cleanup_expired(self) -> int:
        now = time.time()
        removed = 0
        for fid in list(self._records.keys()):
            rec = self._records.get(fid)
            if not rec or now >= rec.expires_at or not rec.path.exists():
                self.delete_file(fid)
                removed += 1

        stale_cutoff = now - (self._default_ttl * 2)
        if self._dir.exists():
            for p in self._dir.iterdir():
                if not p.is_file():
                    continue
                if p.stem in self._records or p.name.startswith("cookies_"):
                    continue
                try:
                    if p.stat().st_mtime < stale_cutoff:
                        p.unlink(missing_ok=True)
                        removed += 1
                except Exception:
                    pass
        return removed

    def stats(self) -> Dict[str, Any]:
        total_bytes = sum(r.size_bytes for r in self._records.values() if r.path.exists())
        return {
            "active_files": len(self._records),
            "total_mb": round(total_bytes / (1024 * 1024), 2),
        }


temp_store = TempMediaStore(
    base_dir=TEMP_MEDIA_DIR,
    signing_key=TEMP_URL_SIGNING_KEY,
    default_ttl=TEMP_URL_TTL_SECONDS,
)


# =========================================================
# ۴. توابع کمکی تشخیص لینک، پلتفرم، کوکی و مدیریت هم‌زمانی
# =========================================================

_heavy_semaphore = asyncio.Semaphore(MAX_CONCURRENT_HEAVY_JOBS)
_http_client: Optional[httpx.AsyncClient] = None
_http_loop_id: Optional[int] = None
_groq_key_index = 0


def _get_http_client() -> httpx.AsyncClient:
    global _http_client, _http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _http_client is None or _http_client.is_closed or _http_loop_id != loop_id:
        client_kwargs: Dict[str, Any] = {
            "http2": True,
            "timeout": httpx.Timeout(HTTP_TIMEOUT_SECONDS, connect=8.0),
            "limits": httpx.Limits(max_connections=40, max_keepalive_connections=15),
            "follow_redirects": True,
            "headers": {"User-Agent": DEFAULT_BROWSER_UA},
        }
        if EXTRACTOR_PROXY:
            client_kwargs["proxy"] = EXTRACTOR_PROXY
        _http_client = httpx.AsyncClient(**client_kwargs)
        _http_loop_id = loop_id
    return _http_client


async def close_downloader() -> None:
    global _http_client, _http_loop_id
    if _http_client and not _http_client.is_closed:
        try:
            await _http_client.aclose()
        except Exception:
            pass
    _http_client = None
    _http_loop_id = None


def extract_social_url(text: str) -> Optional[str]:
    if not text:
        return None
    m = SOCIAL_URL_RE.search(text)
    if not m:
        return None
    return m.group(1).rstrip(".,;:!?\"'»)]}")


def detect_platform(url: str) -> str:
    host = (urlparse(url).hostname or "").lower()
    if any(k in host for k in ("instagram", "instagr.am")):
        return "instagram"
    if "tiktok" in host:
        return "tiktok"
    if any(k in host for k in ("youtube", "youtu.be")):
        return "youtube"
    if any(k in host for k in ("x.com", "twitter", "fxtwitter", "vxtwitter")):
        return "x"
    if any(k in host for k in ("pinterest", "pin.it")):
        return "pinterest"
    if "aparat" in host:
        return "aparat"
    if any(k in host for k in ("reddit", "redd.it")):
        return "reddit"
    if any(k in host for k in ("facebook", "fb.watch")):
        return "facebook"
    if "threads." in host:
        return "threads"
    if "soundcloud" in host:
        return "soundcloud"
    return "social"


def _write_cookie_file(name: str, b64_content: str) -> Optional[str]:
    if not b64_content:
        return None
    target = temp_store.base_dir / f"cookies_{name}.txt"
    if target.exists() and target.stat().st_size > 20:
        return str(target)
    try:
        raw = base64.b64decode(b64_content.strip())
        target.write_bytes(raw)
        return str(target)
    except Exception as exc:
        log.warning("Invalid Base64 cookie for %s: %s", name, exc)
        return None


def _clean_caption(text: str) -> str:
    if not text:
        return ""
    cleaned = html.unescape(text).replace("\r\n", "\n").strip()
    low = cleaned.lower()
    if low in {
        "instagram",
        "view on instagram",
        "watch on instagram",
        "vxinstagram",
        "kkinstagram",
    }:
        return ""
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned[:3800]


def _is_telegram_friendly_url(url: str, headers: Dict[str, str]) -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return False
    lower_headers = {k.lower() for k in (headers or {}).keys()}
    if "cookie" in lower_headers or "authorization" in lower_headers:
        return False

    host = (urlparse(url).hostname or "").lower()
    if any(bad in host for bad in TELEGRAM_UNFRIENDLY_HOSTS):
        return False
    if any(good in host for good in TELEGRAM_FRIENDLY_HOSTS):
        return True
    return "referer" not in lower_headers


# =========================================================
# ۵. سنجش حجم فایل بدون دانلود (Probe) و اعمال شرط حجم
# =========================================================

async def _probe_slide_size(slide: MediaSlide) -> MediaSlide:
    client = _get_http_client()
    req_headers = {"User-Agent": DEFAULT_BROWSER_UA, **(slide.headers or {})}

    if slide.size_bytes <= 0 and slide.direct_url:
        try:
            resp = await client.head(
                slide.direct_url,
                headers=req_headers,
                follow_redirects=True,
                timeout=8.0,
            )
            cl = resp.headers.get("content-length")
            ct = (resp.headers.get("content-type") or "").lower()
            if cl and cl.isdigit():
                slide.size_bytes = int(cl)
            if ct.startswith("image/"):
                slide.media_type = "photo"
            elif ct.startswith("video/"):
                slide.media_type = "video"
        except Exception:
            pass

        if slide.size_bytes <= 0:
            try:
                range_headers = {**req_headers, "Range": "bytes=0-0"}
                resp = await client.get(
                    slide.direct_url,
                    headers=range_headers,
                    follow_redirects=True,
                    timeout=8.0,
                )
                cr = resp.headers.get("content-range") or ""
                m = re.search(r"/(\d+)$", cr)
                if m:
                    slide.size_bytes = int(m.group(1))
                elif resp.headers.get("content-length", "").isdigit() and resp.status_code == 200:
                    slide.size_bytes = int(resp.headers["content-length"])
                ct = (resp.headers.get("content-type") or "").lower()
                if ct.startswith("image/"):
                    slide.media_type = "photo"
                elif ct.startswith("video/"):
                    slide.media_type = "video"
            except Exception:
                pass

    url_limit = (
        TELEGRAM_URL_PHOTO_MAX_BYTES
        if slide.media_type == "photo"
        else TELEGRAM_URL_VIDEO_MAX_BYTES
    )
    upload_limit = (
        MAX_UPLOAD_PHOTO_BYTES
        if slide.media_type == "photo"
        else MAX_UPLOAD_VIDEO_BYTES
    )

    if slide.size_bytes > upload_limit:
        slide.too_large = True
        slide.telegram_direct_safe = False
        slide.needs_bridge = False
    elif slide.size_bytes > url_limit:
        slide.telegram_direct_safe = False
        slide.needs_bridge = True
    else:
        slide.needs_bridge = False
        slide.telegram_direct_safe = _is_telegram_friendly_url(slide.direct_url, slide.headers)

    return slide


async def _probe_all_slides(slides: List[MediaSlide]) -> List[MediaSlide]:
    if not slides:
        return []
    capped = slides[:MAX_SLIDES_PER_POST]
    results = await asyncio.gather(*(_probe_slide_size(s) for s in capped))
    for i, slide in enumerate(results):
        slide.index = i
    return list(results)


# =========================================================
# ۶. لایه‌های استخراج اینستاگرام (Embed / Page data-sjs / Mirrors / GraphQL)
# =========================================================

def _extract_ig_shortcode(url: str) -> Optional[str]:
    m = IG_SHORTCODE_RE.search(url)
    return m.group(1) if m else None


def _pick_best_ig_candidate(candidates: Any) -> Tuple[str, int, int]:
    if not isinstance(candidates, list) or not candidates:
        return "", 0, 0
    best = max(
        (c for c in candidates if isinstance(c, dict) and c.get("url")),
        key=lambda c: int(c.get("width") or 0) * int(c.get("height") or 0),
        default=None,
    )
    if not best:
        return "", 0, 0
    return str(best["url"]), int(best.get("width") or 0), int(best.get("height") or 0)


def _extract_ig_official_music(node: Dict[str, Any]) -> Tuple[str, str]:
    """استخراج دقیق نام خواننده و آهنگ رسمی از هر سه ساختار JSON اینستاگرام."""
    artist = ""
    title = ""

    # ۱) ساختار کلاسیک Embed و GraphQL
    attr_info = node.get("clips_music_attribution_info")
    if isinstance(attr_info, dict) and not attr_info.get("uses_original_audio"):
        artist = (attr_info.get("artist_name") or "").strip()
        title = (attr_info.get("song_name") or "").strip()

    # ۲) ساختار جدید ریلزها در ig_page_sjs (clips_metadata)
    if _is_original_audio_label(title):
        clips_meta = node.get("clips_metadata")
        if isinstance(clips_meta, dict):
            music_info = clips_meta.get("music_info")
            if isinstance(music_info, dict):
                asset = music_info.get("music_asset_info") or {}
                if isinstance(asset, dict):
                    cand_title = (asset.get("title") or "").strip()
                    cand_artist = (asset.get("display_artist") or "").strip()
                    if not _is_original_audio_label(cand_title):
                        title, artist = cand_title, cand_artist

    # ۳) ساختار موزیک روی پست‌های عکس یا اسلایدی (music_metadata)
    if _is_original_audio_label(title):
        music_meta = node.get("music_metadata")
        if isinstance(music_meta, dict):
            music_info = music_meta.get("music_info")
            if isinstance(music_info, dict):
                asset = music_info.get("music_asset_info") or {}
                if isinstance(asset, dict):
                    cand_title = (asset.get("title") or "").strip()
                    cand_artist = (asset.get("display_artist") or "").strip()
                    if not _is_original_audio_label(cand_title):
                        title, artist = cand_title, cand_artist

    if _is_original_audio_label(title):
        return "", ""
    return artist, title


def _extract_ig_fallback_duration(node: Dict[str, Any]) -> int:
    """استخراج مدت‌زمان دقیق ویدیو از node یا original_sound_info."""
    dur = int(float(node.get("video_duration") or 0))
    if dur > 0:
        return dur
    clips_meta = node.get("clips_metadata")
    if isinstance(clips_meta, dict):
        orig = clips_meta.get("original_sound_info")
        if isinstance(orig, dict) and orig.get("duration_in_ms"):
            try:
                return int(float(orig["duration_in_ms"]) / 1000.0)
            except (TypeError, ValueError):
                pass
    return 0


def _parse_ig_node_to_result(
    node: Dict[str, Any], raw_url: str, canonical: str, url_hash: str, layer_name: str
) -> Optional[ExtractionResult]:
    slides: List[MediaSlide] = []
    node_fallback_dur = _extract_ig_fallback_duration(node)

    sidecar = (node.get("edge_sidecar_to_children") or {}).get("edges") or []
    carousel_media = node.get("carousel_media") or []

    if sidecar:
        for idx, edge in enumerate(sidecar[:MAX_SLIDES_PER_POST]):
            child = edge.get("node") or {}
            is_vid = bool(child.get("is_video") or child.get("video_url") or child.get("video_versions"))
            media_url = child.get("video_url") if is_vid else child.get("display_url")
            w = int((child.get("dimensions") or {}).get("width") or 0)
            h = int((child.get("dimensions") or {}).get("height") or 0)
            if not media_url:
                if is_vid and child.get("video_versions"):
                    media_url, w, h = _pick_best_ig_candidate(child["video_versions"])
                elif (child.get("image_versions2") or {}).get("candidates"):
                    media_url, w, h = _pick_best_ig_candidate(child["image_versions2"]["candidates"])
            if not media_url:
                continue
            slides.append(
                MediaSlide(
                    index=idx,
                    media_type="video" if is_vid else "photo",
                    direct_url=str(media_url),
                    width=w,
                    height=h,
                    duration=int(float(child.get("video_duration") or 0)),
                    thumb_url=str(child.get("display_url") or ""),
                )
            )
    elif isinstance(carousel_media, list) and carousel_media:
        for idx, child in enumerate(carousel_media[:MAX_SLIDES_PER_POST]):
            if not isinstance(child, dict):
                continue
            has_vid_vers = bool(child.get("video_versions") or child.get("video_url"))
            is_vid = has_vid_vers or int(child.get("media_type") or 1) == 2
            media_url, w, h = "", 0, 0
            if is_vid:
                if child.get("video_versions"):
                    media_url, w, h = _pick_best_ig_candidate(child["video_versions"])
                else:
                    media_url = str(child.get("video_url") or "")
            else:
                cands = (child.get("image_versions2") or {}).get("candidates")
                if cands:
                    media_url, w, h = _pick_best_ig_candidate(cands)
                else:
                    media_url = str(child.get("display_url") or "")
            if not media_url:
                continue
            thumb_u, _, _ = _pick_best_ig_candidate(
                (child.get("image_versions2") or {}).get("candidates") or []
            )
            slides.append(
                MediaSlide(
                    index=idx,
                    media_type="video" if is_vid else "photo",
                    direct_url=media_url,
                    width=w,
                    height=h,
                    duration=int(float(child.get("video_duration") or 0)),
                    thumb_url=thumb_u or str(child.get("display_url") or ""),
                )
            )
    else:
        is_vid = bool(node.get("is_video") or node.get("video_url") or node.get("video_versions"))
        media_url = node.get("video_url") if is_vid else node.get("display_url")
        w = int((node.get("dimensions") or {}).get("width") or 0)
        h = int((node.get("dimensions") or {}).get("height") or 0)
        if not media_url:
            if is_vid and node.get("video_versions"):
                media_url, w, h = _pick_best_ig_candidate(node["video_versions"])
            elif (node.get("image_versions2") or {}).get("candidates"):
                media_url, w, h = _pick_best_ig_candidate(node["image_versions2"]["candidates"])
        if media_url:
            actual_is_vid = is_vid and (
                media_url == node.get("video_url")
                or bool(node.get("video_versions"))
                or ".mp4" in str(media_url).lower()
            )
            slides.append(
                MediaSlide(
                    index=0,
                    media_type="video" if actual_is_vid else "photo",
                    direct_url=str(media_url),
                    width=w,
                    height=h,
                    duration=node_fallback_dur if actual_is_vid else 0,
                    thumb_url=str(node.get("display_url") or ""),
                )
            )

    if not slides:
        return None

    caption = ""
    cap_edges = (node.get("edge_media_to_caption") or {}).get("edges") or []
    if cap_edges and isinstance(cap_edges[0], dict):
        caption = _clean_caption((cap_edges[0].get("node") or {}).get("text") or "")
    elif isinstance(node.get("caption"), dict):
        caption = _clean_caption(node["caption"].get("text") or "")
    elif isinstance(node.get("caption"), str):
        caption = _clean_caption(node["caption"])

    owner = node.get("owner") or node.get("user") or {}
    author = (owner.get("username") or owner.get("full_name") or "") if isinstance(owner, dict) else ""

    music_artist, music_title = _extract_ig_official_music(node)
    has_video = any(s.media_type == "video" for s in slides)
    max_vid_dur = _compute_max_video_duration(slides) or (node_fallback_dur if has_video else 0)
    has_music = bool(music_title)
    btn_mode = determine_music_button_mode(has_video, music_title, max_vid_dur)

    return ExtractionResult(
        ok=True,
        url=raw_url,
        canonical_url=canonical,
        url_hash=url_hash,
        platform="instagram",
        source_layer=layer_name,
        slides=slides,
        caption=caption,
        author=author,
        music_artist=music_artist,
        music_title=music_title,
        has_video=has_video,
        has_music=has_music,
        max_video_duration=max_vid_dur,
        music_button_mode=btn_mode,
        is_slideshow=len(slides) > 1,
    )


def _extract_embedded_json_object(body: str, key_name: str) -> Optional[Dict[str, Any]]:
    decoder = json.JSONDecoder()
    for pattern in (rf'"{re.escape(key_name)}"\s*:\s*', rf'\\"{re.escape(key_name)}\\"\s*:\s*'):
        for m in re.finditer(pattern, body):
            pos = m.end()
            if pos >= len(body):
                continue
            ch = body[pos]
            if ch == "{":
                try:
                    obj, _ = decoder.raw_decode(body, pos)
                    if isinstance(obj, dict):
                        return obj
                except Exception:
                    continue
            elif ch == '"':
                try:
                    raw_str, _ = decoder.raw_decode(body, pos)
                    if isinstance(raw_str, str) and raw_str.lstrip().startswith("{"):
                        parsed = json.loads(raw_str)
                        if isinstance(parsed, dict):
                            return parsed
                except Exception:
                    continue
    return None


def _find_ig_media_node_recursive(obj: Any, shortcode: str) -> Optional[Dict[str, Any]]:
    if isinstance(obj, dict):
        code = obj.get("code") or obj.get("shortcode") or ""
        has_media = bool(
            obj.get("carousel_media")
            or obj.get("edge_sidecar_to_children")
            or obj.get("video_versions")
            or obj.get("image_versions2")
            or obj.get("display_url")
        )
        if has_media and (not code or str(code) == shortcode):
            if obj.get("carousel_media") or obj.get("edge_sidecar_to_children"):
                return obj
            if str(code) == shortcode:
                return obj

        for key in ("xdt_shortcode_media", "shortcode_media", "xdt_api__v1__media__shortcode__web_info"):
            val = obj.get(key)
            if isinstance(val, dict):
                if isinstance(val.get("items"), list) and val["items"] and isinstance(val["items"][0], dict):
                    return val["items"][0]
                return val

        for v in obj.values():
            if isinstance(v, (dict, list)):
                found = _find_ig_media_node_recursive(v, shortcode)
                if found:
                    return found
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                found = _find_ig_media_node_recursive(item, shortcode)
                if found:
                    return found
    return None


async def _extract_instagram_page_sjs(
    shortcode: str, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    client = _get_http_client()
    page_url = f"https://www.instagram.com/p/{shortcode}/"
    try:
        resp = await client.get(
            page_url,
            headers={
                "User-Agent": DEFAULT_BROWSER_UA,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
            },
            timeout=10.0,
        )
        if resp.status_code != 200 or not resp.text:
            return None
        body = resp.text

        scripts = re.findall(
            r'<script[^>]+type=["\']application/json["\'][^>]*>(.*?)</script>',
            body,
            re.DOTALL | re.IGNORECASE,
        )
        best: Optional[ExtractionResult] = None
        for raw_json in scripts:
            if (
                shortcode not in raw_json
                and "carousel_media" not in raw_json
                and "edge_sidecar_to_children" not in raw_json
            ):
                continue
            try:
                parsed_json = json.loads(raw_json)
            except Exception:
                continue
            node = _find_ig_media_node_recursive(parsed_json, shortcode)
            if isinstance(node, dict):
                cand = _parse_ig_node_to_result(node, raw_url, canonical, url_hash, "ig_page_sjs")
                if cand and (best is None or len(cand.slides) > len(best.slides)):
                    best = cand
                    if best.is_slideshow:
                        return best
        return best
    except Exception as exc:
        log.debug("IG page data-sjs failed for %s: %s", shortcode, exc)
    return None


async def _extract_instagram_graphql(
    shortcode: str, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    client = _get_http_client()
    headers = {
        "User-Agent": DEFAULT_BROWSER_UA,
        "X-IG-App-ID": IG_WEB_APP_ID,
        "X-ASBD-ID": "129477",
        "X-FB-LSD": "AVqbxe3J_YA",
        "X-Requested-With": "XMLHttpRequest",
        "Referer": f"https://www.instagram.com/p/{shortcode}/",
        "Origin": "https://www.instagram.com",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-Mode": "cors",
        "Accept": "*/*",
    }

    for doc_id in IG_GRAPHQL_DOC_IDS:
        form_data = {
            "variables": json.dumps({"shortcode": shortcode}, separators=(",", ":")),
            "doc_id": doc_id,
            "lsd": "AVqbxe3J_YA",
        }
        for endpoint in (
            "https://www.instagram.com/graphql/query",
            "https://www.instagram.com/api/graphql",
        ):
            try:
                resp = await client.post(endpoint, headers=headers, data=form_data, timeout=8.0)
                if resp.status_code != 200:
                    continue
                payload = resp.json()
                data_obj = payload.get("data") or {}
                node = (
                    data_obj.get("xdt_shortcode_media")
                    or data_obj.get("shortcode_media")
                    or data_obj.get("xdt_api__v1__media__shortcode__web_info")
                )
                if isinstance(node, dict):
                    if isinstance(node.get("items"), list) and node["items"]:
                        node = node["items"][0]
                    res = _parse_ig_node_to_result(
                        node, raw_url, canonical, url_hash, f"ig_graphql:{doc_id[:6]}"
                    )
                    if res:
                        return res
            except Exception as exc:
                log.debug("IG GraphQL %s (%s) failed: %s", endpoint, doc_id, exc)
                continue

    return None


async def _extract_instagram_embed(
    shortcode: str, raw_url: str, canonical: str, url_hash: str
) -> Tuple[Optional[ExtractionResult], str, bool]:
    client = _get_http_client()
    embed_url = f"https://www.instagram.com/p/{shortcode}/embed/captioned/"
    try:
        resp = await client.get(
            embed_url,
            headers={
                "User-Agent": DEFAULT_BROWSER_UA,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Sec-Fetch-Mode": "navigate",
            },
            timeout=9.0,
        )
        if resp.status_code != 200 or not resp.text:
            return None, "", False
        body = resp.text

        ctx = _extract_embedded_json_object(body, "contextJSON")
        if isinstance(ctx, dict):
            gql = ctx.get("gql_data") if isinstance(ctx.get("gql_data"), dict) else {}
            node = (
                gql.get("shortcode_media")
                or ctx.get("shortcode_media")
                or ctx.get("media")
                or (ctx.get("context") or {}).get("media")
            )
            if isinstance(node, dict):
                parsed = _parse_ig_node_to_result(
                    node, raw_url, canonical, url_hash, "ig_embed_context_json"
                )
                if parsed:
                    return parsed, parsed.caption, parsed.is_slideshow

        for key in ("gql_data", "shortcode_media"):
            obj = _extract_embedded_json_object(body, key)
            if isinstance(obj, dict):
                node = obj.get("shortcode_media") if key == "gql_data" else obj
                if isinstance(node, dict):
                    parsed = _parse_ig_node_to_result(
                        node, raw_url, canonical, url_hash, f"ig_embed_{key}"
                    )
                    if parsed:
                        return parsed, parsed.caption, parsed.is_slideshow

        caption = ""
        m_cap = re.search(
            r'<div class="Caption"[^>]*>(.*?)<div class="CaptionComments"',
            body,
            re.DOTALL | re.IGNORECASE,
        )
        if not m_cap:
            m_cap = re.search(
                r'<div class="Caption"[^>]*>(.*?)</div>',
                body,
                re.DOTALL | re.IGNORECASE,
            )
        if m_cap:
            cap_html = m_cap.group(1)
            cap_html = re.sub(
                r'<a[^>]+class="CaptionUsername"[^>]*>.*?</a>',
                "",
                cap_html,
                flags=re.DOTALL | re.IGNORECASE,
            )
            cap_html = re.sub(r"<br\s*/?>", "\n", cap_html, flags=re.IGNORECASE)
            cap_html = re.sub(r"<[^>]+>", " ", cap_html)
            caption = _clean_caption(cap_html)

        looks_carousel = bool(
            re.search(
                r"(edge_sidecar_to_children|GraphSidecar|Sidecar|coreSpriteRightChevron|carousel_media)",
                body,
                re.IGNORECASE,
            )
        )

        slides: List[MediaSlide] = []
        m_vid = re.search(r'"video_url"\s*:\s*"([^"]+)"', body)
        if m_vid:
            vurl = m_vid.group(1).replace("\\u0026", "&").replace("\\/", "/")
            m_dur = re.search(r'"video_duration"\s*:\s*([0-9.]+)', body)
            vdur = int(float(m_dur.group(1))) if m_dur else 0
            slides.append(MediaSlide(index=0, media_type="video", direct_url=vurl, duration=vdur))
        else:
            m_img = re.search(
                r'<img[^>]+class="EmbeddedMediaImage"[^>]+src="([^"]+)"', body, re.IGNORECASE
            )
            if m_img:
                iurl = html.unescape(m_img.group(1))
                slides.append(MediaSlide(index=0, media_type="photo", direct_url=iurl))

        if slides:
            has_vid = any(s.media_type == "video" for s in slides)
            max_dur = _compute_max_video_duration(slides)
            res = ExtractionResult(
                ok=True,
                url=raw_url,
                canonical_url=canonical,
                url_hash=url_hash,
                platform="instagram",
                source_layer="ig_embed_html",
                slides=slides,
                caption=caption,
                has_video=has_vid,
                has_music=False,
                max_video_duration=max_dur,
                music_button_mode=determine_music_button_mode(has_vid, "", max_dur),
                is_slideshow=False,
            )
            return res, caption, looks_carousel

        return None, caption, looks_carousel
    except Exception as exc:
        log.debug("IG Embed failed for %s: %s", shortcode, exc)
    return None, "", False


def _extract_og_meta(page: str, base_url: str) -> Tuple[List[MediaSlide], str, bool, str]:
    caption = ""
    for prop in ("og:description", "twitter:description", "description"):
        m_desc = re.search(
            rf'<meta[^>]+(?:property|name)=["\']{re.escape(prop)}["\'][^>]+content=["\']([^"\']+)["\']',
            page,
            re.IGNORECASE,
        )
        if not m_desc:
            m_desc = re.search(
                rf'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\']{re.escape(prop)}["\']',
                page,
                re.IGNORECASE,
            )
        if m_desc:
            cand_cap = _clean_caption(m_desc.group(1))
            if cand_cap:
                caption = cand_cap
                break

    og_duration = 0
    m_dur = re.search(
        r'<meta[^>]+(?:property|name)=["\'](?:og:video:duration|video:duration)["\'][^>]+content=["\'](\d+)["\']',
        page,
        re.IGNORECASE,
    )
    if m_dur:
        try:
            og_duration = int(m_dur.group(1))
        except ValueError:
            og_duration = 0

    oembed_url = ""
    m_oe = re.search(
        r'<link[^>]+type=["\']application/json\+oembed["\'][^>]+href=["\']([^"\']+)["\']',
        page,
        re.IGNORECASE,
    ) or re.search(
        r'<link[^>]+href=["\']([^"\']+)["\'][^>]+type=["\']application/json\+oembed["\']',
        page,
        re.IGNORECASE,
    )
    if m_oe:
        oembed_url = urljoin(base_url, html.unescape(m_oe.group(1).strip()))

    video_urls = re.findall(
        r'<meta[^>]+property=["\']og:video(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
        page,
        re.IGNORECASE,
    ) + re.findall(
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:video(?::secure_url)?["\']',
        page,
        re.IGNORECASE,
    )
    image_urls = re.findall(
        r'<meta[^>]+(?:property|name)=["\'](?:og:image|twitter:image)["\'][^>]+content=["\']([^"\']+)["\']',
        page,
        re.IGNORECASE,
    ) + re.findall(
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\'](?:og:image|twitter:image)["\']',
        page,
        re.IGNORECASE,
    )

    is_grid = any("/grid/" in html.unescape(u).lower() for u in image_urls)
    slides: List[MediaSlide] = []
    seen = set()

    for vu in video_urls:
        clean_u = urljoin(base_url, html.unescape(vu).strip())
        if clean_u.startswith("http") and clean_u not in seen:
            seen.add(clean_u)
            slides.append(
                MediaSlide(
                    index=len(slides),
                    media_type="video",
                    direct_url=clean_u,
                    duration=og_duration,
                )
            )

    if not slides:
        for iu in image_urls:
            clean_u = urljoin(base_url, html.unescape(iu).strip())
            if "/grid/" in clean_u.lower():
                continue
            if clean_u.startswith("http") and clean_u not in seen:
                seen.add(clean_u)
                slides.append(MediaSlide(index=len(slides), media_type="photo", direct_url=clean_u))

    return slides, caption, is_grid, oembed_url


async def _resolve_mirror_media_url(
    client: httpx.AsyncClient, url: str, mirror_host: str
) -> Tuple[str, str]:
    if not url or not urlparse(url).hostname:
        return url, ""
    if mirror_host not in (urlparse(url).hostname or "").lower():
        return url, ""
    try:
        r = await client.get(
            url,
            headers={"User-Agent": TELEGRAM_BOT_UA, "Accept": "*/*"},
            follow_redirects=False,
            timeout=7.0,
        )
        if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
            final_u = urljoin(url, r.headers["location"].strip())
            if "instagram.com/p/" not in final_u.lower():
                return final_u, ""
        if r.status_code == 200:
            ct = (r.headers.get("content-type") or "").lower()
            if ct.startswith("image/"):
                return url, "photo"
            if ct.startswith("video/"):
                return url, "video"
    except Exception:
        pass
    return url, ""


async def _probe_mirror_slide(
    client: httpx.AsyncClient, mirror_host: str, shortcode: str, idx: int
) -> Tuple[Optional[MediaSlide], str]:
    candidate_urls = (
        f"https://{mirror_host}/p/{shortcode}/{idx}/",
        f"https://{mirror_host}/p/{shortcode}/{idx}",
    )

    for target_url in candidate_urls:
        try:
            resp = await client.get(
                target_url,
                headers={"User-Agent": TELEGRAM_BOT_UA, "Accept": "*/*"},
                follow_redirects=False,
                timeout=8.0,
            )

            if resp.status_code in (301, 302, 303, 307, 308):
                loc = (resp.headers.get("location") or "").strip()
                if not loc:
                    continue
                full_loc = urljoin(target_url, loc)
                if full_loc.rstrip("/") == target_url.rstrip("/") and full_loc != target_url:
                    continue
                if "/grid/" in full_loc.lower() or "instagram.com/p/" in full_loc.lower():
                    return None, ""
                resolved_u, ct_kind = await _resolve_mirror_media_url(client, full_loc, mirror_host)
                if "instagram.com/p/" in resolved_u.lower():
                    return None, ""
                is_vid = ct_kind == "video" or bool(
                    re.search(r"(\.mp4|/videos/)", resolved_u, re.IGNORECASE)
                )
                is_img = ct_kind == "photo" or bool(
                    re.search(r"(\.(?:jpg|jpeg|png|webp)|/images/)", resolved_u, re.IGNORECASE)
                )
                mtype = "video" if (is_vid and not is_img) else "photo"
                return MediaSlide(index=idx - 1, media_type=mtype, direct_url=resolved_u), ""

            if resp.status_code == 200:
                ct = (resp.headers.get("content-type") or "").lower()
                if ct.startswith("image/"):
                    return MediaSlide(index=idx - 1, media_type="photo", direct_url=target_url), ""
                if ct.startswith("video/"):
                    return MediaSlide(index=idx - 1, media_type="video", direct_url=target_url), ""

                if resp.text:
                    og_slides, cap, _, _ = _extract_og_meta(resp.text, target_url)
                    if og_slides:
                        chosen = og_slides[0]
                        resolved_u, ct_kind = await _resolve_mirror_media_url(
                            client, chosen.direct_url, mirror_host
                        )
                        chosen.direct_url = resolved_u
                        if ct_kind:
                            chosen.media_type = ct_kind
                        chosen.index = idx - 1
                        return chosen, cap
                    return None, ""

            if resp.status_code in (400, 404, 410):
                return None, ""
        except Exception as exc:
            log.debug("Mirror slide probe %s #%d failed: %s", mirror_host, idx, exc)
            continue

    return None, ""


async def _extract_single_mirror_host(
    host: str, shortcode: str, is_reel: bool, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    client = _get_http_client()
    kind = "reel" if is_reel else "p"
    root_url = f"https://{host}/{kind}/{shortcode}/"

    try:
        resp = await client.get(
            root_url,
            headers={"User-Agent": TELEGRAM_BOT_UA, "Accept": "*/*"},
            follow_redirects=False,
            timeout=9.0,
        )

        root_caption = ""
        root_slides: List[MediaSlide] = []
        is_grid = False
        oembed_url = ""

        if resp.status_code in (301, 302, 303, 307, 308):
            loc = (resp.headers.get("location") or "").strip()
            if loc:
                full_loc = urljoin(root_url, loc)
                if "/grid/" in full_loc.lower():
                    is_grid = True
                elif full_loc.startswith("http") and "instagram.com/p/" not in full_loc.lower():
                    resolved_u, ct_kind = await _resolve_mirror_media_url(client, full_loc, host)
                    is_img = ct_kind == "photo" or bool(
                        re.search(r"(\.(?:jpg|jpeg|png|webp)|/images/)", resolved_u, re.IGNORECASE)
                    )
                    root_slides.append(
                        MediaSlide(
                            index=0,
                            media_type="photo" if is_img else "video",
                            direct_url=resolved_u,
                        )
                    )
        elif resp.status_code == 200 and resp.text:
            root_slides, root_caption, is_grid, oembed_url = _extract_og_meta(resp.text, root_url)
            for s in root_slides:
                resolved_u, ct_kind = await _resolve_mirror_media_url(client, s.direct_url, host)
                s.direct_url = resolved_u
                if ct_kind:
                    s.media_type = ct_kind

            if not root_caption and oembed_url:
                try:
                    ro = await client.get(
                        oembed_url, headers={"User-Agent": TELEGRAM_BOT_UA}, timeout=6.0
                    )
                    if ro.status_code == 200:
                        od = ro.json()
                        root_caption = _clean_caption(
                            str(od.get("title") or od.get("author_name") or "")
                        )
                except Exception:
                    pass

        probed_slides: List[MediaSlide] = []
        if not is_reel and (is_grid or len(root_slides) <= 1):
            seen_urls = set()
            seen_paths = set()
            for idx in range(1, MAX_SLIDES_PER_POST + 1):
                slide_item, cap_i = await _probe_mirror_slide(client, host, shortcode, idx)
                if cap_i and not root_caption:
                    root_caption = cap_i
                if not slide_item or not slide_item.direct_url:
                    break
                u_clean = slide_item.direct_url
                u_path = urlparse(u_clean).path
                if u_clean in seen_urls or (u_path and len(u_path) > 15 and u_path in seen_paths):
                    break
                seen_urls.add(u_clean)
                if u_path:
                    seen_paths.add(u_path)
                probed_slides.append(slide_item)

        final_slides = probed_slides if len(probed_slides) >= len(root_slides) else root_slides
        if final_slides:
            capped = final_slides[:MAX_SLIDES_PER_POST]
            has_vid = any(s.media_type == "video" for s in capped)
            max_dur = _compute_max_video_duration(capped)
            return ExtractionResult(
                ok=True,
                url=raw_url,
                canonical_url=canonical,
                url_hash=url_hash,
                platform="instagram",
                source_layer=f"ig_mirror:{host}({len(capped)})",
                slides=capped,
                caption=root_caption,
                has_video=has_vid,
                has_music=False,
                max_video_duration=max_dur,
                music_button_mode=determine_music_button_mode(has_vid, "", max_dur),
                is_slideshow=len(capped) > 1,
            )
    except Exception as exc:
        log.debug("Mirror %s failed for %s: %s", host, shortcode, exc)
    return None


async def _extract_instagram_mirror(
    shortcode: str, is_reel: bool, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    mirror_hosts = (
        ("kkinstagram.com", "eeinstagram.com", "vxinstagram.com", "zzinstagram.com")
        if is_reel
        else ("eeinstagram.com", "vxinstagram.com", "zzinstagram.com", "kkinstagram.com")
    )

    best: Optional[ExtractionResult] = None
    for host in mirror_hosts:
        cand = await _extract_single_mirror_host(
            host, shortcode, is_reel, raw_url, canonical, url_hash
        )
        if not cand:
            continue
        best = _merge_best_result(best, cand)
        if is_reel and best and best.has_video:
            return best
        if not is_reel and best and best.is_slideshow:
            return best

    return best


# =========================================================
# ۷. لایه سریع X / Twitter (FxTwitter / VxTwitter API)
# =========================================================

async def _extract_x_api(
    raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    m = X_STATUS_RE.search(canonical)
    if not m:
        return None
    username, tweet_id = m.group(1), m.group(2)
    client = _get_http_client()

    try:
        resp = await client.get(
            f"https://api.fxtwitter.com/{username}/status/{tweet_id}",
            headers={"User-Agent": DEFAULT_BROWSER_UA},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        tweet = data.get("tweet") or {}
        media = tweet.get("media") or {}
        all_items = media.get("all") or []
        if not all_items:
            all_items = (media.get("videos") or []) + (media.get("photos") or [])

        slides: List[MediaSlide] = []
        for idx, item in enumerate(all_items[:MAX_SLIDES_PER_POST]):
            kind = (item.get("type") or "").lower()
            is_vid = kind in ("video", "gif")
            url_val = item.get("url") or ""
            if not url_val:
                continue
            slides.append(
                MediaSlide(
                    index=idx,
                    media_type="video" if is_vid else "photo",
                    direct_url=url_val,
                    width=int(item.get("width") or 0),
                    height=int(item.get("height") or 0),
                    duration=int(float(item.get("duration") or 0)),
                    thumb_url=item.get("thumbnail_url") or "",
                )
            )

        if not slides:
            return None

        author_obj = tweet.get("author") or {}
        has_vid = any(s.media_type == "video" for s in slides)
        max_dur = _compute_max_video_duration(slides)
        return ExtractionResult(
            ok=True,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform="x",
            source_layer="fxtwitter_api",
            slides=slides,
            caption=_clean_caption(tweet.get("text") or ""),
            author=author_obj.get("screen_name") or username,
            has_video=has_vid,
            has_music=False,
            max_video_duration=max_dur,
            music_button_mode=determine_music_button_mode(has_vid, "", max_dur),
            is_slideshow=len(slides) > 1,
        )
    except Exception as exc:
        log.debug("FxTwitter API failed: %s", exc)
        return None


# =========================================================
# ۸. لایه Cobalt API (اختیاری در صورت تنظیم COBALT_API_URLS)
# =========================================================

async def _extract_cobalt(
    raw_url: str, canonical: str, url_hash: str, platform: str
) -> Optional[ExtractionResult]:
    if not COBALT_API_URLS:
        return None
    client = _get_http_client()

    for api_base in COBALT_API_URLS:
        endpoint = api_base.rstrip("/")
        try:
            resp = await client.post(
                endpoint,
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "User-Agent": DEFAULT_BROWSER_UA,
                },
                json={
                    "url": canonical,
                    "videoQuality": "720",
                    "filenameStyle": "basic",
                },
                timeout=12.0,
            )
            if resp.status_code != 200:
                continue
            data = resp.json()
            status = data.get("status")
            slides: List[MediaSlide] = []

            if status in ("redirect", "tunnel") and data.get("url"):
                u = data["url"]
                is_img = bool(re.search(r"\.(jpg|jpeg|png|webp)(\?|$)", u, re.IGNORECASE))
                slides.append(
                    MediaSlide(index=0, media_type="photo" if is_img else "video", direct_url=u)
                )
            elif status == "picker" and isinstance(data.get("picker"), list):
                for idx, item in enumerate(data["picker"][:MAX_SLIDES_PER_POST]):
                    u = item.get("url") or ""
                    if not u:
                        continue
                    is_img = (item.get("type") or "").lower() == "photo"
                    slides.append(
                        MediaSlide(
                            index=idx,
                            media_type="photo" if is_img else "video",
                            direct_url=u,
                            thumb_url=item.get("thumb") or "",
                        )
                    )

            if slides:
                has_vid = any(s.media_type == "video" for s in slides)
                return ExtractionResult(
                    ok=True,
                    url=raw_url,
                    canonical_url=canonical,
                    url_hash=url_hash,
                    platform=platform,
                    source_layer=f"cobalt:{urlparse(endpoint).hostname}",
                    slides=slides,
                    has_video=has_vid,
                    has_music=False,
                    max_video_duration=0,
                    music_button_mode=determine_music_button_mode(has_vid, "", 0),
                    is_slideshow=len(slides) > 1,
                )
        except Exception as exc:
            log.debug("Cobalt %s failed: %s", endpoint, exc)
            continue
    return None


# =========================================================
# ۹. لایه جامع yt-dlp (پشتیبان همه‌پلتفرمی + پشتیبانی کامل Deno/EJS و DASH یوتیوب)
# =========================================================

class _YtDlpLogger:
    """نمایش هشدارهای کلیدی yt-dlp در Deploy Logs بدون شلوغ کردن لاگ‌ها."""

    def debug(self, msg: str) -> None:
        pass

    def info(self, msg: str) -> None:
        pass

    def warning(self, msg: str) -> None:
        clean = str(msg).replace("\n", " ").strip()[:260]
        if clean:
            log.warning("yt-dlp warn: %s", clean)

    def error(self, msg: str) -> None:
        pass


def _build_ytdlp_base_opts(platform: str) -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": False,
        "logger": _YtDlpLogger(),
        "skip_download": True,
        "cachedir": False,
        "noplaylist": (platform == "youtube"),
        "playlistend": MAX_SLIDES_PER_POST,
        "socket_timeout": 15,
        "retries": 2,
        "extractor_retries": 2,
        "geo_bypass": True,
    }
    if platform == "youtube":
        opts["js_runtimes"] = {"deno": {}, "node": {}}
        opts["remote_components"] = ["ejs:github"]
    else:
        opts["http_headers"] = {"User-Agent": DEFAULT_BROWSER_UA}

    if EXTRACTOR_PROXY:
        opts["proxy"] = EXTRACTOR_PROXY
    if platform == "instagram" and IG_COOKIES_B64:
        cpath = _write_cookie_file("ig", IG_COOKIES_B64)
        if cpath:
            opts["cookiefile"] = cpath
    elif platform == "youtube" and YT_COOKIES_B64:
        cpath = _write_cookie_file("yt", YT_COOKIES_B64)
        if cpath:
            opts["cookiefile"] = cpath
    return opts


def _build_youtube_client_profiles(has_cookies: bool) -> List[Tuple[str, Dict[str, Any], bool]]:
    """
    پروفایل‌های کلاینت یوتیوب: (نام، تنظیمات اضافه، ارسال کوکی؟)
    در صورت شکست کلاینت‌های کوکی‌دار، در انتها android_vr بدون کوکی تست می‌شود.
    """
    if has_cookies:
        return [
            ("yt_cookie_default", {}, True),
            (
                "yt_cookie_web_safari",
                {"extractor_args": {"youtube": {"player_client": ["web_safari"]}}},
                True,
            ),
            (
                "yt_cookie_tv",
                {"extractor_args": {"youtube": {"player_client": ["tv", "web"]}}},
                True,
            ),
            (
                "yt_cookie_mweb",
                {"extractor_args": {"youtube": {"player_client": ["mweb"]}}},
                True,
            ),
            (
                "yt_nocookie_android_vr",
                {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
                False,
            ),
        ]
    return [
        ("yt_default", {}, False),
        (
            "yt_android_vr",
            {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
            False,
        ),
        (
            "yt_ios_tv",
            {"extractor_args": {"youtube": {"player_client": ["ios", "tv"]}}},
            False,
        ),
        (
            "yt_mweb",
            {"extractor_args": {"youtube": {"player_client": ["mweb"]}}},
            False,
        ),
    ]


def _has_playable_dash_streams(info: Dict[str, Any]) -> bool:
    """بررسی وجود استریم‌های جداگانه ویدیو و صدا برای دانلود و ادغام با ffmpeg."""
    formats = info.get("formats") or []
    has_video = any(
        (f.get("vcodec") or "none") != "none" and f.get("url") for f in formats
    )
    has_audio = any(
        (f.get("acodec") or "none") != "none" and f.get("url") for f in formats
    )
    return has_video and has_audio


def _pick_best_direct_format(info: Dict[str, Any]) -> Tuple[str, str, int, Dict[str, str]]:
    formats = info.get("formats") or []
    best_headers: Dict[str, str] = dict(info.get("http_headers") or {})

    muxed_mp4: List[Dict[str, Any]] = []
    muxed_other: List[Dict[str, Any]] = []
    for f in formats:
        u = f.get("url") or ""
        if not u or f.get("protocol") in ("m3u8", "m3u8_native", "http_dash_segments"):
            continue
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        ext = (f.get("ext") or "").lower()
        size = int(f.get("filesize") or f.get("filesize_approx") or 0)
        if vcodec != "none" and acodec != "none":
            if size == 0 or size <= MAX_UPLOAD_VIDEO_BYTES:
                if ext == "mp4":
                    muxed_mp4.append(f)
                else:
                    muxed_other.append(f)

    muxed_pool = muxed_mp4 or muxed_other
    if muxed_pool:
        under_20 = [
            f
            for f in muxed_pool
            if 0 < int(f.get("filesize") or f.get("filesize_approx") or 0) <= TELEGRAM_URL_VIDEO_MAX_BYTES
        ]
        pool = under_20 or muxed_pool
        chosen = max(pool, key=lambda x: (int(x.get("height") or 0), float(x.get("tbr") or 0)))
        best_url = chosen.get("url") or ""
        best_size = int(chosen.get("filesize") or chosen.get("filesize_approx") or 0)
        if chosen.get("http_headers"):
            best_headers.update(chosen["http_headers"])
        return "video", best_url, best_size, best_headers

    direct = info.get("url") or ""
    ext = (info.get("ext") or "").lower()
    if direct:
        is_photo = ext in ("jpg", "jpeg", "png", "webp")
        size = int(info.get("filesize") or info.get("filesize_approx") or 0)
        if size == 0 or size <= MAX_UPLOAD_VIDEO_BYTES:
            return ("photo" if is_photo else "video"), direct, size, best_headers

    thumb = info.get("thumbnail") or ""
    if thumb and not formats:
        return "photo", thumb, 0, best_headers

    return "video", "", 0, best_headers


def _extract_ytdlp_sync(
    raw_url: str, canonical: str, url_hash: str, platform: str
) -> Optional[ExtractionResult]:
    base_opts = _build_ytdlp_base_opts(platform)
    has_cookies = bool(base_opts.get("cookiefile"))
    profiles = (
        _build_youtube_client_profiles(has_cookies)
        if platform == "youtube"
        else [("default", {}, has_cookies)]
    )

    for profile_name, extra_opts, use_cookies in profiles:
        opts = dict(base_opts)
        opts.update(extra_opts)
        if not use_cookies:
            opts.pop("cookiefile", None)
        if platform == "youtube":
            # جلوگیری از شکست بی‌مورد در مرحله صرفاً استخراج متادیتا
            opts["format"] = "b/bv*+ba/best"

        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(canonical, download=False)
        except Exception as exc:
            err_msg = str(exc).replace("\n", " ")[:280]
            log.warning(
                "yt-dlp extract failed [%s] for %s (cookies=%s): %s",
                profile_name,
                canonical,
                bool(opts.get("cookiefile")),
                err_msg,
            )
            continue

        if not isinstance(info, dict):
            continue

        entries = info.get("entries")
        items = (
            [e for e in entries if isinstance(e, dict)]
            if isinstance(entries, (list, tuple))
            else [info]
        )
        slides: List[MediaSlide] = []

        for idx, entry in enumerate(items[:MAX_SLIDES_PER_POST]):
            mtype, durl, fsize, hdrs = _pick_best_direct_format(entry)
            if not durl:
                # اگر استریم یکپارچه نبود ولی استریم‌های DASH (تصویر+صدا) موجود بودند، برای ادغام با ffmpeg عبور می‌دهیم
                if platform == "youtube" and _has_playable_dash_streams(entry):
                    slides.append(
                        MediaSlide(
                            index=idx,
                            media_type="video",
                            direct_url="",
                            size_bytes=0,
                            width=int(entry.get("width") or 0),
                            height=int(entry.get("height") or 0),
                            duration=int(float(entry.get("duration") or 0)),
                            thumb_url=entry.get("thumbnail") or "",
                            telegram_direct_safe=False,
                            needs_bridge=False,
                        )
                    )
                    continue

                log.warning(
                    "yt-dlp [%s] found metadata for %s but no playable stream (formats=%d, dur=%s)",
                    profile_name,
                    canonical,
                    len(entry.get("formats") or []),
                    entry.get("duration"),
                )
                continue

            slides.append(
                MediaSlide(
                    index=idx,
                    media_type=mtype,
                    direct_url=durl,
                    size_bytes=fsize,
                    width=int(entry.get("width") or 0),
                    height=int(entry.get("height") or 0),
                    duration=int(float(entry.get("duration") or 0)),
                    thumb_url=entry.get("thumbnail") or "",
                    headers=hdrs,
                )
            )

        if not slides:
            continue

        caption = _clean_caption(info.get("description") or info.get("title") or "")
        author = info.get("uploader") or info.get("channel") or info.get("creator") or ""
        music_artist = (info.get("artist") or info.get("creator") or "").strip()
        music_title = (info.get("track") or "").strip()
        if _is_original_audio_label(music_title):
            music_artist, music_title = "", ""

        has_vid = any(s.media_type == "video" for s in slides)
        max_dur = _compute_max_video_duration(slides)
        has_music = bool(music_title)

        return ExtractionResult(
            ok=True,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform=platform,
            source_layer=f"yt_dlp:{profile_name}",
            slides=slides,
            caption=caption,
            author=author,
            music_artist=music_artist,
            music_title=music_title,
            has_video=has_vid,
            has_music=has_music,
            max_video_duration=max_dur,
            music_button_mode=determine_music_button_mode(has_vid, music_title, max_dur),
            is_slideshow=len(slides) > 1,
        )

    return None


async def _extract_ytdlp(
    raw_url: str, canonical: str, url_hash: str, platform: str
) -> Optional[ExtractionResult]:
    async with _heavy_semaphore:
        return await asyncio.to_thread(_extract_ytdlp_sync, raw_url, canonical, url_hash, platform)


# =========================================================
# ۱۰. هماهنگ‌کننده اصلی استخراج لینک + ابزار عیب‌یابی زنده /inspect
# =========================================================

def _merge_best_result(
    primary: Optional[ExtractionResult], secondary: Optional[ExtractionResult], extra_caption: str = ""
) -> Optional[ExtractionResult]:
    """ادغام هوشمند دو نتیجه: اولویت با تعداد اسلاید بیشتر، سپس ویدیو در برابر عکس، به همراه حفظ کپشن، مدت ویدیو و موزیک."""
    if not primary and not secondary:
        return None
    if not primary:
        best = secondary
    elif not secondary:
        best = primary
    else:
        if len(secondary.slides) > len(primary.slides):
            best = secondary
        elif (
            len(secondary.slides) == len(primary.slides)
            and secondary.has_video
            and not primary.has_video
        ):
            best = secondary
        else:
            best = primary
        other = primary if best is secondary else secondary
        best.caption = best.caption or other.caption
        best.author = best.author or other.author
        best.music_artist = best.music_artist or other.music_artist
        best.music_title = best.music_title or other.music_title

        # انتقال مدت‌زمان ویدیو در صورتی که لایه برنده (مثلاً میرور) فاقد duration باشد
        other_max_dur = other.max_video_duration or _compute_max_video_duration(other.slides)
        if other_max_dur > 0 and _compute_max_video_duration(best.slides) == 0:
            for s in best.slides:
                if s.media_type == "video" and s.duration == 0:
                    s.duration = other_max_dur
                    break

    assert best is not None
    if extra_caption and not best.caption:
        best.caption = extra_caption

    best.has_video = any(s.media_type == "video" for s in best.slides)
    best.has_music = bool(best.music_title) and not _is_original_audio_label(best.music_title)
    best.max_video_duration = max(
        int(best.max_video_duration or 0), _compute_max_video_duration(best.slides)
    )
    best.music_button_mode = determine_music_button_mode(
        best.has_video, best.music_title, best.max_video_duration
    )
    best.is_slideshow = len(best.slides) > 1
    return best


async def extract_social_media(raw_url: str) -> ExtractionResult:
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    platform = detect_platform(canonical)
    tried: List[str] = []
    result: Optional[ExtractionResult] = None

    if platform == "instagram":
        shortcode = _extract_ig_shortcode(canonical)
        is_reel = "/reel/" in canonical.lower()

        if shortcode:
            if is_reel:
                # ۱) سریع‌ترین راه کامل برای ریلز: ig_embed (ویدیو + کپشن + متادیتای موزیک + مدت ویدیو یکجا)
                tried.append("ig_embed")
                emb_res, emb_cap, _ = await _extract_instagram_embed(
                    shortcode, raw_url, canonical, url_hash
                )
                result = emb_res

                # ۲) اگر Embed ویدیو نداد، بلافاصله kkinstagram و سایر میرورها
                if not (result and result.has_video):
                    tried.append("ig_mirror")
                    mir_res = await _extract_instagram_mirror(
                        shortcode, True, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, mir_res, emb_cap)

                # ۳) پشتیبان‌های بعدی در صورت نیافتن ویدیو
                if not (result and result.has_video):
                    tried.append("ig_page_sjs")
                    sjs_res = await _extract_instagram_page_sjs(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, sjs_res, emb_cap)

                if not (result and result.has_video):
                    tried.append("ig_graphql")
                    gql_res = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, gql_res, emb_cap)
            else:
                # ۱) اولویت اول پست‌های /p/: ig_embed (در صورت JSON قطعی فوراً تمام می‌شود)
                tried.append("ig_embed")
                emb_res, emb_cap, looks_carousel = await _extract_instagram_embed(
                    shortcode, raw_url, canonical, url_hash
                )
                result = emb_res
                authoritative_embed = bool(
                    emb_res and emb_res.source_layer in _AUTHORITATIVE_IG_EMBED_LAYERS
                )

                # ۲) اگر Embed قطعی نبود، سراغ ig_page_sjs
                if not authoritative_embed:
                    tried.append("ig_page_sjs")
                    sjs_res = await _extract_instagram_page_sjs(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, sjs_res, emb_cap)

                # ۳) در صورت نیاز سراغ میرورها (اولویت اول eeinstagram)
                if not authoritative_embed and (
                    not result
                    or (
                        result.source_layer != "ig_page_sjs"
                        and (not result.is_slideshow or looks_carousel)
                    )
                ):
                    tried.append("ig_mirror")
                    mir_res = await _extract_instagram_mirror(
                        shortcode, False, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, mir_res, emb_cap)

                # ۴) پشتیبان آخر
                if not result or not result.slides:
                    tried.append("ig_graphql")
                    gql_res = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, gql_res, emb_cap)

    elif platform == "x":
        tried.append("fxtwitter_api")
        result = await _extract_x_api(raw_url, canonical, url_hash)

    if not result and COBALT_API_URLS:
        tried.append("cobalt")
        result = await _extract_cobalt(raw_url, canonical, url_hash, platform)

    if not result:
        tried.append("yt_dlp")
        result = await _extract_ytdlp(raw_url, canonical, url_hash, platform)

    if not result or not result.slides:
        log.warning("Extraction failed for %s | tried=%s", canonical, tried)
        return ExtractionResult(
            ok=False,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform=platform,
            error="محتوای قابل دانلودی در این لینک پیدا نشد (ممکن است پیج خصوصی باشد یا لینک حذف شده باشد).",
            tried_layers=tried,
        )

    result.slides = await _probe_all_slides(result.slides)
    result.tried_layers = tried
    result.has_video = any(s.media_type == "video" for s in result.slides)
    result.has_music = bool(result.music_title) and not _is_original_audio_label(result.music_title)
    result.max_video_duration = max(
        int(result.max_video_duration or 0), _compute_max_video_duration(result.slides)
    )
    result.music_button_mode = determine_music_button_mode(
        result.has_video, result.music_title, result.max_video_duration
    )
    result.is_slideshow = len(result.slides) > 1

    log.info(
        "Extracted [%s] via %s | slides=%d | dur=%ds | music_mode=%s | cap_len=%d | tried=%s",
        platform,
        result.source_layer,
        len(result.slides),
        result.max_video_duration,
        result.music_button_mode,
        len(result.caption),
        tried,
    )

    await redis_pool.save_social_meta(
        url_hash,
        {
            "canonical_url": canonical,
            "platform": platform,
            "caption": result.caption,
            "author": result.author,
            "music_artist": result.music_artist,
            "music_title": result.music_title,
            "has_video": result.has_video,
            "has_music": result.has_music,
            "max_video_duration": result.max_video_duration,
            "music_button_mode": result.music_button_mode,
            "is_slideshow": result.is_slideshow,
            "slides_count": len(result.slides),
        },
    )

    return result


async def inspect_instagram_layers(raw_url: str) -> Dict[str, Any]:
    """تست زنده تک‌تک لایه‌های استخراج اینستاگرام جهت عیب‌یابی سریع در دستور ادمینی /inspect."""
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    shortcode = _extract_ig_shortcode(canonical)
    is_reel = "/reel/" in canonical.lower()
    report: Dict[str, Any] = {
        "canonical": canonical,
        "url_hash": url_hash,
        "shortcode": shortcode or "",
        "is_reel": is_reel,
        "layers": {},
    }
    if not shortcode:
        report["error"] = "Shortcode اینستاگرام در لینک پیدا نشد."
        return report

    async def _fmt(label: str, coro: Any) -> None:
        t0 = time.monotonic()
        try:
            res = await coro
            ms = int((time.monotonic() - t0) * 1000)
            if isinstance(res, tuple):
                ext_res, cap_extra, carousel_hint = res
                if ext_res:
                    report["layers"][label] = (
                        f"OK ({ms}ms) | slides={len(ext_res.slides)} | dur={ext_res.max_video_duration}s | "
                        f"music={ext_res.music_button_mode} | cap={len(ext_res.caption)}"
                    )
                else:
                    report["layers"][label] = (
                        f"EMPTY ({ms}ms) | cap={len(cap_extra)} | carousel_hint={carousel_hint}"
                    )
            elif isinstance(res, ExtractionResult) and res.slides:
                first_host = urlparse(res.slides[0].direct_url).hostname or ""
                report["layers"][label] = (
                    f"OK ({ms}ms) | slides={len(res.slides)} | dur={res.max_video_duration}s | "
                    f"music={res.music_button_mode} | cap={len(res.caption)} | host={first_host}"
                )
            else:
                report["layers"][label] = f"EMPTY ({ms}ms)"
        except Exception as exc:
            report["layers"][label] = f"ERR: {type(exc).__name__}: {str(exc)[:80]}"

    await asyncio.gather(
        _fmt("ig_embed", _extract_instagram_embed(shortcode, raw_url, canonical, url_hash)),
        _fmt("ig_page_sjs", _extract_instagram_page_sjs(shortcode, raw_url, canonical, url_hash)),
        _fmt(
            "eeinstagram",
            _extract_single_mirror_host(
                "eeinstagram.com", shortcode, is_reel, raw_url, canonical, url_hash
            ),
        ),
        _fmt(
            "kkinstagram",
            _extract_single_mirror_host(
                "kkinstagram.com", shortcode, is_reel, raw_url, canonical, url_hash
            ),
        ),
        _fmt(
            "vxinstagram",
            _extract_single_mirror_host(
                "vxinstagram.com", shortcode, is_reel, raw_url, canonical, url_hash
            ),
        ),
        _fmt(
            "zzinstagram",
            _extract_single_mirror_host(
                "zzinstagram.com", shortcode, is_reel, raw_url, canonical, url_hash
            ),
        ),
        _fmt("ig_graphql", _extract_instagram_graphql(shortcode, raw_url, canonical, url_hash)),
    )
    return report


# =========================================================
# ۱۱. دانلود فایل روی سرور دوم (فقط هنگام نیاز: لینک موقت، DASH یا کانال پل)
# =========================================================

def _ytdlp_download_file_sync(
    source_url: str, output_template: str, platform: str
) -> Optional[Path]:
    base_opts = _build_ytdlp_base_opts(platform)
    has_cookies = bool(base_opts.get("cookiefile"))
    profiles = (
        _build_youtube_client_profiles(has_cookies)
        if platform == "youtube"
        else [("default", {}, has_cookies)]
    )

    fmt_selector = (
        f"best[ext=mp4][filesize<={MAX_UPLOAD_VIDEO_BYTES}]/"
        f"bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
        f"bestvideo[height<=480][ext=mp4]+bestaudio[ext=m4a]/"
        f"bestvideo[height<=480]+bestaudio/"
        f"best[height<=720]/best"
    )
    expected_mp4 = Path(output_template.replace("%(ext)s", "mp4"))

    for profile_name, extra_opts, use_cookies in profiles:
        opts = dict(base_opts)
        opts.update(extra_opts)
        if not use_cookies:
            opts.pop("cookiefile", None)
        opts.update(
            {
                "skip_download": False,
                "noplaylist": True,
                "format": fmt_selector,
                "merge_output_format": "mp4",
                "outtmpl": output_template,
                "max_filesize": MAX_UPLOAD_VIDEO_BYTES,
            }
        )
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(source_url, download=True)
                if not info:
                    continue
                if expected_mp4.exists() and expected_mp4.stat().st_size > 1024:
                    return expected_mp4
                filename = ydl.prepare_filename(info)
                p = Path(filename)
                if p.exists() and p.stat().st_size > 1024:
                    return p
                mp4_p = p.with_suffix(".mp4")
                if mp4_p.exists() and mp4_p.stat().st_size > 1024:
                    return mp4_p
        except Exception as exc:
            log.warning(
                "yt-dlp file download failed [%s] for %s: %s",
                profile_name,
                source_url,
                str(exc).replace("\n", " ")[:240],
            )
            continue
    return None


async def download_slide_to_temp(
    slide: MediaSlide,
    fallback_page_url: str = "",
    platform: str = "social",
) -> Optional[TempFileRecord]:
    max_allowed = (
        MAX_UPLOAD_PHOTO_BYTES if slide.media_type == "photo" else MAX_UPLOAD_VIDEO_BYTES
    )
    url_limit = (
        TELEGRAM_URL_PHOTO_MAX_BYTES
        if slide.media_type == "photo"
        else TELEGRAM_URL_VIDEO_MAX_BYTES
    )
    default_ext = ".jpg" if slide.media_type == "photo" else ".mp4"

    async with _heavy_semaphore:
        fid, tmp_path = temp_store.allocate_path(default_ext)
        downloaded_ok = False

        if slide.direct_url:
            client = _get_http_client()
            headers = {"User-Agent": DEFAULT_BROWSER_UA, **(slide.headers or {})}
            try:
                async with client.stream(
                    "GET",
                    slide.direct_url,
                    headers=headers,
                    follow_redirects=True,
                    timeout=httpx.Timeout(DOWNLOAD_TIMEOUT_SECONDS, connect=10.0),
                ) as resp:
                    if resp.status_code in (200, 206):
                        ct = (resp.headers.get("content-type") or "").lower()
                        if "text/html" not in ct:
                            written = 0
                            async with aiofiles.open(tmp_path, "wb") as f:
                                async for chunk in resp.aiter_bytes(chunk_size=131072):
                                    written += len(chunk)
                                    if written > max_allowed:
                                        raise ValueError("FILE_TOO_LARGE")
                                    await f.write(chunk)
                            if written > 1024:
                                downloaded_ok = True
            except ValueError as ve:
                tmp_path.unlink(missing_ok=True)
                if str(ve) == "FILE_TOO_LARGE":
                    slide.too_large = True
                    return None
            except Exception as exc:
                tmp_path.unlink(missing_ok=True)
                log.debug("Direct stream download failed: %s", exc)

        if not downloaded_ok and fallback_page_url and slide.media_type == "video":
            tmpl = str(temp_store.base_dir / f"{fid}.%(ext)s")
            yt_path = await asyncio.to_thread(
                _ytdlp_download_file_sync, fallback_page_url, tmpl, platform
            )
            if yt_path and yt_path.exists():
                if yt_path.stat().st_size > max_allowed:
                    yt_path.unlink(missing_ok=True)
                    slide.too_large = True
                    return None
                tmp_path = yt_path
                downloaded_ok = True

        if not downloaded_ok or not tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
            return None

        actual_size = tmp_path.stat().st_size
        slide.size_bytes = actual_size
        slide.needs_bridge = actual_size > url_limit

        rec = temp_store.register_file(
            path=tmp_path,
            media_type=slide.media_type,
            file_id=fid,
        )
        slide.temp_file_id = rec.file_id
        slide.temp_url = rec.signed_url
        slide.local_path = str(rec.path)
        return rec


# =========================================================
# ۱۲. موتور تشخیص موزیک درخواستی (On-Demand: ffmpeg + Shazam + ACRCloud + Groq)
# =========================================================

async def _extract_audio_sample_ffmpeg(
    source_input: str,
    out_mp3: Path,
    start_sec: int = 0,
    duration_sec: int = 15,
    extra_headers: Optional[Dict[str, str]] = None,
) -> bool:
    cmd: List[str] = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y"]

    if source_input.startswith(("http://", "https://")) and extra_headers:
        header_lines = "".join(f"{k}: {v}\r\n" for k, v in extra_headers.items())
        if header_lines:
            cmd.extend(["-headers", header_lines])

    if start_sec > 0 and not source_input.startswith(("http://", "https://")):
        cmd.extend(["-ss", str(start_sec)])

    cmd.extend(["-i", source_input])

    if start_sec > 0 and source_input.startswith(("http://", "https://")):
        cmd.extend(["-ss", str(start_sec)])

    cmd.extend(
        [
            "-t", str(duration_sec),
            "-vn",
            "-ac", "1",
            "-ar", "44100",
            "-b:a", "128k",
            "-f", "mp3",
            str(out_mp3),
        ]
    )

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=30.0)
        if proc.returncode == 0 and out_mp3.exists() and out_mp3.stat().st_size > 4096:
            return True
        if stderr_bytes:
            log.debug("ffmpeg sample error: %s", stderr_bytes.decode("utf-8", "ignore")[:200])
    except Exception as exc:
        log.debug("ffmpeg execution failed: %s", exc)
    return False


async def _recognize_with_shazam(audio_path: Path) -> Optional[RecognizedTrack]:
    try:
        from shazamio import Shazam

        shazam = Shazam()
        if hasattr(shazam, "recognize"):
            out = await asyncio.wait_for(shazam.recognize(str(audio_path)), timeout=20.0)
        else:
            out = await asyncio.wait_for(shazam.recognize_song(str(audio_path)), timeout=20.0)

        track = (out or {}).get("track") if isinstance(out, dict) else None
        if not isinstance(track, dict):
            return None

        title = (track.get("title") or "").strip()
        artist = (track.get("subtitle") or "").strip()
        if not title:
            return None

        images = track.get("images") or {}
        cover_url = images.get("coverarthq") or images.get("coverart") or ""
        return RecognizedTrack(
            ok=True,
            artist=artist,
            title=title,
            source="shazam",
            cover_url=cover_url,
            shazam_url=track.get("url") or "",
        )
    except Exception as exc:
        log.debug("Shazam failed: %s", exc)
        return None


async def _recognize_with_acrcloud(audio_path: Path) -> Optional[RecognizedTrack]:
    if not (ACRCLOUD_HOST and ACRCLOUD_ACCESS_KEY and ACRCLOUD_ACCESS_SECRET):
        return None
    try:
        audio_bytes = audio_path.read_bytes()
        timestamp = str(int(time.time()))
        string_to_sign = f"POST\n/v1/identify\n{ACRCLOUD_ACCESS_KEY}\naudio\n1\n{timestamp}"
        sign = base64.b64encode(
            hmac.new(
                ACRCLOUD_ACCESS_SECRET.encode("utf-8"),
                string_to_sign.encode("utf-8"),
                hashlib.sha1,
            ).digest()
        ).decode("utf-8")

        host = ACRCLOUD_HOST.replace("https://", "").replace("http://", "").strip("/")
        client = _get_http_client()
        resp = await client.post(
            f"https://{host}/v1/identify",
            data={
                "access_key": ACRCLOUD_ACCESS_KEY,
                "sample_bytes": str(len(audio_bytes)),
                "timestamp": timestamp,
                "signature": sign,
                "data_type": "audio",
                "signature_version": "1",
            },
            files={"sample": ("clip.mp3", audio_bytes, "audio/mpeg")},
            timeout=15.0,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        music_list = ((data.get("metadata") or {}).get("music")) or []
        if not music_list:
            return None

        best = music_list[0]
        title = (best.get("title") or "").strip()
        artists = best.get("artists") or []
        artist = (artists[0].get("name") or "").strip() if artists else ""
        if title:
            return RecognizedTrack(ok=True, artist=artist, title=title, source="acrcloud")
    except Exception as exc:
        log.debug("ACRCloud failed: %s", exc)
    return None


async def _recognize_lyrics_with_groq(audio_path: Path) -> Optional[RecognizedTrack]:
    global _groq_key_index
    if not GROQ_API_KEYS:
        return None

    audio_bytes = audio_path.read_bytes()
    client = _get_http_client()

    for offset in range(len(GROQ_API_KEYS)):
        key = GROQ_API_KEYS[(_groq_key_index + offset) % len(GROQ_API_KEYS)]
        try:
            resp = await client.post(
                "https://api.groq.com/openai/v1/audio/transcriptions",
                headers={"Authorization": f"Bearer {key}"},
                data={"model": "whisper-large-v3-turbo", "response_format": "json"},
                files={"file": ("clip.mp3", audio_bytes, "audio/mpeg")},
                timeout=18.0,
            )
            if resp.status_code == 200:
                _groq_key_index = (_groq_key_index + offset + 1) % len(GROQ_API_KEYS)
                text = (resp.json().get("text") or "").strip()
                words = [w for w in re.split(r"\s+", text) if len(w) > 1]
                if len(words) >= 4:
                    snippet = " ".join(words[:12])
                    return RecognizedTrack(
                        ok=True,
                        source="groq_lyrics",
                        lyrics_query=snippet,
                    )
                return None
        except Exception as exc:
            log.debug("Groq Whisper error: %s", exc)
            continue
    return None


async def recognize_music_from_source(
    source_input: str,
    url_hash: str = "",
    extra_headers: Optional[Dict[str, str]] = None,
    try_lyrics_fallback: bool = True,
) -> RecognizedTrack:
    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_rec_", dir=str(temp_store.base_dir)))
    try:
        async with _heavy_semaphore:
            for start_sec in (2, 15):
                clip_path = tmp_dir / f"sample_{start_sec}.mp3"
                ok = await _extract_audio_sample_ffmpeg(
                    source_input=source_input,
                    out_mp3=clip_path,
                    start_sec=start_sec,
                    duration_sec=14,
                    extra_headers=extra_headers,
                )
                if not ok:
                    if start_sec == 2:
                        ok = await _extract_audio_sample_ffmpeg(
                            source_input=source_input,
                            out_mp3=clip_path,
                            start_sec=0,
                            duration_sec=14,
                            extra_headers=extra_headers,
                        )
                    if not ok:
                        continue

                found = await _recognize_with_shazam(clip_path)
                if not found:
                    found = await _recognize_with_acrcloud(clip_path)

                if found and found.ok:
                    if url_hash:
                        await redis_pool.save_social_meta(
                            url_hash,
                            {
                                "music_artist": found.artist,
                                "music_title": found.title,
                                "music_cover": found.cover_url,
                                "music_source": found.source,
                                "has_music": True,
                                "music_button_mode": "official",
                            },
                        )
                    return found

            first_clip = tmp_dir / "sample_2.mp3"
            if try_lyrics_fallback and first_clip.exists():
                lyrics_found = await _recognize_lyrics_with_groq(first_clip)
                if lyrics_found and lyrics_found.ok:
                    return lyrics_found

        return RecognizedTrack(
            ok=False,
            error="موزیک مشخصی در این ویدیو شناسایی نشد (ممکن است فقط صدای مکالمه یا ریمیکس ناشناخته باشد).",
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def recognize_music_for_social_url(
    raw_url: str,
    slide_index: int = 0,
    force_audio_scan: bool = False,
) -> RecognizedTrack:
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)

    if not force_audio_scan:
        meta = await redis_pool.get_social_meta(url_hash)
        if meta and meta.get("music_title") and not _is_original_audio_label(str(meta.get("music_title"))):
            return RecognizedTrack(
                ok=True,
                artist=str(meta.get("music_artist") or ""),
                title=str(meta.get("music_title") or ""),
                source="meta_cache",
                cover_url=str(meta.get("music_cover") or ""),
            )

    extracted = await extract_social_media(canonical)
    if not extracted.ok:
        return RecognizedTrack(ok=False, error=extracted.error or "خطا در دسترسی به لینک.")

    if not force_audio_scan and extracted.has_music and extracted.music_title:
        return RecognizedTrack(
            ok=True,
            artist=extracted.music_artist,
            title=extracted.music_title,
            source="platform_meta",
        )

    video_slides = [s for s in extracted.slides if s.media_type == "video"]
    if not video_slides:
        return RecognizedTrack(
            ok=False,
            error="این محتوا فقط شامل عکس است و فایل ویدیویی برای تشخیص موزیک ندارد.",
        )

    target_slide = next((s for s in video_slides if s.index == slide_index), video_slides[0])

    res = RecognizedTrack(ok=False, error="خطا در خواندن فایل صوتی ویدیو.")
    if target_slide.direct_url:
        res = await recognize_music_from_source(
            source_input=target_slide.direct_url,
            url_hash=url_hash,
            extra_headers=target_slide.headers,
        )
        if res.ok:
            return res

    rec = await download_slide_to_temp(
        target_slide, fallback_page_url=canonical, platform=extracted.platform
    )
    if rec and rec.path.exists():
        try:
            return await recognize_music_from_source(
                source_input=str(rec.path),
                url_hash=url_hash,
            )
        finally:
            temp_store.delete_file(rec.file_id)

    return res
