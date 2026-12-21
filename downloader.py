"""
موتور مرکزی استخراج، دانلود چندلایه، مدیریت لینک‌های موقت امضاشده و تشخیص موزیک (On-Demand).

قابلیت‌ها:
1. تشخیص و استخراج لینک‌های سوشال (اینستاگرام تکی و اسلایدی، تیک‌تاک، یوتیوب شورتس، ایکس، پینترست، آپارات و...).
2. خط لوله چندلایه هوشمند:
   - اینستاگرام: GraphQL (پشتیبانی کامل از اسلایدشو، کپشن و متادیتای موزیک) + میرورهای مستقیم (kkinstagram) + Embed
   - ایکس/توییتر: API سریع FxTwitter / VxTwitter (تکی و اسلایدی + کپشن)
   - Cobalt API (در صورت تعریف شدن در متغیرها)
   - موتور جامع yt-dlp (پشتیبانی از اسلایدشو/entries، کوکی اختیاری و پروکسی)
3. سنجش حجم فایل بدون دانلود (HEAD / Range Probe) جهت اعمال شرط دقیق:
   - ویدیو ≤ 20MB و عکس ≤ 5MB ← ارسال مستقیم با HTTP URL (ترافیک خروجی صفر)
   - لینک‌های نیازمند هدر/کوکی (≤ 20MB / ≤ 5MB) ← دانلود روی سرور دوم و تولید لینک موقت امضاشده
   - فایل‌های سنگین (> 20MB تا 45MB ویدیو یا > 5MB تا 10MB عکس) ← علامت‌گذاری برای انتقال از کانال خصوصی پل
4. تشخیص موزیک درخواستی (On-Demand): استخراج ۱۵ ثانیه صدا با ffmpeg + Shazam + ACRCloud + استخراج شعر با Groq Whisper.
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
import os
import re
import shutil
import tempfile
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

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
# ۱. الگوهای تشخیص لینک شبکه‌های اجتماعی و تنظیمات شبکه
# =========================================================

SOCIAL_URL_RE = re.compile(
    r"(https?://(?:www\.|m\.|mobile\.|vt\.|vm\.|d\.)?"
    r"(?:instagram\.com|instagr\.am|ddinstagram\.com|kkinstagram\.com|vxinstagram\.com|"
    r"tiktok\.com|youtube\.com|youtu\.be|x\.com|twitter\.com|fxtwitter\.com|vxtwitter\.com|"
    r"pin\.it|pinterest\.com|aparat\.com|reddit\.com|redd\.it|facebook\.com|fb\.watch|"
    r"threads\.net|threads\.com|soundcloud\.com|vimeo\.com|dailymotion\.com|twitch\.tv)"
    r"[^\s<>\"'\)\]]+)",
    re.IGNORECASE,
)

IG_SHORTCODE_RE = re.compile(
    r"instagram\.com/(?:p|reel|reels|tv)/([A-Za-z0-9_-]{5,})",
    re.IGNORECASE,
)

X_STATUS_RE = re.compile(
    r"(?:x|twitter)\.com/([^/]+)/status/(\d+)",
    re.IGNORECASE,
)

DEFAULT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

TELEGRAM_BOT_UA = "TelegramBot (like TwitterBot)"

# دامنه‌هایی که سرورهای تلگرام معمولاً لینک مستقیم آن‌ها را بدون کوکی قبول می‌کنند
TELEGRAM_FRIENDLY_HOSTS = (
    "fbcdn.net",
    "cdninstagram.com",
    "twimg.com",
    "pinimg.com",
    "redd.it",
    "redditmedia.com",
    "aparat.com",
    "cdn.aparat.com",
)

# دامنه‌هایی که به علت قفل روی IP/Referer معمولاً برای HTTP URL مستقیم تلگرام خطا می‌دهند
TELEGRAM_UNFRIENDLY_HOSTS = (
    "googlevideo.com",
    "tiktokcdn.com",
    "tiktokv.com",
    "byteoversea.com",
    "ibytedtos.com",
    "muscdn.com",
)

# شناسه GraphQL عمومی اینستاگرام برای دریافت جزئیات پست، اسلایدها، کپشن و موزیک
IG_WEB_APP_ID = "936619743392459"
IG_GRAPHQL_DOC_ID = "10015901848480474"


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
    # تصمیم هوشمند ارسال بر اساس شرط حجم (≤20MB ویدیو / ≤5MB عکس)
    telegram_direct_safe: bool = False
    needs_bridge: bool = False
    too_large: bool = False
    # مقادیر پرشده در صورت دانلود روی سرور دوم (لینک موقت یا کانال پل)
    temp_file_id: str = ""
    temp_url: str = ""
    local_path: str = ""

    def to_public_dict(self) -> Dict[str, Any]:
        """خروجی ایمن و سبک برای ارسال در JSON پاسخ Worker API (بدون مسیر دیسک محلی)."""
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
            "is_slideshow": self.is_slideshow,
            "error": self.error,
            "tried_layers": self.tried_layers,
        }


@dataclass
class RecognizedTrack:
    ok: bool
    artist: str = ""
    title: str = ""
    source: str = ""  # "meta_cache" | "shazam" | "acrcloud" | "groq_lyrics"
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
    media_type: str  # "video" | "photo" | "audio"
    filename: str
    mime_type: str
    size_bytes: int
    expires_at: float
    signed_url: str


class TempMediaStore:
    """
    نگهداری امن فایل‌های موقت دانلودشده روی دیسک Railway دوم با لینک امضاشده کوتاه‌عمر.
    باعث می‌شود سرور تلگرام فایل‌های زیر ۲۰MB (و MP3ها) را مستقیم از Railway دوم بکشد
    و ترافیک خروجی Railway اول (@AIOctabot) دقیقاً صفر بماند.
    """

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

        # اگر فایل خارج از پوشه موقت باشد، به داخل پوشه موقت منتقل می‌شود
        target_path = self.base_dir / f"{fid}{ext}"
        if path.resolve() != target_path.resolve():
            shutil.move(str(path), str(target_path))

        size_bytes = target_path.stat().st_size if target_path.exists() else 0
        guessed_mime = mime_type or mimetypes.guess_type(target_path.name)[0] or "application/octet-stream"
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
        # حذف پسوند از شناسه فایل در مسیر /temp/{file_id}.{ext}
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

        # پاک‌سازی فایل‌های یتیم باقی‌مانده روی دیسک (قدیمی‌تر از ۲ برابر TTL)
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
    """استخراج اولین لینک شبکه اجتماعی معتبر از متن پیام کاربر."""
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
    """دیکد کردن کوکی Base64 اختیاری و ذخیره روی دیسک موقت جهت مصرف yt-dlp."""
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
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned[:3800]


def _is_telegram_friendly_url(url: str, headers: Dict[str, str]) -> bool:
    """بررسی اینکه آیا سرورهای تلگرام می‌توانند فایل را مستقیم از این URL دانلود کنند یا خیر."""
    if not url or not url.startswith(("http://", "https://")):
        return False
    # لینک‌های نیازمند کوکی یا هدر Authorization برای تلگرام قابل دانلود مستقیم نیستند
    lower_headers = {k.lower() for k in (headers or {}).keys()}
    if "cookie" in lower_headers or "authorization" in lower_headers:
        return False

    host = (urlparse(url).hostname or "").lower()
    if any(bad in host for bad in TELEGRAM_UNFRIENDLY_HOSTS):
        return False
    if any(good in host for good in TELEGRAM_FRIENDLY_HOSTS):
        return True
    # لینک‌های عمومی سایر هاست‌ها بدون Referer اجباری نیز قابل امتحان هستند
    return "referer" not in lower_headers


# =========================================================
# ۵. سنجش حجم فایل بدون دانلود (Probe) و اعمال شرط حجم
# =========================================================

async def _probe_slide_size(slide: MediaSlide) -> MediaSlide:
    """
    تشخیص دقیق حجم فایل و نوع محتوا فقط با خواندن هدر (HEAD یا Range: bytes=0-0)
    و تنظیم پرچم‌های telegram_direct_safe / needs_bridge / too_large.
    """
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

        # پشتیبان در صورت مسدود بودن HEAD: درخواست یک بایت اول برای خواندن Content-Range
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

    # اعمال دقیق شرط حجم توافق‌شده:
    # ویدیو ≤ 20MB و عکس ≤ 5MB ← اولویت با HTTP URL مستقیم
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
        # بزرگ‌تر از سقف HTTP URL تلگرام (20MB ویدیو / 5MB عکس) ← نیازمند آپلود و کانال پل
        slide.telegram_direct_safe = False
        slide.needs_bridge = True
    else:
        # کمتر یا مساوی حد مجاز (یا نامشخص روی هاست سازگار با تلگرام)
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
# ۶. لایه‌های استخراج اینستاگرام (GraphQL / Mirrors / Embed)
# =========================================================

def _extract_ig_shortcode(url: str) -> Optional[str]:
    m = IG_SHORTCODE_RE.search(url)
    return m.group(1) if m else None


def _parse_ig_node_to_result(
    node: Dict[str, Any], raw_url: str, canonical: str, url_hash: str, layer_name: str
) -> Optional[ExtractionResult]:
    """تبدیل آبجکت استاندارد GraphQL اینستاگرام به ExtractionResult کامل (تکی و اسلایدی)."""
    slides: List[MediaSlide] = []

    # بررسی پست اسلایدی (Carousel / Sidecar)
    sidecar = (node.get("edge_sidecar_to_children") or {}).get("edges") or []
    if sidecar:
        for idx, edge in enumerate(sidecar[:MAX_SLIDES_PER_POST]):
            child = edge.get("node") or {}
            is_vid = bool(child.get("is_video") or child.get("video_url"))
            media_url = child.get("video_url") if is_vid else child.get("display_url")
            if not media_url:
                continue
            dims = child.get("dimensions") or {}
            slides.append(
                MediaSlide(
                    index=idx,
                    media_type="video" if is_vid else "photo",
                    direct_url=media_url,
                    width=int(dims.get("width") or 0),
                    height=int(dims.get("height") or 0),
                    duration=int(float(child.get("video_duration") or 0)),
                    thumb_url=child.get("display_url") or "",
                )
            )
    else:
        is_vid = bool(node.get("is_video") or node.get("video_url"))
        media_url = node.get("video_url") if is_vid else node.get("display_url")
        if media_url:
            dims = node.get("dimensions") or {}
            slides.append(
                MediaSlide(
                    index=0,
                    media_type="video" if is_vid else "photo",
                    direct_url=media_url,
                    width=int(dims.get("width") or 0),
                    height=int(dims.get("height") or 0),
                    duration=int(float(node.get("video_duration") or 0)),
                    thumb_url=node.get("display_url") or "",
                )
            )

    if not slides:
        return None

    # استخراج متن کامل کپشن
    caption = ""
    cap_edges = (node.get("edge_media_to_caption") or {}).get("edges") or []
    if cap_edges and isinstance(cap_edges[0], dict):
        caption = _clean_caption((cap_edges[0].get("node") or {}).get("text") or "")

    # نام صاحب پیج
    owner = node.get("owner") or {}
    author = owner.get("username") or owner.get("full_name") or ""

    # استخراج متادیتای رسمی موزیک ریلز (در صورت وجود)
    music_info = node.get("clips_music_attribution_info") or {}
    music_artist = (music_info.get("artist_name") or "").strip()
    music_title = (music_info.get("song_name") or "").strip()
    if music_title.lower() in {"original audio", "صدای اصلی", "original sound"}:
        music_artist, music_title = "", ""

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
        has_video=any(s.media_type == "video" for s in slides),
        is_slideshow=len(slides) > 1,
    )


async def _extract_instagram_graphql(
    shortcode: str, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    """لایه GraphQL اینستاگرام: کامل‌ترین منبع برای پست‌های اسلایدی، کپشن و موزیک."""
    client = _get_http_client()
    headers = {
        "User-Agent": DEFAULT_BROWSER_UA,
        "X-IG-App-ID": IG_WEB_APP_ID,
        "X-ASBD-ID": "129477",
        "X-Requested-With": "XMLHttpRequest",
        "Referer": f"https://www.instagram.com/p/{shortcode}/",
        "Origin": "https://www.instagram.com",
        "Accept": "*/*",
    }
    form_data = {
        "variables": json.dumps({"shortcode": shortcode}, separators=(",", ":")),
        "doc_id": IG_GRAPHQL_DOC_ID,
        "lsd": "AVqbxe3J_YA",
    }
    try:
        resp = await client.post(
            "https://www.instagram.com/api/graphql",
            headers={**headers, "X-FB-LSD": "AVqbxe3J_YA"},
            data=form_data,
            timeout=10.0,
        )
        if resp.status_code == 200:
            payload = resp.json()
            node = (payload.get("data") or {}).get("xdt_shortcode_media")
            if isinstance(node, dict):
                res = _parse_ig_node_to_result(node, raw_url, canonical, url_hash, "ig_graphql")
                if res:
                    return res
    except Exception as exc:
        log.debug("IG GraphQL POST failed for %s: %s", shortcode, exc)

    # روش دوم GraphQL (GET قدیمی‌تر به عنوان پشتیبان سبک)
    try:
        resp = await client.get(
            "https://www.instagram.com/graphql/query/",
            params={
                "query_hash": "b3055c01b4b222b8a47dc12b090e4e64",
                "variables": json.dumps({"shortcode": shortcode}, separators=(",", ":")),
            },
            headers=headers,
            timeout=9.0,
        )
        if resp.status_code == 200:
            payload = resp.json()
            node = (payload.get("data") or {}).get("shortcode_media")
            if isinstance(node, dict):
                res = _parse_ig_node_to_result(node, raw_url, canonical, url_hash, "ig_graphql_get")
                if res:
                    return res
    except Exception as exc:
        log.debug("IG GraphQL GET failed for %s: %s", shortcode, exc)

    return None


async def _extract_instagram_embed(
    shortcode: str, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    """استخراج از صفحه Embed عمومی اینستاگرام (مناسب دریافت کپشن و رسانه بدون لاگین)."""
    client = _get_http_client()
    embed_url = f"https://www.instagram.com/p/{shortcode}/embed/captioned/"
    try:
        resp = await client.get(
            embed_url,
            headers={"User-Agent": DEFAULT_BROWSER_UA, "Accept-Language": "en-US,en;q=0.9"},
            timeout=10.0,
        )
        if resp.status_code != 200 or not resp.text:
            return None
        body = resp.text

        # تلاش برای یافتن JSON ساختاری داخل اسکریپت‌های صفحه Embed
        m_gql = re.search(r'"gql_data"\s*:\s*(\{.*?\})\s*,\s*"has_public_story"', body, re.DOTALL)
        if m_gql:
            try:
                raw_json = m_gql.group(1).encode("utf-8").decode("unicode_escape")
                gql_obj = json.loads(raw_json)
                node = gql_obj.get("shortcode_media") or gql_obj
                if isinstance(node, dict):
                    parsed = _parse_ig_node_to_result(
                        node, raw_url, canonical, url_hash, "ig_embed_json"
                    )
                    if parsed:
                        return parsed
            except Exception:
                pass

        # استخراج کپشن از کلاس Caption در HTML
        caption = ""
        m_cap = re.search(r'<div class="Caption"[^>]*>(.*?)</div>', body, re.DOTALL | re.IGNORECASE)
        if m_cap:
            text_only = re.sub(r"<br\s*/?>", "\n", m_cap.group(1), flags=re.IGNORECASE)
            text_only = re.sub(r"<[^>]+>", " ", text_only)
            caption = _clean_caption(text_only)

        # استخراج آدرس ویدیو یا تصویر اصلی
        slides: List[MediaSlide] = []
        m_vid = re.search(r'"video_url"\s*:\s*"([^"]+)"', body)
        if m_vid:
            vurl = m_vid.group(1).replace("\\u0026", "&").replace("\\/", "/")
            slides.append(MediaSlide(index=0, media_type="video", direct_url=vurl))
        else:
            m_img = re.search(
                r'<img[^>]+class="EmbeddedMediaImage"[^>]+src="([^"]+)"', body, re.IGNORECASE
            )
            if m_img:
                iurl = html.unescape(m_img.group(1))
                slides.append(MediaSlide(index=0, media_type="photo", direct_url=iurl))

        if slides:
            return ExtractionResult(
                ok=True,
                url=raw_url,
                canonical_url=canonical,
                url_hash=url_hash,
                platform="instagram",
                source_layer="ig_embed_html",
                slides=slides,
                caption=caption,
                has_video=any(s.media_type == "video" for s in slides),
                is_slideshow=len(slides) > 1,
            )
    except Exception as exc:
        log.debug("IG Embed failed for %s: %s", shortcode, exc)
    return None


async def _extract_instagram_mirror(
    shortcode: str, is_reel: bool, raw_url: str, canonical: str, url_hash: str
) -> Optional[ExtractionResult]:
    """
    لایه سریع میرورها (مثل kkinstagram.com با هدر TelegramBot):
    پشتیبانی از هر دو حالت ریدایرکت مستقیم 302 به fbcdn.net و استخراج تگ‌های OpenGraph.
    """
    client = _get_http_client()
    kind = "reel" if is_reel else "p"
    mirrors = (
        f"https://kkinstagram.com/{kind}/{shortcode}/",
        f"https://vxinstagram.com/{kind}/{shortcode}/",
        f"https://eeinstagram.com/{kind}/{shortcode}/",
    )

    for mirror_url in mirrors:
        try:
            # ابتدا بدون follow_redirects چک می‌کنیم تا ریدایرکت مستقیم به mp4/jpg شکار شود
            resp = await client.get(
                mirror_url,
                headers={"User-Agent": TELEGRAM_BOT_UA, "Accept": "*/*"},
                follow_redirects=False,
                timeout=9.0,
            )

            if resp.status_code in (301, 302, 303, 307, 308):
                loc = (resp.headers.get("location") or "").strip()
                if loc.startswith("http"):
                    is_img = bool(re.search(r"\.(jpg|jpeg|png|webp)(\?|$)", loc, re.IGNORECASE))
                    slide = MediaSlide(
                        index=0,
                        media_type="photo" if is_img else "video",
                        direct_url=loc,
                    )
                    return ExtractionResult(
                        ok=True,
                        url=raw_url,
                        canonical_url=canonical,
                        url_hash=url_hash,
                        platform="instagram",
                        source_layer=f"ig_mirror_302:{urlparse(mirror_url).hostname}",
                        slides=[slide],
                        has_video=not is_img,
                        is_slideshow=False,
                    )

            if resp.status_code == 200 and resp.text:
                page = resp.text
                caption = ""
                m_desc = re.search(
                    r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']',
                    page,
                    re.IGNORECASE,
                )
                if m_desc:
                    caption = _clean_caption(m_desc.group(1))

                slides: List[MediaSlide] = []
                # جمع‌آوری تمام og:video و og:image (ممکن است چند اسلاید داشته باشد)
                video_urls = re.findall(
                    r'<meta[^>]+property=["\']og:video(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
                    page,
                    re.IGNORECASE,
                )
                image_urls = re.findall(
                    r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
                    page,
                    re.IGNORECASE,
                )

                seen_u = set()
                for vu in video_urls:
                    clean_u = html.unescape(vu)
                    if clean_u.startswith("http") and clean_u not in seen_u:
                        seen_u.add(clean_u)
                        slides.append(MediaSlide(index=len(slides), media_type="video", direct_url=clean_u))

                # اگر ویدیو پیدا نشد، عکس‌ها را اضافه می‌کنیم
                if not slides:
                    for iu in image_urls:
                        clean_u = html.unescape(iu)
                        if clean_u.startswith("http") and clean_u not in seen_u:
                            seen_u.add(clean_u)
                            slides.append(MediaSlide(index=len(slides), media_type="photo", direct_url=clean_u))

                if slides:
                    return ExtractionResult(
                        ok=True,
                        url=raw_url,
                        canonical_url=canonical,
                        url_hash=url_hash,
                        platform="instagram",
                        source_layer=f"ig_mirror_og:{urlparse(mirror_url).hostname}",
                        slides=slides[:MAX_SLIDES_PER_POST],
                        caption=caption,
                        has_video=any(s.media_type == "video" for s in slides),
                        is_slideshow=len(slides) > 1,
                    )
        except Exception as exc:
            log.debug("Mirror %s failed: %s", mirror_url, exc)
            continue

    return None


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
            has_video=any(s.media_type == "video" for s in slides),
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
                return ExtractionResult(
                    ok=True,
                    url=raw_url,
                    canonical_url=canonical,
                    url_hash=url_hash,
                    platform=platform,
                    source_layer=f"cobalt:{urlparse(endpoint).hostname}",
                    slides=slides,
                    has_video=any(s.media_type == "video" for s in slides),
                    is_slideshow=len(slides) > 1,
                )
        except Exception as exc:
            log.debug("Cobalt %s failed: %s", endpoint, exc)
            continue
    return None


# =========================================================
# ۹. لایه جامع yt-dlp (پشتیبان همه‌پلتفرمی با پشتیبانی از اسلایدشو)
# =========================================================

def _build_ytdlp_base_opts(platform: str) -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": False,
        "playlistend": MAX_SLIDES_PER_POST,
        "socket_timeout": 15,
        "retries": 2,
        "extractor_retries": 2,
        "geo_bypass": True,
        "http_headers": {"User-Agent": DEFAULT_BROWSER_UA},
    }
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


def _pick_best_direct_format(info: Dict[str, Any]) -> Tuple[str, str, int, Dict[str, str]]:
    """انتخاب بهترین فرمت MP4 ترکیبی (صدا+تصویر) زیر سقف حجم مجاز از خروجی yt-dlp."""
    formats = info.get("formats") or []
    best_url = ""
    best_size = 0
    best_headers: Dict[str, str] = dict(info.get("http_headers") or {})

    # اولویت ۱: فایل MP4 دارای هم‌زمان صدا و تصویر (بدون نیاز به ادغام ffmpeg)
    muxed_mp4: List[Dict[str, Any]] = []
    for f in formats:
        u = f.get("url") or ""
        if not u or f.get("protocol") in ("m3u8", "m3u8_native", "http_dash_segments"):
            continue
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        ext = (f.get("ext") or "").lower()
        size = int(f.get("filesize") or f.get("filesize_approx") or 0)
        if vcodec != "none" and acodec != "none" and ext == "mp4":
            if size == 0 or size <= MAX_UPLOAD_VIDEO_BYTES:
                muxed_mp4.append(f)

    if muxed_mp4:
        # انتخاب باکیفیت‌ترین موردی که ترجیحاً زیر 20MB (سقف HTTP URL) باشد
        under_20 = [
            f for f in muxed_mp4
            if 0 < int(f.get("filesize") or f.get("filesize_approx") or 0) <= TELEGRAM_URL_VIDEO_MAX_BYTES
        ]
        pool = under_20 or muxed_mp4
        chosen = max(pool, key=lambda x: (int(x.get("height") or 0), float(x.get("tbr") or 0)))
        best_url = chosen.get("url") or ""
        best_size = int(chosen.get("filesize") or chosen.get("filesize_approx") or 0)
        if chosen.get("http_headers"):
            best_headers.update(chosen["http_headers"])
        return "video", best_url, best_size, best_headers

    # اولویت ۲: لینک مستقیم سطح بالای آبجکت yt-dlp
    direct = info.get("url") or ""
    ext = (info.get("ext") or "").lower()
    if direct:
        is_photo = ext in ("jpg", "jpeg", "png", "webp")
        size = int(info.get("filesize") or info.get("filesize_approx") or 0)
        return ("photo" if is_photo else "video"), direct, size, best_headers

    # اولویت ۳: اگر فقط تصویر موجود بود
    thumb = info.get("thumbnail") or ""
    if thumb and not formats:
        return "photo", thumb, 0, best_headers

    return "video", "", 0, best_headers


def _extract_ytdlp_sync(
    raw_url: str, canonical: str, url_hash: str, platform: str
) -> Optional[ExtractionResult]:
    opts = _build_ytdlp_base_opts(platform)
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(canonical, download=False)
    except Exception as exc:
        log.debug("yt-dlp extract failed for %s: %s", canonical, exc)
        return None

    if not isinstance(info, dict):
        return None

    entries = info.get("entries")
    items = [e for e in entries if isinstance(e, dict)] if isinstance(entries, list) else [info]
    slides: List[MediaSlide] = []

    for idx, entry in enumerate(items[:MAX_SLIDES_PER_POST]):
        mtype, durl, fsize, hdrs = _pick_best_direct_format(entry)
        if not durl:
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
        return None

    caption = _clean_caption(info.get("description") or info.get("title") or "")
    author = info.get("uploader") or info.get("channel") or info.get("creator") or ""
    music_artist = (info.get("artist") or info.get("creator") or "").strip()
    music_title = (info.get("track") or "").strip()
    if music_title.lower() in {"original sound", "original audio", "صدای اصلی"}:
        music_artist, music_title = "", ""

    return ExtractionResult(
        ok=True,
        url=raw_url,
        canonical_url=canonical,
        url_hash=url_hash,
        platform=platform,
        source_layer="yt_dlp",
        slides=slides,
        caption=caption,
        author=author,
        music_artist=music_artist,
        music_title=music_title,
        has_video=any(s.media_type == "video" for s in slides),
        is_slideshow=len(slides) > 1,
    )


async def _extract_ytdlp(
    raw_url: str, canonical: str, url_hash: str, platform: str
) -> Optional[ExtractionResult]:
    async with _heavy_semaphore:
        return await asyncio.to_thread(_extract_ytdlp_sync, raw_url, canonical, url_hash, platform)


# =========================================================
# ۱۰. هماهنگ‌کننده اصلی استخراج لینک (Entry Point اصلی)
# =========================================================

async def extract_social_media(raw_url: str) -> ExtractionResult:
    """
    اجرای خط لوله چندلایه استخراج، سنجش حجم تمام اسلایدها (شرط 20MB / 5MB)
    و ذخیره متادیتای مشترک (کپشن و موزیک) در استخر چنداکانتی Redis.
    """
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
                # برای ریلز: ابتدا میرور فوق‌سریع (مثل kkinstagram)، سپس GraphQL و Embed
                tried.append("ig_mirror")
                result = await _extract_instagram_mirror(
                    shortcode, True, raw_url, canonical, url_hash
                )
                # اگر میرور ریدایرکت ۳۰۰ بود و کپشن نداشت، سریع از GraphQL/Embed کپشن را تکمیل می‌کنیم
                if result and not result.caption:
                    meta_extra = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    ) or await _extract_instagram_embed(shortcode, raw_url, canonical, url_hash)
                    if meta_extra:
                        result.caption = meta_extra.caption or result.caption
                        result.author = meta_extra.author or result.author
                        result.music_artist = meta_extra.music_artist or result.music_artist
                        result.music_title = meta_extra.music_title or result.music_title
                        # اگر پست واقعاً چنداسلایدی بوده، لیست کامل اسلایدها جایگزین می‌شود
                        if len(meta_extra.slides) > len(result.slides):
                            result.slides = meta_extra.slides
                            result.is_slideshow = True
                            result.has_video = meta_extra.has_video

                if not result:
                    tried.append("ig_graphql")
                    result = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    )
                if not result:
                    tried.append("ig_embed")
                    result = await _extract_instagram_embed(
                        shortcode, raw_url, canonical, url_hash
                    )
            else:
                # برای پست‌های /p/ (که اغلب اسلایدی هستند): اول GraphQL تا تمام اسلایدها و کپشن یکجا بیاید
                tried.append("ig_graphql")
                result = await _extract_instagram_graphql(
                    shortcode, raw_url, canonical, url_hash
                )
                if not result:
                    tried.append("ig_embed")
                    result = await _extract_instagram_embed(
                        shortcode, raw_url, canonical, url_hash
                    )
                if not result:
                    tried.append("ig_mirror")
                    result = await _extract_instagram_mirror(
                        shortcode, False, raw_url, canonical, url_hash
                    )

    elif platform == "x":
        tried.append("fxtwitter_api")
        result = await _extract_x_api(raw_url, canonical, url_hash)

    # لایه Cobalt (در صورت تعریف شدن در Railway)
    if not result and COBALT_API_URLS:
        tried.append("cobalt")
        result = await _extract_cobalt(raw_url, canonical, url_hash, platform)

    # لایه نهایی جامع: yt-dlp (برای تیک‌تاک، یوتیوب، آپارات، پینترست و پشتیبان اینستاگرام)
    if not result:
        tried.append("yt_dlp")
        result = await _extract_ytdlp(raw_url, canonical, url_hash, platform)

    if not result or not result.slides:
        return ExtractionResult(
            ok=False,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform=platform,
            error="محتوای قابل دانلودی در این لینک پیدا نشد (ممکن است پیج خصوصی باشد یا لینک حذف شده باشد).",
            tried_layers=tried,
        )

    # سنجش حجم تک‌تک اسلایدها بدون دانلود فایل جهت تصمیم‌گیری HTTP URL در برابر آپلود
    result.slides = await _probe_all_slides(result.slides)
    result.tried_layers = tried
    result.has_video = any(s.media_type == "video" for s in result.slides)
    result.is_slideshow = len(result.slides) > 1

    # ذخیره متادیتای مشترک در استخر چنداکانتی Redis (جهت دکمه کپشن و تشخیص موزیک در هر دو ربات)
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
            "is_slideshow": result.is_slideshow,
            "slides_count": len(result.slides),
        },
    )

    return result


# =========================================================
# ۱۱. دانلود فایل روی سرور دوم (فقط هنگام نیاز: لینک موقت یا کانال پل)
# =========================================================

def _ytdlp_download_file_sync(
    source_url: str, output_template: str, platform: str
) -> Optional[Path]:
    opts = _build_ytdlp_base_opts(platform)
    opts.update(
        {
            "skip_download": False,
            "noplaylist": True,
            "format": (
                f"best[ext=mp4][filesize<={MAX_UPLOAD_VIDEO_BYTES}]/"
                f"bestvideo[ext=mp4][height<=1080]+bestaudio[ext=m4a]/"
                f"best[ext=mp4]/best"
            ),
            "merge_output_format": "mp4",
            "outtmpl": output_template,
            "max_filesize": MAX_UPLOAD_VIDEO_BYTES,
        }
    )
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(source_url, download=True)
            if not info:
                return None
            filename = ydl.prepare_filename(info)
            p = Path(filename)
            if p.exists():
                return p
            mp4_p = p.with_suffix(".mp4")
            if mp4_p.exists():
                return mp4_p
    except Exception as exc:
        log.warning("yt-dlp file download failed for %s: %s", source_url, exc)
    return None


async def download_slide_to_temp(
    slide: MediaSlide,
    fallback_page_url: str = "",
    platform: str = "social",
) -> Optional[TempFileRecord]:
    """
    دانلود استریمی یک اسلاید روی پوشه موقت سرور دوم با کنترل دقیق سقف حجم و ثبت لینک امضاشده.
    همچنین بر اساس حجم واقعی فایل دانلودشده، پرچم needs_bridge را به‌روزرسانی می‌کند.
    """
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

        # تلاش ۱: دانلود استریمی مستقیم با httpx (سریع و کم‌مصرف روی RAM)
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

        # تلاش ۲: اگر دانلود استریمی شکست خورد (مثل استریم‌های DASH/HLS یوتیوب)، دانلود با yt-dlp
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
    """استخراج یک کلیپ صوتی ۱۵ ثانیه‌ای سبک از فایل محلی یا لینک ویدیو با ffmpeg."""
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
    """لایه پشتیبان با چرخش کلیدهای Groq Whisper: استخراج یک خط از متن شعر جهت جستجو."""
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
                # حذف نویزهای کوتاه بی‌معنی و محدود کردن به ۱۲ کلمه کلیدی شعر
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
    """
    شناسایی موزیک از یک فایل محلی یا لینک مستقیم ویدیو/صوت (با بررسی دو بازه زمانی در صورت نیاز).
    """
    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_rec_", dir=str(temp_store.base_dir)))
    try:
        async with _heavy_semaphore:
            # امتحان ابتدا از ثانیه ۲ (عبور از سکوت آغازین ریلز) و در صورت نیافتن از ثانیه ۱۵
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
                        # اگر ویدیو خیلی کوتاه بود، از ثانیه ۰ تلاش کن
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
                            },
                        )
                    return found

            # لایه آخر: اگر Shazam و ACRCloud نیافتند، استخراج بخشی از شعر با Groq Whisper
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
    """
    شناسایی هوشمند موزیک یک لینک سوشال برای دکمه «🎵 تشخیص موزیک این محتوا»:
    لایه ۰: بررسی متادیتای کش‌شده در Redis (آنی و بدون مصرف CPU)
    لایه ۱: استخراج لینک ویدیو و اجرای تشخیص صوتی (Shazam / ACRCloud / Groq)
    """
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)

    # لایه ۰: استفاده فوری از متادیتای ذخیره‌شده در Redis (بدون اجرای دوباره ffmpeg و Shazam)
    if not force_audio_scan:
        meta = await redis_pool.get_social_meta(url_hash)
        if meta and meta.get("music_title"):
            return RecognizedTrack(
                ok=True,
                artist=str(meta.get("music_artist") or ""),
                title=str(meta.get("music_title") or ""),
                source="meta_cache",
                cover_url=str(meta.get("music_cover") or ""),
            )

    # استخراج لینک ویدیوی پست
    extracted = await extract_social_media(canonical)
    if not extracted.ok:
        return RecognizedTrack(ok=False, error=extracted.error or "خطا در دسترسی به لینک.")

    # اگر خود پلتفرم نام رسمی آهنگ را برگرداند (مثل ریلزهای اینستاگرام)
    if not force_audio_scan and extracted.music_title:
        return RecognizedTrack(
            ok=True,
            artist=extracted.music_artist,
            title=extracted.music_title,
            source="platform_meta",
        )

    # انتخاب اسلاید ویدیویی مدنظر (یا اولین ویدیوی موجود در پست اسلایدی)
    video_slides = [s for s in extracted.slides if s.media_type == "video"]
    if not video_slides:
        return RecognizedTrack(
            ok=False,
            error="این محتوا فقط شامل عکس است و فایل ویدیویی برای تشخیص موزیک ندارد.",
        )

    target_slide = next((s for s in video_slides if s.index == slide_index), video_slides[0])

    # تلاش ۱: استخراج ۱۵ ثانیه صدا مستقیم از لینک ویدیو توسط ffmpeg (بدون دانلود کل فایل)
    res = await recognize_music_from_source(
        source_input=target_slide.direct_url,
        url_hash=url_hash,
        extra_headers=target_slide.headers,
    )
    if res.ok:
        return res

    # تلاش ۲: اگر ffmpeg نتوانست لینک را مستقیم استریم کند، دانلود موقت و اسکن فایل محلی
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
