"""
موتور مرکزی استخراج، دانلود چندلایه، مدیریت پیشرفت زنده (Live Progress + Cancel)،
انتخاب هوشمند کیفیت (480p پیش‌فرض + 720p + 1080p + MP3 تطبیقی یوتیوب)،
اتصال به سرویس کمکی MTProto (بالای ۵۰ مگابایت) و تشخیص موزیک (On-Demand).

نسخه کامل بهینه‌شده (رفع مکث 12% و 18% + حفظ دقیق 480p/720p/1080p + ضد-تراتلینگ):
1. فعال‌سازی cachedir دیسک برای yt-dlp/Deno جهت حذف تأخیر تحلیل اولیه (12%)
2. دانلود مستقیم و موازی لینک‌های رمزگشایی‌شده ویدیو و صدا در تکه‌های 9MB روی IPv4 + ادغام فوری ffmpeg (حذف مکث 18%)
3. اولویت yt_cookie_default در استخراج برای دریافت کامل جدول فرمت‌ها (480p/720p/1080p و حجم دقیق)
4. قطع خودکار پروفایل کند زیر 120KB/s و سوییچ فوری به پروفایل‌های جایگزین با حفظ دقیق کیفیت 480p
5. پشتیبانی از ویدیوهای عریض (1920x800) و عمودی Shorts (480x854 / 720x1280 / 1080x1920)
6. استخراج MP3 یوتیوب با بیت‌ریت تطبیقی (128k ≤ 20m | 96k ≤ 45m | 64k mono ≤ 90m) و قفل رم
7. ارجاع شفاف فایل‌های بالای ۵۰ مگابایت به میکروسرویس MTProto همراه با پیشرفت زنده، Cancel و تایم‌اوت تراز‌شده (290s)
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
from urllib.parse import urljoin, urlparse

import aiofiles
import httpx
import yt_dlp

import config as _cfg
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
from credits_manager import CreditSettings, credits_manager
from redis_pool import compute_url_hash, normalize_social_url, redis_pool

log = logging.getLogger("octa.downloader")


# =========================================================
# ۱. تنظیمات سرویس کمکی MTProto و سقف‌های ایمن
# =========================================================

# سقف مدت‌زمان (ثانیه) برای نمایش دکمه «تشخیص موزیک» روی ویدیوهای غیر-یوتیوب
SMART_MUSIC_MAX_DURATION_SEC = 90
# حاشیه امن ۱ مگابایت کمتر از سقف ۵۰ مگابایت Bot API معمولی تلگرام
SAFE_VIDEO_BUDGET_BYTES = max(10 * 1024 * 1024, MAX_UPLOAD_VIDEO_BYTES - (1 * 1024 * 1024))


def _mtproto_url() -> str:
    return os.getenv("MTPROTO_UPLOADER_URL", "").strip().rstrip("/")


def _mtproto_secret() -> str:
    return os.getenv("MTPROTO_UPLOADER_SECRET", "").strip()


def _bridge_channel_id_env() -> int:
    raw = os.getenv("BRIDGE_CHANNEL_ID", "").strip()
    if not raw:
        raw = str(getattr(_cfg, "BRIDGE_CHANNEL_ID", "") or "").strip()
    try:
        return int(raw) if raw else 0
    except ValueError:
        return 0


def is_mtproto_ready(settings: Optional[CreditSettings] = None) -> bool:
    """بررسی فعال بودن تنظیمات و زیرساخت سرویس کمکی آپلود فایل‌های بالای ۵۰ مگابایت."""
    if settings is not None and not settings.mtproto_enabled:
        return False
    return bool(_mtproto_url() and _mtproto_secret() and _bridge_channel_id_env())


# =========================================================
# ۲. استثناها، مدیریت Jobهای زنده و کارت پیشرفت مدرن
# =========================================================

class DownloadCancelledError(Exception):
    """پرتاب می‌شود زمانی که کاربر دکمه «لغو عملیات» را بزند."""


class _ThrottledDownloadError(Exception):
    """پرتاب می‌شود زمانی که سرعت دانلود یک پروفایل بیش از چند ثانیه زیر 120KB/s بماند."""


@dataclass
class DownloadJob:
    job_id: str
    stage: str = "analyzing"  # analyzing | downloading | merging | uploading | done | cancelled | error
    percent: float = 0.0
    downloaded_bytes: int = 0
    total_bytes: int = 0
    speed_bps: float = 0.0
    quality_label: str = ""
    detail: str = ""
    cancelled: bool = False
    reached_upload_stage: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.job_id,
            "stage": self.stage,
            "percent": round(max(0.0, min(100.0, float(self.percent))), 1),
            "downloaded_bytes": int(self.downloaded_bytes or 0),
            "total_bytes": int(self.total_bytes or 0),
            "speed_bps": float(self.speed_bps or 0.0),
            "quality_label": self.quality_label,
            "detail": self.detail,
            "cancelled": self.cancelled,
            "reached_upload_stage": self.reached_upload_stage,
            "updated_at": self.updated_at,
        }


class JobRegistry:
    """رجیستری سبک در حافظه برای ردگیری پیشرفت زنده و لغو آنی عملیات دانلود/آپلود."""

    def __init__(self) -> None:
        self._jobs: Dict[str, DownloadJob] = {}
        self._pre_cancelled: Dict[str, float] = {}

    def create(self, job_id: Optional[str] = None, quality_label: str = "") -> DownloadJob:
        self.cleanup()
        jid = (job_id or "").strip() or uuid.uuid4().hex[:12]
        is_pre = jid in self._pre_cancelled
        job = DownloadJob(
            job_id=jid,
            stage="cancelled" if is_pre else "analyzing",
            percent=0.0 if is_pre else 8.0,
            quality_label=quality_label,
            cancelled=is_pre,
        )
        self._jobs[jid] = job
        return job

    def get(self, job_id: str) -> Optional[DownloadJob]:
        if not job_id:
            return None
        return self._jobs.get(job_id.strip())

    def update(self, job_id: str, **kwargs: Any) -> Optional[DownloadJob]:
        if not job_id:
            return None
        jid = job_id.strip()
        job = self._jobs.get(jid)
        if not job:
            return None
        if job.cancelled and kwargs.get("stage") != "cancelled":
            return job
        for k, v in kwargs.items():
            if hasattr(job, k) and v is not None:
                setattr(job, k, v)
        if kwargs.get("stage") == "uploading":
            job.reached_upload_stage = True
        job.updated_at = time.time()
        return job

    def has_reached_upload(self, job_id: Optional[str]) -> bool:
        if not job_id:
            return False
        job = self._jobs.get(job_id.strip())
        return bool(job and job.reached_upload_stage)

    def cancel(self, job_id: str) -> bool:
        if not job_id:
            return False
        jid = job_id.strip()
        now = time.time()
        self._pre_cancelled[jid] = now
        job = self._jobs.get(jid)
        if job:
            job.cancelled = True
            job.stage = "cancelled"
            job.updated_at = now
            return True
        return True

    def is_cancelled(self, job_id: Optional[str]) -> bool:
        if not job_id:
            return False
        jid = job_id.strip()
        if jid in self._pre_cancelled:
            return True
        job = self._jobs.get(jid)
        return bool(job and job.cancelled)

    def finish(self, job_id: str, stage: str = "done") -> None:
        if not job_id:
            return
        job = self._jobs.get(job_id.strip())
        if job and not job.cancelled:
            job.stage = stage
            if stage == "done":
                job.percent = 100.0
            job.updated_at = time.time()

    def cleanup(self, max_age_sec: int = 600) -> None:
        now = time.time()
        for jid in list(self._jobs.keys()):
            if now - self._jobs[jid].updated_at > max_age_sec:
                self._jobs.pop(jid, None)
        for jid in list(self._pre_cancelled.keys()):
            if now - self._pre_cancelled[jid] > max_age_sec:
                self._pre_cancelled.pop(jid, None)


job_registry = JobRegistry()


def _fmt_mb(num_bytes: int) -> str:
    if num_bytes <= 0:
        return "0 MB"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.0f} KB"
    return f"{num_bytes / (1024 * 1024):.1f} MB"


def _fmt_speed(bps: float) -> str:
    if bps <= 0:
        return ""
    if bps >= 1024 * 1024:
        return f"{bps / (1024 * 1024):.1f} MB/s"
    return f"{bps / 1024:.0f} KB/s"


def render_progress_bar(percent: float, blocks: int = 10) -> str:
    p = max(0.0, min(100.0, float(percent)))
    filled = int(round((p / 100.0) * blocks))
    filled = max(0, min(blocks, filled))
    return ("▰" * filled) + ("▱" * (blocks - filled))


def format_progress_card(job_data: Dict[str, Any]) -> str:
    """تولید متن کارت مدرن و زنده پیشرفت دانلود / پردازش / آپلود."""
    stage = str(job_data.get("stage") or "analyzing")
    pct = float(job_data.get("percent") or 0.0)
    dl = int(job_data.get("downloaded_bytes") or 0)
    total = int(job_data.get("total_bytes") or 0)
    speed = float(job_data.get("speed_bps") or 0.0)
    q_label = str(job_data.get("quality_label") or "").strip()
    q_tag = f" ({q_label})" if q_label else ""

    if stage == "cancelled":
        return "🚫 عملیات دانلود لغو شد."

    bar = render_progress_bar(pct, blocks=10)
    pct_int = int(round(max(0.0, min(100.0, pct))))

    if stage == "analyzing":
        return (
            f"🔍 در حال تحلیل لینک و آماده‌سازی{q_tag}...\n"
            f"{bar} {pct_int}%"
        )

    if stage == "merging":
        is_mp3 = "mp3" in q_label.lower()
        hdr = (
            f"🎧 در حال تبدیل به فایل صوتی MP3{q_tag}..."
            if is_mp3
            else f"⚙️ در حال پردازش و ادغام کیفیت{q_tag}..."
        )
        return f"{hdr}\n{bar} {pct_int}%"

    if stage == "uploading":
        header = f"☁️ در حال آپلود به تلگرام{q_tag}..."
    else:
        is_mp3 = "mp3" in q_label.lower()
        header = (
            f"🎧 در حال دریافت صدای ویدیو{q_tag}..."
            if is_mp3
            else f"📥 در حال دانلود ویدیو{q_tag}..."
        )

    lines = [header, f"{bar} {pct_int}%"]

    stats_parts: List[str] = []
    if dl > 0 and total > 0:
        stats_parts.append(f"📦 {_fmt_mb(dl)} / {_fmt_mb(total)}")
    elif dl > 0:
        stats_parts.append(f"📦 {_fmt_mb(dl)}")
    elif total > 0:
        stats_parts.append(f"📦 {_fmt_mb(total)}")

    sp_str = _fmt_speed(speed)
    if sp_str:
        stats_parts.append(f"⚡ {sp_str}")

    if stats_parts:
        lines.append("  •  ".join(stats_parts))

    return "\n".join(lines)


class ProgressFileReader:
    """
    پوسته فایل برای ارسال multipart در httpx که پیشرفت واقعی آپلود به تلگرام را
    زنده در job_registry ثبت می‌کند و با کلیک روی لغو، آپلود را متوقف می‌سازد.
    """

    def __init__(self, path: Path, job_id: str = "", quality_label: str = "") -> None:
        self._path = path
        self._fp = path.open("rb")
        self._size = path.stat().st_size if path.exists() else 0
        self._job_id = job_id
        self._quality_label = quality_label
        self._sent = 0
        self._start_t = time.monotonic()
        self._last_upd = 0.0
        self.name = path.name

        if self._job_id:
            job_registry.update(
                self._job_id,
                stage="uploading",
                percent=2.0,
                downloaded_bytes=0,
                total_bytes=self._size,
                speed_bps=0.0,
                quality_label=self._quality_label or None,
            )

    def __len__(self) -> int:
        return self._size

    def seek(self, offset: int, whence: int = 0) -> int:
        return self._fp.seek(offset, whence)

    def tell(self) -> int:
        return self._fp.tell()

    def read(self, size: int = -1) -> bytes:
        if self._job_id and job_registry.is_cancelled(self._job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        chunk = self._fp.read(size)
        if chunk and self._job_id:
            self._sent += len(chunk)
            now = time.monotonic()
            if now - self._last_upd >= 0.25 or self._sent >= self._size:
                elapsed = max(0.05, now - self._start_t)
                pct = (self._sent / self._size * 100.0) if self._size > 0 else 50.0
                job_registry.update(
                    self._job_id,
                    stage="uploading",
                    percent=min(99.0, pct),
                    downloaded_bytes=self._sent,
                    total_bytes=self._size,
                    speed_bps=self._sent / elapsed,
                )
                self._last_upd = now
        return chunk

    def close(self) -> None:
        try:
            self._fp.close()
        except Exception:
            pass

    def __enter__(self) -> "ProgressFileReader":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


# =========================================================
# ۳. الگوهای تشخیص لینک، تنظیمات شبکه و آستانه هوشمند موزیک
# =========================================================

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
# ۴. مدل‌های داده (ساختار اسلاید، کیفیت، خروجی استخراج و موزیک)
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
    needs_mtproto: bool = False
    too_large: bool = False
    temp_file_id: str = ""
    temp_url: str = ""
    local_path: str = ""
    format_selector: str = ""
    source_profile: str = ""
    video_stream_url: str = ""
    audio_stream_url: str = ""
    quality_height: int = 0
    fps: float = 0.0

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
            "needs_mtproto": self.needs_mtproto,
            "too_large": self.too_large,
            "temp_file_id": self.temp_file_id,
            "temp_url": self.temp_url,
            "quality_height": self.quality_height,
            "fps": self.fps,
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
    title: str = ""
    caption: str = ""
    author: str = ""
    music_artist: str = ""
    music_title: str = ""
    has_video: bool = False
    has_music: bool = False
    max_video_duration: int = 0
    music_button_mode: str = "none"  # "official" | "detect" | "none"
    quality_mode: str = "standard"  # "standard" | "720" | "1080" | "mp3" | "hd"
    current_height: int = 0
    max_available_height: int = 0
    has_higher_quality: bool = False
    hd_target_height: int = 0
    audio_only_card: bool = False
    can_720: bool = False
    can_1080: bool = False
    can_mp3: bool = False
    est_720_mb: int = 0
    est_1080_mb: int = 0
    est_mp3_mb: int = 0
    needs_mtproto_720: bool = False
    needs_mtproto_1080: bool = False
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
            "title": self.title,
            "caption": self.caption,
            "author": self.author,
            "music_artist": self.music_artist,
            "music_title": self.music_title,
            "has_video": self.has_video,
            "has_music": self.has_music,
            "max_video_duration": self.max_video_duration,
            "music_button_mode": self.music_button_mode,
            "quality_mode": self.quality_mode,
            "current_height": self.current_height,
            "max_available_height": self.max_available_height,
            "has_higher_quality": self.has_higher_quality,
            "hd_target_height": self.hd_target_height,
            "audio_only_card": self.audio_only_card,
            "can_720": self.can_720,
            "can_1080": self.can_1080,
            "can_mp3": self.can_mp3,
            "est_720_mb": self.est_720_mb,
            "est_1080_mb": self.est_1080_mb,
            "est_mp3_mb": self.est_mp3_mb,
            "needs_mtproto_720": self.needs_mtproto_720,
            "needs_mtproto_1080": self.needs_mtproto_1080,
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
# ۵. مدیریت فایل‌های موقت و لینک‌های امضاشده (HMAC Temp URL)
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
# ۶. توابع کمکی شبکه، تشخیص لینک، پلتفرم، کوکی و پاکسازی کپشن
# =========================================================

_heavy_semaphore = asyncio.Semaphore(MAX_CONCURRENT_HEAVY_JOBS)
_long_audio_semaphore = asyncio.Semaphore(1)
_http_client: Optional[httpx.AsyncClient] = None
_http_loop_id: Optional[int] = None
_mtproto_http: Optional[httpx.AsyncClient] = None
_mtproto_loop_id: Optional[int] = None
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


def _get_mtproto_http() -> httpx.AsyncClient:
    """کلاینت مستقل بدون پراکسی برای ارتباط مستقیم با میکروسرویس کمکی MTProto روی Railway."""
    global _mtproto_http, _mtproto_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _mtproto_http is None or _mtproto_http.is_closed or _mtproto_loop_id != loop_id:
        _mtproto_http = httpx.AsyncClient(
            http2=False,
            timeout=httpx.Timeout(300.0, connect=15.0),
            limits=httpx.Limits(max_connections=16, max_keepalive_connections=6),
        )
        _mtproto_loop_id = loop_id
    return _mtproto_http


async def close_downloader() -> None:
    global _http_client, _http_loop_id, _mtproto_http, _mtproto_loop_id
    for cli in (_http_client, _mtproto_http):
        if cli and not cli.is_closed:
            try:
                await cli.aclose()
            except Exception:
                pass
    _http_client = None
    _http_loop_id = None
    _mtproto_http = None
    _mtproto_loop_id = None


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


_IG_OG_PREFIX_RE = re.compile(
    r'^(?:[\d.,KMBkmb]+\s+likes?,\s*[\d.,KMBkmb]+\s+comments?\s*-\s*.+?:\s*)(?:["“«](.*)["”»]\.?|(.*))$',
    re.DOTALL | re.IGNORECASE,
)
_IG_ON_INSTAGRAM_RE = re.compile(
    r'^.+?\s+on\s+Instagram:\s*(?:["“«](.*)["”»]\.?|(.*))$',
    re.DOTALL | re.IGNORECASE,
)


def _strip_ig_og_wrapper(text: str) -> str:
    """استخراج متن خالص کپشن از قالب پیش‌فرض og:description اینستاگرام."""
    s = html.unescape(text or "").strip()
    if not s:
        return ""
    for pat in (_IG_OG_PREFIX_RE, _IG_ON_INSTAGRAM_RE):
        m = pat.match(s)
        if m:
            inner = (m.group(1) if m.group(1) is not None else m.group(2)) or ""
            return inner.strip()
    return s


def _clean_caption(text: str) -> str:
    if not text:
        return ""
    cleaned = _strip_ig_og_wrapper(text).replace("\r\n", "\n").strip()
    low = cleaned.lower()
    if low in {
        "instagram",
        "login • instagram",
        "view on instagram",
        "watch on instagram",
        "vxinstagram",
        "kkinstagram",
        "eeinstagram",
        "ddinstagram",
    }:
        return ""
    if "create an account or log in to instagram" in low:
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
# ۷. سنجش حجم فایل بدون دانلود (Probe) و اعمال شرط حجم/MTProto
# =========================================================

async def _probe_slide_size(
    slide: MediaSlide,
    max_video_bytes: int = MAX_UPLOAD_VIDEO_BYTES,
    allow_mtproto: bool = False,
) -> MediaSlide:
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
        else max(MAX_UPLOAD_VIDEO_BYTES, max_video_bytes)
    )

    if slide.size_bytes > upload_limit:
        slide.too_large = True
        slide.telegram_direct_safe = False
        slide.needs_bridge = False
        slide.needs_mtproto = False
    elif slide.media_type == "video" and slide.size_bytes > SAFE_VIDEO_BUDGET_BYTES:
        if allow_mtproto:
            slide.too_large = False
            slide.telegram_direct_safe = False
            slide.needs_bridge = True
            slide.needs_mtproto = True
        else:
            slide.too_large = True
            slide.telegram_direct_safe = False
            slide.needs_bridge = False
            slide.needs_mtproto = False
    elif slide.size_bytes > url_limit:
        slide.telegram_direct_safe = False
        slide.needs_bridge = True
        slide.needs_mtproto = False
    else:
        slide.needs_bridge = False
        slide.needs_mtproto = False
        slide.telegram_direct_safe = _is_telegram_friendly_url(slide.direct_url, slide.headers)

    return slide


async def _probe_all_slides(
    slides: List[MediaSlide],
    max_video_bytes: int = MAX_UPLOAD_VIDEO_BYTES,
    allow_mtproto: bool = False,
) -> List[MediaSlide]:
    if not slides:
        return []
    capped = slides[:MAX_SLIDES_PER_POST]
    results = await asyncio.gather(
        *(
            _probe_slide_size(s, max_video_bytes=max_video_bytes, allow_mtproto=allow_mtproto)
            for s in capped
        )
    )
    for i, slide in enumerate(results):
        slide.index = i
    return list(results)


# =========================================================
# ۸. لایه‌های استخراج اینستاگرام (با تقویت ویژه استخراج کپشن ریلزها)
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

    attr_info = node.get("clips_music_attribution_info")
    if isinstance(attr_info, dict) and not attr_info.get("uses_original_audio"):
        artist = (attr_info.get("artist_name") or "").strip()
        title = (attr_info.get("song_name") or "").strip()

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


def _extract_caption_from_meta_tags(page: str) -> str:
    """استخراج کپشن از تگ‌های meta (og:description / twitter:description / description / og:title)."""
    if not page:
        return ""
    for prop in ("og:description", "twitter:description", "description", "og:title"):
        m = re.search(
            rf'<meta[^>]+(?:property|name)=["\']{re.escape(prop)}["\'][^>]+content=["\']([^"\']+)["\']',
            page,
            re.IGNORECASE,
        ) or re.search(
            rf'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\']{re.escape(prop)}["\']',
            page,
            re.IGNORECASE,
        )
        if m:
            cand = _clean_caption(m.group(1))
            if cand:
                return cand
    return ""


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
    elif isinstance(node.get("caption_text"), str):
        caption = _clean_caption(node["caption_text"])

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
    shortcode: str, raw_url: str, canonical: str, url_hash: str, is_reel: bool = False
) -> Tuple[Optional[ExtractionResult], str]:
    """بررسی صفحه اینستاگرام: هم JSON اسلاید/ویدیو و هم کپشن meta را برمی‌گرداند."""
    client = _get_http_client()
    kind = "reel" if is_reel else "p"
    page_url = f"https://www.instagram.com/{kind}/{shortcode}/"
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
            timeout=9.0,
        )
        if resp.status_code != 200 or not resp.text:
            return None, ""
        body = resp.text
        meta_caption = _extract_caption_from_meta_tags(body)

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
                if cand:
                    if not cand.caption and meta_caption:
                        cand.caption = meta_caption
                    if best is None or len(cand.slides) > len(best.slides):
                        best = cand
                        if best.is_slideshow:
                            return best, best.caption or meta_caption
        return best, (best.caption if best and best.caption else meta_caption)
    except Exception as exc:
        log.debug("IG page data-sjs failed for %s: %s", shortcode, exc)
    return None, ""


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


def _extract_embed_html_caption(body: str) -> str:
    """استخراج کپشن از ساختار HTML صفحه embed/captioned اینستاگرام."""
    caption = ""
    for pat in (
        r'<div[^>]+class="[^"]*Caption[^"]*"[^>]*>(.*?)<div[^>]+class="[^"]*CaptionComments',
        r'<div[^>]+class="[^"]*Caption[^"]*"[^>]*>(.*?)<div[^>]+class="[^"]*SocialProof',
        r'<div[^>]+class="[^"]*Caption[^"]*"[^>]*>(.*?)</div>',
    ):
        m_cap = re.search(pat, body, re.DOTALL | re.IGNORECASE)
        if m_cap:
            cap_html = m_cap.group(1)
            cap_html = re.sub(
                r'<a[^>]+class="[^"]*CaptionUsername[^"]*"[^>]*>.*?</a>',
                "",
                cap_html,
                flags=re.DOTALL | re.IGNORECASE,
            )
            cap_html = re.sub(r"<br\s*/?>", "\n", cap_html, flags=re.IGNORECASE)
            cap_html = re.sub(r"<[^>]+>", " ", cap_html)
            cand = _clean_caption(cap_html)
            if cand:
                caption = cand
                break

    if not caption:
        caption = _extract_caption_from_meta_tags(body)
    return caption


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
        html_caption = _extract_embed_html_caption(body)

        ctx = _extract_embedded_json_object(body, "contextJSON")
        if isinstance(ctx, dict):
            ctx_inner = ctx.get("context") if isinstance(ctx.get("context"), dict) else {}
            ctx_cap = _clean_caption(str(ctx_inner.get("caption") or ""))
            gql = ctx.get("gql_data") if isinstance(ctx.get("gql_data"), dict) else {}
            node = (
                gql.get("shortcode_media")
                or ctx.get("shortcode_media")
                or ctx.get("media")
                or ctx_inner.get("media")
            )
            if isinstance(node, dict):
                parsed = _parse_ig_node_to_result(
                    node, raw_url, canonical, url_hash, "ig_embed_context_json"
                )
                if parsed:
                    if not parsed.caption:
                        parsed.caption = ctx_cap or html_caption
                    return parsed, parsed.caption, parsed.is_slideshow
            if ctx_cap and not html_caption:
                html_caption = ctx_cap

        for key in ("gql_data", "shortcode_media"):
            obj = _extract_embedded_json_object(body, key)
            if isinstance(obj, dict):
                node = obj.get("shortcode_media") if key == "gql_data" else obj
                if isinstance(node, dict):
                    parsed = _parse_ig_node_to_result(
                        node, raw_url, canonical, url_hash, f"ig_embed_{key}"
                    )
                    if parsed:
                        if not parsed.caption:
                            parsed.caption = html_caption
                        return parsed, parsed.caption, parsed.is_slideshow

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
                caption=html_caption,
                has_video=has_vid,
                has_music=False,
                max_video_duration=max_dur,
                music_button_mode=determine_music_button_mode(has_vid, "", max_dur),
                is_slideshow=False,
            )
            return res, html_caption, looks_carousel

        return None, html_caption, looks_carousel
    except Exception as exc:
        log.debug("IG Embed failed for %s: %s", shortcode, exc)
    return None, "", False


def _extract_og_meta(page: str, base_url: str) -> Tuple[List[MediaSlide], str, bool, str]:
    caption = _extract_caption_from_meta_tags(page)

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


async def _enrich_instagram_caption_and_meta(
    shortcode: str,
    is_reel: bool,
    raw_url: str,
    canonical: str,
    url_hash: str,
    result: ExtractionResult,
) -> ExtractionResult:
    """تکمیل سریع و موازی کپشن ریلزها در صورتی که رسانه گرفته شده ولی کپشن خالی است."""
    if result.caption and (result.has_music or result.max_video_duration > 0):
        return result

    async def _try_page_sjs() -> Tuple[Optional[ExtractionResult], str]:
        return await _extract_instagram_page_sjs(
            shortcode, raw_url, canonical, url_hash, is_reel=is_reel
        )

    async def _try_graphql() -> Optional[ExtractionResult]:
        return await _extract_instagram_graphql(shortcode, raw_url, canonical, url_hash)

    async def _try_mirror_caption(host: str) -> str:
        client = _get_http_client()
        kind = "reel" if is_reel else "p"
        try:
            r = await client.get(
                f"https://{host}/{kind}/{shortcode}/",
                headers={"User-Agent": TELEGRAM_BOT_UA, "Accept": "text/html,*/*"},
                follow_redirects=True,
                timeout=5.0,
            )
            if r.status_code == 200 and r.text:
                _, cap, _, oe = _extract_og_meta(r.text, str(r.url))
                if cap:
                    return cap
                if oe:
                    ro = await client.get(oe, headers={"User-Agent": TELEGRAM_BOT_UA}, timeout=4.0)
                    if ro.status_code == 200:
                        od = ro.json()
                        return _clean_caption(str(od.get("title") or ""))
        except Exception:
            pass
        return ""

    tasks: List[Any] = [_try_page_sjs(), _try_graphql()]
    if not result.caption:
        tasks.append(_try_mirror_caption("eeinstagram.com"))
        tasks.append(_try_mirror_caption("vxinstagram.com"))

    try:
        done = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=6.5)
    except asyncio.TimeoutError:
        return result

    extra_caption = ""
    if len(done) >= 1 and isinstance(done[0], tuple):
        sjs_res, sjs_cap = done[0]
        if sjs_cap and not extra_caption:
            extra_caption = sjs_cap
        if isinstance(sjs_res, ExtractionResult):
            result = _merge_best_result(result, sjs_res, extra_caption) or result

    if len(done) >= 2 and isinstance(done[1], ExtractionResult):
        result = _merge_best_result(result, done[1], extra_caption) or result

    for item in done[2:]:
        if isinstance(item, str) and item.strip() and not result.caption:
            result.caption = item.strip()
            break

    if extra_caption and not result.caption:
        result.caption = extra_caption

    return result


# =========================================================
# ۹. لایه سریع X / Twitter (FxTwitter API) و Cobalt API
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
# ۱۰. لایه جامع yt-dlp (کش دیسک + استخراج دقیق + دانلود ضد-تراتلینگ)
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
        "cachedir": str(temp_store.base_dir / "ytdlp_cache"),
        "noplaylist": (platform == "youtube"),
        "playlistend": MAX_SLIDES_PER_POST,
        "socket_timeout": 25,
        "retries": 3,
        "fragment_retries": 3,
        "extractor_retries": 2,
        "geo_bypass": True,
        "source_address": "0.0.0.0",
        "http_chunk_size": 10 * 1024 * 1024,
        "concurrent_fragment_downloads": 4,
        "throttledratelimit": 100 * 1024,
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
    اولویت دقیق کلاینت‌های یوتیوب:
    - اول yt_cookie_default (کامل‌ترین لیست فرمت 480p/720p/1080p و حجم دقیق)
    - پشتیبان سریع در صورت تراتل شدن دانلود: web_safari (HLS سریع) -> android_vr بدون کوکی -> ios بدون کوکی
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
                "yt_nocookie_android_vr",
                {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
                False,
            ),
            (
                "yt_nocookie_ios",
                {"extractor_args": {"youtube": {"player_client": ["ios"]}}},
                False,
            ),
        ]
    return [
        ("yt_default", {}, False),
        (
            "yt_nocookie_android_vr",
            {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
            False,
        ),
        (
            "yt_nocookie_ios",
            {"extractor_args": {"youtube": {"player_client": ["ios"]}}},
            False,
        ),
    ]


def _classify_resolution_tier(width: int, height: int) -> int:
    """
    تشخیص دقیق رده رزولوشن برای همه نسبت‌های تصویر:
    - استاندارد 16:9 (1920x1080 -> 1080 | 1280x720 -> 720 | 854x480 -> 480)
    - سینمایی عریض 21:9 (1920x800 -> 1080 | 1280x534 -> 720)
    - عمودی Shorts 9:16 (1080x1920 -> 1080 | 720x1280 -> 720 | 480x854 -> 480)
    - فیلتر کردن 1440p و 4K (برمی‌گرداند 0 تا در دسته 1080p نیایند)
    """
    w = max(0, int(width or 0))
    h = max(0, int(height or 0))
    if w == 0 and h == 0:
        return 0

    if w > 0 and h > 0:
        short_side = min(w, h)
        long_side = max(w, h)

        # رد کردن 1440p / 4K
        if short_side > 1200 or long_side > 2350:
            return 0
        # 1080p (شامل عمودی 1080x1920 و عریض 1920x800)
        if (900 <= short_side <= 1200) or (1750 <= long_side <= 2350 and short_side >= 580):
            return 1080
        # 720p (شامل عمودی 720x1280 و عریض 1280x534)
        if (600 <= short_side < 900) or (1150 <= long_side < 1750 and short_side >= 380):
            return 720
        # 480p (شامل عمودی 480x854 و عریض 854x360)
        if (400 <= short_side < 600) or (750 <= long_side < 1150 and short_side >= 260):
            return 480
        # 360p
        if (220 <= short_side < 400) or (460 <= long_side < 750):
            return 360
        return 0

    # اگر فقط ارتفاع موجود بود
    if 900 <= h <= 1200:
        return 1080
    if 600 <= h < 900:
        return 720
    if 400 <= h < 600:
        return 480
    if 220 <= h < 400:
        return 360
    return 0


def _estimate_format_bytes(fmt: Dict[str, Any], duration_sec: float) -> int:
    size = int(fmt.get("filesize") or fmt.get("filesize_approx") or 0)
    if size > 0:
        return size
    tbr = float(fmt.get("tbr") or fmt.get("vbr") or fmt.get("abr") or 0.0)
    if tbr > 0 and duration_sec > 0:
        return int((tbr * 1000.0 / 8.0) * duration_sec)
    return 0


def _bytes_to_mb_int(num_bytes: int) -> int:
    if num_bytes <= 0:
        return 0
    return max(1, int(round(num_bytes / (1024 * 1024))))


def choose_mp3_profile(duration_sec: int, settings: CreditSettings) -> Tuple[int, int]:
    """
    تعیین بیت‌ریت و کانال صوتی تطبیقی MP3 برای حفظ کیفیت عالی زیر سقف ۵۰ مگابایت:
    - تا مرز رایگان (پیش‌فرض ۲۰ دقیقه): 128kbps استریو
    - بین ۲۰ تا ۴۵ دقیقه: 96kbps استریو (~۱۵ تا ۳۲ مگابایت)
    - بین ۴۵ تا ۹۰ دقیقه: 64kbps مونو (~۲۲ تا ۴۳ مگابایت)
    """
    free_sec = max(60, int(settings.mp3_free_max_min) * 60)
    if duration_sec <= 0 or duration_sec <= free_sec:
        return 128, 2
    if duration_sec <= 45 * 60:
        return 96, 2
    return 64, 1


def _estimate_mp3_mb(duration_sec: int, settings: CreditSettings) -> int:
    if duration_sec <= 0:
        return 0
    kbps, _ = choose_mp3_profile(duration_sec, settings)
    est_bytes = int((kbps * 1000 / 8) * duration_sec)
    return _bytes_to_mb_int(est_bytes)


def _is_h264_mp4(fmt: Dict[str, Any]) -> bool:
    ext = (fmt.get("ext") or "").lower()
    vcodec = (fmt.get("vcodec") or "").lower()
    return ext == "mp4" and ("avc" in vcodec or "h264" in vcodec)


def _pick_best_audio_stream(audio_only: List[Dict[str, Any]], duration_sec: float) -> Optional[Dict[str, Any]]:
    if not audio_only:
        return None
    m4a_pool = [
        f
        for f in audio_only
        if (f.get("ext") or "").lower() == "m4a" or "mp4a" in (f.get("acodec") or "").lower()
    ]
    pool = m4a_pool or audio_only

    def _score(f: Dict[str, Any]) -> Tuple[int, float]:
        abr = float(f.get("abr") or f.get("tbr") or 128.0)
        in_sweet_spot = 1 if 88.0 <= abr <= 138.0 else 0
        return (in_sweet_spot, -abs(abr - 128.0))

    return max(pool, key=_score)


def _select_ytdlp_quality(
    entry: Dict[str, Any],
    platform: str,
    quality: str,
    settings: CreditSettings,
    mtproto_ready: bool,
) -> Dict[str, Any]:
    """
    انتخاب هوشمند فرمت بر اساس کیفیت درخواستی، تنظیمات پنل ادمین و سقف ترافیک:
    - quality in ("standard", "480"): اولویت 480p زیر ۴۹ مگابایت + محاسبه کامل دسترس‌پذیری 720p / 1080p / MP3
    - quality == "720": انتخاب دقیق 720p (اولویت H.264 و 30fps، زیر max_720_mb با MTProto یا ۴۹MB بدون آن)
    - quality == "1080": انتخاب دقیق 1080p (اولویت H.264 و 30fps، زیر max_1080_mb با MTProto یا ۴۹MB بدون آن)
    - quality == "hd": پشتیبان سازگاری قبلی (1080 ← 720)
    """
    formats = entry.get("formats") or []
    duration_sec = int(float(entry.get("duration") or 0.0))
    best_headers: Dict[str, str] = dict(entry.get("http_headers") or {})

    muxed: List[Dict[str, Any]] = []
    video_only: List[Dict[str, Any]] = []
    audio_only: List[Dict[str, Any]] = []

    for f in formats:
        u = f.get("url") or ""
        if not u:
            continue
        proto = (f.get("protocol") or "").lower()
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        if vcodec != "none" and acodec != "none":
            if platform == "youtube" or proto not in ("m3u8", "m3u8_native", "http_dash_segments"):
                muxed.append(f)
        elif vcodec != "none" and acodec == "none":
            video_only.append(f)
        elif acodec != "none" and vcodec == "none":
            audio_only.append(f)

    best_audio = _pick_best_audio_stream(audio_only, float(duration_sec))
    audio_size = _estimate_format_bytes(best_audio, float(duration_sec)) if best_audio else 0

    limit_480 = SAFE_VIDEO_BUDGET_BYTES
    limit_720 = (
        min(int(settings.max_720_mb), 350) * 1024 * 1024
        if mtproto_ready
        else SAFE_VIDEO_BUDGET_BYTES
    )
    limit_1080 = (
        min(int(settings.max_1080_mb), 350) * 1024 * 1024
        if mtproto_ready
        else SAFE_VIDEO_BUDGET_BYTES
    )

    dur_ok_720 = (duration_sec <= 0) or (duration_sec <= int(settings.max_720_min) * 60)
    dur_ok_1080 = (duration_sec <= 0) or (duration_sec <= int(settings.max_1080_min) * 60)
    dur_ok_mp3 = (duration_sec <= 0) or (duration_sec <= int(settings.max_mp3_min) * 60)
    can_mp3 = bool(platform == "youtube" and dur_ok_mp3 and (best_audio or muxed))
    est_mp3_mb = _estimate_mp3_mb(duration_sec, settings) if can_mp3 else 0

    def _collect_tier(target_tier: int, byte_limit: int) -> Tuple[List[Dict[str, Any]], bool]:
        cands: List[Dict[str, Any]] = []
        any_in_tier = False

        for f in muxed:
            w = int(f.get("width") or 0)
            h = int(f.get("height") or 0)
            if _classify_resolution_tier(w, h) != target_tier:
                continue
            any_in_tier = True
            sz = _estimate_format_bytes(f, float(duration_sec))
            if sz == 0 or sz <= byte_limit:
                fps = float(f.get("fps") or 30.0)
                proto = (f.get("protocol") or "").lower()
                cands.append(
                    {
                        "kind": "muxed",
                        "is_hls": proto in ("m3u8", "m3u8_native", "http_dash_segments"),
                        "v": f,
                        "a": None,
                        "tier": target_tier,
                        "width": w,
                        "height": h,
                        "size": sz,
                        "fps": fps,
                        "is_30fps": fps <= 32.0,
                        "h264": _is_h264_mp4(f),
                        "tbr": float(f.get("tbr") or 0.0),
                    }
                )

        if best_audio:
            for f in video_only:
                w = int(f.get("width") or 0)
                h = int(f.get("height") or 0)
                if _classify_resolution_tier(w, h) != target_tier:
                    continue
                any_in_tier = True
                v_sz = _estimate_format_bytes(f, float(duration_sec))
                total_sz = (v_sz + audio_size) if (v_sz > 0 and audio_size > 0) else v_sz
                if total_sz == 0 or total_sz <= byte_limit:
                    fps = float(f.get("fps") or 30.0)
                    proto = (f.get("protocol") or "").lower()
                    cands.append(
                        {
                            "kind": "dash",
                            "is_hls": proto in ("m3u8", "m3u8_native", "http_dash_segments"),
                            "v": f,
                            "a": best_audio,
                            "tier": target_tier,
                            "width": w,
                            "height": h,
                            "size": total_sz,
                            "fps": fps,
                            "is_30fps": fps <= 32.0,
                            "h264": _is_h264_mp4(f),
                            "tbr": float(f.get("tbr") or f.get("vbr") or 0.0),
                        }
                    )

        return cands, any_in_tier

    def _pick_best(cands: List[Dict[str, Any]], prefer_muxed: bool = False) -> Optional[Dict[str, Any]]:
        if not cands:
            return None
        return max(
            cands,
            key=lambda c: (
                0 if c.get("is_hls") else 1,
                1 if c["h264"] else 0,
                1 if c["is_30fps"] else 0,
                1 if (c["size"] == 0 or c["size"] <= SAFE_VIDEO_BUDGET_BYTES) else 0,
                1 if (prefer_muxed and c["kind"] == "muxed") else 0,
                c["tbr"],
            ),
        )

    cands_1080, exists_1080 = _collect_tier(1080, limit_1080)
    cands_720, exists_720 = _collect_tier(720, limit_720)
    cands_480, _ = _collect_tier(480, limit_480)
    cands_360, _ = _collect_tier(360, limit_480)

    best_1080 = _pick_best(cands_1080, prefer_muxed=False) if dur_ok_1080 else None
    best_720 = _pick_best(cands_720, prefer_muxed=False) if dur_ok_720 else None
    best_480 = _pick_best(cands_480, prefer_muxed=True)
    best_360 = _pick_best(cands_360, prefer_muxed=True)

    # کاندیدهای زیر ۴۹ مگابایت برای حالت استاندارد در نبود 480p/360p
    best_720_light = _pick_best(
        [c for c in cands_720 if c["size"] == 0 or c["size"] <= SAFE_VIDEO_BUDGET_BYTES],
        prefer_muxed=True,
    )
    best_1080_light = _pick_best(
        [c for c in cands_1080 if c["size"] == 0 or c["size"] <= SAFE_VIDEO_BUDGET_BYTES],
        prefer_muxed=True,
    )

    max_avail_h = 1080 if exists_1080 else (720 if exists_720 else (480 if cands_480 else (360 if cands_360 else 0)))
    est_720_mb = _bytes_to_mb_int(best_720["size"]) if best_720 else 0
    est_1080_mb = _bytes_to_mb_int(best_1080["size"]) if best_1080 else 0
    needs_mtproto_720 = bool(best_720 and best_720["size"] > SAFE_VIDEO_BUDGET_BYTES)
    needs_mtproto_1080 = bool(best_1080 and best_1080["size"] > SAFE_VIDEO_BUDGET_BYTES)

    q = (quality or "standard").strip().lower()

    # ۱) بررسی سقف حداکثر مدت برای یوتیوب (بالای ۹۰ دقیقه)
    if platform == "youtube" and duration_sec > int(settings.max_mp3_min) * 60:
        return {
            "ok": False,
            "error": (
                f"مدت‌زمان این ویدیو ({duration_sec // 60} دقیقه) بیشتر از سقف مجاز "
                f"({settings.max_mp3_min} دقیقه) است."
            ),
        }

    # ۲) حالت صریح 1080p
    if q == "1080":
        if not dur_ok_1080:
            return {
                "ok": False,
                "error": (
                    f"ویدیوهای طولانی‌تر از {settings.max_1080_min} دقیقه به دلیل حجم بالا "
                    f"در کیفیت 1080p قابل دانلود نیستند."
                ),
            }
        if not best_1080:
            cap_mb = int(settings.max_1080_mb) if mtproto_ready else 50
            msg = (
                f"حجم نسخه 1080p این ویدیو بیشتر از سقف مجاز ({cap_mb} مگابایت) است."
                if exists_1080
                else "نسخه 1080p برای این ویدیو موجود نیست."
            )
            return {"ok": False, "error": msg}
        chosen = best_1080

    # ۳) حالت صریح 720p
    elif q == "720":
        if not dur_ok_720:
            return {
                "ok": False,
                "error": (
                    f"ویدیوهای طولانی‌تر از {settings.max_720_min} دقیقه به دلیل حجم بالا "
                    f"در کیفیت 720p قابل دانلود نیستند؛ می‌توانید نسخه صوتی MP3 را دریافت کنید."
                ),
            }
        if not best_720:
            cap_mb = int(settings.max_720_mb) if mtproto_ready else 50
            msg = (
                f"حجم نسخه 720p این ویدیو بیشتر از سقف مجاز ({cap_mb} مگابایت) است."
                if exists_720
                else "نسخه 720p برای این ویدیو موجود نیست."
            )
            return {"ok": False, "error": msg}
        chosen = best_720

    # ۴) حالت سازگار با دکمه قدیمی hd (اولویت 1080 سپس 720)
    elif q == "hd":
        chosen = best_1080 or best_720
        if not chosen:
            cap_mb = int(settings.max_1080_mb) if mtproto_ready else 50
            return {
                "ok": False,
                "error": f"نسخه باکیفیت (720p/1080p) این ویدیو بیش از سقف مجاز ({cap_mb} مگابایت) یا ناموجود است.",
            }

    # ۵) حالت پیش‌فرض (standard / 480p)
    else:
        if platform == "youtube" and duration_sec > int(settings.max_720_min) * 60:
            return {
                "ok": True,
                "audio_only_card": True,
                "can_720": False,
                "can_1080": False,
                "can_mp3": can_mp3,
                "est_720_mb": 0,
                "est_1080_mb": 0,
                "est_mp3_mb": est_mp3_mb,
                "needs_mtproto_720": False,
                "needs_mtproto_1080": False,
                "max_available_height": max_avail_h,
                "hd_target_height": 0,
                "has_higher_quality": False,
            }

        chosen = best_480 or best_360 or best_720_light or best_1080_light
        if not chosen and platform == "youtube" and can_mp3:
            return {
                "ok": True,
                "audio_only_card": True,
                "can_720": bool(best_720),
                "can_1080": bool(best_1080),
                "can_mp3": True,
                "est_720_mb": est_720_mb,
                "est_1080_mb": est_1080_mb,
                "est_mp3_mb": est_mp3_mb,
                "needs_mtproto_720": needs_mtproto_720,
                "needs_mtproto_1080": needs_mtproto_1080,
                "max_available_height": max_avail_h,
                "hd_target_height": 1080 if best_1080 else (720 if best_720 else 0),
                "has_higher_quality": bool(best_720 or best_1080),
            }

    if chosen:
        v_fmt = chosen["v"]
        a_fmt = chosen["a"]
        cur_tier = int(chosen["tier"] or 0)
        cur_w = int(chosen["width"] or 0)
        cur_h = int(chosen["height"] or 0)
        est_size = int(chosen["size"] or 0)
        fps = float(chosen.get("fps") or 30.0)
        needs_mtproto = bool(est_size > SAFE_VIDEO_BUDGET_BYTES and mtproto_ready)

        if v_fmt.get("http_headers"):
            best_headers.update(v_fmt["http_headers"])

        a_proto = (a_fmt.get("protocol") or "").lower() if isinstance(a_fmt, dict) else ""
        a_is_hls = a_proto in ("m3u8", "m3u8_native", "http_dash_segments")
        can_direct_streams = (not chosen.get("is_hls")) and (not a_is_hls)

        if chosen["kind"] == "muxed" and not chosen.get("is_hls") and platform != "youtube":
            direct_u = str(v_fmt.get("url") or "")
            fmt_sel = str(v_fmt.get("format_id") or "")
            v_stream_u = ""
            a_stream_u = ""
        elif chosen["kind"] == "muxed":
            direct_u = ""
            fmt_sel = str(v_fmt.get("format_id") or "")
            v_stream_u = str(v_fmt.get("url") or "") if can_direct_streams else ""
            a_stream_u = ""
        else:
            direct_u = ""
            fmt_sel = f"{v_fmt.get('format_id')}+{a_fmt.get('format_id')}"
            v_stream_u = str(v_fmt.get("url") or "") if can_direct_streams else ""
            a_stream_u = str(a_fmt.get("url") or "") if (can_direct_streams and a_fmt) else ""

        show_720 = bool(best_720 and cur_tier < 720)
        show_1080 = bool(best_1080 and cur_tier < 1080)
        hd_target = 1080 if show_1080 else (720 if show_720 else 0)
        has_higher = bool(q in ("standard", "480") and (show_720 or show_1080))

        return {
            "ok": True,
            "audio_only_card": False,
            "media_type": "video",
            "direct_url": direct_u,
            "format_selector": fmt_sel,
            "video_stream_url": v_stream_u,
            "audio_stream_url": a_stream_u,
            "size_bytes": est_size,
            "width": cur_w,
            "height": cur_h,
            "quality_tier": cur_tier,
            "fps": fps,
            "needs_mtproto": needs_mtproto,
            "headers": best_headers,
            "max_available_height": max_avail_h,
            "hd_target_height": hd_target,
            "has_higher_quality": has_higher,
            "can_720": show_720,
            "can_1080": show_1080,
            "can_mp3": can_mp3,
            "est_720_mb": est_720_mb if show_720 else 0,
            "est_1080_mb": est_1080_mb if show_1080 else 0,
            "est_mp3_mb": est_mp3_mb,
            "needs_mtproto_720": needs_mtproto_720 if show_720 else False,
            "needs_mtproto_1080": needs_mtproto_1080 if show_1080 else False,
        }

    # پشتیبانی از لینک مستقیم تک‌فرمتی یا عکس (برای پلتفرم‌های غیر-یوتیوب)
    direct = entry.get("url") or ""
    ext = (entry.get("ext") or "").lower()
    if direct:
        is_photo = ext in ("jpg", "jpeg", "png", "webp")
        size = int(entry.get("filesize") or entry.get("filesize_approx") or 0)
        if size == 0 or size <= MAX_UPLOAD_VIDEO_BYTES:
            return {
                "ok": True,
                "audio_only_card": False,
                "media_type": "photo" if is_photo else "video",
                "direct_url": direct,
                "format_selector": "",
                "video_stream_url": "",
                "audio_stream_url": "",
                "size_bytes": size,
                "width": int(entry.get("width") or 0),
                "height": int(entry.get("height") or 0),
                "quality_tier": _classify_resolution_tier(
                    int(entry.get("width") or 0), int(entry.get("height") or 0)
                ),
                "fps": float(entry.get("fps") or 0.0),
                "needs_mtproto": False,
                "headers": best_headers,
                "max_available_height": int(entry.get("height") or 0),
                "hd_target_height": 0,
                "has_higher_quality": False,
                "can_720": False,
                "can_1080": False,
                "can_mp3": False,
                "est_720_mb": 0,
                "est_1080_mb": 0,
                "est_mp3_mb": 0,
                "needs_mtproto_720": False,
                "needs_mtproto_1080": False,
            }

    thumb = entry.get("thumbnail") or ""
    if thumb and not formats:
        return {
            "ok": True,
            "audio_only_card": False,
            "media_type": "photo",
            "direct_url": thumb,
            "format_selector": "",
            "video_stream_url": "",
            "audio_stream_url": "",
            "size_bytes": 0,
            "width": 0,
            "height": 0,
            "quality_tier": 0,
            "fps": 0.0,
            "needs_mtproto": False,
            "headers": best_headers,
            "max_available_height": 0,
            "hd_target_height": 0,
            "has_higher_quality": False,
            "can_720": False,
            "can_1080": False,
            "can_mp3": False,
            "est_720_mb": 0,
            "est_1080_mb": 0,
            "est_mp3_mb": 0,
            "needs_mtproto_720": False,
            "needs_mtproto_1080": False,
        }

    return {"ok": False, "error": "فرمت قابل پخش مناسبی برای این ویدیو پیدا نشد."}


def _extract_ytdlp_sync(
    raw_url: str,
    canonical: str,
    url_hash: str,
    platform: str,
    quality: str,
    settings: CreditSettings,
    mtproto_ready: bool,
    job_id: str = "",
) -> Optional[ExtractionResult]:
    base_opts = _build_ytdlp_base_opts(platform)
    has_cookies = bool(base_opts.get("cookiefile"))
    profiles = (
        _build_youtube_client_profiles(has_cookies)
        if platform == "youtube"
        else [("default", {}, has_cookies)]
    )

    best_fallback: Optional[ExtractionResult] = None
    last_explicit_error: Optional[ExtractionResult] = None

    def _cand_score(r: ExtractionResult) -> Tuple[int, int, int, int]:
        return (
            1 if r.current_height == 480 else 0,
            1 if r.can_720 else 0,
            1 if r.can_1080 else 0,
            int(r.max_available_height or r.current_height or 0),
        )

    for profile_name, extra_opts, use_cookies in profiles:
        if job_id and job_registry.is_cancelled(job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        opts = dict(base_opts)
        opts.update(extra_opts)
        if not use_cookies:
            opts.pop("cookiefile", None)
        if platform == "youtube":
            opts["format"] = "b/bv*+ba/best"

        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(canonical, download=False)
        except DownloadCancelledError:
            raise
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

        title = str(info.get("title") or "").strip()[:240]
        caption = _clean_caption(info.get("description") or title or "")
        author = str(info.get("uploader") or info.get("channel") or info.get("creator") or "").strip()
        music_artist = str(info.get("artist") or info.get("creator") or "").strip()
        music_title = str(info.get("track") or "").strip()
        if _is_original_audio_label(music_title):
            music_artist, music_title = "", ""

        slides: List[MediaSlide] = []
        best_max_h = 0
        best_hd_target = 0
        any_higher = False
        can_720 = False
        can_1080 = False
        can_mp3 = False
        est_720_mb = 0
        est_1080_mb = 0
        est_mp3_mb = 0
        needs_mtproto_720 = False
        needs_mtproto_1080 = False
        explicit_error = ""

        for idx, entry in enumerate(items[:MAX_SLIDES_PER_POST]):
            sel = _select_ytdlp_quality(
                entry=entry,
                platform=platform,
                quality=quality,
                settings=settings,
                mtproto_ready=mtproto_ready,
            )
            if not sel.get("ok"):
                if sel.get("error"):
                    explicit_error = str(sel["error"])
                log.warning(
                    "yt-dlp [%s] no playable stream for %s (quality=%s, err=%s, formats=%d)",
                    profile_name,
                    canonical,
                    quality,
                    explicit_error,
                    len(entry.get("formats") or []),
                )
                continue

            if sel.get("audio_only_card"):
                vid_dur = int(float(entry.get("duration") or info.get("duration") or 0))
                return ExtractionResult(
                    ok=True,
                    url=raw_url,
                    canonical_url=canonical,
                    url_hash=url_hash,
                    platform=platform,
                    source_layer=f"yt_dlp:{profile_name}",
                    slides=[],
                    title=title or str(entry.get("title") or "").strip()[:240],
                    caption=caption,
                    author=author,
                    music_artist=music_artist,
                    music_title=music_title,
                    has_video=True,
                    has_music=bool(music_title),
                    max_video_duration=vid_dur,
                    music_button_mode="none",
                    quality_mode=quality,
                    current_height=0,
                    max_available_height=int(sel.get("max_available_height") or 0),
                    has_higher_quality=bool(sel.get("has_higher_quality")),
                    hd_target_height=int(sel.get("hd_target_height") or 0),
                    audio_only_card=True,
                    can_720=bool(sel.get("can_720")),
                    can_1080=bool(sel.get("can_1080")),
                    can_mp3=bool(sel.get("can_mp3")),
                    est_720_mb=int(sel.get("est_720_mb") or 0),
                    est_1080_mb=int(sel.get("est_1080_mb") or 0),
                    est_mp3_mb=int(sel.get("est_mp3_mb") or 0),
                    needs_mtproto_720=bool(sel.get("needs_mtproto_720")),
                    needs_mtproto_1080=bool(sel.get("needs_mtproto_1080")),
                    is_slideshow=False,
                )

            cur_tier = int(sel.get("quality_tier") or sel.get("height") or 0)
            best_max_h = max(best_max_h, int(sel.get("max_available_height") or 0))
            best_hd_target = max(best_hd_target, int(sel.get("hd_target_height") or 0))
            any_higher = any_higher or bool(sel.get("has_higher_quality"))
            can_720 = can_720 or bool(sel.get("can_720"))
            can_1080 = can_1080 or bool(sel.get("can_1080"))
            can_mp3 = can_mp3 or bool(sel.get("can_mp3"))
            est_720_mb = max(est_720_mb, int(sel.get("est_720_mb") or 0))
            est_1080_mb = max(est_1080_mb, int(sel.get("est_1080_mb") or 0))
            est_mp3_mb = max(est_mp3_mb, int(sel.get("est_mp3_mb") or 0))
            needs_mtproto_720 = needs_mtproto_720 or bool(sel.get("needs_mtproto_720"))
            needs_mtproto_1080 = needs_mtproto_1080 or bool(sel.get("needs_mtproto_1080"))

            slides.append(
                MediaSlide(
                    index=idx,
                    media_type=str(sel["media_type"]),
                    direct_url=str(sel["direct_url"]),
                    size_bytes=int(sel["size_bytes"] or 0),
                    width=int(sel["width"] or 0),
                    height=int(sel["height"] or 0),
                    duration=int(float(entry.get("duration") or 0)),
                    thumb_url=entry.get("thumbnail") or "",
                    headers=dict(sel.get("headers") or {}),
                    format_selector=str(sel.get("format_selector") or ""),
                    source_profile=profile_name,
                    video_stream_url=str(sel.get("video_stream_url") or ""),
                    audio_stream_url=str(sel.get("audio_stream_url") or ""),
                    quality_height=cur_tier,
                    fps=float(sel.get("fps") or 0.0),
                    needs_mtproto=bool(sel.get("needs_mtproto")),
                )
            )

        if not slides:
            if explicit_error:
                last_explicit_error = ExtractionResult(
                    ok=False,
                    url=raw_url,
                    canonical_url=canonical,
                    url_hash=url_hash,
                    platform=platform,
                    quality_mode=quality,
                    error=explicit_error,
                )
            continue

        has_vid = any(s.media_type == "video" for s in slides)
        max_dur = _compute_max_video_duration(slides) or int(float(info.get("duration") or 0))
        has_music = bool(music_title)
        cur_height = max((int(s.quality_height or s.height or 0) for s in slides), default=0)

        music_btn_mode = (
            "none"
            if platform == "youtube"
            else determine_music_button_mode(has_vid, music_title, max_dur)
        )

        candidate = ExtractionResult(
            ok=True,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform=platform,
            source_layer=f"yt_dlp:{profile_name}",
            slides=slides,
            title=title,
            caption=caption,
            author=author,
            music_artist=music_artist,
            music_title=music_title,
            has_video=has_vid,
            has_music=has_music,
            max_video_duration=max_dur,
            music_button_mode=music_btn_mode,
            quality_mode=quality,
            current_height=cur_height,
            max_available_height=best_max_h,
            has_higher_quality=any_higher,
            hd_target_height=best_hd_target,
            audio_only_card=False,
            can_720=can_720,
            can_1080=can_1080,
            can_mp3=can_mp3,
            est_720_mb=est_720_mb,
            est_1080_mb=est_1080_mb,
            est_mp3_mb=est_mp3_mb,
            needs_mtproto_720=needs_mtproto_720,
            needs_mtproto_1080=needs_mtproto_1080,
            is_slideshow=len(slides) > 1,
        )

        # اگر در یوتیوب حالت استاندارد دقیقاً 480p پیدا نشد (مثلاً فقط 360p یا فقط 720p داد)، پروفایل بعدی را هم بررسی کن
        if platform == "youtube" and quality in ("standard", "480") and cur_height != 480:
            log.info(
                "yt-dlp [%s] yielded %dp (720=%s, max=%dp) for %s; checking next profile for 480p",
                profile_name,
                cur_height,
                can_720,
                best_max_h,
                canonical,
            )
            if best_fallback is None or _cand_score(candidate) > _cand_score(best_fallback):
                best_fallback = candidate
            continue

        return candidate

    return best_fallback or last_explicit_error


async def _extract_ytdlp(
    raw_url: str,
    canonical: str,
    url_hash: str,
    platform: str,
    quality: str,
    settings: CreditSettings,
    mtproto_ready: bool,
    job_id: str = "",
) -> Optional[ExtractionResult]:
    async with _heavy_semaphore:
        return await asyncio.to_thread(
            _extract_ytdlp_sync,
            raw_url,
            canonical,
            url_hash,
            platform,
            quality,
            settings,
            mtproto_ready,
            job_id,
        )


# =========================================================
# ۱۱. هماهنگ‌کننده اصلی استخراج لینک + ابزار عیب‌یابی زنده /inspect
# =========================================================

def _merge_best_result(
    primary: Optional[ExtractionResult], secondary: Optional[ExtractionResult], extra_caption: str = ""
) -> Optional[ExtractionResult]:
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
        best.title = best.title or other.title
        best.caption = best.caption or other.caption
        best.author = best.author or other.author
        best.music_artist = best.music_artist or other.music_artist
        best.music_title = best.music_title or other.music_title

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


async def extract_social_media(
    raw_url: str,
    quality: str = "standard",
    job_id: str = "",
) -> ExtractionResult:
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    platform = detect_platform(canonical)
    q_norm = (quality or "standard").strip().lower()
    if q_norm == "480":
        q_norm = "standard"

    settings = await credits_manager.get_settings()
    mtproto_ready = is_mtproto_ready(settings)

    tried: List[str] = []
    result: Optional[ExtractionResult] = None

    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    if job_id:
        job_registry.update(job_id, stage="analyzing", percent=12.0)

    if platform == "instagram":
        shortcode = _extract_ig_shortcode(canonical)
        is_reel = "/reel/" in canonical.lower()

        if shortcode:
            if is_reel:
                tried.append("ig_embed")
                emb_res, emb_cap, _ = await _extract_instagram_embed(
                    shortcode, raw_url, canonical, url_hash
                )
                result = emb_res

                if not (result and result.has_video):
                    tried.append("ig_mirror")
                    mir_res = await _extract_instagram_mirror(
                        shortcode, True, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, mir_res, emb_cap)

                if not (result and result.has_video):
                    tried.append("ig_page_sjs")
                    sjs_res, sjs_cap = await _extract_instagram_page_sjs(
                        shortcode, raw_url, canonical, url_hash, is_reel=True
                    )
                    result = _merge_best_result(result, sjs_res, emb_cap or sjs_cap)

                if not (result and result.has_video):
                    tried.append("ig_graphql")
                    gql_res = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, gql_res, emb_cap)
            else:
                tried.append("ig_embed")
                emb_res, emb_cap, looks_carousel = await _extract_instagram_embed(
                    shortcode, raw_url, canonical, url_hash
                )
                result = emb_res
                authoritative_embed = bool(
                    emb_res and emb_res.source_layer in _AUTHORITATIVE_IG_EMBED_LAYERS
                )

                if not authoritative_embed:
                    tried.append("ig_page_sjs")
                    sjs_res, sjs_cap = await _extract_instagram_page_sjs(
                        shortcode, raw_url, canonical, url_hash, is_reel=False
                    )
                    result = _merge_best_result(result, sjs_res, emb_cap or sjs_cap)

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

                if not result or not result.slides:
                    tried.append("ig_graphql")
                    gql_res = await _extract_instagram_graphql(
                        shortcode, raw_url, canonical, url_hash
                    )
                    result = _merge_best_result(result, gql_res, emb_cap)

            if result and result.slides and not result.caption:
                tried.append("ig_caption_enrich")
                result = await _enrich_instagram_caption_and_meta(
                    shortcode, is_reel, raw_url, canonical, url_hash, result
                )

    elif platform == "x":
        tried.append("fxtwitter_api")
        result = await _extract_x_api(raw_url, canonical, url_hash)

    if not result and COBALT_API_URLS and q_norm == "standard" and platform != "youtube":
        tried.append("cobalt")
        result = await _extract_cobalt(raw_url, canonical, url_hash, platform)

    if not result:
        tried.append("yt_dlp")
        result = await _extract_ytdlp(
            raw_url=raw_url,
            canonical=canonical,
            url_hash=url_hash,
            platform=platform,
            quality=q_norm,
            settings=settings,
            mtproto_ready=mtproto_ready,
            job_id=job_id,
        )

    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    if not result or not result.ok or (not result.slides and not result.audio_only_card):
        err_text = (
            (result.error if result and result.error else "")
            or "محتوای قابل دانلودی در این لینک پیدا نشد (ممکن است پیج خصوصی باشد یا لینک حذف شده باشد)."
        )
        log.warning(
            "Extraction failed for %s (quality=%s) | tried=%s | err=%s",
            canonical,
            q_norm,
            tried,
            err_text,
        )
        return ExtractionResult(
            ok=False,
            url=raw_url,
            canonical_url=canonical,
            url_hash=url_hash,
            platform=platform,
            quality_mode=q_norm,
            error=err_text,
            tried_layers=tried,
        )

    if q_norm == "1080":
        probe_max_bytes = (
            min(int(settings.max_1080_mb), 350) * 1024 * 1024
            if mtproto_ready
            else MAX_UPLOAD_VIDEO_BYTES
        )
        allow_mt_probe = mtproto_ready
    elif q_norm in ("720", "hd"):
        probe_max_bytes = (
            min(int(settings.max_720_mb if q_norm == "720" else settings.max_1080_mb), 350)
            * 1024
            * 1024
            if mtproto_ready
            else MAX_UPLOAD_VIDEO_BYTES
        )
        allow_mt_probe = mtproto_ready
    else:
        probe_max_bytes = MAX_UPLOAD_VIDEO_BYTES
        allow_mt_probe = False

    if result.slides:
        result.slides = await _probe_all_slides(
            result.slides,
            max_video_bytes=probe_max_bytes,
            allow_mtproto=allow_mt_probe,
        )

    result.tried_layers = tried
    result.quality_mode = q_norm
    result.has_video = result.audio_only_card or any(s.media_type == "video" for s in result.slides)
    result.has_music = bool(result.music_title) and not _is_original_audio_label(result.music_title)
    result.max_video_duration = max(
        int(result.max_video_duration or 0), _compute_max_video_duration(result.slides)
    )
    if platform != "youtube":
        result.music_button_mode = determine_music_button_mode(
            result.has_video, result.music_title, result.max_video_duration
        )
    else:
        result.music_button_mode = "none"
    result.is_slideshow = len(result.slides) > 1
    if result.current_height <= 0 and result.slides:
        result.current_height = max(
            (int(s.quality_height or s.height or 0) for s in result.slides), default=0
        )

    if job_id and result.current_height > 0:
        job_registry.update(job_id, quality_label=f"{result.current_height}p", percent=18.0)

    log.info(
        "Extracted [%s] via %s | q=%s (%dp) | audio_card=%s | 720=%s(%dMB) | 1080=%s(%dMB) | mp3=%s | dur=%ds | cap_len=%d",
        platform,
        result.source_layer,
        q_norm,
        result.current_height,
        result.audio_only_card,
        result.can_720,
        result.est_720_mb,
        result.can_1080,
        result.est_1080_mb,
        result.can_mp3,
        result.max_video_duration,
        len(result.caption),
    )

    meta_updates: Dict[str, Any] = {
        "canonical_url": canonical,
        "platform": platform,
        "title": result.title,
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
        "can_mp3": result.can_mp3,
        "est_mp3_mb": result.est_mp3_mb,
    }
    if q_norm == "standard":
        meta_updates.update(
            {
                "current_height": result.current_height,
                "max_available_height": result.max_available_height,
                "has_higher_quality": result.has_higher_quality,
                "hd_target_height": result.hd_target_height,
                "audio_only_card": result.audio_only_card,
                "can_720": result.can_720,
                "can_1080": result.can_1080,
                "est_720_mb": result.est_720_mb,
                "est_1080_mb": result.est_1080_mb,
                "needs_mtproto_720": result.needs_mtproto_720,
                "needs_mtproto_1080": result.needs_mtproto_1080,
            }
        )

    await redis_pool.save_social_meta(url_hash, meta_updates)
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
                ext_res = res[0]
                cap_extra = res[1] if len(res) > 1 else ""
                carousel_hint = res[2] if len(res) > 2 else False
                if isinstance(ext_res, ExtractionResult) and ext_res.slides:
                    report["layers"][label] = (
                        f"OK ({ms}ms) | slides={len(ext_res.slides)} | dur={ext_res.max_video_duration}s | "
                        f"music={ext_res.music_button_mode} | cap={len(ext_res.caption)}"
                    )
                else:
                    report["layers"][label] = (
                        f"EMPTY ({ms}ms) | cap={len(str(cap_extra or ''))} | carousel_hint={carousel_hint}"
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
        _fmt(
            "ig_page_sjs",
            _extract_instagram_page_sjs(shortcode, raw_url, canonical, url_hash, is_reel=is_reel),
        ),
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
# ۱۲. دانلود فایل روی سرور اصلی (دانلود مستقیم موازی + yt-dlp پشتیبان + MP3)
# =========================================================

def _cleanup_temp_stem(output_template: str) -> None:
    base_stem = Path(output_template).name.split(".", 1)[0]
    if not base_stem:
        return
    for leftover in temp_store.base_dir.glob(f"{base_stem}*"):
        try:
            if leftover.is_file():
                leftover.unlink(missing_ok=True)
        except Exception:
            pass


def _ytdlp_download_file_sync(
    source_url: str,
    output_template: str,
    platform: str,
    format_selector: str = "",
    quality: str = "standard",
    job_id: str = "",
    quality_label: str = "",
    max_bytes: int = MAX_UPLOAD_VIDEO_BYTES,
    preferred_profile: str = "",
    target_min_height: int = 0,
) -> Optional[Path]:
    base_opts = _build_ytdlp_base_opts(platform)
    has_cookies = bool(base_opts.get("cookiefile"))
    profiles = (
        _build_youtube_client_profiles(has_cookies)
        if platform == "youtube"
        else [("default", {}, has_cookies)]
    )

    if preferred_profile:
        profiles = sorted(profiles, key=lambda item: 0 if item[0] == preferred_profile else 1)

    q = (quality or "standard").strip().lower()
    if q == "1080":
        strict_fmt = (
            "bestvideo[height<=1080][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1080]+bestaudio/best[height<=1080]"
        )
        loose_fmt = f"{strict_fmt}/best"
    elif q == "720":
        strict_fmt = (
            "bestvideo[height<=720][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720]+bestaudio/best[height<=720]"
        )
        loose_fmt = f"{strict_fmt}/best"
    elif q == "hd":
        strict_fmt = (
            "bestvideo[height<=1080][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1080]+bestaudio/best[height<=1080]"
        )
        loose_fmt = f"{strict_fmt}/best"
    else:
        strict_fmt = (
            "bestvideo[height<=520][height>=400][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=520][height>=400]+bestaudio/"
            "bestvideo[width<=520][width>=400][height<=960][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[width<=520][width>=400][height<=960]+bestaudio/"
            "bestvideo[width<=900][width>=700][ext=mp4]+bestaudio[ext=m4a]/"
            "best[height<=520][height>=400][ext=mp4]/"
            "best[height<=520][height>=400]"
        )
        loose_fmt = (
            f"{strict_fmt}/"
            f"best[height<=480][ext=mp4]/"
            f"best[ext=mp4][filesize<={max_bytes}]/"
            f"bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
            f"best"
        )

    expected_mp4 = Path(output_template.replace("%(ext)s", "mp4"))
    enforce_strict = bool(platform == "youtube" and q == "standard" and target_min_height >= 480)
    passes = (True, False) if enforce_strict else (False,)

    for pass_idx, strict_pass in enumerate(passes):
        for prof_idx, (profile_name, extra_opts, use_cookies) in enumerate(profiles):
            if job_id and job_registry.is_cancelled(job_id):
                raise DownloadCancelledError("CANCELLED_BY_USER")

            has_more_attempts = (prof_idx < len(profiles) - 1) or (pass_idx < len(passes) - 1)
            last_hook_t = 0.0
            slow_since = 0.0

            def _progress_hook(d: Dict[str, Any]) -> None:
                nonlocal last_hook_t, slow_since
                if job_id and job_registry.is_cancelled(job_id):
                    raise DownloadCancelledError("CANCELLED_BY_USER")
                status = d.get("status")
                now = time.monotonic()
                if status == "downloading":
                    dl = int(d.get("downloaded_bytes") or 0)
                    tot = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
                    spd = float(d.get("speed") or 0.0)

                    # قطع فوری پروفایل تراتل‌شده زیر 120KB/s پس از ۸ ثانیه و سوییچ به پروفایل بعدی
                    if (
                        platform == "youtube"
                        and has_more_attempts
                        and spd > 0
                        and spd < 120 * 1024
                        and (tot == 0 or (tot - dl) > 2 * 1024 * 1024)
                    ):
                        if slow_since == 0.0:
                            slow_since = now
                        elif now - slow_since >= 8.0:
                            raise _ThrottledDownloadError(f"THROTTLED:{int(spd / 1024)}KB/s")
                    elif spd >= 120 * 1024:
                        slow_since = 0.0

                    if not job_id or (now - last_hook_t < 0.25):
                        return
                    last_hook_t = now
                    pct = (dl / tot * 90.0) if tot > 0 else 35.0
                    job_registry.update(
                        job_id,
                        stage="downloading",
                        percent=max(5.0, min(90.0, pct)),
                        downloaded_bytes=dl,
                        total_bytes=tot,
                        speed_bps=spd,
                        quality_label=quality_label or None,
                    )
                elif status == "finished":
                    slow_since = 0.0
                    if job_id:
                        job_registry.update(
                            job_id,
                            stage="merging",
                            percent=92.0,
                            speed_bps=0.0,
                            quality_label=quality_label or None,
                        )

            def _pp_hook(d: Dict[str, Any]) -> None:
                if job_id and job_registry.is_cancelled(job_id):
                    raise DownloadCancelledError("CANCELLED_BY_USER")
                if job_id and d.get("status") == "started":
                    job_registry.update(job_id, stage="merging", percent=95.0, speed_bps=0.0)

            opts = dict(base_opts)
            opts.update(extra_opts)
            if not use_cookies:
                opts.pop("cookiefile", None)

            fallback_fmt = strict_fmt if strict_pass else loose_fmt
            if (
                strict_pass
                and prof_idx == 0
                and format_selector
                and (not preferred_profile or profile_name == preferred_profile)
            ):
                active_fmt = f"{format_selector}/{strict_fmt}"
            elif (
                not strict_pass
                and not enforce_strict
                and prof_idx == 0
                and format_selector
            ):
                active_fmt = f"{format_selector}/{loose_fmt}"
            else:
                active_fmt = fallback_fmt

            opts.update(
                {
                    "skip_download": False,
                    "noplaylist": True,
                    "format": active_fmt,
                    "merge_output_format": "mp4",
                    "outtmpl": output_template,
                    "max_filesize": max_bytes,
                    "progress_hooks": [_progress_hook],
                    "postprocessor_hooks": [_pp_hook],
                }
            )
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(source_url, download=True)
                    if not info:
                        _cleanup_temp_stem(output_template)
                        continue
                    if expected_mp4.exists() and expected_mp4.stat().st_size > 1024:
                        log.info("yt-dlp downloaded [%s] via %s (strict=%s)", quality_label or q, profile_name, strict_pass)
                        return expected_mp4
                    filename = ydl.prepare_filename(info)
                    p = Path(filename)
                    if p.exists() and p.stat().st_size > 1024:
                        log.info("yt-dlp downloaded [%s] via %s (strict=%s)", quality_label or q, profile_name, strict_pass)
                        return p
                    mp4_p = p.with_suffix(".mp4")
                    if mp4_p.exists() and mp4_p.stat().st_size > 1024:
                        log.info("yt-dlp downloaded [%s] via %s (strict=%s)", quality_label or q, profile_name, strict_pass)
                        return mp4_p
            except DownloadCancelledError:
                _cleanup_temp_stem(output_template)
                raise
            except _ThrottledDownloadError as th:
                _cleanup_temp_stem(output_template)
                log.warning(
                    "yt-dlp slow profile aborted [%s|strict=%s] (%s); switching to next profile...",
                    profile_name,
                    strict_pass,
                    th,
                )
                continue
            except Exception as exc:
                _cleanup_temp_stem(output_template)
                log.warning(
                    "yt-dlp file download failed [%s|strict=%s] for %s: %s",
                    profile_name,
                    strict_pass,
                    source_url,
                    str(exc).replace("\n", " ")[:240],
                )
                continue
    return None


async def _download_youtube_direct_av(
    slide: MediaSlide,
    out_mp4: Path,
    max_allowed: int,
    job_id: str = "",
    quality_label: str = "",
) -> Optional[Path]:
    """دانلود مستقیم و موازی لینک‌های رمزگشایی‌شده ویدیو و صدا (تکه‌های 9MB روی IPv4) + ادغام فوری ffmpeg."""
    v_url = (slide.video_stream_url or "").strip()
    a_url = (slide.audio_stream_url or "").strip()
    if not v_url:
        return None

    base_headers = {"User-Agent": DEFAULT_BROWSER_UA, **(slide.headers or {})}
    v_tmp = out_mp4.with_name(f"{out_mp4.stem}_v.tmp")
    a_tmp = out_mp4.with_name(f"{out_mp4.stem}_a.tmp")

    prog: Dict[str, Any] = {
        "v_dl": 0,
        "a_dl": 0,
        "v_tot": 0,
        "a_tot": 0,
        "start": time.monotonic(),
        "last_upd": 0.0,
        "slow_since": 0.0,
    }

    async def _fetch_chunked(
        client: httpx.AsyncClient, url: str, dest: Path, dl_key: str, tot_key: str
    ) -> None:
        chunk_size = 9 * 1024 * 1024
        offset = 0
        total_len = 0
        async with aiofiles.open(dest, "wb") as f:
            while True:
                if job_id and job_registry.is_cancelled(job_id):
                    raise DownloadCancelledError("CANCELLED_BY_USER")
                end = offset + chunk_size - 1
                if total_len > 0 and end >= total_len:
                    end = total_len - 1
                req_h = {**base_headers, "Range": f"bytes={offset}-{end}"}
                async with client.stream("GET", url, headers=req_h, follow_redirects=True) as resp:
                    if resp.status_code == 416:
                        break
                    if resp.status_code not in (200, 206):
                        raise RuntimeError(f"HTTP_{resp.status_code}")
                    if resp.status_code == 206 and total_len == 0:
                        cr = resp.headers.get("content-range") or ""
                        m = re.search(r"/(\d+)$", cr)
                        if m:
                            total_len = int(m.group(1))
                            prog[tot_key] = total_len
                    elif resp.status_code == 200 and total_len == 0:
                        cl = resp.headers.get("content-length")
                        if cl and cl.isdigit():
                            total_len = int(cl)
                            prog[tot_key] = total_len

                    got_in_range = 0
                    async for data in resp.aiter_bytes(chunk_size=131072):
                        if job_id and job_registry.is_cancelled(job_id):
                            raise DownloadCancelledError("CANCELLED_BY_USER")
                        await f.write(data)
                        n = len(data)
                        got_in_range += n
                        offset += n
                        prog[dl_key] = offset

                        cur_dl = prog["v_dl"] + prog["a_dl"]
                        both_totals_known = prog["v_tot"] > 0 and (not a_url or prog["a_tot"] > 0)
                        cur_tot = (
                            (prog["v_tot"] + prog["a_tot"])
                            if both_totals_known
                            else max(int(slide.size_bytes or 0), prog["v_tot"] + prog["a_tot"])
                        )
                        if cur_dl > max_allowed:
                            raise ValueError("FILE_TOO_LARGE")

                        now = time.monotonic()
                        elapsed = max(0.2, now - prog["start"])
                        spd = cur_dl / elapsed

                        if (
                            elapsed >= 3.0
                            and spd < 120 * 1024
                            and (cur_tot == 0 or (cur_tot - cur_dl) > 2 * 1024 * 1024)
                        ):
                            if prog["slow_since"] == 0.0:
                                prog["slow_since"] = now
                            elif now - prog["slow_since"] >= 6.0:
                                raise _ThrottledDownloadError(f"DIRECT_THROTTLED:{int(spd / 1024)}KB/s")
                        elif spd >= 120 * 1024:
                            prog["slow_since"] = 0.0

                        if job_id and (now - prog["last_upd"] >= 0.25):
                            prog["last_upd"] = now
                            pct = (cur_dl / cur_tot * 90.0) if cur_tot > 0 else 45.0
                            job_registry.update(
                                job_id,
                                stage="downloading",
                                percent=max(18.0, min(90.0, pct)),
                                downloaded_bytes=cur_dl,
                                total_bytes=cur_tot,
                                speed_bps=spd,
                                quality_label=quality_label or None,
                            )

                    if resp.status_code == 200 or (total_len > 0 and offset >= total_len) or got_in_range == 0:
                        break

    transport_kwargs: Dict[str, Any] = {"local_address": "0.0.0.0"}
    if EXTRACTOR_PROXY:
        transport_kwargs["proxy"] = EXTRACTOR_PROXY

    try:
        async with httpx.AsyncClient(
            http2=False,
            transport=httpx.AsyncHTTPTransport(**transport_kwargs),
            timeout=httpx.Timeout(45.0, connect=10.0),
        ) as dl_client:
            if a_url:
                await asyncio.gather(
                    _fetch_chunked(dl_client, v_url, v_tmp, "v_dl", "v_tot"),
                    _fetch_chunked(dl_client, a_url, a_tmp, "a_dl", "a_tot"),
                )
            else:
                await _fetch_chunked(dl_client, v_url, v_tmp, "v_dl", "v_tot")

        if not v_tmp.exists() or v_tmp.stat().st_size < 1024:
            return None

        if not a_url:
            shutil.move(str(v_tmp), str(out_mp4))
            return out_mp4

        if not a_tmp.exists() or a_tmp.stat().st_size < 512:
            return None

        if job_id:
            job_registry.update(
                job_id, stage="merging", percent=93.0, speed_bps=0.0, quality_label=quality_label or None
            )

        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-i", str(v_tmp), "-i", str(a_tmp),
            "-c", "copy", "-movflags", "+faststart", str(out_mp4),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        await asyncio.wait_for(proc.communicate(), timeout=45.0)
        if proc.returncode == 0 and out_mp4.exists() and out_mp4.stat().st_size > 2048:
            log.info(
                "YouTube direct AV downloaded & merged [%s] (%.1fMB)",
                quality_label,
                out_mp4.stat().st_size / (1024 * 1024),
            )
            return out_mp4
        return None
    except DownloadCancelledError:
        out_mp4.unlink(missing_ok=True)
        raise
    except ValueError as ve:
        out_mp4.unlink(missing_ok=True)
        if str(ve) == "FILE_TOO_LARGE":
            slide.too_large = True
        return None
    except Exception as exc:
        out_mp4.unlink(missing_ok=True)
        log.warning("YouTube direct AV failed (%s); falling back to yt-dlp...", exc)
        return None
    finally:
        v_tmp.unlink(missing_ok=True)
        a_tmp.unlink(missing_ok=True)


async def download_slide_to_temp(
    slide: MediaSlide,
    fallback_page_url: str = "",
    platform: str = "social",
    quality: str = "standard",
    job_id: str = "",
) -> Optional[TempFileRecord]:
    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    max_allowed = (
        MAX_UPLOAD_PHOTO_BYTES if slide.media_type == "photo" else MAX_UPLOAD_VIDEO_BYTES
    )
    url_limit = (
        TELEGRAM_URL_PHOTO_MAX_BYTES
        if slide.media_type == "photo"
        else TELEGRAM_URL_VIDEO_MAX_BYTES
    )
    default_ext = ".jpg" if slide.media_type == "photo" else ".mp4"
    q_label = f"{slide.quality_height}p" if slide.quality_height > 0 else (
        f"{slide.height}p" if slide.height > 0 else ""
    )

    async with _heavy_semaphore:
        if job_id and job_registry.is_cancelled(job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        fid, tmp_path = temp_store.allocate_path(default_ext)
        downloaded_ok = False

        if slide.direct_url and platform != "youtube":
            client = _get_http_client()
            headers = {"User-Agent": DEFAULT_BROWSER_UA, **(slide.headers or {})}
            try:
                t0 = time.monotonic()
                last_upd = 0.0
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
                            cl = resp.headers.get("content-length")
                            total_expected = int(cl) if (cl and cl.isdigit()) else int(slide.size_bytes or 0)
                            written = 0
                            async with aiofiles.open(tmp_path, "wb") as f:
                                async for chunk in resp.aiter_bytes(chunk_size=131072):
                                    if job_id and job_registry.is_cancelled(job_id):
                                        raise DownloadCancelledError("CANCELLED_BY_USER")
                                    written += len(chunk)
                                    if written > max_allowed:
                                        raise ValueError("FILE_TOO_LARGE")
                                    await f.write(chunk)
                                    if job_id:
                                        now = time.monotonic()
                                        if now - last_upd >= 0.25 or (total_expected and written >= total_expected):
                                            elapsed = max(0.05, now - t0)
                                            pct = (
                                                (written / total_expected * 95.0)
                                                if total_expected > 0
                                                else 50.0
                                            )
                                            job_registry.update(
                                                job_id,
                                                stage="downloading",
                                                percent=min(95.0, pct),
                                                downloaded_bytes=written,
                                                total_bytes=total_expected,
                                                speed_bps=written / elapsed,
                                                quality_label=q_label or None,
                                            )
                                            last_upd = now
                            if written > 1024:
                                downloaded_ok = True
            except DownloadCancelledError:
                tmp_path.unlink(missing_ok=True)
                raise
            except ValueError as ve:
                tmp_path.unlink(missing_ok=True)
                if str(ve) == "FILE_TOO_LARGE":
                    slide.too_large = True
                    return None
            except Exception as exc:
                tmp_path.unlink(missing_ok=True)
                log.debug("Direct stream download failed: %s", exc)

        if not downloaded_ok and platform == "youtube" and slide.video_stream_url and slide.media_type == "video":
            direct_mp4 = await _download_youtube_direct_av(
                slide=slide,
                out_mp4=tmp_path,
                max_allowed=max_allowed,
                job_id=job_id,
                quality_label=q_label,
            )
            if slide.too_large:
                tmp_path.unlink(missing_ok=True)
                return None
            if direct_mp4 and direct_mp4.exists():
                tmp_path = direct_mp4
                downloaded_ok = True

        if not downloaded_ok and fallback_page_url and slide.media_type == "video":
            tmpl = str(temp_store.base_dir / f"{fid}.%(ext)s")
            yt_path = await asyncio.to_thread(
                _ytdlp_download_file_sync,
                fallback_page_url,
                tmpl,
                platform,
                slide.format_selector,
                quality,
                job_id,
                q_label,
                max_allowed,
                slide.source_profile,
                int(slide.quality_height or slide.height or 0),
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


# ---------------------------------------------------------
# استخراج اختصاصی فایل صوتی MP3 یوتیوب (بیت‌ریت تطبیقی + تگ‌گذاری)
# ---------------------------------------------------------

def _ytdlp_download_audio_raw_sync(
    source_url: str,
    output_template: str,
    job_id: str = "",
) -> Tuple[Optional[Path], str, str, int]:
    """دانلود استریم صوتی خام از یوتیوب (بدون تبدیل) جهت تبدیل کنترل‌شده با ffmpeg."""
    base_opts = _build_ytdlp_base_opts("youtube")
    has_cookies = bool(base_opts.get("cookiefile"))
    profiles = _build_youtube_client_profiles(has_cookies)

    for prof_idx, (profile_name, extra_opts, use_cookies) in enumerate(profiles):
        if job_id and job_registry.is_cancelled(job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        has_more = prof_idx < len(profiles) - 1
        last_hook_t = 0.0
        slow_since = 0.0

        def _progress_hook(d: Dict[str, Any]) -> None:
            nonlocal last_hook_t, slow_since
            if job_id and job_registry.is_cancelled(job_id):
                raise DownloadCancelledError("CANCELLED_BY_USER")
            status = d.get("status")
            now = time.monotonic()
            if status == "downloading":
                dl = int(d.get("downloaded_bytes") or 0)
                tot = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
                spd = float(d.get("speed") or 0.0)
                if has_more and spd > 0 and spd < 100 * 1024 and (tot == 0 or (tot - dl) > 1024 * 1024):
                    if slow_since == 0.0:
                        slow_since = now
                    elif now - slow_since >= 8.0:
                        raise _ThrottledDownloadError(f"AUDIO_THROTTLED:{int(spd / 1024)}KB/s")
                elif spd >= 100 * 1024:
                    slow_since = 0.0
                if not job_id or (now - last_hook_t < 0.25):
                    return
                last_hook_t = now
                pct = 12.0 + ((dl / tot * 48.0) if tot > 0 else 25.0)
                job_registry.update(
                    job_id,
                    stage="downloading",
                    percent=min(60.0, pct),
                    downloaded_bytes=dl,
                    total_bytes=tot,
                    speed_bps=spd,
                    quality_label="MP3",
                )

        opts = dict(base_opts)
        opts.update(extra_opts)
        if not use_cookies:
            opts.pop("cookiefile", None)
        opts.update(
            {
                "skip_download": False,
                "noplaylist": True,
                "format": "bestaudio[ext=m4a]/bestaudio[abr<=160]/bestaudio/best",
                "outtmpl": output_template,
                "progress_hooks": [_progress_hook],
            }
        )
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(source_url, download=True)
                if not info:
                    continue
                filename = Path(ydl.prepare_filename(info))
                if not filename.exists():
                    stem = Path(output_template).name.split(".", 1)[0]
                    matches = [p for p in temp_store.base_dir.glob(f"{stem}*") if p.is_file()]
                    filename = matches[0] if matches else filename
                if filename.exists() and filename.stat().st_size > 1024:
                    title = str(info.get("title") or "").strip()[:160]
                    author = str(info.get("uploader") or info.get("channel") or "").strip()[:120]
                    duration = int(float(info.get("duration") or 0))
                    return filename, title, author, duration
        except DownloadCancelledError:
            _cleanup_temp_stem(output_template)
            raise
        except _ThrottledDownloadError as th:
            _cleanup_temp_stem(output_template)
            log.warning("yt-dlp audio slow [%s] (%s); switching profile...", profile_name, th)
            continue
        except Exception as exc:
            _cleanup_temp_stem(output_template)
            log.warning("yt-dlp audio download [%s] failed: %s", profile_name, str(exc)[:220])
            continue
    return None, "", "", 0


async def _transcode_to_mp3_cancellable(
    src_path: Path,
    out_mp3: Path,
    bitrate_kbps: int,
    channels: int,
    title: str = "",
    artist: str = "",
    job_id: str = "",
) -> bool:
    """تبدیل صوت به MP3 با قابلیت لغو فوری توسط کاربر و تگ‌گذاری ID3."""
    cmd: List[str] = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-i",
        str(src_path),
        "-vn",
        "-ac",
        str(channels),
        "-b:a",
        f"{bitrate_kbps}k",
        "-codec:a",
        "libmp3lame",
    ]
    if title:
        cmd.extend(["-metadata", f"title={title[:120]}"])
    if artist:
        cmd.extend(["-metadata", f"artist={artist[:120]}"])
    cmd.append(str(out_mp3))

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        pct = 65.0
        while proc.returncode is None:
            if job_id and job_registry.is_cancelled(job_id):
                try:
                    proc.terminate()
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                out_mp3.unlink(missing_ok=True)
                raise DownloadCancelledError("CANCELLED_BY_USER")

            try:
                await asyncio.wait_for(proc.wait(), timeout=0.6)
            except asyncio.TimeoutError:
                pct = min(93.0, pct + 3.0)
                if job_id:
                    job_registry.update(
                        job_id,
                        stage="merging",
                        percent=pct,
                        speed_bps=0.0,
                        quality_label=f"MP3 {bitrate_kbps}k",
                    )

        return proc.returncode == 0 and out_mp3.exists() and out_mp3.stat().st_size > 2048
    except DownloadCancelledError:
        raise
    except Exception as exc:
        log.warning("ffmpeg MP3 transcode failed: %s", exc)
        return False


async def download_youtube_mp3_to_temp(
    raw_url: str,
    known_duration: int = 0,
    known_title: str = "",
    known_author: str = "",
    job_id: str = "",
) -> Tuple[Optional[TempFileRecord], str, str, int, str]:
    """
    دانلود و تبدیل کامل ویدیوی یوتیوب به فایل صوتی MP3 با بیت‌ریت تطبیقی.
    خروجی: (TempFileRecord | None, title, author, duration_sec, error_msg)
    """
    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    settings = await credits_manager.get_settings()
    canonical = normalize_social_url(raw_url)
    max_allowed_sec = int(settings.max_mp3_min) * 60
    if known_duration > max_allowed_sec:
        return (
            None,
            known_title,
            known_author,
            known_duration,
            f"مدت‌زمان این ویدیو بیشتر از سقف مجاز فایل صوتی ({settings.max_mp3_min} دقیقه) است.",
        )

    is_long = known_duration > int(settings.mp3_free_max_min) * 60
    fid_raw, _ = temp_store.allocate_path(".m4a")
    fid_mp3, mp3_path = temp_store.allocate_path(".mp3")
    raw_tmpl = str(temp_store.base_dir / f"{fid_raw}.%(ext)s")
    raw_path: Optional[Path] = None

    async def _do_work() -> Tuple[Optional[TempFileRecord], str, str, int, str]:
        nonlocal raw_path
        if job_id:
            job_registry.update(job_id, stage="downloading", percent=12.0, quality_label="MP3")

        raw_path, dl_title, dl_author, dl_dur = await asyncio.to_thread(
            _ytdlp_download_audio_raw_sync, canonical, raw_tmpl, job_id
        )
        final_title = dl_title or known_title or "YouTube Audio"
        final_author = dl_author or known_author or "YouTube"
        final_dur = dl_dur or known_duration

        if not raw_path or not raw_path.exists():
            return None, final_title, final_author, final_dur, "دانلود جریان صوتی ویدیو ناموفق بود."

        if final_dur > max_allowed_sec:
            return (
                None,
                final_title,
                final_author,
                final_dur,
                f"مدت‌زمان این ویدیو ({final_dur // 60} دقیقه) بیشتر از سقف مجاز ({settings.max_mp3_min} دقیقه) است.",
            )

        bitrate_kbps, channels = choose_mp3_profile(final_dur, settings)
        if job_id:
            job_registry.update(
                job_id,
                stage="merging",
                percent=64.0,
                speed_bps=0.0,
                quality_label=f"MP3 {bitrate_kbps}k",
            )

        ok_conv = await _transcode_to_mp3_cancellable(
            src_path=raw_path,
            out_mp3=mp3_path,
            bitrate_kbps=bitrate_kbps,
            channels=channels,
            title=final_title,
            artist=final_author,
            job_id=job_id,
        )
        if not ok_conv or not mp3_path.exists():
            return None, final_title, final_author, final_dur, "تبدیل فایل صوتی به MP3 ناموفق بود."

        if mp3_path.stat().st_size > MAX_UPLOAD_VIDEO_BYTES:
            mp3_path.unlink(missing_ok=True)
            return (
                None,
                final_title,
                final_author,
                final_dur,
                "حجم فایل صوتی MP3 بیش از سقف مجاز ۵۰ مگابایت تلگرام است.",
            )

        safe_fn = re.sub(r'[\\/:*?"<>|]+', "_", final_title)[:70].strip(" ._") or f"audio_{fid_mp3}"
        rec = temp_store.register_file(
            path=mp3_path,
            media_type="audio",
            filename=f"{safe_fn}.mp3",
            mime_type="audio/mpeg",
            file_id=fid_mp3,
        )
        return rec, final_title, final_author, final_dur, ""

    try:
        if is_long:
            async with _long_audio_semaphore:
                async with _heavy_semaphore:
                    return await _do_work()
        else:
            async with _heavy_semaphore:
                return await _do_work()
    except DownloadCancelledError:
        mp3_path.unlink(missing_ok=True)
        raise
    finally:
        if raw_path and raw_path.exists():
            try:
                raw_path.unlink(missing_ok=True)
            except Exception:
                pass
        for leftover in temp_store.base_dir.glob(f"{fid_raw}*"):
            try:
                leftover.unlink(missing_ok=True)
            except Exception:
                pass


# =========================================================
# ۱۳. ارجاع فایل‌های بالای ۵۰ مگابایت به میکروسرویس کمکی MTProto
# =========================================================

async def _poll_mtproto_progress(
    base_url: str,
    secret: str,
    job_id: str,
    stop_event: asyncio.Event,
) -> None:
    """همگام‌سازی زنده پیشرفت و سیگنال Cancel بین Octa-Downloader و میکروسرویس MTProto."""
    if not job_id:
        return
    client = _get_mtproto_http()
    headers = {"X-Uploader-Secret": secret}
    cancel_sent = False

    while not stop_event.is_set():
        if job_registry.is_cancelled(job_id) and not cancel_sent:
            cancel_sent = True
            try:
                await client.post(
                    f"{base_url}/api/job/{job_id}/cancel",
                    headers=headers,
                    timeout=8.0,
                )
            except Exception:
                pass
            break

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=1.1)
            break
        except asyncio.TimeoutError:
            pass

        if stop_event.is_set():
            break

        if job_registry.is_cancelled(job_id) and not cancel_sent:
            cancel_sent = True
            try:
                await client.post(
                    f"{base_url}/api/job/{job_id}/cancel",
                    headers=headers,
                    timeout=8.0,
                )
            except Exception:
                pass
            break

        try:
            resp = await client.get(
                f"{base_url}/api/job/{job_id}",
                headers=headers,
                timeout=6.0,
            )
            if resp.status_code != 200:
                continue
            data = resp.json()
            if not isinstance(data, dict) or not data.get("found"):
                continue
            j = data.get("job") or {}
            st = str(j.get("stage") or "")
            if st in ("analyzing", "downloading", "merging", "uploading"):
                job_registry.update(
                    job_id,
                    stage=st,
                    percent=float(j.get("percent") or 0.0),
                    downloaded_bytes=int(j.get("downloaded_bytes") or 0),
                    total_bytes=int(j.get("total_bytes") or 0),
                    speed_bps=float(j.get("speed_bps") or 0.0),
                    quality_label=str(j.get("quality_label") or "") or None,
                )
        except Exception:
            continue


async def delegate_to_mtproto_uploader(
    source_url: str,
    quality: str,
    max_mb: int,
    bridge_channel_id: int,
    format_selector: str = "",
    width: int = 0,
    height: int = 0,
    duration: int = 0,
    job_id: str = "",
) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    """
    ارسال کار دانلود و آپلود ویدیوی ۵۰ تا ۳۵۰ مگابایتی به سرویس رایگان کمکی MTProto.
    - دانلود مستقیم از یوتیوب داخل خود سرویس کمکی انجام می‌شود (صفر ترافیک دوبرابر).
    - در صورت خواب بودن سرویس روی Railway (502/503/504)، خودکار با /health بیدار و دوباره ارسال می‌شود.
    - تایم‌اوت درخواست ۲۹۰ ثانیه (تراز‌شده با ۲۶۵ ثانیه در سرویس سوم و ۳۳۰ ثانیه در @AIOctabot).
    - پس از آپلود به BRIDGE_CHANNEL_ID، فقط message_id و حجم واقعی فایل برگردانده می‌شود.
    """
    base_url = _mtproto_url()
    secret = _mtproto_secret()
    if not base_url or not secret or not bridge_channel_id:
        return False, None, "سرویس کمکی آپلود فایل‌های بالای ۵۰ مگابایت پیکربندی نشده است."

    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    q_label = "1080p" if quality == "1080" else ("720p" if quality == "720" else quality)
    if job_id:
        job_registry.update(job_id, stage="analyzing", percent=15.0, quality_label=q_label)

    payload = {
        "url": source_url,
        "quality": quality,
        "format_selector": format_selector,
        "max_mb": min(int(max_mb), 350),
        "bridge_channel_id": int(bridge_channel_id),
        "width": int(width or 0),
        "height": int(height or 0),
        "duration": int(duration or 0),
        "job_id": job_id or uuid.uuid4().hex[:12],
        "quality_label": q_label,
    }
    headers = {
        "X-Uploader-Secret": secret,
        "Content-Type": "application/json",
    }
    client = _get_mtproto_http()

    stop_poll = asyncio.Event()
    poll_task = asyncio.create_task(
        _poll_mtproto_progress(base_url, secret, payload["job_id"], stop_poll)
    )

    try:
        for attempt in range(2):
            if job_id and job_registry.is_cancelled(job_id):
                raise DownloadCancelledError("CANCELLED_BY_USER")
            try:
                resp = await client.post(
                    f"{base_url}/api/upload",
                    headers=headers,
                    json=payload,
                    timeout=httpx.Timeout(290.0, connect=20.0),
                )
                if resp.status_code in (502, 503, 504) and attempt == 0:
                    log.info("MTProto uploader sleeping (HTTP %s); waking via /health...", resp.status_code)
                    try:
                        await client.get(f"{base_url}/health", timeout=20.0)
                    except Exception:
                        pass
                    await asyncio.sleep(2.5)
                    continue

                if resp.status_code == 401:
                    return False, None, "خطای احراز هویت با سرویس کمکی MTProto."

                data = resp.json()
                if not isinstance(data, dict):
                    return False, None, f"پاسخ نامعتبر از سرویس کمکی (HTTP {resp.status_code})."

                if data.get("cancelled"):
                    raise DownloadCancelledError("CANCELLED_BY_USER")

                if data.get("ok") and data.get("message_id"):
                    size_bytes = int(data.get("size_bytes") or 0)
                    return (
                        True,
                        {
                            "channel_id": int(data.get("channel_id") or bridge_channel_id),
                            "message_id": int(data["message_id"]),
                            "media_type": "video",
                            "dl_file_id": "",
                            "size_bytes": size_bytes,
                            "quality_height": int(
                                data.get("quality_height")
                                or (1080 if quality == "1080" else 720)
                            ),
                            "via_mtproto": True,
                        },
                        "",
                    )

                return False, None, str(data.get("error") or "خطا در آپلود ویدیو توسط سرویس کمکی.")
            except DownloadCancelledError:
                raise
            except (httpx.ConnectError, httpx.ConnectTimeout, httpx.RemoteProtocolError):
                if attempt == 0:
                    try:
                        await client.get(f"{base_url}/health", timeout=20.0)
                    except Exception:
                        pass
                    await asyncio.sleep(2.5)
                    continue
                return False, None, "سرویس کمکی فایل‌های سنگین موقتاً در دسترس نیست."
            except httpx.ReadTimeout:
                return False, None, "زمان آپلود این فایل سنگین بیش از حد مجاز طول کشید."
            except Exception as exc:
                log.warning("MTProto delegate error: %s", exc)
                return False, None, "خطای غیرمنتظره در ارتباط با سرویس کمکی."

        return False, None, "سرویس کمکی فایل‌های سنگین پاسخ نداد."
    finally:
        stop_poll.set()
        if not poll_task.done():
            poll_task.cancel()
            try:
                await poll_task
            except asyncio.CancelledError:
                pass


# =========================================================
# ۱۴. موتور تشخیص موزیک درخواستی (On-Demand: ffmpeg + Shazam + ACRCloud + Groq)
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
