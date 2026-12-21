"""
موتور مرکزی استخراج، دانلود چندلایه، مدیریت لینک‌های موقت امضاشده و تشخیص موزیک (On-Demand).

نسخه اصلاح‌شده با پشتیبانی کامل از پست‌های اسلایدی اینستاگرام روی آی‌پی دیتاسنتر Railway:
1. پارس دقیق contextJSON (دابل-دیکد JSON) در صفحه Embed اینستاگرام (تمام اسلایدها + کپشن کامل)
2. پشتیبانی از هر دو ساختار GraphQL قدیمی (edge_sidecar_to_children) و جدید (carousel_media)
3. اسکن چنداسلایدی هوشمند روی میرورها (/p/{shortcode}/1, /2, /3, ...) + استخراج کپشن از OpenGraph
4. انتخاب خودکار نتیجه‌ای با بیشترین تعداد اسلاید و ادغام کپشن برای پست‌های /p/
5. سنجش حجم بدون دانلود (HEAD / Range) برای شرط 20MB ویدیو و 5MB عکس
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
    "kkinstagram.com",
    "vxinstagram.com",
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
# ۶. لایه‌های استخراج اینستاگرام (GraphQL / Embed contextJSON / Mirrors Multi-Slide)
# =========================================================

def _extract_ig_shortcode(url: str) -> Optional[str]:
    m = IG_SHORTCODE_RE.search(url)
    return m.group(1) if m else None


def _pick_best_ig_candidate(candidates: Any) -> Tuple[str, int, int]:
    """انتخاب باکیفیت‌ترین عکس یا ویدیو از لیست candidates / video_versions اینستاگرام."""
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


def _parse_ig_node_to_result(
    node: Dict[str, Any], raw_url: str, canonical: str, url_hash: str, layer_name: str
) -> Optional[ExtractionResult]:
    """
    پارس هوشمند هر دو ساختار اینستاگرام:
    1) ساختار GraphQL (edge_sidecar_to_children / display_url / video_url)
    2) ساختار جدید REST/Polaris (carousel_media / image_versions2 / video_versions)
    """
    slides: List[MediaSlide] = []

    # حالت ۱: اسلایدشو در ساختار GraphQL (edge_sidecar_to_children)
    sidecar = (node.get("edge_sidecar_to_children") or {}).get("edges") or []
    # حالت ۲: اسلایدشو در ساختار جدید (carousel_media)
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
                cands = (child.get("image
