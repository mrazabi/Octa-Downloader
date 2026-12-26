"""
سرویس مرکزی Octa-Downloader (FastAPI):
- وب‌هوک ربات دانلودر تلگرام (@octadownloaderbot) با پشتیبانی کامل از inline_query و chosen_inline_result
- لایه ۰ فوق‌سریع با استخر چنداکانتی Userbot (اتصال موازی به @VoiceShazamBot) + پیش‌واکشی خودکار موزیک + Fallback بومی مسابقه‌ای
- جستجوی Inline هوشمند فارسی ← فینگلیش + پیش‌نمایش واقعی ۳۰ ثانیه‌ای (/inline/preview.mp3) + ارسال مستقیم فایل MP3 در تمام پی‌وی‌ها و گروه‌ها با editMessageMedia
- ضمیمه خودکار کاور آلبوم (thumbnail) در آپلود فایل‌های MP3
- آرشیو دائمی دوکلیدی موزیک (روش ۱ پیش‌گرم خودکار ارگانیک روی MUSIC_ARCHIVE_CHANNEL_ID)
- دکمه هوشمند ۳ مرحله‌ای «❌ موزیک اشتباه بود؟» با لیست سیاه و اسکن پنجره‌های زمانی مختلف
- پنل مدیریتی خوانا و تمام‌عرض (/panel) + صفحه ویرایش اختصاصی + کلیدهای زنده Userbot و پیش‌واکشی موزیک
- Worker API امن و کامل برای @AIOctabot (شامل /api/download، /api/recognize، /api/music_retry و Lazy Caption)
"""

from __future__ import annotations

import asyncio
import hmac
import html
import inspect
import json
import logging
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import aiofiles
import httpx
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, Response
from pydantic import BaseModel, Field

import config as cfg
import music_engine
from credits_manager import CreditReservation, CreditSettings, credits_manager
from downloader import (
    DownloadCancelledError,
    ExtractionResult,
    MediaSlide,
    RecognizedTrack,
    close_downloader,
    delegate_to_mtproto_uploader,
    detect_platform,
    determine_music_button_mode,
    download_slide_to_temp,
    download_youtube_mp3_to_temp,
    extract_social_media,
    extract_social_url,
    fetch_caption_on_demand,
    format_progress_card,
    inspect_instagram_layers,
    is_mtproto_ready,
    job_registry,
    recognize_music_for_social_url,
    temp_store,
)
from inline_music import (
    build_inline_query_results,
    clean_artist_for_button,
    close_inline_music,
    get_cached_track_meta,
    parse_inline_track_message,
)
from redis_pool import compute_track_hash, compute_url_hash, normalize_social_url, redis_pool
from userbot_pool import userbot_pool


# =========================================================
# ۱. تنظیمات لاگ (بستن لاگ‌های httpx برای جلوگیری از افشای توکن ربات)
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("telethon").setLevel(logging.WARNING)
log = logging.getLogger("octa.main")


# =========================================================
# ۲. خواندن امن متغیرها از config.py و محیط اجرا
# =========================================================

def _to_int(val: Any, default: int = 0) -> int:
    try:
        return int(str(val).strip())
    except (TypeError, ValueError):
        return default


def _parse_admin_ids() -> Set[int]:
    admins: Set[int] = set()
    single = getattr(cfg, "ADMIN_USER_ID", None)
    if single is not None and str(single).strip():
        v = _to_int(single, 0)
        if v:
            admins.add(v)
    multi = getattr(cfg, "ADMIN_USER_IDS", None)
    if isinstance(multi, (list, tuple, set)):
        for item in multi:
            v = _to_int(item, 0)
            if v:
                admins.add(v)
    elif isinstance(multi, str):
        for part in re.split(r"[,\s]+", multi.strip()):
            v = _to_int(part, 0)
            if v:
                admins.add(v)
    return admins


BOT_TOKEN: str = str(getattr(cfg, "DOWNLOADER_BOT_TOKEN", "") or "").strip()
BOT_USERNAME: str = str(
    getattr(cfg, "DOWNLOADER_BOT_USERNAME", "@octadownloaderbot") or "@octadownloaderbot"
).strip()
if BOT_USERNAME and not BOT_USERNAME.startswith("@"):
    BOT_USERNAME = f"@{BOT_USERNAME}"

MAIN_BOT_USERNAME: str = str(
    getattr(cfg, "MAIN_BOT_USERNAME", "@AIOctabot") or "@AIOctabot"
).strip()
if MAIN_BOT_USERNAME and not MAIN_BOT_USERNAME.startswith("@"):
    MAIN_BOT_USERNAME = f"@{MAIN_BOT_USERNAME}"

PUBLIC_BASE_URL: str = str(getattr(cfg, "PUBLIC_BASE_URL", "") or "").strip().rstrip("/")
WORKER_API_SECRET: str = str(getattr(cfg, "WORKER_API_SECRET", "") or "").strip()
WEBHOOK_SECRET_TOKEN: str = str(getattr(cfg, "WEBHOOK_SECRET_TOKEN", "") or "").strip()
BRIDGE_CHANNEL_ID: int = _to_int(getattr(cfg, "BRIDGE_CHANNEL_ID", 0), 0)
MUSIC_ARCHIVE_CHANNEL_ID: int = _to_int(
    getattr(cfg, "MUSIC_ARCHIVE_CHANNEL_ID", BRIDGE_CHANNEL_ID), BRIDGE_CHANNEL_ID
)
FORCE_SUB_CHANNEL_ID: str = os.getenv("FORCE_SUB_CHANNEL_ID", "").strip()
FORCE_SUB_CHANNEL_URL: str = os.getenv("FORCE_SUB_CHANNEL_URL", "").strip()
ADMIN_IDS: Set[int] = _parse_admin_ids()
MAX_SLIDES_PER_POST: int = _to_int(getattr(cfg, "MAX_SLIDES_PER_POST", 20), 20)
CALLBACK_REF_TTL: int = 7 * 86400
BOT_TAG = "dl"
MAX_MUSIC_RETRIES = 3

# فایل MP3 سکوت ۱ ثانیه‌ای معتبر (MPEG-1 Layer III 128kbps 44.1kHz) به‌عنوان پشتیبان
_SILENT_MP3_BYTES: bytes = (b"\xff\xfb\x90\x00" + (b"\x00" * 413)) * 40
_PREVIEW_FFMPEG_SEM = asyncio.Semaphore(3)

ALLOWED_UPDATES: List[str] = [
    "message",
    "callback_query",
    "inline_query",
    "chosen_inline_result",
]

MUSIC_EXHAUSTED_MESSAGE = (
    "نتونستم موزیک دقیق این ویدیو رو پیدا کنم 🎧\n"
    "لطفاً یک تیکه ۵ تا ۱۰ ثانیه‌ای واضح از خود آهنگ بفرست یا چند کلمه از شعرش رو بنویس تا دقیق‌تر برات پیداش کنم."
)

START_TIME = time.time()

MUSIC_INTENT_RE = re.compile(
    r"(آهنگ|اهنگ|موزیک|موزیك|موسیقی|موسيقى|ترانه|اسمش\s*چیه|اسم\s*آهنگ|اسم\s*اهنگ|"
    r"آهنگشو|اهنگشو|آهنگش|اهنگش|شزم|شازم|shazam|song|music|track)",
    re.IGNORECASE,
)

_tg_http: Optional[httpx.AsyncClient] = None
_cleanup_task: Optional[asyncio.Task] = None
_active_tasks: Set[asyncio.Task] = set()
_broadcast_running: bool = False


def _spawn_bg(coro: Any) -> None:
    """اجرای ایمن تسک پس‌زمینه بدون ایجاد تأخیر در پاسخ کاربر."""
    task = asyncio.create_task(coro)
    _active_tasks.add(task)
    task.add_done_callback(_active_tasks.discard)


def _normalize_quality(quality: str) -> str:
    q = (quality or "standard").strip().lower()
    if q in ("480", "std", "default", ""):
        return "standard"
    if q in ("720", "720p"):
        return "720"
    if q in ("1080", "1080p"):
        return "1080"
    if q in ("mp3", "audio"):
        return "mp3"
    if q == "hd":
        return "hd"
    return "standard"


def _cache_key_for_quality(url_hash: str, quality: str = "standard") -> str:
    q = _normalize_quality(quality)
    if q == "standard":
        return url_hash
    return f"{url_hash}:{q}"


def _format_duration_clock(sec: int) -> str:
    s = max(0, int(sec or 0))
    h = s // 3600
    m = (s % 3600) // 60
    r = s % 60
    if h > 0:
        return f"{h}:{m:02d}:{r:02d}"
    return f"{m:02d}:{r:02d}"


def _brand_footer(
    brand_tag: Optional[str] = None,
    quality: str = "standard",
    quality_height: int = 0,
    reservation: Optional[CreditReservation] = None,
) -> str:
    tag = (brand_tag or BOT_USERNAME or "@octadownloaderbot").strip()
    q = _normalize_quality(quality)
    lines: List[str] = []

    if q == "1080":
        lines.append("💎 نسخه باکیفیت (1080p)")
    elif q == "720":
        lines.append("🎬 نسخه باکیفیت (720p)")
    elif q == "hd":
        q_txt = f" ({quality_height}p)" if quality_height > 0 else ""
        lines.append(f"✨ نسخه باکیفیت{q_txt}")
    elif q == "mp3":
        lines.append("🎧 فایل صوتی MP3")

    lines.append(f"📥 دانلود شده توسط {tag}")

    if reservation and reservation.ok and reservation.cost > 0 and not reservation.is_admin:
        rem_total = reservation.remaining_daily + reservation.remaining_bonus
        lines.append(f"🔋 کردیت باقی‌مانده امروز: {rem_total} از {reservation.daily_limit}")

    return "\n".join(lines)


def _is_admin(user_id: Optional[int]) -> bool:
    return bool(user_id and user_id in ADMIN_IDS)


def _has_music_intent(text: str) -> bool:
    return bool(text and MUSIC_INTENT_RE.search(text))


async def _maybe_await(val: Any) -> Any:
    if inspect.isawaitable(val):
        return await val
    return val


def _should_show_caption_button(meta_or_res: Any, platform: str = "") -> bool:
    """نمایش دکمه کپشن اگر کپشن موجود باشد یا پلتفرم از استخراج تنبل (Lazy Caption) پشتیبانی کند."""
    if isinstance(meta_or_res, dict):
        if str(meta_or_res.get("caption") or "").strip():
            return True
        plat = str(meta_or_res.get("platform") or platform or "").lower()
    else:
        if str(getattr(meta_or_res, "caption", "") or "").strip():
            return True
        plat = str(getattr(meta_or_res, "platform", "") or platform or "").lower()
    return plat in ("instagram", "x", "threads")


def _can_use_userbot_for_media(
    settings: CreditSettings, platform: str, quality: str
) -> bool:
    return bool(
        settings.userbot_enabled
        and userbot_pool.is_configured
        and quality == "standard"
        and platform in ("instagram", "tiktok")
    )


def _trigger_userbot_music_prefetch(
    settings: CreditSettings,
    ub_res: Any,
    canonical: str,
    url_hash: str,
) -> None:
    """زمان‌بندی غیرمسدودکننده پیش‌واکشی موزیک در پس‌زمینه بلافاصله پس از دریافت ویدیو از Userbot."""
    if not (
        getattr(settings, "userbot_prefetch_music", True)
        and ub_res.has_video
        and ub_res.has_music_button
    ):
        return

    async def _on_pf_done(pf_res: Any) -> None:
        if (
            pf_res.ok
            and pf_res.channel_id
            and pf_res.message_id
            and (pf_res.artist or pf_res.title)
        ):
            await redis_pool.save_music_archive(
                channel_id=pf_res.channel_id,
                message_id=pf_res.message_id,
                artist=pf_res.artist,
                title=pf_res.title,
                track_hash=compute_track_hash(pf_res.artist, pf_res.title),
                duration=pf_res.duration,
                source="userbot_prefetch",
            )
            await redis_pool.bump_stat("archive_indexed", 1)

    userbot_pool.schedule_music_prefetch(
        url=canonical,
        url_hash=url_hash,
        archive_channel_id=MUSIC_ARCHIVE_CHANNEL_ID,
        on_complete=_on_pf_done,
    )


def _build_music_artist_keyboard(artist: str) -> Optional[Dict[str, Any]]:
    """دکمه باز کردن لیست آهنگ‌های خواننده در حالت Inline (مشابه @VoiceShazamBot)."""
    clean_art = clean_artist_for_button(artist)
    if not clean_art:
        return None
    return {
        "inline_keyboard": [
            [
                {
                    "text": f"🔎 آهنگ‌های {clean_art[:26]}",
                    "switch_inline_query_current_chat": clean_art,
                }
            ]
        ]
    }


def _build_music_retry_keyboard(
    retry_token: str, step: int, prefix: str = "mretry", artist: str = ""
) -> Optional[Dict[str, Any]]:
    """ساخت دکمه جستجوی آهنگ‌های خواننده + دکمه ۳ مرحله‌ای «موزیک اشتباه بود؟» زیر موزیک ارسالی."""
    rows: List[List[Dict[str, Any]]] = []
    clean_art = clean_artist_for_button(artist)
    if clean_art:
        rows.append(
            [
                {
                    "text": f"🔎 آهنگ‌های {clean_art[:26]}",
                    "switch_inline_query_current_chat": clean_art,
                }
            ]
        )
    if retry_token and step <= MAX_MUSIC_RETRIES:
        if step < MAX_MUSIC_RETRIES:
            label = f"❌ موزیک اشتباه بود؟ (تلاش مجدد {step + 1} از {MAX_MUSIC_RETRIES})"
        else:
            label = "❌ این هم اشتباه بود"
        rows.append([{"text": label, "callback_data": f"{prefix}:{retry_token}"}])
    return {"inline_keyboard": rows} if rows else None


# =========================================================
# ۳. بررسی کش نسخه‌های موجود، کیبورد مدرن و کارت صوتی یوتیوب
# =========================================================

def resolve_music_button_mode(source: Any) -> str:
    if source is None:
        return "none"

    if isinstance(source, dict):
        if str(source.get("platform") or "").lower() == "youtube":
            return "none"
        saved_mode = str(source.get("music_button_mode") or "").strip().lower()
        if saved_mode in ("official", "detect", "none"):
            return saved_mode
        return determine_music_button_mode(
            has_video=bool(source.get("has_video")),
            music_title=str(source.get("music_title") or ""),
            max_video_duration=int(source.get("max_video_duration") or 0),
        )

    if str(getattr(source, "platform", "") or "").lower() == "youtube":
        return "none"
    saved_mode = str(getattr(source, "music_button_mode", "") or "").strip().lower()
    if saved_mode in ("official", "detect", "none"):
        return saved_mode
    return determine_music_button_mode(
        has_video=bool(getattr(source, "has_video", False)),
        music_title=str(getattr(source, "music_title", "") or ""),
        max_video_duration=int(getattr(source, "max_video_duration", 0) or 0),
    )


def extract_music_meta_fields(source: Any) -> Dict[str, Any]:
    mode = resolve_music_button_mode(source)
    if isinstance(source, dict):
        music_title = str(source.get("music_title") or "")
        music_artist = str(source.get("music_artist") or "")
        has_music = bool(source.get("has_music") or (mode == "official" and music_title))
        max_dur = int(source.get("max_video_duration") or 0)
        has_video = bool(source.get("has_video"))
    else:
        music_title = str(getattr(source, "music_title", "") or "")
        music_artist = str(getattr(source, "music_artist", "") or "")
        has_music = bool(getattr(source, "has_music", False) or (mode == "official" and music_title))
        max_dur = int(getattr(source, "max_video_duration", 0) or 0)
        has_video = bool(getattr(source, "has_video", False))

    return {
        "has_video": has_video,
        "has_music": has_music,
        "max_video_duration": max_dur,
        "music_button_mode": mode,
        "music_artist": music_artist,
        "music_title": music_title,
    }


def extract_quality_meta_fields(source: Any, quality: str = "standard") -> Dict[str, Any]:
    q = _normalize_quality(quality)
    is_hd = q in ("720", "1080", "hd")
    if isinstance(source, dict):
        cur_h = int(source.get("current_height") or 0)
        max_h = int(source.get("max_available_height") or 0)
        hd_target = int(source.get("hd_target_height") or 0)
        can_720 = bool(source.get("can_720"))
        can_1080 = bool(source.get("can_1080"))
        can_mp3 = bool(source.get("can_mp3"))
        est_720_mb = int(source.get("est_720_mb") or 0)
        est_1080_mb = int(source.get("est_1080_mb") or 0)
        est_mp3_mb = int(source.get("est_mp3_mb") or 0)
        audio_only_card = bool(source.get("audio_only_card"))
        has_higher = bool(source.get("has_higher_quality") or can_720 or can_1080) and not is_hd
        title = str(source.get("title") or "")
        platform = str(source.get("platform") or "")
    else:
        cur_h = int(getattr(source, "current_height", 0) or 0)
        max_h = int(getattr(source, "max_available_height", 0) or 0)
        hd_target = int(getattr(source, "hd_target_height", 0) or 0)
        can_720 = bool(getattr(source, "can_720", False))
        can_1080 = bool(getattr(source, "can_1080", False))
        can_mp3 = bool(getattr(source, "can_mp3", False))
        est_720_mb = int(getattr(source, "est_720_mb", 0) or 0)
        est_1080_mb = int(getattr(source, "est_1080_mb", 0) or 0)
        est_mp3_mb = int(getattr(source, "est_mp3_mb", 0) or 0)
        audio_only_card = bool(getattr(source, "audio_only_card", False))
        has_higher = bool(getattr(source, "has_higher_quality", False) or can_720 or can_1080) and not is_hd
        title = str(getattr(source, "title", "") or "")
        platform = str(getattr(source, "platform", "") or "")

    return {
        "platform": platform,
        "title": title,
        "quality_mode": q,
        "current_height": cur_h,
        "max_available_height": max_h,
        "has_higher_quality": has_higher,
        "hd_target_height": hd_target,
        "audio_only_card": audio_only_card,
        "can_720": can_720,
        "can_1080": can_1080,
        "can_mp3": can_mp3,
        "est_720_mb": est_720_mb,
        "est_1080_mb": est_1080_mb,
        "est_mp3_mb": est_mp3_mb,
    }


def _cost_tag_fa(cost: int) -> str:
    return "رایگان" if cost <= 0 else f"{cost} کردیت"


def build_post_keyboard(
    url_hash: str,
    settings: CreditSettings,
    has_caption: bool = False,
    music_button_mode: Optional[str] = None,
    has_video: bool = False,
    current_quality: str = "standard",
    duration_sec: int = 0,
    can_720: bool = False,
    can_1080: bool = False,
    can_mp3: bool = False,
    audio_only_card: bool = False,
    cached_flags: Optional[Dict[str, bool]] = None,
) -> Optional[Dict[str, Any]]:
    q_cur = _normalize_quality(current_quality)
    c_flags = cached_flags or {}
    rows: List[List[Dict[str, str]]] = []

    mp3_cost = credits_manager.compute_action_cost(settings, "mp3", duration_sec=duration_sec)
    cost_720 = credits_manager.compute_action_cost(settings, "720", duration_sec=duration_sec)
    cost_1080 = credits_manager.compute_action_cost(settings, "1080", duration_sec=duration_sec)

    def _mp3_btn(full_label: bool = False) -> Dict[str, str]:
        bolt = "⚡ " if c_flags.get("has_mp3_cache") else ""
        if full_label:
            txt = f"{bolt}🎧 دانلود صوتی MP3 ({_cost_tag_fa(mp3_cost)})"
        else:
            txt = f"{bolt}🎧 MP3 ({_cost_tag_fa(mp3_cost)})"
        return {"text": txt, "callback_data": f"mp3:{url_hash}"}

    def _720_btn() -> Dict[str, str]:
        bolt = "⚡ " if c_flags.get("has_720_cache") else "🎬 "
        return {
            "text": f"{bolt}720p ({_cost_tag_fa(cost_720)})",
            "callback_data": f"q720:{url_hash}",
        }

    def _1080_btn() -> Dict[str, str]:
        bolt = "⚡ " if c_flags.get("has_1080_cache") else "💎 "
        return {
            "text": f"{bolt}1080p ({_cost_tag_fa(cost_1080)})",
            "callback_data": f"q1080:{url_hash}",
        }

    if audio_only_card:
        if can_mp3:
            rows.append([_mp3_btn(full_label=True)])
        hd_row: List[Dict[str, str]] = []
        if can_720:
            hd_row.append(_720_btn())
        if can_1080:
            hd_row.append(_1080_btn())
        if hd_row:
            rows.append(hd_row)
        if has_caption:
            rows.append([{"text": "📝 دریافت کپشن", "callback_data": f"cap:{url_hash}"}])
        return {"inline_keyboard": rows} if rows else None

    row1: List[Dict[str, str]] = []
    if can_mp3 and q_cur != "mp3":
        row1.append(_mp3_btn(full_label=False))
    else:
        mode = (
            music_button_mode
            if music_button_mode is not None
            else ("detect" if has_video else "none")
        )
        if mode == "official":
            row1.append({"text": "🎵 دانلود موزیک", "callback_data": f"rec:{url_hash}"})
        elif mode == "detect":
            row1.append({"text": "🎵 تشخیص موزیک", "callback_data": f"rec:{url_hash}"})

    if has_caption:
        row1.append({"text": "📝 دریافت کپشن", "callback_data": f"cap:{url_hash}"})

    if row1:
        rows.append(row1)

    if q_cur in ("standard", "mp3"):
        row2: List[Dict[str, str]] = []
        if can_720:
            row2.append(_720_btn())
        if can_1080:
            row2.append(_1080_btn())
        if row2:
            rows.append(row2)
    elif q_cur == "720" and can_1080:
        rows.append([_1080_btn()])

    return {"inline_keyboard": rows} if rows else None


def build_audio_only_card_text(
    title: str,
    duration_sec: int,
    est_mp3_mb: int,
    can_720: bool,
    settings: CreditSettings,
) -> str:
    safe_title = html.escape((title or "ویدیوی یوتیوب").strip()[:160])
    dur_clock = _format_duration_clock(duration_sec)
    mp3_cost = credits_manager.compute_action_cost(settings, "mp3", duration_sec=duration_sec)
    size_line = f"📦 حجم تقریبی MP3: حدود <code>{est_mp3_mb} MB</code>\n" if est_mp3_mb > 0 else ""
    extra_note = (
        "💡 می‌توانید نسخه صوتی MP3 (یا نسخه 720p در صورت نیاز) را از دکمه‌های زیر دریافت کنید."
        if can_720
        else "💡 به دلیل طولانی بودن این ویدیو، می‌توانید نسخه بهینه‌شده صوتی MP3 آن را از دکمه زیر دریافت کنید."
    )
    return (
        f"🎬 <b>{safe_title}</b>\n\n"
        f"⏱ مدت‌زمان: <code>{dur_clock}</code>\n"
        f"{size_line}"
        f"💳 هزینه فایل صوتی MP3: <b>{_cost_tag_fa(mp3_cost)}</b>\n\n"
        f"{extra_note}"
    )


def _build_cancel_keyboard(job_id: str) -> Dict[str, Any]:
    return {
        "inline_keyboard": [
            [{"text": "❌ لغو عملیات", "callback_data": f"cancel:{job_id}"}]
        ]
    }


# =========================================================
# ۴. لایه ارتباط مستقیم با Telegram Bot API + بررسی عضویت کانال + ناظر پیشرفت
# =========================================================

def _get_tg_http() -> httpx.AsyncClient:
    global _tg_http
    if _tg_http is None or _tg_http.is_closed:
        limits = httpx.Limits(max_connections=40, max_keepalive_connections=15)
        transport = httpx.AsyncHTTPTransport(
            local_address="0.0.0.0",
            limits=limits,
            retries=1,
        )
        _tg_http = httpx.AsyncClient(
            http2=False,
            transport=transport,
            timeout=httpx.Timeout(180.0, connect=15.0),
        )
    return _tg_http


async def tg_api(
    method: str,
    payload: Optional[Dict[str, Any]] = None,
    files: Optional[Dict[str, Any]] = None,
    timeout: float = 90.0,
) -> Dict[str, Any]:
    if not BOT_TOKEN:
        return {"ok": False, "description": "DOWNLOADER_BOT_TOKEN is not configured"}

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    client = _get_tg_http()
    try:
        if files:
            form_data: Dict[str, Any] = {}
            for k, v in (payload or {}).items():
                if v is None:
                    continue
                if isinstance(v, (dict, list)):
                    form_data[k] = json.dumps(v, ensure_ascii=False)
                elif isinstance(v, bool):
                    form_data[k] = "true" if v else "false"
                else:
                    form_data[k] = str(v)
            resp = await client.post(url, data=form_data, files=files, timeout=timeout)
        else:
            clean_payload = {k: v for k, v in (payload or {}).items() if v is not None}
            resp = await client.post(url, json=clean_payload, timeout=timeout)

        data = resp.json()
        if isinstance(data, dict):
            return data
        return {"ok": False, "description": f"Unexpected HTTP {resp.status_code}"}
    except DownloadCancelledError:
        raise
    except Exception as exc:
        log.warning("Telegram API %s error: %s", method, exc)
        return {"ok": False, "description": f"{type(exc).__name__}: {exc}"}


async def _fetch_cover_thumb_bytes(cover_url: str) -> Optional[bytes]:
    """دانلود کاور آلبوم (JPEG زیر ۲۰۰ کیلوبایت) برای ضمیمه در فیلد thumbnail تلگرام."""
    u = (cover_url or "").strip()
    if not u.startswith(("https://", "http://")):
        return None
    u_opt = (
        u.replace("1000x1000", "250x250")
        .replace("600x600bb", "250x250bb")
        .replace("500x500", "250x250")
    )
    try:
        resp = await _get_tg_http().get(u_opt, timeout=4.0, follow_redirects=True)
        if resp.status_code != 200 and u_opt != u:
            resp = await _get_tg_http().get(u, timeout=4.0, follow_redirects=True)
        if resp.status_code == 200:
            raw = resp.content
            if raw and len(raw) <= 195 * 1024 and raw[:2] == b"\xff\xd8":
                return raw
    except Exception as exc:
        log.debug("Cover thumbnail download skipped: %s", exc)
    return None


async def _check_force_sub_for_1080(
    user_id: int, settings: CreditSettings, is_admin: bool = False
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    if is_admin or not settings.force_sub_1080 or not FORCE_SUB_CHANNEL_ID or not user_id:
        return True, "", None

    chat_ref: Any = (
        int(FORCE_SUB_CHANNEL_ID)
        if FORCE_SUB_CHANNEL_ID.lstrip("-").isdigit()
        else FORCE_SUB_CHANNEL_ID
    )
    res = await tg_api(
        "getChatMember",
        {"chat_id": chat_ref, "user_id": int(user_id)},
        timeout=10.0,
    )
    if res.get("ok") and isinstance(res.get("result"), dict):
        status = str(res["result"].get("status") or "").lower()
        if status in ("creator", "administrator", "member", "restricted"):
            return True, "", None

        kb = None
        if FORCE_SUB_CHANNEL_URL:
            kb = {
                "inline_keyboard": [
                    [{"text": "📢 عضویت در کانال", "url": FORCE_SUB_CHANNEL_URL}]
                ]
            }
        return (
            False,
            "🔒 برای دریافت کیفیت <b>1080p</b>، ابتدا عضو کانال ما شوید و سپس دوباره روی دکمه 1080p کلیک کنید.",
            kb,
        )

    log.warning("Force-sub check skipped due to API error: %s", res.get("description"))
    return True, "", None


def _extract_file_id_from_msg(msg: Any) -> Tuple[str, str]:
    if not isinstance(msg, dict):
        return "", ""
    if isinstance(msg.get("video"), dict) and msg["video"].get("file_id"):
        return "video", str(msg["video"]["file_id"])
    if isinstance(msg.get("animation"), dict) and msg["animation"].get("file_id"):
        return "video", str(msg["animation"]["file_id"])
    if isinstance(msg.get("photo"), list) and msg["photo"]:
        fid = msg["photo"][-1].get("file_id")
        if fid:
            return "photo", str(fid)
    if isinstance(msg.get("audio"), dict) and msg["audio"].get("file_id"):
        return "audio", str(msg["audio"]["file_id"])
    if isinstance(msg.get("document"), dict) and msg["document"].get("file_id"):
        return "document", str(msg["document"]["file_id"])
    return "", ""


def _extract_slides_from_rich_result(msg: Any) -> List[Dict[str, str]]:
    extracted: List[Dict[str, str]] = []
    if not isinstance(msg, dict):
        return extracted

    def _walk(node: Any) -> None:
        if isinstance(node, dict):
            btype = (node.get("type") or "").lower()
            if btype == "photo":
                p = node.get("photo")
                if isinstance(p, list) and p:
                    fid = p[-1].get("file_id")
                    if fid:
                        extracted.append({"media_type": "photo", "file_id": str(fid)})
                elif isinstance(p, dict):
                    if p.get("file_id"):
                        extracted.append({"media_type": "photo", "file_id": str(p["file_id"])})
                    elif isinstance(p.get("photo"), list) and p["photo"]:
                        fid = p["photo"][-1].get("file_id")
                        if fid:
                            extracted.append({"media_type": "photo", "file_id": str(fid)})
            elif btype in ("video", "animation"):
                v = node.get("video") or node.get("animation")
                if isinstance(v, dict) and v.get("file_id"):
                    extracted.append({"media_type": "video", "file_id": str(v["file_id"])})
            for val in node.values():
                if isinstance(val, (dict, list)):
                    _walk(val)
        elif isinstance(node, list):
            for item in node:
                _walk(item)

    _walk(msg.get("rich_message") or msg)
    return extracted


async def _tg_send_text(
    chat_id: int,
    text: str,
    reply_to_id: Optional[int] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
    parse_mode: Optional[str] = None,
) -> Optional[int]:
    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "text": text[:4096],
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    if reply_to_id:
        payload["reply_parameters"] = {
            "message_id": reply_to_id,
            "allow_sending_without_reply": True,
        }
    res = await tg_api("sendMessage", payload, timeout=30.0)
    if res.get("ok") and isinstance(res.get("result"), dict):
        return int(res["result"].get("message_id") or 0) or None
    return None


async def _tg_edit_text(
    chat_id: int,
    message_id: Optional[int],
    text: str,
    parse_mode: Optional[str] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
) -> None:
    if not message_id:
        return
    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text[:4096],
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    await tg_api("editMessageText", payload, timeout=25.0)


async def _tg_clear_markup(chat_id: int, message_id: Optional[int]) -> None:
    if not message_id:
        return
    await tg_api(
        "editMessageReplyMarkup",
        {"chat_id": chat_id, "message_id": message_id, "reply_markup": {"inline_keyboard": []}},
        timeout=15.0,
    )


async def _tg_delete_msg(chat_id: int, message_id: Optional[int]) -> None:
    if not message_id:
        return
    await tg_api("deleteMessage", {"chat_id": chat_id, "message_id": message_id}, timeout=15.0)


async def _tg_chat_action(chat_id: int, action: str) -> None:
    await tg_api("sendChatAction", {"chat_id": chat_id, "action": action}, timeout=10.0)


async def _live_progress_watcher(
    chat_id: int,
    status_msg_id: Optional[int],
    job_id: str,
    stop_event: asyncio.Event,
    initial_text: str = "",
) -> None:
    if not status_msg_id or not job_id:
        return

    last_rendered = initial_text
    cancel_kb = _build_cancel_keyboard(job_id)

    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=1.2)
            break
        except asyncio.TimeoutError:
            pass

        if stop_event.is_set():
            break

        job = job_registry.get(job_id)
        if not job or job.cancelled or job.stage in ("done", "cancelled", "error"):
            break

        rendered = format_progress_card(job.to_dict())
        if rendered != last_rendered:
            try:
                await _tg_edit_text(
                    chat_id,
                    status_msg_id,
                    rendered,
                    reply_markup=cancel_kb,
                )
                last_rendered = rendered
            except Exception:
                pass


# =========================================================
# ۵. ارسال رسانه (استریم ۵۱۲KB + کاور آلبوم، اسلایدر، آلبوم، کانال پل و بایگانی موزیک)
# =========================================================

async def _upload_local_file_to_chat(
    chat_id: int,
    media_type: str,
    file_path: Path,
    caption: str = "",
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
    width: int = 0,
    height: int = 0,
    duration: int = 0,
    title: str = "",
    performer: str = "",
    parse_mode: Optional[str] = None,
    job_id: str = "",
    quality_label: str = "",
    cover_url: str = "",
) -> Tuple[bool, Optional[int], str, str]:
    if not BOT_TOKEN:
        return False, None, "", "DOWNLOADER_BOT_TOKEN is not configured"
    if not file_path.exists():
        return False, None, "", "فایل محلی پیدا نشد."

    if job_id and job_registry.is_cancelled(job_id):
        raise DownloadCancelledError("CANCELLED_BY_USER")

    if media_type == "photo":
        method, field_name, mime = "sendPhoto", "photo", "image/jpeg"
    elif media_type == "audio":
        method, field_name, mime = "sendAudio", "audio", "audio/mpeg"
    else:
        method, field_name, mime = "sendVideo", "video", "video/mp4"

    thumb_bytes: Optional[bytes] = None
    if media_type == "audio" and cover_url:
        thumb_bytes = await _fetch_cover_thumb_bytes(cover_url)

    payload: Dict[str, Any] = {"chat_id": chat_id}
    if caption:
        payload["caption"] = caption[:1024]
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    if reply_to_id:
        payload["reply_parameters"] = {
            "message_id": reply_to_id,
            "allow_sending_without_reply": True,
        }
    if media_type == "video":
        payload["supports_streaming"] = True
        if width > 0:
            payload["width"] = width
        if height > 0:
            payload["height"] = height
        if duration > 0:
            payload["duration"] = duration
    elif media_type == "audio":
        if title:
            payload["title"] = title[:120]
        if performer:
            payload["performer"] = performer[:120]
        if duration > 0:
            payload["duration"] = duration

    boundary = f"----OctaUpload{uuid.uuid4().hex}"
    prefix_parts: List[bytes] = []
    for k, v in payload.items():
        if v is None:
            continue
        if isinstance(v, (dict, list)):
            val_str = json.dumps(v, ensure_ascii=False)
        elif isinstance(v, bool):
            val_str = "true" if v else "false"
        else:
            val_str = str(v)
        prefix_parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{k}"\r\n\r\n'
            f"{val_str}\r\n".encode("utf-8")
        )

    if thumb_bytes:
        prefix_parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="thumbnail"; filename="thumb.jpg"\r\n'
            f"Content-Type: image/jpeg\r\n\r\n".encode("utf-8")
            + thumb_bytes
            + b"\r\n"
        )

    safe_fname = file_path.name.replace('"', "_").replace("\r", "").replace("\n", "")
    prefix_parts.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{field_name}"; filename="{safe_fname}"\r\n'
        f"Content-Type: {mime}\r\n\r\n".encode("utf-8")
    )
    prefix_bytes = b"".join(prefix_parts)
    suffix_bytes = f"\r\n--{boundary}--\r\n".encode("utf-8")
    file_size = file_path.stat().st_size
    total_len = len(prefix_bytes) + file_size + len(suffix_bytes)

    if job_id:
        job_registry.update(
            job_id,
            stage="uploading",
            percent=2.0,
            downloaded_bytes=0,
            total_bytes=file_size,
            speed_bps=0.0,
            quality_label=quality_label or None,
        )

    async def _body_stream():
        yield prefix_bytes
        sent = 0
        start_t = time.monotonic()
        last_upd = 0.0
        async with aiofiles.open(file_path, "rb") as af:
            while True:
                if job_id and job_registry.is_cancelled(job_id):
                    raise DownloadCancelledError("CANCELLED_BY_USER")
                chunk = await af.read(512 * 1024)
                if not chunk:
                    break
                yield chunk
                sent += len(chunk)
                if job_id:
                    now = time.monotonic()
                    if now - last_upd >= 0.3 or sent >= file_size:
                        elapsed = max(0.05, now - start_t)
                        pct = (sent / file_size * 100.0) if file_size > 0 else 50.0
                        job_registry.update(
                            job_id,
                            stage="uploading",
                            percent=min(99.0, pct),
                            downloaded_bytes=sent,
                            total_bytes=file_size,
                            speed_bps=sent / elapsed,
                        )
                        last_upd = now
        yield suffix_bytes

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    headers = {
        "Content-Type": f"multipart/form-data; boundary={boundary}",
        "Content-Length": str(total_len),
    }

    try:
        resp = await _get_tg_http().post(
            url,
            content=_body_stream(),
            headers=headers,
            timeout=180.0,
        )
        try:
            res = resp.json()
        except Exception:
            return False, None, "", f"Unexpected HTTP {resp.status_code}"
    except DownloadCancelledError:
        raise
    except Exception as exc:
        log.warning("Telegram upload %s error: %s", method, exc)
        return False, None, "", str(exc)

    if isinstance(res, dict) and res.get("ok") and isinstance(res.get("result"), dict):
        msg_obj = res["result"]
        msg_id = int(msg_obj.get("message_id") or 0) or None
        _, fid = _extract_file_id_from_msg(msg_obj)
        return True, msg_id, fid, ""
    return False, None, "", str((res or {}).get("description") or "خطا در آپلود فایل به تلگرام")


async def _resolve_dl_audio_file_id_from_archive(channel_id: int, message_id: int) -> str:
    """استخراج فوری file_id اختصاصی ربات از پیام کانال آرشیو بدون دانلود فایل روی سرور (~100ms)."""
    sink_ch = BRIDGE_CHANNEL_ID or MUSIC_ARCHIVE_CHANNEL_ID
    if not sink_ch or not channel_id or not message_id:
        return ""
    res = await tg_api(
        "forwardMessage",
        {
            "chat_id": sink_ch,
            "from_chat_id": int(channel_id),
            "message_id": int(message_id),
            "disable_notification": True,
        },
        timeout=20.0,
    )
    if res.get("ok") and isinstance(res.get("result"), dict):
        msg_obj = res["result"]
        _, fid = _extract_file_id_from_msg(msg_obj)
        tmp_mid = int(msg_obj.get("message_id") or 0) or None
        if tmp_mid:
            _spawn_bg(_tg_delete_msg(sink_ch, tmp_mid))
        return fid
    return ""


async def _archive_music_from_chat_bg(
    src_chat_id: int,
    src_msg_id: int,
    music_res: music_engine.MusicResult,
) -> None:
    """روش ۱ پیش‌گرم ارگانیک: کپی سمت سرور فایل MP3 ارسالی به کانال آرشیو و ایندکس دوکلیدی در Redis."""
    if not MUSIC_ARCHIVE_CHANNEL_ID or not src_chat_id or not src_msg_id:
        return
    try:
        arch_cap = f"🎵 {music_res.display_name()}"
        res = await tg_api(
            "copyMessage",
            {
                "chat_id": MUSIC_ARCHIVE_CHANNEL_ID,
                "from_chat_id": src_chat_id,
                "message_id": src_msg_id,
                "caption": arch_cap[:1024],
                "reply_markup": {"inline_keyboard": []},
            },
            timeout=30.0,
        )
        if res.get("ok") and isinstance(res.get("result"), dict):
            arch_mid = int(res["result"].get("message_id") or 0)
            if arch_mid:
                await redis_pool.save_music_archive(
                    channel_id=MUSIC_ARCHIVE_CHANNEL_ID,
                    message_id=arch_mid,
                    artist=music_res.artist,
                    title=music_res.title,
                    shazam_key=music_res.shazam_key,
                    track_hash=music_res.track_hash,
                    duration=music_res.duration,
                    cover_url=music_res.cover_url,
                    source=music_res.source or "organic_dl",
                )
    except Exception as exc:
        log.debug("Background organic archive failed: %s", exc)


async def _upload_music_to_archive_channel(
    music_res: music_engine.MusicResult,
) -> Tuple[bool, str]:
    """آپلود یک‌باره MP3 جدید (همراه با کاور آلبوم) به کانال آرشیو و ذخیره دائمی دوکلیدی."""
    target_ch = MUSIC_ARCHIVE_CHANNEL_ID or BRIDGE_CHANNEL_ID
    if not target_ch or not music_res.local_path:
        return False, ""
    p = Path(music_res.local_path)
    if not p.exists():
        return False, ""

    ok, arch_mid, dl_fid, _ = await _upload_local_file_to_chat(
        chat_id=target_ch,
        media_type="audio",
        file_path=p,
        caption=f"🎵 {music_res.display_name()}",
        duration=int(music_res.duration or 0),
        title=music_res.title or music_res.display_name(),
        performer=music_res.artist or BOT_USERNAME,
        cover_url=music_res.cover_url or "",
    )
    if not ok or not arch_mid:
        return False, ""

    music_res.archive_channel_id = target_ch
    music_res.archive_message_id = arch_mid
    await redis_pool.save_music_archive(
        channel_id=target_ch,
        message_id=arch_mid,
        artist=music_res.artist,
        title=music_res.title,
        shazam_key=music_res.shazam_key,
        track_hash=music_res.track_hash,
        duration=music_res.duration,
        cover_url=music_res.cover_url,
        source=music_res.source or "organic_worker",
    )
    if dl_fid and music_res.track_hash:
        _spawn_bg(
            redis_pool.save_music_file_cache(
                music_res.track_hash,
                {
                    "file_id": dl_fid,
                    "artist": music_res.artist,
                    "title": music_res.title,
                    "duration": int(music_res.duration or 0),
                    "cover_url": music_res.cover_url,
                },
                bot_tag=BOT_TAG,
            )
        )
    if music_res.temp_file_id:
        temp_store.delete_file(music_res.temp_file_id)
        music_res.temp_file_id = ""
        music_res.temp_url = ""
    return True, dl_fid


async def _send_single_by_ref(
    chat_id: int,
    media_type: str,
    media_ref: str,
    caption: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
    width: int = 0,
    height: int = 0,
    duration: int = 0,
    parse_mode: Optional[str] = None,
) -> Tuple[bool, Optional[int], str, str]:
    if not media_ref:
        return False, None, "", "لینک رسانه خالی است."

    if media_type == "photo":
        method, field_name = "sendPhoto", "photo"
    elif media_type == "audio":
        method, field_name = "sendAudio", "audio"
    else:
        method, field_name = "sendVideo", "video"

    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        field_name: media_ref,
        "caption": caption[:1024],
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    if reply_to_id:
        payload["reply_parameters"] = {
            "message_id": reply_to_id,
            "allow_sending_without_reply": True,
        }
    if media_type == "video":
        payload["supports_streaming"] = True
        if width > 0:
            payload["width"] = width
        if height > 0:
            payload["height"] = height
        if duration > 0:
            payload["duration"] = duration

    res = await tg_api(method, payload, timeout=80.0)
    if res.get("ok") and isinstance(res.get("result"), dict):
        msg_obj = res["result"]
        msg_id = int(msg_obj.get("message_id") or 0) or None
        _, fid = _extract_file_id_from_msg(msg_obj)
        return True, msg_id, fid, ""
    return False, None, "", str(res.get("description") or "خطا در ارسال رسانه")


async def _send_rich_slideshow(
    chat_id: int,
    items: List[Dict[str, str]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
) -> Tuple[bool, List[Dict[str, str]], str]:
    blocks: List[Dict[str, Any]] = []
    for item in items[:MAX_SLIDES_PER_POST]:
        mtype = item.get("media_type") or "photo"
        ref = item.get("value") or ""
        if not ref:
            continue
        if mtype == "photo":
            blocks.append({"type": "photo", "photo": {"type": "photo", "media": ref}})
        else:
            blocks.append(
                {
                    "type": "video",
                    "video": {"type": "video", "media": ref, "supports_streaming": True},
                }
            )

    if len(blocks) < 2:
        return False, [], "NOT_ENOUGH_SLIDES"

    slideshow_block: Dict[str, Any] = {"type": "slideshow", "blocks": blocks}
    if caption:
        slideshow_block["caption"] = {"text": caption[:1024]}

    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "rich_message": {"is_rtl": True, "blocks": [slideshow_block]},
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    if reply_to_id:
        payload["reply_parameters"] = {
            "message_id": reply_to_id,
            "allow_sending_without_reply": True,
        }

    res = await tg_api("sendRichMessage", payload, timeout=80.0)
    if res.get("ok") and isinstance(res.get("result"), dict):
        fids = _extract_slides_from_rich_result(res["result"])
        return True, fids, ""
    err = str(res.get("description") or "sendRichMessage rejected")
    return False, [], err


async def _send_media_group_fallback(
    chat_id: int,
    items: List[Dict[str, str]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
) -> Tuple[bool, List[Dict[str, str]], str]:
    collected: List[Dict[str, str]] = []
    any_sent = False
    last_err = ""

    for start in range(0, len(items), 10):
        chunk = items[start : start + 10]
        if len(chunk) == 1:
            one = chunk[0]
            ok, _, fid, err = await _send_single_by_ref(
                chat_id=chat_id,
                media_type=one.get("media_type") or "photo",
                media_ref=one.get("value") or "",
                caption=caption if start == 0 else "",
                reply_to_id=reply_to_id if start == 0 else None,
            )
            if ok:
                any_sent = True
                if fid:
                    collected.append(
                        {"media_type": one.get("media_type") or "photo", "file_id": fid}
                    )
            else:
                last_err = err
            continue

        media_list: List[Dict[str, Any]] = []
        for idx, item in enumerate(chunk):
            mtype = item.get("media_type") or "photo"
            entry: Dict[str, Any] = {"type": mtype, "media": item.get("value") or ""}
            if mtype == "video":
                entry["supports_streaming"] = True
            if start == 0 and idx == 0 and caption:
                entry["caption"] = caption[:1024]
            media_list.append(entry)

        payload: Dict[str, Any] = {"chat_id": chat_id, "media": media_list}
        if start == 0 and reply_to_id:
            payload["reply_parameters"] = {
                "message_id": reply_to_id,
                "allow_sending_without_reply": True,
            }

        res = await tg_api("sendMediaGroup", payload, timeout=90.0)
        if res.get("ok") and isinstance(res.get("result"), list):
            any_sent = True
            for msg_obj in res["result"]:
                mt, fid = _extract_file_id_from_msg(msg_obj)
                if fid:
                    collected.append({"media_type": mt, "file_id": fid})
        else:
            last_err = str(res.get("description") or "sendMediaGroup failed")

    if any_sent and reply_markup:
        await _tg_send_text(
            chat_id=chat_id,
            text="⬇️ گزینه‌های این پست:",
            reply_markup=reply_markup,
        )

    return any_sent, collected, last_err


async def _deliver_slideshow(
    chat_id: int,
    items: List[Dict[str, str]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
) -> Tuple[bool, List[Dict[str, str]], str]:
    ok, fids, _ = await _send_rich_slideshow(chat_id, items, caption, reply_markup, reply_to_id)
    if ok:
        return True, fids, ""
    return await _send_media_group_fallback(chat_id, items, caption, reply_markup, reply_to_id)


async def _upload_slide_to_bridge(
    slide: MediaSlide,
    fallback_page_url: str,
    platform: str,
    quality: str = "standard",
    job_id: str = "",
) -> Optional[Dict[str, Any]]:
    if not BRIDGE_CHANNEL_ID:
        return None

    local_path: Optional[Path] = Path(slide.local_path) if slide.local_path else None
    temp_fid = slide.temp_file_id

    if not (local_path and local_path.exists()):
        rec = await download_slide_to_temp(
            slide,
            fallback_page_url=fallback_page_url,
            platform=platform,
            quality=quality,
            job_id=job_id,
        )
        if not rec or not rec.path.exists():
            return None
        local_path = rec.path
        temp_fid = rec.file_id

    q_label = f"{slide.quality_height}p" if slide.quality_height > 0 else (
        f"{slide.height}p" if slide.height > 0 else ""
    )

    try:
        ok, msg_id, dl_fid, err = await _upload_local_file_to_chat(
            chat_id=BRIDGE_CHANNEL_ID,
            media_type=slide.media_type,
            file_path=local_path,
            caption=f"bridge:{slide.media_type}",
            width=slide.width,
            height=slide.height,
            duration=slide.duration,
            job_id=job_id,
            quality_label=q_label,
        )
    except DownloadCancelledError:
        if temp_fid:
            temp_store.delete_file(temp_fid)
        raise

    if ok and msg_id:
        if temp_fid:
            temp_store.delete_file(temp_fid)
        return {
            "channel_id": BRIDGE_CHANNEL_ID,
            "message_id": msg_id,
            "media_type": slide.media_type,
            "dl_file_id": dl_fid,
            "size_bytes": slide.size_bytes,
            "quality_height": slide.quality_height or slide.height,
        }

    log.warning("Upload to bridge channel %s failed: %s", BRIDGE_CHANNEL_ID, err)
    return None


async def _deliver_from_bridge(
    chat_id: int,
    bridge_items: List[Dict[str, Any]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    reply_to_id: Optional[int] = None,
    parse_mode: Optional[str] = None,
) -> Tuple[bool, Optional[int], str]:
    if not bridge_items:
        return False, None, "اطلاعات کانال پل خالی است."

    if len(bridge_items) == 1:
        item = bridge_items[0]
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "from_chat_id": int(item["channel_id"]),
            "message_id": int(item["message_id"]),
            "caption": caption[:1024],
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup
        if reply_to_id:
            payload["reply_parameters"] = {
                "message_id": reply_to_id,
                "allow_sending_without_reply": True,
            }
        res = await tg_api("copyMessage", payload, timeout=40.0)
        if res.get("ok"):
            mid = int((res.get("result") or {}).get("message_id") or 0) or None
            return True, mid, ""
        return False, None, str(res.get("description") or "خطا در کپی از کانال پل")

    sent_any = False
    first_mid: Optional[int] = None
    for idx, item in enumerate(bridge_items):
        payload = {
            "chat_id": chat_id,
            "from_chat_id": int(item["channel_id"]),
            "message_id": int(item["message_id"]),
            "caption": caption[:1024] if idx == 0 else "",
        }
        if idx == 0 and parse_mode:
            payload["parse_mode"] = parse_mode
        if idx == 0 and reply_to_id:
            payload["reply_parameters"] = {
                "message_id": reply_to_id,
                "allow_sending_without_reply": True,
            }
        res = await tg_api("copyMessage", payload, timeout=40.0)
        if res.get("ok"):
            sent_any = True
            if first_mid is None:
                first_mid = int((res.get("result") or {}).get("message_id") or 0) or None

    if sent_any and reply_markup:
        await _tg_send_text(chat_id, "⬇️ گزینه‌های این پست:", reply_markup=reply_markup)

    return sent_any, first_mid, "" if sent_any else "خطا در ارسال اسلایدها از کانال پل"


# =========================================================
# ۶. هسته یکپارچه تشخیص موزیک + دکمه ۳ مرحله‌ای «موزیک اشتباه بود؟» + MP3 یوتیوب
# =========================================================

async def _execute_music_recognize_core(
    raw_url: str,
    bot_tag: str,
    brand_tag: str,
    slide_index: int = 0,
    force_audio_scan: bool = False,
    retry_step: int = 0,
    excluded_tracks: Optional[List[str]] = None,
    excluded_urls: Optional[List[str]] = None,
    allow_userbot: bool = True,
    upload_to_archive_for_worker: bool = False,
) -> Tuple[Optional[RecognizedTrack], Optional[music_engine.MusicResult], str]:
    """
    هسته مشترک تشخیص و دریافت موزیک (برای هر دو ربات و تلاش مجدد ۳ مرحله‌ای):
    - در تلاش اولیه (retry_step == 0): ابتدا استخر فوق‌سریع Userbot (و نتیجه پیش‌واکشی آماده) را امتحان می‌کند.
    - در صورت نبود/خطای Userbot یا در تلاش‌های مجدد (retry_step >= 1): اسکن دقیق Shazam روی پنجره زمانی مربوطه + آرشیو دوکلیدی + موتور موازی موزیک.
    """
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    settings = await credits_manager.get_settings()
    excl_t = {s.strip().lower() for s in (excluded_tracks or []) if s}
    excl_u = {s.strip().lower() for s in (excluded_urls or []) if s}

    if (
        allow_userbot
        and retry_step == 0
        and settings.userbot_enabled
        and userbot_pool.is_configured
    ):
        ub_mus = await userbot_pool.fetch_music(
            url=canonical,
            url_hash=url_hash,
            archive_channel_id=MUSIC_ARCHIVE_CHANNEL_ID,
        )
        if ub_mus.ok and ub_mus.channel_id and ub_mus.message_id:
            th = compute_track_hash(ub_mus.artist, ub_mus.title or url_hash)
            rec_obj = RecognizedTrack(
                ok=True,
                artist=ub_mus.artist,
                title=ub_mus.title or "Music",
                source="userbot_prefetch" if ub_mus.from_prefetch else "userbot_shazam",
            )
            mus_obj = music_engine.MusicResult(
                ok=True,
                artist=ub_mus.artist,
                title=ub_mus.title or "Music",
                track_hash=th,
                duration=ub_mus.duration,
                source="userbot_prefetch" if ub_mus.from_prefetch else "userbot_archive",
                source_url=f"archive:{ub_mus.channel_id}:{ub_mus.message_id}",
                archive_channel_id=ub_mus.channel_id,
                archive_message_id=ub_mus.message_id,
            )
            if ub_mus.title and not ub_mus.from_prefetch:
                _spawn_bg(
                    redis_pool.save_music_archive(
                        channel_id=ub_mus.channel_id,
                        message_id=ub_mus.message_id,
                        artist=ub_mus.artist,
                        title=ub_mus.title,
                        track_hash=th,
                        duration=ub_mus.duration,
                        source="userbot_organic",
                    )
                )
            return rec_obj, mus_obj, ""

        if ub_mus.not_found:
            log.debug("Userbot reported not_found for %s; falling back to native Shazam", url_hash[:10])

    recognized: RecognizedTrack = await recognize_music_for_social_url(
        raw_url=canonical,
        slide_index=slide_index,
        force_audio_scan=(force_audio_scan or retry_step > 0),
        retry_step=retry_step,
        excluded_tracks=excl_t,
    )
    if not recognized.ok:
        return recognized, None, recognized.error or "موزیک مشخصی در این ویدیو شناسایی نشد."

    music_res = await music_engine.download_from_recognized_track(
        recognized=recognized,
        bot_tag=bot_tag,
        brand_tag=brand_tag,
        retry_step=retry_step,
        excluded_urls=excl_u,
    )

    if (
        upload_to_archive_for_worker
        and music_res.ok
        and not music_res.archive_channel_id
        and not music_res.cached_file_id
        and music_res.local_path
    ):
        await _upload_music_to_archive_channel(music_res)

    return recognized, music_res, ("" if music_res.ok else (music_res.error or ""))


async def _run_dl_music_flow(
    chat_id: int,
    user_id: int,
    raw_url: str,
    reply_to_id: Optional[int] = None,
    force_audio_scan: bool = False,
    retry_token: str = "",
    retry_step: int = 0,
    excluded_tracks: Optional[List[str]] = None,
    excluded_urls: Optional[List[str]] = None,
) -> None:
    is_adm = _is_admin(user_id)
    is_retry = retry_step > 0
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)

    if not is_adm and not is_retry:
        allowed, used, limit = await redis_pool.check_and_consume_quota(user_id, action="rec")
        if not allowed:
            await _tg_send_text(
                chat_id,
                f"⚠️ سقف روزانه تشخیص موزیک شما ({used}/{limit}) پر شده است. فردا دوباره تلاش کنید.",
                reply_to_id=reply_to_id,
            )
            return

    gen_lock_ok, gen_lock_err = await credits_manager.acquire_general_lock(
        user_id, f"rec_{uuid.uuid4().hex[:8]}", is_admin=is_adm
    )
    if not gen_lock_ok:
        if not is_adm and not is_retry:
            await redis_pool.refund_quota(user_id, action="rec")
        await _tg_send_text(chat_id, gen_lock_err, reply_to_id=reply_to_id)
        return

    try:
        await _tg_chat_action(chat_id, "upload_voice")
        status_txt = (
            f"🔄 در حال بررسی مجدد ویدیو (تلاش {retry_step} از {MAX_MUSIC_RETRIES})..."
            if is_retry
            else "🎵 در حال شناسایی و دریافت موزیک..."
        )
        status_id = await _tg_send_text(chat_id, status_txt, reply_to_id=reply_to_id)

        recognized, music_res, err_msg = await _execute_music_recognize_core(
            raw_url=canonical,
            bot_tag=BOT_TAG,
            brand_tag=BOT_USERNAME,
            force_audio_scan=force_audio_scan,
            retry_step=retry_step,
            excluded_tracks=excluded_tracks,
            excluded_urls=excluded_urls,
            allow_userbot=(not is_retry),
            upload_to_archive_for_worker=False,
        )

        if not recognized or not recognized.ok:
            if not is_adm and not is_retry:
                await redis_pool.refund_quota(user_id, action="rec")
            if is_retry and retry_step < MAX_MUSIC_RETRIES and retry_token:
                next_state = {
                    "url": canonical,
                    "url_hash": url_hash,
                    "step": retry_step,
                    "excluded_tracks": list(excluded_tracks or []),
                    "excluded_urls": list(excluded_urls or []),
                    "user_id": user_id,
                }
                await redis_pool.save_music_retry_state(retry_token, next_state)
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"⚠️ در این بخش از ویدیو موزیک جدیدی پیدا نشد (تلاش {retry_step} از {MAX_MUSIC_RETRIES}).",
                    reply_markup={
                        "inline_keyboard": [
                            [
                                {
                                    "text": f"🔄 بررسی بخش دیگر ویدیو ({retry_step + 1} از {MAX_MUSIC_RETRIES})",
                                    "callback_data": f"mretry:{retry_token}",
                                }
                            ]
                        ]
                    },
                )
            elif is_retry:
                await _tg_edit_text(chat_id, status_id, MUSIC_EXHAUSTED_MESSAGE)
            else:
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"❌ {err_msg or 'موزیک مشخصی در این ویدیو شناسایی نشد.'}",
                )
            return

        display = (
            music_res.display_name()
            if (music_res and music_res.display_name())
            else recognized.display_name()
        )
        artist_name = (music_res.artist if music_res else "") or recognized.artist or ""

        active_token = retry_token or uuid.uuid4().hex[:12]
        new_excl_tracks = list(excluded_tracks or [])
        new_excl_urls = list(excluded_urls or [])
        sig = recognized.track_signature().lower()
        if sig and sig not in new_excl_tracks:
            new_excl_tracks.append(sig)
        if music_res and music_res.source_url:
            su = music_res.source_url.strip().lower()
            if su not in new_excl_urls:
                new_excl_urls.append(su)

        await redis_pool.save_music_retry_state(
            active_token,
            {
                "url": canonical,
                "url_hash": url_hash,
                "step": retry_step,
                "excluded_tracks": new_excl_tracks,
                "excluded_urls": new_excl_urls,
                "user_id": user_id,
            },
        )
        retry_kb = _build_music_retry_keyboard(
            active_token, step=retry_step, prefix="mretry", artist=artist_name
        )

        if not music_res or not music_res.ok:
            if is_retry and retry_step >= MAX_MUSIC_RETRIES:
                await _tg_edit_text(chat_id, status_id, MUSIC_EXHAUSTED_MESSAGE)
            else:
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"🎵 نام آهنگ شناسایی‌شده:\n<b>{html.escape(display)}</b>\n\n⚠️ فایل کامل MP3 در منابع پیدا نشد.",
                    parse_mode="HTML",
                    reply_markup=retry_kb,
                )
            return

        caption_audio = _brand_footer()
        sent_ok = False
        sent_msg_id: Optional[int] = None
        new_fid = ""
        from_archive = False

        # ۱) ارسال آنی از کانال آرشیو دائمی موزیک (۰ بایت ترافیک Railway)
        if music_res.archive_channel_id and music_res.archive_message_id:
            ok_ar, mid_ar, _ = await _deliver_from_bridge(
                chat_id=chat_id,
                bridge_items=[
                    {
                        "channel_id": music_res.archive_channel_id,
                        "message_id": music_res.archive_message_id,
                    }
                ],
                caption=caption_audio,
                reply_markup=retry_kb,
                reply_to_id=reply_to_id,
            )
            if ok_ar:
                sent_ok = True
                sent_msg_id = mid_ar
                from_archive = True

        # ۲) ارسال آنی از کش file_id
        if not sent_ok and music_res.cached_file_id:
            ok_c, mid_c, _, _ = await _send_single_by_ref(
                chat_id=chat_id,
                media_type="audio",
                media_ref=music_res.cached_file_id,
                caption=caption_audio,
                reply_markup=retry_kb,
                reply_to_id=reply_to_id,
            )
            if ok_c:
                sent_ok = True
                sent_msg_id = mid_c

        # ۳) آپلود مستقیم فایل MP3 تازه‌ساخته‌شده (همراه با کاور آلبوم)
        if not sent_ok and music_res.local_path and Path(music_res.local_path).exists():
            ok_up, mid_up, fid_up, _ = await _upload_local_file_to_chat(
                chat_id=chat_id,
                media_type="audio",
                file_path=Path(music_res.local_path),
                caption=caption_audio,
                reply_markup=retry_kb,
                reply_to_id=reply_to_id,
                duration=int(music_res.duration or 0),
                title=music_res.title or display,
                performer=music_res.artist or BOT_USERNAME,
                cover_url=music_res.cover_url or recognized.cover_url or "",
            )
            if ok_up:
                sent_ok = True
                sent_msg_id = mid_up
                new_fid = fid_up
            if music_res.temp_file_id:
                temp_store.delete_file(music_res.temp_file_id)

        if sent_ok:
            await _tg_delete_msg(chat_id, status_id)
            _spawn_bg(redis_pool.bump_stat("music_recognized", 1))

            if not from_archive and sent_msg_id and MUSIC_ARCHIVE_CHANNEL_ID:
                _spawn_bg(_archive_music_from_chat_bg(chat_id, sent_msg_id, music_res))

            if new_fid and music_res.track_hash:
                _spawn_bg(
                    redis_pool.save_music_file_cache(
                        music_res.track_hash,
                        {
                            "file_id": new_fid,
                            "artist": music_res.artist,
                            "title": music_res.title,
                            "duration": int(music_res.duration or 0),
                            "cover_url": music_res.cover_url or recognized.cover_url or "",
                        },
                        bot_tag=BOT_TAG,
                    )
                )
        else:
            await _tg_edit_text(
                chat_id,
                status_id,
                f"🎵 <b>{html.escape(display)}</b>\n❌ خطا در ارسال فایل صوتی.",
                parse_mode="HTML",
                reply_markup=retry_kb,
            )
    finally:
        await credits_manager.release_general_lock(user_id, is_admin=is_adm)


async def _handle_user_youtube_mp3(
    chat_id: int,
    user_id: int,
    message_id: Optional[int],
    raw_url: str,
) -> None:
    is_adm = _is_admin(user_id)
    settings = await credits_manager.get_settings()
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    cache_hash = _cache_key_for_quality(url_hash, "mp3")

    bundle = await redis_pool.get_social_bundle(
        url_hash=url_hash, cache_hash=cache_hash, bot_tag=BOT_TAG, include_variants=False
    )
    meta = bundle["meta"]
    known_dur = int(meta.get("max_video_duration") or 0)
    known_title = str(meta.get("title") or "")
    known_author = str(meta.get("author") or "")

    if known_dur <= 0:
        probe_res = await extract_social_media(canonical, quality="standard")
        if probe_res.ok:
            known_dur = int(probe_res.max_video_duration or 0)
            known_title = probe_res.title or known_title
            known_author = probe_res.author or known_author

    if known_dur > int(settings.max_mp3_min) * 60 and not is_adm:
        await _tg_send_text(
            chat_id,
            f"⚠️ مدت‌زمان این ویدیو بیشتر از سقف مجاز فایل صوتی ({settings.max_mp3_min} دقیقه) است.",
            reply_to_id=message_id,
        )
        return

    cost = credits_manager.compute_action_cost(settings, "mp3", duration_sec=known_dur)

    cached_mp3 = bundle["cached_media"]
    if cached_mp3 and cached_mp3.get("file_id"):
        reservation_c: Optional[CreditReservation] = None
        if cost > 0:
            reservation_c = await credits_manager.reserve_credits(user_id, cost, is_admin=is_adm)
            if not reservation_c.ok:
                await _tg_send_text(chat_id, reservation_c.error, reply_to_id=message_id)
                return

        cap_title = str(cached_mp3.get("title") or known_title or "فایل صوتی")
        footer = f"🎧 <b>{html.escape(cap_title[:120])}</b>\n{_brand_footer(quality='mp3', reservation=reservation_c)}"
        ok_c, _, _, _ = await _send_single_by_ref(
            chat_id=chat_id,
            media_type="audio",
            media_ref=str(cached_mp3["file_id"]),
            caption=footer,
            reply_to_id=message_id,
            parse_mode="HTML",
        )
        if ok_c:
            _spawn_bg(redis_pool.bump_stat("cache_hits", 1))
            return
        if reservation_c:
            await credits_manager.refund_credits(reservation_c)

    if cost > 0:
        cd_ok, cd_rem = await credits_manager.check_cooldown(user_id, is_admin=is_adm)
        if not cd_ok:
            await _tg_send_text(
                chat_id,
                f"⏳ لطفاً <b>{cd_rem} ثانیه</b> صبر کنید و سپس درخواست بعدی را ارسال نمایید.",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return

    job = job_registry.create(quality_label="MP3")
    hd_lock_acquired = False
    gen_lock_acquired = False
    reservation: Optional[CreditReservation] = None

    if cost > 0:
        lock_ok, lock_err = await credits_manager.acquire_user_lock(user_id, job.job_id, is_admin=is_adm)
        if not lock_ok:
            await _tg_send_text(chat_id, lock_err, reply_to_id=message_
