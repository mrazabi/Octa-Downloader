"""
سرویس مرکزی Octa-Downloader (FastAPI):
- وب‌هوک ربات دانلودر تلگرام (@octadownloaderbot)
- Worker API امن و متمرکز برای @AIOctabot (با مدیریت یکپارچه کردیت، قفل فردی HD و رایگان، Cooldown، MP3 و MTProto)
- اندپوینت‌های همگام‌سازی کش چنداکانتی Redis (/api/meta, /api/cache/social, /api/cache/music) و پاک‌سازی آنی /tmp (/api/temp/delete)
- پنل شیشه‌ای تنظیمات زنده ادمین (/panel) + گزارش سهمیه کاربران (/credits) + ارسال همگانی حرفه‌ای (/broadcast)
- مدل کردیت ثابت (480p رایگان | MP3 ≤ 20m رایگان | MP3 طولانی و 720p = 1 کردیت | 1080p = 2 کردیت)
- کش کانال پل (با کسر کردیت ثابت و مصرف ۰ بایت ترافیک Railway) + کارت پیشرفت زنده و قانون ۲مرحله‌ای لغو
- موتور آپلود سریع استریم غیرهمگام ۵۱۲ کیلوبایتی روی IPv4 به Telegram Bot API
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
from fastapi.responses import FileResponse, JSONResponse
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
    determine_music_button_mode,
    download_slide_to_temp,
    download_youtube_mp3_to_temp,
    extract_social_media,
    extract_social_url,
    format_progress_card,
    inspect_instagram_layers,
    is_mtproto_ready,
    job_registry,
    recognize_music_for_social_url,
    temp_store,
)
from redis_pool import compute_url_hash, normalize_social_url, redis_pool


# =========================================================
# ۱. تنظیمات لاگ (بستن لاگ‌های httpx برای جلوگیری از افشای توکن ربات)
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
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
FORCE_SUB_CHANNEL_ID: str = os.getenv("FORCE_SUB_CHANNEL_ID", "").strip()
FORCE_SUB_CHANNEL_URL: str = os.getenv("FORCE_SUB_CHANNEL_URL", "").strip()
ADMIN_IDS: Set[int] = _parse_admin_ids()
MAX_SLIDES_PER_POST: int = _to_int(getattr(cfg, "MAX_SLIDES_PER_POST", 20), 20)
CALLBACK_REF_TTL: int = 7 * 86400
BOT_TAG = "dl"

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


async def _get_cached_variant_flags(url_hash: str, bot_tag: str = BOT_TAG) -> Dict[str, bool]:
    """بررسی سریع وجود نسخه‌های کش‌شده (720p / 1080p / MP3) برای نمایش نشان سرعت ⚡ روی دکمه."""
    if not url_hash:
        return {"has_720_cache": False, "has_1080_cache": False, "has_mp3_cache": False}

    async def _exists_variant(suffix: str) -> bool:
        k = f"{url_hash}:{suffix}"
        try:
            c1 = await redis_pool.get_social_media_cache(k, bot_tag=bot_tag)
            if c1:
                return True
            if suffix in ("720", "1080"):
                c2 = await redis_pool.get_bridge_cache(k)
                if c2 and c2.get("items"):
                    return True
        except Exception:
            pass
        return False

    c720, c1080, cmp3 = await asyncio.gather(
        _exists_variant("720"),
        _exists_variant("1080"),
        _exists_variant("mp3"),
    )
    return {
        "has_720_cache": bool(c720),
        "has_1080_cache": bool(c1080),
        "has_mp3_cache": bool(cmp3),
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
    """
    ساخت کیبورد شیشه‌ای منظم بر اساس مدل کردیت ثابت:
    - در کارت ویدیوهای طولانی (audio_only_card): دکمه تمام‌عرض MP3 در ردیف ۱ + دکمه‌های 720p/1080p + کپشن
    - در ویدیوهای یوتیوب عادی: ردیف ۱ (۵۰/۵۰): MP3 | کپشن  —  ردیف ۲ (۵۰/۵۰): 720p | 1080p
    - در سایر شبکه‌ها (اینستاگرام و...): ردیف ۱ (۵۰/۵۰): موزیک | کپشن
    """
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


async def _check_force_sub_for_1080(
    user_id: int, settings: CreditSettings, is_admin: bool = False
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """بررسی قفل عضویت کانال صرفاً برای کیفیت 1080p (در صورت روشن بودن در پنل و تنظیم FORCE_SUB_CHANNEL_ID)."""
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
    """به‌روزرسانی زنده کارت پیشرفت دانلود/ادغام/آپلود در تلگرام همراه با دکمه لغو عملیات."""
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
# ۵. ارسال رسانه (استریم ۵۱۲KB، اسلایدر بومی sendRichMessage، آلبوم و کانال پل)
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
    log.info("sendRichMessage rejected (%s); falling back to sendMediaGroup", err)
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
) -> Tuple[bool, str]:
    if not bridge_items:
        return False, "اطلاعات کانال پل خالی است."

    if len(bridge_items) == 1:
        item = bridge_items[0]
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "from_chat_id": int(item["channel_id"]),
            "message_id": int(item["message_id"]),
            "caption": caption[:1024],
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
        if reply_to_id:
            payload["reply_parameters"] = {
                "message_id": reply_to_id,
                "allow_sending_without_reply": True,
            }
        res = await tg_api("copyMessage", payload, timeout=40.0)
        if res.get("ok"):
            return True, ""
        return False, str(res.get("description") or "خطا در کپی از کانال پل")

    sent_any = False
    for idx, item in enumerate(bridge_items):
        payload = {
            "chat_id": chat_id,
            "from_chat_id": int(item["channel_id"]),
            "message_id": int(item["message_id"]),
            "caption": caption[:1024] if idx == 0 else "",
        }
        if idx == 0 and reply_to_id:
            payload["reply_parameters"] = {
                "message_id": reply_to_id,
                "allow_sending_without_reply": True,
            }
        res = await tg_api("copyMessage", payload, timeout=40.0)
        if res.get("ok"):
            sent_any = True

    if sent_any and reply_markup:
        await _tg_send_text(chat_id, "⬇️ گزینه‌های این پست:", reply_markup=reply_markup)

    return sent_any, "" if sent_any else "خطا در ارسال اسلایدها از کانال پل"


# =========================================================
# ۶. جریان تشخیص موزیک و جریان دانلود فایل صوتی MP3 یوتیوب
# =========================================================

async def _run_dl_music_flow(
    chat_id: int,
    user_id: int,
    raw_url: str,
    reply_to_id: Optional[int] = None,
    force_audio_scan: bool = False,
) -> None:
    is_adm = _is_admin(user_id)
    if not is_adm:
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
        if not is_adm:
            await redis_pool.refund_quota(user_id, action="rec")
        await _tg_send_text(chat_id, gen_lock_err, reply_to_id=reply_to_id)
        return

    try:
        await _tg_chat_action(chat_id, "upload_voice")
        status_id = await _tg_send_text(
            chat_id,
            "🎵 در حال تحلیل صدا و دریافت موزیک...",
            reply_to_id=reply_to_id,
        )

        recognized: RecognizedTrack = await recognize_music_for_social_url(
            raw_url, force_audio_scan=force_audio_scan
        )
        if not recognized.ok:
            if not is_adm:
                await redis_pool.refund_quota(user_id, action="rec")
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ {recognized.error or 'موزیک مشخصی در این محتوا شناسایی نشد.'}",
            )
            return

        music_res = await music_engine.download_from_recognized_track(
            recognized=recognized,
            bot_tag=BOT_TAG,
            brand_tag=BOT_USERNAME,
        )
        display = (
            music_res.display_name()
            if hasattr(music_res, "display_name") and music_res.display_name()
            else recognized.display_name()
        )

        if not music_res.ok:
            await _tg_edit_text(
                chat_id,
                status_id,
                f"🎵 نام آهنگ شناسایی‌شده:\n<b>{html.escape(display)}</b>\n\n⚠️ فایل کامل MP3 در منابع پیدا نشد.",
                parse_mode="HTML",
            )
            return

        caption_audio = f"🎵 <b>{html.escape(display)}</b>\n{_brand_footer()}"
        sent_ok = False
        new_fid = ""

        if music_res.cached_file_id:
            res = await tg_api(
                "sendAudio",
                {
                    "chat_id": chat_id,
                    "audio": music_res.cached_file_id,
                    "caption": caption_audio,
                    "parse_mode": "HTML",
                    "reply_parameters": (
                        {"message_id": reply_to_id, "allow_sending_without_reply": True}
                        if reply_to_id
                        else None
                    ),
                },
                timeout=60.0,
            )
            if res.get("ok"):
                sent_ok = True

        if not sent_ok and music_res.local_path and Path(music_res.local_path).exists():
            ok_up, _, fid_up, _ = await _upload_local_file_to_chat(
                chat_id=chat_id,
                media_type="audio",
                file_path=Path(music_res.local_path),
                caption=caption_audio,
                reply_to_id=reply_to_id,
                duration=int(music_res.duration or 0),
                title=music_res.title or display,
                performer=music_res.artist or BOT_USERNAME,
                parse_mode="HTML",
            )
            if ok_up:
                sent_ok = True
                new_fid = fid_up
            if music_res.temp_file_id:
                temp_store.delete_file(music_res.temp_file_id)

        if not sent_ok and music_res.temp_url:
            res = await tg_api(
                "sendAudio",
                {
                    "chat_id": chat_id,
                    "audio": music_res.temp_url,
                    "caption": caption_audio,
                    "parse_mode": "HTML",
                    "title": music_res.title or display,
                    "performer": music_res.artist or BOT_USERNAME,
                    "duration": int(music_res.duration or 0) or None,
                    "reply_parameters": (
                        {"message_id": reply_to_id, "allow_sending_without_reply": True}
                        if reply_to_id
                        else None
                    ),
                },
                timeout=90.0,
            )
            if res.get("ok") and isinstance(res.get("result"), dict):
                sent_ok = True
                _, new_fid = _extract_file_id_from_msg(res["result"])
            if music_res.temp_file_id:
                temp_store.delete_file(music_res.temp_file_id)

        if sent_ok:
            await _tg_delete_msg(chat_id, status_id)
            await redis_pool.bump_stat("music_recognized", 1)
            if new_fid and music_res.track_hash:
                await redis_pool.save_music_file_cache(
                    music_res.track_hash,
                    {
                        "file_id": new_fid,
                        "artist": music_res.artist,
                        "title": music_res.title,
                        "duration": int(music_res.duration or 0),
                        "cover_url": music_res.cover_url,
                    },
                    bot_tag=BOT_TAG,
                )
        else:
            await _tg_edit_text(
                chat_id,
                status_id,
                f"🎵 <b>{html.escape(display)}</b>\n❌ خطا در ارسال فایل صوتی.",
                parse_mode="HTML",
            )
    finally:
        await credits_manager.release_general_lock(user_id, is_admin=is_adm)


async def _handle_user_youtube_mp3(
    chat_id: int,
    user_id: int,
    message_id: Optional[int],
    raw_url: str,
) -> None:
    """دانلود و ارسال فایل صوتی MP3 یوتیوب در @octadownloaderbot (≤20m رایگان | >20m = 1 کردیت)."""
    is_adm = _is_admin(user_id)
    settings = await credits_manager.get_settings()
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    cache_hash = _cache_key_for_quality(url_hash, "mp3")

    meta = await redis_pool.get_social_meta(url_hash) or {}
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

    # ۱) بررسی کش MP3 (با کسر کردیت ثابت در صورت بالای ۲۰ دقیقه بودن)
    cached_mp3 = await redis_pool.get_social_media_cache(cache_hash, bot_tag=BOT_TAG)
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
            await redis_pool.bump_stat("cache_hits", 1)
            return
        if reservation_c:
            await credits_manager.refund_credits(reservation_c)

    # ۲) محافظ‌های سرور برای تبدیل جدید (Cooldown + قفل فردی HD/رایگان + رزرو اتمیک)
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
            await _tg_send_text(chat_id, lock_err, reply_to_id=message_id)
            return
        hd_lock_acquired = True

        reservation = await credits_manager.reserve_credits(user_id, cost, is_admin=is_adm)
        if not reservation.ok:
            await credits_manager.release_user_lock(user_id, is_admin=is_adm)
            await _tg_send_text(chat_id, reservation.error, reply_to_id=message_id)
            return
    else:
        gen_ok, gen_err = await credits_manager.acquire_general_lock(user_id, job.job_id, is_admin=is_adm)
        if not gen_ok:
            await _tg_send_text(chat_id, gen_err, reply_to_id=message_id)
            return
        gen_lock_acquired = True

    await _tg_chat_action(chat_id, "upload_voice")
    initial_card = format_progress_card(job.to_dict())
    status_id = await _tg_send_text(
        chat_id,
        initial_card,
        reply_to_id=message_id,
        reply_markup=_build_cancel_keyboard(job.job_id),
    )

    stop_watcher = asyncio.Event()
    watcher_task = asyncio.create_task(
        _live_progress_watcher(chat_id, status_id, job.job_id, stop_watcher, initial_card)
    )

    async def _stop_ui() -> None:
        stop_watcher.set()
        if not watcher_task.done():
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass

    rec = None
    try:
        rec, title, author, dur_sec, err_mp3 = await download_youtube_mp3_to_temp(
            raw_url=canonical,
            known_duration=known_dur,
            known_title=known_title,
            known_author=known_author,
            job_id=job.job_id,
        )
        if not rec or not rec.path.exists():
            await _stop_ui()
            await credits_manager.refund_credits(reservation)
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ {err_mp3 or 'ساخت فایل صوتی MP3 ناموفق بود.'}",
                reply_markup={"inline_keyboard": []},
            )
            return

        footer = f"🎧 <b>{html.escape(title[:120])}</b>\n{_brand_footer(quality='mp3', reservation=reservation)}"
        ok_up, _, saved_fid, err_up = await _upload_local_file_to_chat(
            chat_id=chat_id,
            media_type="audio",
            file_path=rec.path,
            caption=footer,
            reply_to_id=message_id,
            duration=dur_sec,
            title=title,
            performer=author or BOT_USERNAME,
            parse_mode="HTML",
            job_id=job.job_id,
            quality_label="MP3",
        )
        await _stop_ui()

        if ok_up:
            job_registry.finish(job.job_id, "done")
            await _tg_delete_msg(chat_id, status_id)
            await redis_pool.bump_stat("downloads", 1)
            if cost > 0:
                await credits_manager.set_cooldown(user_id, is_admin=is_adm)
            if saved_fid:
                await redis_pool.save_social_media_cache(
                    cache_hash,
                    {
                        "is_slideshow": False,
                        "media_type": "audio",
                        "file_id": saved_fid,
                        "title": title,
                        "author": author,
                        "duration": dur_sec,
                    },
                    bot_tag=BOT_TAG,
                )
        else:
            job_registry.finish(job.job_id, "error")
            await credits_manager.refund_credits(reservation)
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ ارسال فایل صوتی ناموفق بود: {err_up or 'خطای موقت'}",
                reply_markup={"inline_keyboard": []},
            )
    except DownloadCancelledError:
        await _stop_ui()
        if job_registry.has_reached_upload(job.job_id):
            cancel_msg = "🚫 عملیات در حین آپلود لغو شد (به دلیل مصرف ترافیک، کردیت بازگردانده نشد)."
        else:
            await credits_manager.refund_credits(reservation)
            cancel_msg = (
                "🚫 عملیات لغو شد و کردیت شما بازگردانده شد."
                if (reservation and reservation.cost > 0 and not is_adm)
                else "🚫 عملیات دانلود لغو شد."
            )
        await _tg_edit_text(chat_id, status_id, cancel_msg, reply_markup={"inline_keyboard": []})
    except Exception as exc:
        await _stop_ui()
        job_registry.finish(job.job_id, "error")
        await credits_manager.refund_credits(reservation)
        log.exception("Error in _handle_user_youtube_mp3: %s", exc)
        await _tg_edit_text(
            chat_id,
            status_id,
            "❌ خطای غیرمنتظره در ساخت فایل صوتی رخ داد.",
            reply_markup={"inline_keyboard": []},
        )
    finally:
        if rec:
            temp_store.delete_file(rec.file_id)
        if hd_lock_acquired:
            await credits_manager.release_user_lock(user_id, is_admin=is_adm)
        if gen_lock_acquired:
            await credits_manager.release_general_lock(user_id, is_admin=is_adm)


# =========================================================
# ۷. پردازش لینک ارسالی کاربران در @octadownloaderbot (480p / 720p / 1080p)
# =========================================================

async def _handle_user_social_link(
    chat_id: int,
    user_id: int,
    message_id: Optional[int],
    raw_url: str,
    want_music_directly: bool = False,
    quality: str = "standard",
    chat_type: str = "private",
) -> None:
    q = _normalize_quality(quality)
    if want_music_directly:
        await _run_dl_music_flow(
            chat_id=chat_id,
            user_id=user_id,
            raw_url=raw_url,
            reply_to_id=message_id,
            force_audio_scan=True,
        )
        return

    if q == "mp3":
        await _handle_user_youtube_mp3(
            chat_id=chat_id,
            user_id=user_id,
            message_id=message_id,
            raw_url=raw_url,
        )
        return

    is_adm = _is_admin(user_id)
    settings = await credits_manager.get_settings()
    is_hd_tier = q in ("720", "1080", "hd")
    credit_cost = credits_manager.compute_action_cost(settings, q)

    # ۱) محدودیت‌های اختصاصی 1080p (فقط چت خصوصی + قفل عضویت کانال در صورت فعال بودن)
    if q == "1080" and not is_adm:
        if settings.private_only_1080 and chat_type != "private":
            await _tg_send_text(
                chat_id,
                f"🔒 دانلود کیفیت <b>1080p</b> فقط در چت خصوصی ربات ({html.escape(BOT_USERNAME)}) امکان‌پذیر است.",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return
        sub_ok, sub_err, sub_kb = await _check_force_sub_for_1080(user_id, settings, is_admin=is_adm)
        if not sub_ok:
            await _tg_send_text(
                chat_id, sub_err, reply_to_id=message_id, reply_markup=sub_kb, parse_mode="HTML"
            )
            return

    # ۲) بررسی سهمیه دانلود عادی روزانه (فقط برای دانلود استاندارد 480p)
    if not is_hd_tier and not is_adm:
        allowed, used, limit = await redis_pool.check_and_consume_quota(user_id, action="dl")
        if not allowed:
            await _tg_send_text(
                chat_id,
                f"⚠️ سقف دانلود روزانه شما ({used}/{limit}) به پایان رسیده است. فردا دوباره امتحان کنید.",
                reply_to_id=message_id,
            )
            return

    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)
    cache_hash = _cache_key_for_quality(url_hash, q)

    meta = await redis_pool.get_social_meta(url_hash) or {}
    q_meta = extract_quality_meta_fields(meta, quality=q)
    cached_flags = await _get_cached_variant_flags(url_hash, bot_tag=BOT_TAG)

    # ۳) بررسی کش فوری Redis (مجزا برای standard / 720 / 1080) — کش نیز کردیت ثابت را کسر می‌کند!
    cached_media = await redis_pool.get_social_media_cache(cache_hash, bot_tag=BOT_TAG)
    if cached_media:
        reservation_c: Optional[CreditReservation] = None
        if credit_cost > 0:
            reservation_c = await credits_manager.reserve_credits(
                user_id, credit_cost, is_admin=is_adm
            )
            if not reservation_c.ok:
                await _tg_send_text(chat_id, reservation_c.error, reply_to_id=message_id)
                return

        await redis_pool.save_callback_ref(url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL)
        cached_h = int(cached_media.get("quality_height") or q_meta.get("current_height") or 0)
        footer_cached = _brand_footer(
            quality=q, quality_height=cached_h, reservation=reservation_c
        )
        kb = build_post_keyboard(
            url_hash=url_hash,
            settings=settings,
            has_caption=bool(meta.get("caption")),
            music_button_mode=resolve_music_button_mode(meta),
            current_quality=q,
            duration_sec=int(meta.get("max_video_duration") or 0),
            can_720=bool(q_meta.get("can_720")),
            can_1080=bool(q_meta.get("can_1080")),
            can_mp3=bool(q_meta.get("can_mp3")),
            cached_flags=cached_flags,
        )
        sent_cached = False
        if cached_media.get("is_slideshow") and cached_media.get("slides"):
            items = [
                {"media_type": s.get("media_type", "photo"), "value": s.get("file_id", "")}
                for s in cached_media["slides"]
                if s.get("file_id")
            ]
            if items:
                sent_cached, _, _ = await _deliver_slideshow(
                    chat_id, items, footer_cached, kb, message_id
                )
        elif cached_media.get("file_id"):
            sent_cached, _, _, _ = await _send_single_by_ref(
                chat_id=chat_id,
                media_type=str(cached_media.get("media_type") or "video"),
                media_ref=str(cached_media["file_id"]),
                caption=footer_cached,
                reply_markup=kb,
                reply_to_id=message_id,
            )

        if sent_cached:
            await redis_pool.bump_stat("cache_hits", 1)
            return
        if reservation_c:
            await credits_manager.refund_credits(reservation_c)

    # ۴) بررسی کش کانال پل (آنی با ۰ بایت ترافیک Railway، اما با کسر کردیت ثابت)
    bridge_cached = await redis_pool.get_bridge_cache(cache_hash)
    if bridge_cached and bridge_cached.get("items"):
        reservation_b: Optional[CreditReservation] = None
        if credit_cost > 0:
            reservation_b = await credits_manager.reserve_credits(
                user_id, credit_cost, is_admin=is_adm
            )
            if not reservation_b.ok:
                await _tg_send_text(chat_id, reservation_b.error, reply_to_id=message_id)
                return

        await redis_pool.save_callback_ref(url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL)
        br_h = int((bridge_cached["items"][0] or {}).get("quality_height") or 0)
        footer_br = _brand_footer(quality=q, quality_height=br_h, reservation=reservation_b)
        kb = build_post_keyboard(
            url_hash=url_hash,
            settings=settings,
            has_caption=bool(meta.get("caption")),
            music_button_mode=resolve_music_button_mode(meta),
            current_quality=q,
            duration_sec=int(meta.get("max_video_duration") or 0),
            can_720=bool(q_meta.get("can_720")),
            can_1080=bool(q_meta.get("can_1080")),
            can_mp3=bool(q_meta.get("can_mp3")),
            cached_flags=cached_flags,
        )
        ok_br, _ = await _deliver_from_bridge(
            chat_id, bridge_cached["items"], footer_br, kb, message_id
        )
        if ok_br:
            await redis_pool.bump_stat("cache_hits", 1)
            return
        if reservation_b:
            await credits_manager.refund_credits(reservation_b)

    # ۵) محافظ‌های سرور برای دانلود جدید (قفل فردی هم برای HD و هم برای دانلود رایگان)
    q_label_init = "1080p" if q == "1080" else ("720p" if q == "720" else ("کیفیت بالا" if q == "hd" else ""))
    job = job_registry.create(quality_label=q_label_init)
    hd_lock_acquired = False
    gen_lock_acquired = False
    reservation: Optional[CreditReservation] = None

    if is_hd_tier and credit_cost > 0:
        cd_ok, cd_rem = await credits_manager.check_cooldown(user_id, is_admin=is_adm)
        if not cd_ok:
            await _tg_send_text(
                chat_id,
                f"⏳ لطفاً <b>{cd_rem} ثانیه</b> صبر کنید و سپس درخواست باکیفیت بعدی را ارسال کنید.",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return

        lock_ok, lock_err = await credits_manager.acquire_user_lock(
            user_id, job.job_id, is_admin=is_adm
        )
        if not lock_ok:
            await _tg_send_text(chat_id, lock_err, reply_to_id=message_id)
            return
        hd_lock_acquired = True

        reservation = await credits_manager.reserve_credits(
            user_id, credit_cost, is_admin=is_adm
        )
        if not reservation.ok:
            await credits_manager.release_user_lock(user_id, is_admin=is_adm)
            await _tg_send_text(chat_id, reservation.error, reply_to_id=message_id)
            return
    else:
        gen_ok, gen_err = await credits_manager.acquire_general_lock(
            user_id, job.job_id, is_admin=is_adm
        )
        if not gen_ok:
            if not is_hd_tier and not is_adm:
                await redis_pool.refund_quota(user_id, action="dl")
            await _tg_send_text(chat_id, gen_err, reply_to_id=message_id)
            return
        gen_lock_acquired = True

    # ۶) استخراج و دانلود زنده با کارت پیشرفت گرافیکی + دکمه لغو عملیات
    await _tg_chat_action(chat_id, "upload_video")
    initial_card = format_progress_card(job.to_dict())
    status_id = await _tg_send_text(
        chat_id,
        initial_card,
        reply_to_id=message_id,
        reply_markup=_build_cancel_keyboard(job.job_id),
    )

    stop_watcher = asyncio.Event()
    watcher_task = asyncio.create_task(
        _live_progress_watcher(chat_id, status_id, job.job_id, stop_watcher, initial_card)
    )

    async def _stop_progress_ui() -> None:
        stop_watcher.set()
        if not watcher_task.done():
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass

    try:
        result: ExtractionResult = await extract_social_media(
            raw_url, quality=q, job_id=job.job_id
        )
        if not result.ok or (not result.slides and not result.audio_only_card):
            await _stop_progress_ui()
            if not is_hd_tier and not is_adm:
                await redis_pool.refund_quota(user_id, action="dl")
            await credits_manager.refund_credits(reservation)
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ {result.error or 'دریافت محتوا از این لینک ناموفق بود.'}",
                reply_markup={"inline_keyboard": []},
            )
            return

        await redis_pool.save_callback_ref(
            result.url_hash, {"url": result.canonical_url}, ttl_seconds=CALLBACK_REF_TTL
        )
        cached_flags = await _get_cached_variant_flags(result.url_hash, bot_tag=BOT_TAG)

        # ۶-الف) حالت کارت متنی صوتی برای ویدیوهای طولانی یوتیوب (>25 دقیقه یا 480p بالای 50MB)
        if result.audio_only_card:
            await _stop_progress_ui()
            job_registry.finish(job.job_id, "done")
            if not is_hd_tier and not is_adm:
                await redis_pool.refund_quota(user_id, action="dl")
            card_txt = build_audio_only_card_text(
                title=result.title,
                duration_sec=result.max_video_duration,
                est_mp3_mb=result.est_mp3_mb,
                can_720=result.can_720,
                settings=settings,
            )
            kb_card = build_post_keyboard(
                url_hash=result.url_hash,
                settings=settings,
                has_caption=bool(result.caption),
                current_quality="standard",
                duration_sec=result.max_video_duration,
                can_720=result.can_720,
                can_1080=result.can_1080,
                can_mp3=result.can_mp3,
                audio_only_card=True,
                cached_flags=cached_flags,
            )
            await _tg_edit_text(
                chat_id,
                status_id,
                card_txt,
                parse_mode="HTML",
                reply_markup=kb_card or {"inline_keyboard": []},
            )
            return

        footer = _brand_footer(
            quality=q, quality_height=result.current_height, reservation=reservation
        )
        kb = build_post_keyboard(
            url_hash=result.url_hash,
            settings=settings,
            has_caption=bool(result.caption),
            music_button_mode=resolve_music_button_mode(result),
            current_quality=q,
            duration_sec=result.max_video_duration,
            can_720=result.can_720,
            can_1080=result.can_1080,
            can_mp3=result.can_mp3,
            cached_flags=cached_flags,
        )

        valid_slides = [s for s in result.slides if not s.too_large]
        if not valid_slides:
            await _stop_progress_ui()
            if not is_hd_tier and not is_adm:
                await redis_pool.refund_quota(user_id, action="dl")
            await credits_manager.refund_credits(reservation)
            await _tg_edit_text(
                chat_id,
                status_id,
                "❌ حجم فایل بیش از سقف مجاز است.",
                reply_markup={"inline_keyboard": []},
            )
            return

        # ۶-ب) پست تک‌رسانه‌ای (شامل مسیر MTProto برای ویدیوهای بالای ۵۰ مگابایت)
        if len(valid_slides) == 1:
            s0 = valid_slides[0]
            sent_ok = False
            saved_fid = ""
            last_err = ""
            q_lbl = f"{s0.quality_height}p" if s0.quality_height > 0 else (
                f"{result.current_height}p" if result.current_height > 0 else ""
            )

            if s0.needs_mtproto and is_mtproto_ready(settings):
                est_mb = max(55, int(round((s0.size_bytes or 0) / (1024 * 1024))))
                cap_ok, used_mb, cap_mb = await credits_manager.check_global_daily_cap(
                    estimated_mb=est_mb, is_admin=is_adm
                )
                if not cap_ok:
                    await _stop_progress_ui()
                    await credits_manager.refund_credits(reservation)
                    await _tg_edit_text(
                        chat_id,
                        status_id,
                        (
                            f"⚠️ ظرفیت روزانه سرور دانلود فایل‌های سنگین ({used_mb}/{cap_mb} MB) تکمیل شده است.\n"
                            f"• فایل‌های زیر ۵۰ مگابایت، 480p، MP3 و آرشیو کش‌شده همچنان فعال هستند.\n"
                            f"🕒 ریست خودکار: {credits_manager.time_until_reset_fa()} دیگر"
                        ),
                        reply_markup={"inline_keyboard": []},
                    )
                    return

                max_mb_cfg = (
                    int(settings.max_1080_mb) if q == "1080" else int(settings.max_720_mb)
                )
                ok_mt, br_mt, err_mt = await delegate_to_mtproto_uploader(
                    source_url=result.canonical_url,
                    quality=q,
                    max_mb=max_mb_cfg,
                    bridge_channel_id=BRIDGE_CHANNEL_ID,
                    format_selector=s0.format_selector,
                    width=s0.width,
                    height=s0.height,
                    duration=s0.duration,
                    job_id=job.job_id,
                )
                if ok_mt and br_mt:
                    await redis_pool.save_bridge_cache(cache_hash, {"items": [br_mt]})
                    await credits_manager.record_global_upload_mb(
                        int(br_mt.get("size_bytes") or s0.size_bytes or 0)
                    )
                    sent_ok, last_err = await _deliver_from_bridge(
                        chat_id, [br_mt], footer, kb, message_id
                    )
                else:
                    last_err = err_mt or "آپلود فایل سنگین توسط سرویس کمکی ناموفق بود."

            else:
                if s0.telegram_direct_safe and not s0.needs_bridge and s0.direct_url:
                    job_registry.update(
                        job.job_id, stage="uploading", percent=65.0, quality_label=q_lbl or None
                    )
                    sent_ok, _, saved_fid, last_err = await _send_single_by_ref(
                        chat_id=chat_id,
                        media_type=s0.media_type,
                        media_ref=s0.direct_url,
                        caption=footer,
                        reply_markup=kb,
                        reply_to_id=message_id,
                        width=s0.width,
                        height=s0.height,
                        duration=s0.duration,
                    )

                if not sent_ok:
                    rec = await download_slide_to_temp(
                        s0,
                        fallback_page_url=result.canonical_url,
                        platform=result.platform,
                        quality=q,
                        job_id=job.job_id,
                    )
                    if s0.too_large:
                        await _stop_progress_ui()
                        if not is_hd_tier and not is_adm:
                            await redis_pool.refund_quota(user_id, action="dl")
                        await credits_manager.refund_credits(reservation)
                        await _tg_edit_text(
                            chat_id,
                            status_id,
                            "❌ حجم فایل بیش از سقف مجاز ۵۰ مگابایت است.",
                            reply_markup={"inline_keyboard": []},
                        )
                        return
                    if rec and rec.path.exists():
                        try:
                            if s0.needs_bridge and BRIDGE_CHANNEL_ID:
                                br = await _upload_slide_to_bridge(
                                    s0,
                                    result.canonical_url,
                                    result.platform,
                                    quality=q,
                                    job_id=job.job_id,
                                )
                                if br:
                                    await redis_pool.save_bridge_cache(cache_hash, {"items": [br]})
                                    sent_ok, last_err = await _deliver_from_bridge(
                                        chat_id, [br], footer, kb, message_id
                                    )
                                    saved_fid = str(br.get("dl_file_id") or "")

                            if not sent_ok and rec.path.exists():
                                sent_ok, _, saved_fid, last_err = await _upload_local_file_to_chat(
                                    chat_id=chat_id,
                                    media_type=s0.media_type,
                                    file_path=rec.path,
                                    caption=footer,
                                    reply_markup=kb,
                                    reply_to_id=message_id,
                                    width=s0.width,
                                    height=s0.height,
                                    duration=s0.duration,
                                    job_id=job.job_id,
                                    quality_label=q_lbl,
                                )
                        finally:
                            temp_store.delete_file(rec.file_id)
                    else:
                        last_err = last_err or "دانلود فایل روی سرور ناموفق بود."

            await _stop_progress_ui()
            if sent_ok:
                job_registry.finish(job.job_id, "done")
                await _tg_delete_msg(chat_id, status_id)
                await redis_pool.bump_stat("downloads", 1)
                if is_hd_tier and credit_cost > 0:
                    await credits_manager.set_cooldown(user_id, is_admin=is_adm)
                if saved_fid:
                    await redis_pool.save_social_media_cache(
                        cache_hash,
                        {
                            "is_slideshow": False,
                            "media_type": s0.media_type,
                            "file_id": saved_fid,
                            "quality_height": s0.quality_height or result.current_height,
                        },
                        bot_tag=BOT_TAG,
                    )
            else:
                job_registry.finish(job.job_id, "error")
                if not is_hd_tier and not is_adm:
                    await redis_pool.refund_quota(user_id, action="dl")
                await credits_manager.refund_credits(reservation)
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"❌ ارسال فایل ناموفق بود: {last_err or 'خطای موقت'}",
                    reply_markup={"inline_keyboard": []},
                )
            return

        # ۶-ج) پست چنداسلایدی (Slideshow)
        slide_items: List[Dict[str, str]] = []
        bridge_items: List[Dict[str, Any]] = []
        temp_fids_to_clean: List[str] = []

        try:
            for idx, sl in enumerate(valid_slides):
                if job_registry.is_cancelled(job.job_id):
                    raise DownloadCancelledError("CANCELLED_BY_USER")
                if sl.telegram_direct_safe and not sl.needs_bridge and sl.direct_url:
                    slide_items.append({"media_type": sl.media_type, "value": sl.direct_url})
                else:
                    rec = await download_slide_to_temp(
                        sl,
                        fallback_page_url=result.canonical_url,
                        platform=result.platform,
                        quality=q,
                        job_id=job.job_id,
                    )
                    if not rec:
                        continue
                    temp_fids_to_clean.append(rec.file_id)
                    used_bridge = False
                    if sl.needs_bridge and BRIDGE_CHANNEL_ID:
                        br = await _upload_slide_to_bridge(
                            sl,
                            result.canonical_url,
                            result.platform,
                            quality=q,
                            job_id=job.job_id,
                        )
                        if br:
                            bridge_items.append(br)
                            if br.get("dl_file_id"):
                                slide_items.append(
                                    {"media_type": sl.media_type, "value": str(br["dl_file_id"])}
                                )
                                used_bridge = True
                    if not used_bridge and rec.signed_url:
                        slide_items.append({"media_type": sl.media_type, "value": rec.signed_url})
                pct_sl = 20.0 + ((idx + 1) / max(1, len(valid_slides))) * 50.0
                job_registry.update(job.job_id, stage="downloading", percent=pct_sl)

            if bridge_items and len(bridge_items) == len(valid_slides):
                await redis_pool.save_bridge_cache(cache_hash, {"items": bridge_items})

            job_registry.update(job.job_id, stage="uploading", percent=82.0)

            ok_sl = False
            fids_sl: List[Dict[str, str]] = []
            err_sl = ""

            if slide_items:
                ok_sl, fids_sl, err_sl = await _deliver_slideshow(
                    chat_id, slide_items, footer, kb, message_id
                )

            if not ok_sl and any(s.telegram_direct_safe for s in valid_slides):
                retry_items: List[Dict[str, str]] = []
                for sl in valid_slides:
                    rec = await download_slide_to_temp(
                        sl,
                        fallback_page_url=result.canonical_url,
                        platform=result.platform,
                        quality=q,
                        job_id=job.job_id,
                    )
                    if rec:
                        temp_fids_to_clean.append(rec.file_id)
                        if rec.signed_url:
                            retry_items.append({"media_type": sl.media_type, "value": rec.signed_url})
                if retry_items:
                    ok_sl, fids_sl, err_sl = await _deliver_slideshow(
                        chat_id, retry_items, footer, kb, message_id
                    )
        finally:
            for tfid in temp_fids_to_clean:
                temp_store.delete_file(tfid)

        await _stop_progress_ui()
        if ok_sl:
            job_registry.finish(job.job_id, "done")
            await _tg_delete_msg(chat_id, status_id)
            await redis_pool.bump_stat("downloads", 1)
            if fids_sl:
                await redis_pool.save_social_media_cache(
                    cache_hash,
                    {"is_slideshow": True, "slides": fids_sl},
                    bot_tag=BOT_TAG,
                )
        else:
            job_registry.finish(job.job_id, "error")
            if not is_hd_tier and not is_adm:
                await redis_pool.refund_quota(user_id, action="dl")
            await credits_manager.refund_credits(reservation)
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ ارسال پست اسلایدی ناموفق بود: {err_sl or 'خطای موقت تلگرام'}",
                reply_markup={"inline_keyboard": []},
            )

    except DownloadCancelledError:
        await _stop_progress_ui()
        if not is_hd_tier and not is_adm:
            await redis_pool.refund_quota(user_id, action="dl")

        if reservation and reservation.cost > 0 and not is_adm:
            if job_registry.has_reached_upload(job.job_id):
                cancel_msg = "🚫 عملیات در حین آپلود لغو شد (به دلیل مصرف ترافیک، کردیت بازگردانده نشد)."
            else:
                await credits_manager.refund_credits(reservation)
                cancel_msg = "🚫 عملیات دانلود لغو شد و کردیت شما بازگردانده شد."
        else:
            cancel_msg = "🚫 عملیات دانلود توسط شما لغو شد."

        await _tg_edit_text(
            chat_id,
            status_id,
            cancel_msg,
            reply_markup={"inline_keyboard": []},
        )
    except Exception as exc:
        await _stop_progress_ui()
        job_registry.finish(job.job_id, "error")
        log.exception("Error in _handle_user_social_link: %s", exc)
        if not is_hd_tier and not is_adm:
            await redis_pool.refund_quota(user_id, action="dl")
        await credits_manager.refund_credits(reservation)
        await _tg_edit_text(
            chat_id,
            status_id,
            "❌ خطای غیرمنتظره در پردازش لینک رخ داد؛ لطفاً دوباره تلاش کنید.",
            reply_markup={"inline_keyboard": []},
        )
    finally:
        if hd_lock_acquired:
            await credits_manager.release_user_lock(user_id, is_admin=is_adm)
        if gen_lock_acquired:
            await credits_manager.release_general_lock(user_id, is_admin=is_adm)


# =========================================================
# ۸. هندلر دستورات ادمین (/panel، /broadcast حرفه‌ای و...)، پیام‌ها و دکمه‌ها
# =========================================================

def _extract_hash_from_reply_markup(reply_msg: Dict[str, Any]) -> str:
    markup = reply_msg.get("reply_markup")
    if not isinstance(markup, dict):
        return ""
    for row in markup.get("inline_keyboard") or []:
        if not isinstance(row, list):
            continue
        for btn in row:
            if not isinstance(btn, dict):
                continue
            cb = str(btn.get("callback_data") or "")
            if cb.startswith(("cap:", "rec:", "hd:", "q720:", "q1080:", "mp3:")):
                return cb.split(":", 1)[1].strip()
    return ""


async def _run_admin_broadcast(
    chat_id: int,
    message_id: int,
    arg: str,
    reply_msg: Optional[Dict[str, Any]],
) -> None:
    """ارسال همگانی ایمن با پشتیبانی از copyMessage / forwardMessage، RetryAfter و پاک‌سازی بلاک‌شده‌ها."""
    global _broadcast_running
    if _broadcast_running:
        await _tg_send_text(
            chat_id,
            "⏳ یک ارسال همگانی هم‌اکنون در حال انجام است؛ لطفاً تا پایان آن صبر کنید.",
            reply_to_id=message_id,
        )
        return

    use_forward = bool(reply_msg and arg.strip().lower() in ("forward", "fwd", "f"))
    direct_text = arg.strip()

    if not reply_msg and not direct_text:
        guide = (
            "📢 <b>راهنمای ارسال همگانی:</b>\n\n"
            "• <b>روش ۱ (کپی تمیز عکس، ویدیو، موزیک و متن فرمت‌شده):</b>\n"
            "  روی پیام مورد نظر <b>ریپلای</b> کنید و بنویسید <code>/broadcast</code>\n\n"
            "• <b>روش ۲ (فوروارد با حفظ اموجی پرمیوم):</b>\n"
            "  روی پیام <b>ریپلای</b> کنید و بنویسید <code>/broadcast forward</code>\n\n"
            "• <b>روش ۳ (متن مستقیم):</b>\n"
            "  <code>/broadcast متن پیام شما...</code>"
        )
        await _tg_send_text(chat_id, guide, reply_to_id=message_id, parse_mode="HTML")
        return

    _broadcast_running = True
    status_id: Optional[int] = None
    try:
        user_ids = await _maybe_await(redis_pool.get_all_user_ids()) or []
        if not user_ids:
            await _tg_send_text(chat_id, "هنوز هیچ کاربری ثبت نشده است.", reply_to_id=message_id)
            return

        mode_lbl = (
            "فوروارد (با اموجی پرمیوم)"
            if use_forward
            else ("کپی پیام" if reply_msg else "متن مستقیم")
        )
        status_id = await _tg_send_text(
            chat_id,
            f"📢 شروع ارسال همگانی ({mode_lbl}) برای <b>{len(user_ids)}</b> کاربر...",
            reply_to_id=message_id,
            parse_mode="HTML",
        )

        sent, blocked, failed = 0, 0, 0
        reply_msg_id = int((reply_msg or {}).get("message_id") or 0)

        for idx, uid in enumerate(user_ids, start=1):
            uid_int = int(uid)
            for attempt in range(2):
                if reply_msg and reply_msg_id:
                    method = "forwardMessage" if use_forward else "copyMessage"
                    res = await tg_api(
                        method,
                        {
                            "chat_id": uid_int,
                            "from_chat_id": chat_id,
                            "message_id": reply_msg_id,
                        },
                        timeout=25.0,
                    )
                else:
                    res = await tg_api(
                        "sendMessage",
                        {
                            "chat_id": uid_int,
                            "text": direct_text[:4096],
                            "disable_web_page_preview": True,
                        },
                        timeout=25.0,
                    )

                if res.get("ok"):
                    sent += 1
                    break

                err_code = int(res.get("error_code") or 0)
                desc_low = str(res.get("description") or "").lower()
                params = res.get("parameters") or {}

                if err_code == 429:
                    wait_s = float(params.get("retry_after") or 3) + 1.0
                    log.warning("Broadcast flood limit: sleeping %.1fs", wait_s)
                    await asyncio.sleep(wait_s)
                    continue

                if err_code == 403 or any(
                    k in desc_low for k in ("blocked", "deactivated", "chat not found", "user is deactivated")
                ):
                    blocked += 1
                    if hasattr(redis_pool, "remove_user"):
                        await redis_pool.remove_user(uid_int)
                    break

                if attempt == 0:
                    await asyncio.sleep(1.0)
                    continue
                failed += 1
                break

            await asyncio.sleep(0.05)

            if idx % 25 == 0 or idx == len(user_ids):
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"📢 در حال ارسال... ({idx} از {len(user_ids)})\n"
                    f"✅ موفق: {sent} | 🚫 بلاک‌شده: {blocked} | ⚠️ خطا: {failed}",
                )

        await _tg_edit_text(
            chat_id,
            status_id,
            f"✅ <b>ارسال همگانی با موفقیت تمام شد!</b>\n\n"
            f"• کل لیست: <b>{len(user_ids)}</b> نفر\n"
            f"• ارسال موفق: <b>{sent}</b> نفر\n"
            f"• بلاک‌شده (حذف از لیست): <b>{blocked}</b> نفر\n"
            f"• خطای سایر: <b>{failed}</b> نفر",
            parse_mode="HTML",
        )
    except Exception as exc:
        log.exception("Broadcast error: %s", exc)
        err_txt = f"⚠️ خطا در ارسال همگانی: {str(exc)[:180]}"
        if status_id:
            await _tg_edit_text(chat_id, status_id, err_txt)
        else:
            await _tg_send_text(chat_id, err_txt, reply_to_id=message_id)
    finally:
        _broadcast_running = False


async def _handle_admin_command(
    chat_id: int, message_id: int, text: str, reply_msg: Optional[Dict[str, Any]]
) -> bool:
    parts = text.strip().split(maxsplit=1)
    cmd = parts[0].split("@", 1)[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd == "/panel":
        panel_txt, panel_kb = await credits_manager.render_admin_panel(tab="credits")
        await _tg_send_text(
            chat_id,
            panel_txt,
            reply_to_id=message_id,
            reply_markup=panel_kb,
            parse_mode="HTML",
        )
        return True

    if cmd == "/inspect":
        target = extract_social_url(arg) or (
            extract_social_url((reply_msg or {}).get("text") or (reply_msg or {}).get("caption") or "")
        )
        if not target:
            await _tg_send_text(
                chat_id,
                "فرمت صحیح:\n<code>/inspect https://instagram.com/...</code>",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return True

        wait_id = await _tg_send_text(
            chat_id, "🔬 در حال بررسی زنده لایه‌های استخراج...", reply_to_id=message_id
        )
        rep = await inspect_instagram_layers(target)
        cached_dl = await redis_pool.get_social_media_cache(rep["url_hash"], bot_tag=BOT_TAG)
        cache_status = "موجود ✅" if cached_dl else "خالی"

        lines = [
            "🔬 <b>گزارش زنده لایه‌های استخراج اینستاگرام</b>",
            f"🔗 لینک نرمال: <code>{html.escape(rep['canonical'])}</code>",
            f"🆔 Shortcode: <code>{html.escape(rep.get('shortcode') or '-')}</code> | Hash: <code>{html.escape(rep['url_hash'])}</code>",
            f"💾 کش فعلی در Redis (dl): <b>{cache_status}</b>",
            "",
        ]
        if rep.get("error"):
            lines.append(f"❌ {html.escape(str(rep['error']))}")
        else:
            for layer_name, info in (rep.get("layers") or {}).items():
                icon = "✅" if str(info).startswith("OK") else ("⚠️" if str(info).startswith("EMPTY") else "❌")
                lines.append(f"• {icon} <b>{html.escape(layer_name)}</b>: <code>{html.escape(str(info))}</code>")

        await _tg_edit_text(chat_id, wait_id, "\n".join(lines), parse_mode="HTML")
        return True

    if cmd == "/clearcache":
        target = extract_social_url(arg) or (
            extract_social_url((reply_msg or {}).get("text") or (reply_msg or {}).get("caption") or "")
        )
        if not target:
            await _tg_send_text(
                chat_id,
                "فرمت صحیح:\n<code>/clearcache https://youtube.com/...</code>",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return True

        canonical = normalize_social_url(target)
        h = compute_url_hash(canonical)
        suffixes = ("", ":720", ":1080", ":hd", ":mp3")
        keys: List[str] = [f"octa:socmeta:{h}", f"octa:cb:{h}"]
        for sfx in suffixes:
            keys.append(f"octa:soc:dl:{h}{sfx}")
            keys.append(f"octa:soc:main:{h}{sfx}")
            keys.append(f"octa:bridge:{h}{sfx}")

        deleted = 0
        for k in keys:
            try:
                if await redis_pool.delete_key(k):
                    deleted += 1
            except Exception:
                pass
        await _tg_send_text(
            chat_id,
            f"🧹 تمام کش‌های لینک (480p / 720p / 1080p / MP3) پاک شد.\n"
            f"🔗 <code>{html.escape(canonical)}</code>\n"
            f"🆔 Hash: <code>{h}</code>\n"
            f"🗑 کلیدهای حذف‌شده: <code>{deleted}</code>",
            reply_to_id=message_id,
            parse_mode="HTML",
        )
        return True

    if cmd in ("/debug", "/status"):
        uptime_min = int((time.time() - START_TIME) // 60)
        t_stats = temp_store.stats()
        s_cfg = await credits_manager.get_settings()
        used_mb = await credits_manager.get_global_daily_mb_used()
        try:
            await redis_pool.ping_all()
        except Exception:
            pass
        r_report = await _maybe_await(redis_pool.get_status_report())
        stats = await _maybe_await(redis_pool.get_stats()) or {}
        users_cnt = await _maybe_await(redis_pool.get_users_count()) or 0

        lines = [
            f"🛠 <b>وضعیت سیستم {html.escape(BOT_USERNAME)}</b>",
            f"⏱ آپتایم: <code>{uptime_min}</code> دقیقه",
            f"👥 کل کاربران: <code>{users_cnt}</code>",
            f"📦 فایل‌های موقت: <code>{t_stats['active_files']}</code> ({t_stats['total_mb']} MB)",
            f"🌉 کانال پل: {'✅ فعال' if BRIDGE_CHANNEL_ID else '⚪ غیرفعال'}",
            f"🚀 سرویس MTProto (>50MB): {'✅ آماده' if is_mtproto_ready(s_cfg) else '⚪ غیرفعال/تنظیم‌نشده'}",
            f"📊 مصرف امروز سرور سنگین: <code>{used_mb}/{s_cfg.global_daily_mb} MB</code>",
            f"💳 کردیت روزانه: <code>{s_cfg.daily_credits}</code> (720p={s_cfg.cost_720} | 1080p={s_cfg.cost_1080} | MP3>{s_cfg.mp3_free_max_min}m={s_cfg.cost_long_mp3})",
            f"📈 آمار کل: <code>{html.escape(json.dumps(stats, ensure_ascii=False))}</code>",
            f"🗄 وضعیت Redis: <code>{html.escape(json.dumps(r_report, ensure_ascii=False)[:900])}</code>",
        ]
        await _tg_send_text(chat_id, "\n".join(lines), reply_to_id=message_id, parse_mode="HTML")
        return True

    if cmd == "/setwebhook":
        if not PUBLIC_BASE_URL:
            await _tg_send_text(chat_id, "❌ متغیر PUBLIC_BASE_URL تنظیم نشده است.", reply_to_id=message_id)
            return True
        wh_url = f"{PUBLIC_BASE_URL}/webhook/telegram"
        res = await tg_api(
            "setWebhook",
            {
                "url": wh_url,
                "secret_token": WEBHOOK_SECRET_TOKEN or None,
                "drop_pending_updates": False,
            },
            timeout=25.0,
        )
        await _tg_send_text(
            chat_id,
            f"🔗 نتیجه setWebhook:\n<code>{html.escape(json.dumps(res, ensure_ascii=False))}</code>",
            reply_to_id=message_id,
            parse_mode="HTML",
        )
        return True

    if cmd in ("/broadcast", "/brodcast"):
        await _run_admin_broadcast(chat_id, message_id, arg, reply_msg)
        return True

    return False


async def _handle_admin_panel_callback(
    cq_id: str,
    chat_id: int,
    message_id: Optional[int],
    user_id: int,
    data: str,
) -> None:
    if not _is_admin(user_id):
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "⛔ دسترسی فقط برای مدیر سیستم است.", "show_alert": True},
        )
        return

    parts = data.split(":")
    action = parts[1] if len(parts) > 1 else ""

    if action == "close":
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id, "text": "پنل بسته شد."})
        await _tg_delete_msg(chat_id, message_id)
        return

    if action == "noop":
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "از دکمه‌های ➖ و ➕ برای تغییر عدد استفاده کنید."},
        )
        return

    if action == "tab":
        tab = parts[2] if len(parts) > 2 else "credits"
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})
        txt, kb = await credits_manager.render_admin_panel(tab=tab)
        await _tg_edit_text(chat_id, message_id, txt, parse_mode="HTML", reply_markup=kb)
        return

    if action in ("inc", "dec") and len(parts) >= 4:
        fname, tab = parts[2], parts[3]
        _, toast = await credits_manager.step_numeric_setting(fname, 1 if action == "inc" else -1)
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id, "text": toast[:180]})
        txt, kb = await credits_manager.render_admin_panel(tab=tab)
        await _tg_edit_text(chat_id, message_id, txt, parse_mode="HTML", reply_markup=kb)
        return

    if action == "tog" and len(parts) >= 4:
        fname, tab = parts[2], parts[3]
        _, toast = await credits_manager.toggle_bool_setting(fname)
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id, "text": toast[:180]})
        txt, kb = await credits_manager.render_admin_panel(tab=tab)
        await _tg_edit_text(chat_id, message_id, txt, parse_mode="HTML", reply_markup=kb)
        return

    if action == "reset_ask":
        tab = parts[2] if len(parts) > 2 else "credits"
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})
        txt, kb = await credits_manager.render_admin_panel(tab=tab, confirm_reset=True)
        await _tg_edit_text(chat_id, message_id, txt, parse_mode="HTML", reply_markup=kb)
        return

    if action == "reset_yes":
        await credits_manager.reset_to_defaults()
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "♻️ تمام تنظیمات به پیش‌فرض برگشت."},
        )
        txt, kb = await credits_manager.render_admin_panel(tab="credits")
        await _tg_edit_text(chat_id, message_id, txt, parse_mode="HTML", reply_markup=kb)
        return

    await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})


async def _process_callback_query(cq: Dict[str, Any]) -> None:
    cq_id = str(cq.get("id") or "")
    data = str(cq.get("data") or "")
    from_user = cq.get("from") or {}
    user_id = int(from_user.get("id") or 0)
    msg = cq.get("message") or {}
    chat_obj = msg.get("chat") or {}
    chat_id = int(chat_obj.get("id") or 0)
    chat_type = str(chat_obj.get("type") or "private")
    reply_to_id = int(msg.get("message_id") or 0) or None

    if not chat_id or not data:
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})
        return

    if data.startswith("adm_cfg:"):
        await _handle_admin_panel_callback(cq_id, chat_id, reply_to_id, user_id, data)
        return

    if data.startswith("cancel:"):
        job_id = data.split(":", 1)[1].strip()
        job_registry.cancel(job_id)
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "در حال لغو عملیات..."},
        )
        return

    if data.startswith("cap:"):
        url_hash = data.split(":", 1)[1].strip()
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "در حال ارسال کپشن..."},
        )
        meta = await redis_pool.get_social_meta(url_hash) or {}
        caption = str(meta.get("caption") or "").strip()
        if not caption:
            await _tg_send_text(
                chat_id,
                "📝 این پست کپشنی ندارد یا کپشن آن در دسترس نیست.",
                reply_to_id=reply_to_id,
            )
            return
        full_text = f"📝 کپشن پست:\n\n{caption}"
        for i in range(0, len(full_text), 3800):
            await _tg_send_text(
                chat_id,
                full_text[i : i + 3800],
                reply_to_id=reply_to_id if i == 0 else None,
            )
        return

    if data.startswith(("q720:", "q1080:", "hd:", "mp3:")):
        prefix, url_hash = data.split(":", 1)
        url_hash = url_hash.strip()
        ref = await redis_pool.get_callback_ref(url_hash) or {}
        target_url = str(ref.get("url") or "")
        if not target_url:
            meta = await redis_pool.get_social_meta(url_hash) or {}
            target_url = str(meta.get("canonical_url") or "")

        if not target_url:
            await tg_api(
                "answerCallbackQuery",
                {
                    "callback_query_id": cq_id,
                    "text": "اطلاعات این لینک منقضی شده؛ لطفاً لینک را دوباره بفرستید.",
                    "show_alert": True,
                },
            )
            return

        quality_map = {"q720": "720", "q1080": "1080", "hd": "hd", "mp3": "mp3"}
        toast_map = {
            "q720": "در حال آماده‌سازی کیفیت 720p...",
            "q1080": "در حال آماده‌سازی کیفیت 1080p...",
            "hd": "در حال آماده‌سازی نسخه باکیفیت...",
            "mp3": "در حال آماده‌سازی فایل صوتی MP3...",
        }
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": toast_map.get(prefix, "در حال پردازش...")},
        )
        await _handle_user_social_link(
            chat_id=chat_id,
            user_id=user_id,
            message_id=reply_to_id,
            raw_url=target_url,
            want_music_directly=False,
            quality=quality_map[prefix],
            chat_type=chat_type,
        )
        return

    if data.startswith("rec:"):
        url_hash = data.split(":", 1)[1].strip()
        ref = await redis_pool.get_callback_ref(url_hash) or {}
        target_url = str(ref.get("url") or "")
        if not target_url:
            meta = await redis_pool.get_social_meta(url_hash) or {}
            target_url = str(meta.get("canonical_url") or "")

        if not target_url:
            await tg_api(
                "answerCallbackQuery",
                {
                    "callback_query_id": cq_id,
                    "text": "اطلاعات این لینک منقضی شده؛ لطفاً لینک را دوباره بفرستید.",
                    "show_alert": True,
                },
            )
            return

        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "در حال دریافت موزیک..."},
        )
        await _run_dl_music_flow(
            chat_id=chat_id,
            user_id=user_id,
            raw_url=target_url,
            reply_to_id=reply_to_id,
            force_audio_scan=False,
        )
        return

    await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})


async def _process_telegram_update(update: Dict[str, Any]) -> None:
    try:
        if isinstance(update.get("callback_query"), dict):
            await _process_callback_query(update["callback_query"])
            return

        msg = update.get("message")
        if not isinstance(msg, dict):
            return

        chat = msg.get("chat") or {}
        chat_id = int(chat.get("id") or 0)
        chat_type = str(chat.get("type") or "private")
        from_user = msg.get("from") or {}
        user_id = int(from_user.get("id") or 0)
        message_id = int(msg.get("message_id") or 0)
        text = str(msg.get("text") or msg.get("caption") or "").strip()
        reply_msg = msg.get("reply_to_message") if isinstance(msg.get("reply_to_message"), dict) else None

        if not chat_id or not user_id or not text:
            return

        try:
            await redis_pool.register_user(user_id)
        except Exception:
            pass

        cmd_token = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""

        if cmd_token and _is_admin(user_id):
            if await _handle_admin_command(chat_id, message_id, text, reply_msg):
                return

        if cmd_token in ("/credits", "/quota"):
            cr_text = await credits_manager.format_user_credits_text(
                user_id=user_id, is_admin=_is_admin(user_id)
            )
            await _tg_send_text(chat_id, cr_text, reply_to_id=message_id, parse_mode="HTML")
            return

        if cmd_token == "/start":
            s = await credits_manager.get_settings()
            welcome = (
                f"👋 سلام! به <b>{html.escape(BOT_USERNAME)}</b> خوش آمدید.\n\n"
                "🔗 کافیست لینک پست، ریلز یا ویدیو از <b>اینستاگرام، یوتیوب، تیک‌تاک، X (توییتر)، پینترست، آپارات</b> و سایر شبکه‌ها را بفرستید.\n\n"
                f"🎬 در ویدیوهای یوتیوب می‌توانید کیفیت‌های <b>480p (رایگان)</b>، <b>720p ({s.cost_720} کردیت)</b>، "
                f"<b>1080p ({s.cost_1080} کردیت)</b> و <b>فایل صوتی MP3 (تا {s.mp3_free_max_min} دقیقه رایگان)</b> را دریافت کنید.\n"
                "🔋 برای مشاهده سهمیه روزانه خود دستور /credits را بفرستید.\n"
                "🎵 همچنین با ریپلای روی هر ویدیو و نوشتن «آهنگ»، موزیک آن را برایتان پیدا می‌کنم.\n\n"
                f"🤖 ساخته شده توسط استودیو اکتا | ربات هوش مصنوعی ما: {html.escape(MAIN_BOT_USERNAME)}"
            )
            await _tg_send_text(chat_id, welcome, reply_to_id=message_id, parse_mode="HTML")
            return

        if reply_msg and _has_music_intent(text):
            replied_text = str(reply_msg.get("text") or reply_msg.get("caption") or "").strip()
            target_url = extract_social_url(replied_text) or ""
            if not target_url:
                reply_hash = _extract_hash_from_reply_markup(reply_msg)
                if reply_hash:
                    ref = await redis_pool.get_callback_ref(reply_hash) or {}
                    target_url = str(ref.get("url") or "")
                    if not target_url:
                        meta = await redis_pool.get_social_meta(reply_hash) or {}
                        target_url = str(meta.get("canonical_url") or "")
            if target_url:
                await _run_dl_music_flow(
                    chat_id=chat_id,
                    user_id=user_id,
                    raw_url=target_url,
                    reply_to_id=message_id,
                    force_audio_scan=True,
                )
                return

        social_url = extract_social_url(text)
        if social_url:
            want_music = _has_music_intent(text.replace(social_url, ""))
            await _handle_user_social_link(
                chat_id=chat_id,
                user_id=user_id,
                message_id=message_id,
                raw_url=social_url,
                want_music_directly=want_music,
                quality="standard",
                chat_type=chat_type,
            )
            return

        if chat_type == "private":
            await _tg_send_text(
                chat_id,
                "🔗 لطفاً یک لینک معتبر از اینستاگرام، یوتیوب، تیک‌تاک، X، پینترست یا سایر شبکه‌های اجتماعی ارسال کنید.",
                reply_to_id=message_id,
            )
    except Exception as exc:
        log.exception("Unhandled error in _process_telegram_update: %s", exc)


# =========================================================
# ۹. مدل‌های Worker API و احراز هویت امن X-Worker-Secret
# =========================================================

class WorkerDownloadRequest(BaseModel):
    url: str
    bot_tag: str = "main"
    brand_tag: str = MAIN_BOT_USERNAME
    use_bridge: bool = True
    quality: str = "standard"  # "standard" | "720" | "1080" | "hd" | "mp3"
    job_id: str = ""
    user_id: int = 0
    is_admin: bool = False
    chat_type: str = "private"
    force_download_indices: List[int] = Field(default_factory=list)


class WorkerPrepareTempRequest(BaseModel):
    url: str
    slide_indices: List[int] = Field(default_factory=lambda: [0])
    use_bridge: bool = True
    quality: str = "standard"
    job_id: str = ""


class WorkerRecognizeRequest(BaseModel):
    url: str
    bot_tag: str = "main"
    brand_tag: str = MAIN_BOT_USERNAME
    slide_index: int = 0
    download_mp3: bool = True
    force_audio_scan: bool = False


class WorkerMusicSearchRequest(BaseModel):
    query: str = ""
    artist: str = ""
    title: str = ""
    lyrics_query: str = ""
    cover_url: str = ""
    bot_tag: str = "main"
    brand_tag: str = MAIN_BOT_USERNAME


class WorkerRefundRequest(BaseModel):
    user_id: int
    date_str: str
    daily_spent: int = 0
    bonus_spent: int = 0


class WorkerSaveSocialCacheRequest(BaseModel):
    cache_hash: str
    bot_tag: str = "main"
    payload: Dict[str, Any] = Field(default_factory=dict)


class WorkerSaveMusicCacheRequest(BaseModel):
    track_hash: str
    bot_tag: str = "main"
    payload: Dict[str, Any] = Field(default_factory=dict)


class WorkerDeleteTempRequest(BaseModel):
    file_ids: List[str] = Field(default_factory=list)


def _verify_worker_secret(secret_header: Optional[str]) -> None:
    if not WORKER_API_SECRET:
        raise HTTPException(status_code=503, detail="WORKER_API_SECRET is not configured")
    if not secret_header or not hmac.compare_digest(secret_header.strip(), WORKER_API_SECRET):
        raise HTTPException(status_code=401, detail="Invalid X-Worker-Secret")


def _reservation_to_dict(res: Optional[CreditReservation]) -> Dict[str, Any]:
    if not res or not res.ok:
        return {}
    return {
        "user_id": res.user_id,
        "date_str": res.date_str,
        "cost": res.cost,
        "daily_spent": res.daily_spent,
        "bonus_spent": res.bonus_spent,
        "remaining_daily": res.remaining_daily,
        "remaining_bonus": res.remaining_bonus,
        "daily_limit": res.daily_limit,
        "is_admin": res.is_admin,
    }


# =========================================================
# ۱۰. چرخه حیات FastAPI و پاک‌سازی دوره‌ای فایل‌های موقت
# =========================================================

async def _temp_cleanup_loop() -> None:
    while True:
        try:
            await asyncio.sleep(120)
            removed = temp_store.cleanup_expired()
            job_registry.cleanup()
            if removed:
                log.info("Temp cleanup removed %d expired files", removed)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            log.debug("Temp cleanup error: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _cleanup_task
    temp_store.cleanup_expired()
    _cleanup_task = asyncio.create_task(_temp_cleanup_loop())

    if BOT_TOKEN and PUBLIC_BASE_URL:
        wh_url = f"{PUBLIC_BASE_URL}/webhook/telegram"
        res = await tg_api(
            "setWebhook",
            {
                "url": wh_url,
                "secret_token": WEBHOOK_SECRET_TOKEN or None,
                "drop_pending_updates": False,
            },
            timeout=20.0,
        )
        if res.get("ok"):
            log.info("Telegram webhook verified on startup: %s", wh_url)
        else:
            log.warning("Telegram webhook setup failed: %s", res.get("description"))

    try:
        yield
    finally:
        if _cleanup_task:
            _cleanup_task.cancel()
        if _tg_http and not _tg_http.is_closed:
            await _tg_http.aclose()
        await close_downloader()
        await credits_manager.close()
        if hasattr(music_engine, "close_music_engine"):
            await _maybe_await(music_engine.close_music_engine())
        if hasattr(redis_pool, "close"):
            await _maybe_await(redis_pool.close())


app = FastAPI(title="Octa-Downloader Worker & Bot", lifespan=lifespan)


# =========================================================
# ۱۱. اندپوینت‌های عمومی، فایل‌های موقت، وب‌هوک و Worker API
# =========================================================

@app.get("/health")
async def health_check() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "octa-downloader",
        "uptime_sec": int(time.time() - START_TIME),
    }


@app.get("/temp/{file_name}")
async def serve_temp_file(
    file_name: str,
    exp: int = Query(...),
    sig: str = Query(...),
):
    rec = temp_store.verify_and_get(file_name, exp=exp, sig=sig)
    if not rec or not rec.path.exists():
        raise HTTPException(status_code=404, detail="Temp file expired or not found")
    return FileResponse(
        path=str(rec.path),
        media_type=rec.mime_type,
        filename=rec.filename,
    )


@app.post("/webhook/telegram")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: Optional[str] = Header(default=None),
) -> JSONResponse:
    if WEBHOOK_SECRET_TOKEN:
        if not x_telegram_bot_api_secret_token or not hmac.compare_digest(
            x_telegram_bot_api_secret_token.strip(), WEBHOOK_SECRET_TOKEN
        ):
            raise HTTPException(status_code=403, detail="Invalid webhook secret token")

    try:
        update = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    task = asyncio.create_task(_process_telegram_update(update))
    _active_tasks.add(task)
    task.add_done_callback(_active_tasks.discard)
    return JSONResponse({"ok": True})


@app.get("/api/status")
async def worker_status(
    ping: bool = Query(default=False),
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    if ping:
        try:
            await redis_pool.ping_all()
        except Exception:
            pass
    r_report = await _maybe_await(redis_pool.get_status_report())
    s_cfg = await credits_manager.get_settings()
    used_mb = await credits_manager.get_global_daily_mb_used()
    return {
        "ok": True,
        "uptime_sec": int(time.time() - START_TIME),
        "temp_store": temp_store.stats(),
        "redis": r_report,
        "credits_settings": s_cfg.to_dict(),
        "global_daily_mb_used": used_mb,
        "config": {
            "bridge_channel_enabled": bool(BRIDGE_CHANNEL_ID),
            "mtproto_ready": is_mtproto_ready(s_cfg),
            "public_base_url": PUBLIC_BASE_URL,
            "max_slides": MAX_SLIDES_PER_POST,
        },
    }


@app.get("/api/settings")
async def worker_get_settings(
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    s_cfg = await credits_manager.get_settings()
    return {"ok": True, "settings": s_cfg.to_dict()}


@app.get("/api/meta/{url_hash}")
async def worker_get_meta(
    url_hash: str,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """خواندن لینک مرجع و کپشن از استخر چنداکانتی Redis (تضمین سازگاری در حالت Sharding)."""
    _verify_worker_secret(x_worker_secret)
    h = (url_hash or "").strip()
    if not h:
        return {"ok": False, "url": "", "caption": "", "meta": {}}
    ref, meta = await asyncio.gather(
        redis_pool.get_callback_ref(h),
        redis_pool.get_social_meta(h),
    )
    meta_dict = meta if isinstance(meta, dict) else {}
    target_url = str((ref or {}).get("url") or meta_dict.get("canonical_url") or "").strip()
    caption = str(meta_dict.get("caption") or "").strip()
    return {
        "ok": bool(target_url or meta_dict),
        "url": target_url,
        "caption": caption,
        "meta": meta_dict,
    }


@app.post("/api/cache/social")
async def worker_save_social_cache(
    req: WorkerSaveSocialCacheRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """ذخیره کش file_id اختصاصی ربات اصلی از طریق استخر چنداکانتی Redis."""
    _verify_worker_secret(x_worker_secret)
    if not req.cache_hash or not req.payload:
        return {"ok": False}
    ok = await redis_pool.save_social_media_cache(
        req.cache_hash, req.payload, bot_tag=req.bot_tag or "main"
    )
    return {"ok": bool(ok)}


@app.post("/api/cache/music")
async def worker_save_music_cache(
    req: WorkerSaveMusicCacheRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """ذخیره کش file_id موزیک ربات اصلی از طریق استخر چنداکانتی Redis."""
    _verify_worker_secret(x_worker_secret)
    if not req.track_hash or not req.payload:
        return {"ok": False}
    ok = await redis_pool.save_music_file_cache(
        req.track_hash, req.payload, bot_tag=req.bot_tag or "main"
    )
    return {"ok": bool(ok)}


@app.post("/api/temp/delete")
async def worker_delete_temp_files(
    req: WorkerDeleteTempRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """حذف آنی فایل‌های موقت از /tmp پس از تحویل موفق به @AIOctabot."""
    _verify_worker_secret(x_worker_secret)
    deleted = 0
    for fid in req.file_ids[:30]:
        clean_fid = str(fid or "").strip()
        if clean_fid:
            temp_store.delete_file(clean_fid)
            deleted += 1
    return {"ok": True, "deleted": deleted}


@app.get("/api/credits/{user_id}")
async def worker_user_credits(
    user_id: int,
    is_admin: bool = Query(default=False),
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    adm = bool(is_admin or _is_admin(user_id))
    bal = await credits_manager.get_user_balance(user_id)
    s_cfg = await credits_manager.get_settings()
    text_html = await credits_manager.format_user_credits_text(user_id, is_admin=adm)
    return {
        "ok": True,
        "balance": bal,
        "settings": s_cfg.to_dict(),
        "text_html": text_html,
    }


@app.post("/api/credits/refund")
async def worker_refund_credits(
    req: WorkerRefundRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    if req.user_id and (req.daily_spent > 0 or req.bonus_spent > 0):
        dummy = CreditReservation(
            ok=True,
            user_id=req.user_id,
            date_str=req.date_str,
            cost=req.daily_spent + req.bonus_spent,
            daily_spent=req.daily_spent,
            bonus_spent=req.bonus_spent,
            is_admin=False,
        )
        await credits_manager.refund_credits(dummy)
    return {"ok": True}


@app.get("/api/job/{job_id}")
async def worker_job_status(
    job_id: str,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    job = job_registry.get(job_id)
    if not job:
        return {"ok": False, "found": False}
    data = job.to_dict()
    return {
        "ok": True,
        "found": True,
        "job": data,
        "card_text": format_progress_card(data),
    }


@app.post("/api/job/{job_id}/cancel")
async def worker_job_cancel(
    job_id: str,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    job_registry.cancel(job_id)
    return {"ok": True, "cancelled": True, "job_id": job_id}


@app.post("/api/download")
async def worker_download(
    req: WorkerDownloadRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """
    اندپوینت مرکزی برای @AIOctabot با اجرای یکپارچه:
    - مدل کردیت ثابت (شامل کسر روی کش)، قفل فردی (HD و رایگان)، Cooldown و قطع‌کن روزانه
    - تبدیل MP3 تطبیقی یوتیوب، کارت متنی ویدیوهای بالای ۲۵ دقیقه و ارجاع >50MB به MTProto
    """
    _verify_worker_secret(x_worker_secret)

    q = _normalize_quality(req.quality)
    is_hd_tier = q in ("720", "1080", "hd")
    is_adm = bool(req.is_admin or _is_admin(req.user_id))
    has_uid = int(req.user_id or 0) > 0
    settings = await credits_manager.get_settings()

    canonical = normalize_social_url(req.url)
    url_hash = compute_url_hash(canonical)
    cache_hash = _cache_key_for_quality(url_hash, q)
    force_set = set(req.force_download_indices or [])
    job_id = (req.job_id or "").strip() or uuid.uuid4().hex[:12]

    # ۱) محدودیت‌های اختصاصی 1080p (چت خصوصی + عضویت کانال)
    if q == "1080" and has_uid and not is_adm:
        if settings.private_only_1080 and (req.chat_type or "private") != "private":
            return {
                "ok": False,
                "url_hash": url_hash,
                "error": f"🔒 دانلود کیفیت 1080p فقط در چت خصوصی ربات ({req.brand_tag}) امکان‌پذیر است.",
            }
        sub_ok, sub_err, sub_kb = await _check_force_sub_for_1080(
            req.user_id, settings, is_admin=is_adm
        )
        if not sub_ok:
            return {
                "ok": False,
                "url_hash": url_hash,
                "error": sub_err,
                "reply_markup": sub_kb,
                "parse_mode": "HTML",
            }

    meta = await redis_pool.get_social_meta(url_hash) or {}
    known_dur = int(meta.get("max_video_duration") or 0)

    if q == "mp3" and known_dur <= 0:
        probe_res = await extract_social_media(canonical, quality="standard")
        if probe_res.ok:
            known_dur = int(probe_res.max_video_duration or 0)
            meta = await redis_pool.get_social_meta(url_hash) or meta

    if q == "mp3" and known_dur > int(settings.max_mp3_min) * 60 and not is_adm:
        return {
            "ok": False,
            "url_hash": url_hash,
            "error": f"مدت‌زمان این ویدیو بیشتر از سقف مجاز فایل صوتی ({settings.max_mp3_min} دقیقه) است.",
        }

    credit_cost = (
        credits_manager.compute_action_cost(settings, q, duration_sec=known_dur)
        if has_uid
        else 0
    )

    q_label_init = (
        "MP3"
        if q == "mp3"
        else ("1080p" if q == "1080" else ("720p" if q == "720" else ("کیفیت بالا" if q == "hd" else "")))
    )
    job_registry.create(job_id=job_id, quality_label=q_label_init)

    cached_flags = await _get_cached_variant_flags(url_hash, bot_tag=req.bot_tag)
    enriched_meta = {
        **meta,
        **extract_music_meta_fields(meta),
        **extract_quality_meta_fields(meta, quality=q),
    }

    # ۲) بررسی کش اختصاصی Redis و کانال پل (آنی، ۰ بایت ترافیک Railway، ولی با کسر کردیت ثابت)
    if not force_set:
        cached_media = await redis_pool.get_social_media_cache(cache_hash, bot_tag=req.bot_tag)
        if cached_media:
            res_c: Optional[CreditReservation] = None
            if credit_cost > 0:
                res_c = await credits_manager.reserve_credits(
                    req.user_id, credit_cost, is_admin=is_adm
                )
                if not res_c.ok:
                    return {"ok": False, "url_hash": url_hash, "error": res_c.error}

            await redis_pool.save_callback_ref(
                url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL
            )
            job_registry.finish(job_id, "done")
            return {
                "ok": True,
                "mode": "redis_cache",
                "url_hash": url_hash,
                "cache_hash": cache_hash,
                "canonical_url": canonical,
                "quality": q,
                "cached_media": cached_media,
                "meta": enriched_meta,
                "cached_flags": cached_flags,
                "settings": settings.to_dict(),
                "credits_info": _reservation_to_dict(res_c),
            }

        if req.use_bridge and BRIDGE_CHANNEL_ID and q != "mp3":
            bridge_cached = await redis_pool.get_bridge_cache(cache_hash)
            if bridge_cached and bridge_cached.get("items"):
                res_b: Optional[CreditReservation] = None
                if credit_cost > 0:
                    res_b = await credits_manager.reserve_credits(
                        req.user_id, credit_cost, is_admin=is_adm
                    )
                    if not res_b.ok:
                        return {"ok": False, "url_hash": url_hash, "error": res_b.error}

                await redis_pool.save_callback_ref(
                    url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL
                )
                job_registry.finish(job_id, "done")
                return {
                    "ok": True,
                    "mode": "bridge_cache",
                    "url_hash": url_hash,
                    "cache_hash": cache_hash,
                    "canonical_url": canonical,
                    "quality": q,
                    "bridge": bridge_cached,
                    "meta": enriched_meta,
                    "cached_flags": cached_flags,
                    "settings": settings.to_dict(),
                    "credits_info": _reservation_to_dict(res_b),
                }

    # ۳) محافظ‌های سرور برای پردازش جدید (Cooldown + قفل فردی HD یا رایگان + رزرو اتمیک)
    hd_lock_acquired = False
    gen_lock_acquired = False
    reservation: Optional[CreditReservation] = None

    if has_uid and credit_cost > 0:
        cd_ok, cd_rem = await credits_manager.check_cooldown(req.user_id, is_admin=is_adm)
        if not cd_ok:
            return {
                "ok": False,
                "url_hash": url_hash,
                "error": f"⏳ لطفاً {cd_rem} ثانیه صبر کنید و سپس درخواست بعدی را ارسال نمایید.",
            }

        lock_ok, lock_err = await credits_manager.acquire_user_lock(
            req.user_id, job_id, is_admin=is_adm
        )
        if not lock_ok:
            return {"ok": False, "url_hash": url_hash, "error": lock_err}
        hd_lock_acquired = True

        reservation = await credits_manager.reserve_credits(
            req.user_id, credit_cost, is_admin=is_adm
        )
        if not reservation.ok:
            await credits_manager.release_user_lock(req.user_id, is_admin=is_adm)
            return {"ok": False, "url_hash": url_hash, "error": reservation.error}
    elif has_uid:
        gen_ok, gen_err = await credits_manager.acquire_general_lock(
            req.user_id, job_id, is_admin=is_adm
        )
        if not gen_ok:
            return {"ok": False, "url_hash": url_hash, "error": gen_err}
        gen_lock_acquired = True

    try:
        if job_registry.is_cancelled(job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        # ۴) مسیر اختصاصی فایل صوتی MP3 یوتیوب
        if q == "mp3":
            rec, title, author, dur_sec, err_mp3 = await download_youtube_mp3_to_temp(
                raw_url=canonical,
                known_duration=known_dur,
                known_title=str(meta.get("title") or ""),
                known_author=str(meta.get("author") or ""),
                job_id=job_id,
            )
            if not rec or not rec.path.exists():
                await credits_manager.refund_credits(reservation)
                job_registry.finish(job_id, "error")
                return {
                    "ok": False,
                    "url_hash": url_hash,
                    "error": err_mp3 or "ساخت فایل صوتی MP3 ناموفق بود.",
                }

            if credit_cost > 0 and has_uid:
                await credits_manager.set_cooldown(req.user_id, is_admin=is_adm)
            job_registry.update(job_id, stage="uploading", percent=96.0, speed_bps=0.0)
            return {
                "ok": True,
                "mode": "mp3_ready",
                "url_hash": url_hash,
                "cache_hash": cache_hash,
                "canonical_url": canonical,
                "quality": "mp3",
                "mp3": {
                    "temp_file_id": rec.file_id,
                    "temp_url": rec.signed_url,
                    "filename": rec.filename,
                    "size_bytes": rec.size_bytes,
                    "title": title,
                    "author": author,
                    "duration": dur_sec,
                },
                "settings": settings.to_dict(),
                "credits_info": _reservation_to_dict(reservation),
            }

        # ۵) استخراج زنده برای ویدیو/عکس (480p / 720p / 1080p)
        result: ExtractionResult = await extract_social_media(
            req.url, quality=q, job_id=job_id
        )
        if not result.ok or (not result.slides and not result.audio_only_card):
            await credits_manager.refund_credits(reservation)
            job_registry.finish(job_id, "error")
            return {
                "ok": False,
                "url_hash": url_hash,
                "canonical_url": canonical,
                "error": result.error or "محتوای قابل دانلودی پیدا نشد.",
            }

        await redis_pool.save_callback_ref(
            result.url_hash, {"url": result.canonical_url}, ttl_seconds=CALLBACK_REF_TTL
        )
        cached_flags = await _get_cached_variant_flags(result.url_hash, bot_tag=req.bot_tag)

        if result.audio_only_card:
            job_registry.finish(job_id, "done")
            return {
                "ok": True,
                "mode": "audio_only_card",
                "url_hash": result.url_hash,
                "cache_hash": cache_hash,
                "canonical_url": result.canonical_url,
                "platform": result.platform,
                "title": result.title,
                "caption": result.caption,
                "max_video_duration": result.max_video_duration,
                "card_text_html": build_audio_only_card_text(
                    title=result.title,
                    duration_sec=result.max_video_duration,
                    est_mp3_mb=result.est_mp3_mb,
                    can_720=result.can_720,
                    settings=settings,
                ),
                "cached_flags": cached_flags,
                "settings": settings.to_dict(),
                **extract_quality_meta_fields(result, quality=q),
            }

        out_slides: List[Dict[str, Any]] = []
        bridge_items_all: List[Dict[str, Any]] = []

        for sl in result.slides:
            if job_registry.is_cancelled(job_id):
                raise DownloadCancelledError("CANCELLED_BY_USER")

            sdict = sl.to_public_dict()
            if sl.too_large:
                sdict["delivery"] = "too_large"
                out_slides.append(sdict)
                continue

            if sl.needs_mtproto and is_mtproto_ready(settings):
                est_mb = max(55, int(round((sl.size_bytes or 0) / (1024 * 1024))))
                cap_ok, used_mb, cap_mb = await credits_manager.check_global_daily_cap(
                    estimated_mb=est_mb, is_admin=is_adm
                )
                if not cap_ok:
                    await credits_manager.refund_credits(reservation)
                    job_registry.finish(job_id, "error")
                    return {
                        "ok": False,
                        "url_hash": url_hash,
                        "error": (
                            f"⚠️ ظرفیت روزانه سرور فایل‌های سنگین ({used_mb}/{cap_mb} MB) تکمیل شده است.\n"
                            f"• دانلود 480p، MP3 و آرشیو کش‌شده همچنان فعال است.\n"
                            f"🕒 ریست خودکار: {credits_manager.time_until_reset_fa()} دیگر"
                        ),
                    }

                max_mb_cfg = (
                    int(settings.max_1080_mb) if q == "1080" else int(settings.max_720_mb)
                )
                ok_mt, br_mt, err_mt = await delegate_to_mtproto_uploader(
                    source_url=result.canonical_url,
                    quality=q,
                    max_mb=max_mb_cfg,
                    bridge_channel_id=BRIDGE_CHANNEL_ID,
                    format_selector=sl.format_selector,
                    width=sl.width,
                    height=sl.height,
                    duration=sl.duration,
                    job_id=job_id,
                )
                if not ok_mt or not br_mt:
                    await credits_manager.refund_credits(reservation)
                    job_registry.finish(job_id, "error")
                    return {
                        "ok": False,
                        "url_hash": url_hash,
                        "error": err_mt or "آپلود فایل سنگین توسط سرویس کمکی ناموفق بود.",
                    }

                await credits_manager.record_global_upload_mb(
                    int(br_mt.get("size_bytes") or sl.size_bytes or 0)
                )
                bridge_items_all.append(br_mt)
                sdict["delivery"] = "bridge"
                sdict["bridge"] = br_mt
                sdict["size_bytes"] = int(br_mt.get("size_bytes") or sl.size_bytes or 0)
                out_slides.append(sdict)
                continue

            must_download = (
                sl.needs_bridge
                or (not sl.telegram_direct_safe)
                or (not sl.direct_url)
                or (sl.index in force_set)
            )
            if not must_download:
                sdict["delivery"] = "direct_url"
                out_slides.append(sdict)
                continue

            rec = await download_slide_to_temp(
                sl,
                fallback_page_url=result.canonical_url,
                platform=result.platform,
                quality=q,
                job_id=job_id,
            )
            if sl.too_large or not rec:
                sdict["too_large"] = sl.too_large
                sdict["delivery"] = "too_large" if sl.too_large else "direct_url"
                out_slides.append(sdict)
                continue

            if sl.needs_bridge and req.use_bridge and BRIDGE_CHANNEL_ID:
                br = await _upload_slide_to_bridge(
                    sl,
                    result.canonical_url,
                    result.platform,
                    quality=q,
                    job_id=job_id,
                )
                if br:
                    bridge_items_all.append(br)
                    sdict["delivery"] = "bridge"
                    sdict["bridge"] = br
                    sdict["size_bytes"] = sl.size_bytes
                    out_slides.append(sdict)
                    continue

            sdict["delivery"] = "temp_url" if rec.signed_url else "direct_url"
            sdict["temp_file_id"] = rec.file_id
            sdict["temp_url"] = rec.signed_url
            sdict["size_bytes"] = sl.size_bytes
            out_slides.append(sdict)

        if bridge_items_all and len(bridge_items_all) == len(
            [s for s in out_slides if s.get("delivery") != "too_large"]
        ):
            await redis_pool.save_bridge_cache(cache_hash, {"items": bridge_items_all})

        if is_hd_tier and credit_cost > 0 and has_uid:
            await credits_manager.set_cooldown(req.user_id, is_admin=is_adm)

        job_registry.update(job_id, stage="uploading", percent=96.0, speed_bps=0.0)

        return {
            "ok": True,
            "mode": "extracted",
            "url_hash": result.url_hash,
            "cache_hash": cache_hash,
            "canonical_url": result.canonical_url,
            "platform": result.platform,
            "source_layer": result.source_layer,
            "title": result.title,
            "caption": result.caption,
            "author": result.author,
            "is_slideshow": result.is_slideshow,
            "quality": q,
            "slides": out_slides,
            "cached_flags": cached_flags,
            "settings": settings.to_dict(),
            "credits_info": _reservation_to_dict(reservation),
            **extract_music_meta_fields(result),
            **extract_quality_meta_fields(result, quality=q),
        }
    except DownloadCancelledError:
        refunded = False
        if reservation and reservation.cost > 0 and not is_adm:
            if not job_registry.has_reached_upload(job_id):
                await credits_manager.refund_credits(reservation)
                refunded = True
        msg_cancel = (
            "عملیات دانلود لغو شد و کردیت شما بازگردانده شد."
            if refunded
            else (
                "عملیات در حین آپلود لغو شد (به دلیل مصرف ترافیک، کردیت بازگردانده نشد)."
                if (reservation and reservation.cost > 0 and not is_adm)
                else "عملیات دانلود توسط شما لغو شد."
            )
        )
        return {
            "ok": False,
            "cancelled": True,
            "refunded": refunded,
            "url_hash": url_hash,
            "error": msg_cancel,
        }
    finally:
        if hd_lock_acquired:
            await credits_manager.release_user_lock(req.user_id, is_admin=is_adm)
        if gen_lock_acquired:
            await credits_manager.release_general_lock(req.user_id, is_admin=is_adm)


@app.post("/api/prepare_temp")
async def worker_prepare_temp(
    req: WorkerPrepareTempRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)

    q = _normalize_quality(req.quality)
    job_id = (req.job_id or "").strip()

    try:
        result: ExtractionResult = await extract_social_media(
            req.url, quality=q, job_id=job_id
        )
        if not result.ok or not result.slides:
            return {"ok": False, "error": result.error or "خطا در استخراج لینک برای آماده‌سازی فایل موقت."}

        wanted = set(req.slide_indices or [0])
        target_slides = [s for s in result.slides if s.index in wanted] or result.slides[:1]
        prepared: List[Dict[str, Any]] = []

        for sl in target_slides:
            sdict = sl.to_public_dict()
            rec = await download_slide_to_temp(
                sl,
                fallback_page_url=result.canonical_url,
                platform=result.platform,
                quality=q,
                job_id=job_id,
            )
            if sl.too_large or not rec:
                sdict["too_large"] = sl.too_large
                sdict["delivery"] = "too_large"
                prepared.append(sdict)
                continue

            if sl.needs_bridge and req.use_bridge and BRIDGE_CHANNEL_ID:
                br = await _upload_slide_to_bridge(
                    sl,
                    result.canonical_url,
                    result.platform,
                    quality=q,
                    job_id=job_id,
                )
                if br:
                    sdict["delivery"] = "bridge"
                    sdict["bridge"] = br
                    sdict["size_bytes"] = sl.size_bytes
                    prepared.append(sdict)
                    continue

            sdict["delivery"] = "temp_url"
            sdict["temp_file_id"] = rec.file_id
            sdict["temp_url"] = rec.signed_url
            sdict["size_bytes"] = sl.size_bytes
            prepared.append(sdict)

        return {"ok": True, "url_hash": result.url_hash, "slides": prepared}
    except DownloadCancelledError:
        return {"ok": False, "cancelled": True, "error": "عملیات دانلود توسط شما لغو شد."}


@app.post("/api/recognize")
async def worker_recognize(
    req: WorkerRecognizeRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)

    recognized: RecognizedTrack = await recognize_music_for_social_url(
        req.url,
        slide_index=req.slide_index,
        force_audio_scan=req.force_audio_scan,
    )
    if not recognized.ok:
        return {
            "ok": False,
            "error": recognized.error or "موزیک مشخصی در این محتوا شناسایی نشد.",
        }

    resp: Dict[str, Any] = {"ok": True, "recognized": recognized.to_dict()}
    if req.download_mp3:
        music_res = await music_engine.download_from_recognized_track(
            recognized=recognized,
            bot_tag=req.bot_tag,
            brand_tag=req.brand_tag,
        )
        resp["music"] = music_res.to_public_dict()
    return resp


@app.post("/api/music_search")
async def worker_music_search(
    req: WorkerMusicSearchRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)

    resolver = getattr(music_engine, "resolve_and_download_music", None) or getattr(
        music_engine, "find_and_prepare_music", None
    )
    if not resolver:
        return {"ok": False, "error": "تابع جستجوی موزیک در music_engine.py یافت نشد."}

    music_res = await resolver(
        artist=req.artist,
        title=req.title,
        raw_query=req.query,
        lyrics_query=req.lyrics_query,
        cover_url=req.cover_url,
        bot_tag=req.bot_tag,
        brand_tag=req.brand_tag,
    )
    return music_res.to_public_dict()


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
