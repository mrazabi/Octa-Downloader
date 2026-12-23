"""
سرویس مرکزی Octa-Downloader (FastAPI):
- وب‌هوک ربات دانلودر تلگرام (@octadownloaderbot)
- Worker API امن برای اتصال ربات اصلی (@AIOctabot) با پشتیبانی از Live Progress و Cancel
- سرو کردن فایل‌های موقت با لینک امضاشده (/temp/{file_name})
- معماری درخواستی هوشمند موزیک (۳حالته) + کیفیت پیش‌فرض 480p و دکمه «کیفیت بالاتر» (1080p/720p)
- کارت پیشرفت زنده (دانلود، ادغام، آپلود) همراه با دکمه «❌ لغو عملیات»
- رفع قطعی خطاهای ارسال فایل‌های سنگین (HTTP/1.1 + حفظ فایل موقت و Fallback مستقیم پس از خطای کانال پل)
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
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

import config as cfg
import music_engine
from downloader import (
    DownloadCancelledError,
    ExtractionResult,
    MediaSlide,
    ProgressFileReader,
    RecognizedTrack,
    close_downloader,
    determine_music_button_mode,
    download_slide_to_temp,
    extract_social_media,
    extract_social_url,
    format_progress_card,
    inspect_instagram_layers,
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
# ۲. خواندن امن متغیرها از config.py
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


def _brand_footer(
    brand_tag: Optional[str] = None, quality_height: int = 0, is_hd: bool = False
) -> str:
    tag = (brand_tag or BOT_USERNAME or "@octadownloaderbot").strip()
    if is_hd:
        q_txt = f" ({quality_height}p)" if quality_height > 0 else ""
        return f"✨ نسخه باکیفیت{q_txt}\n📥 دانلود شده توسط {tag}"
    return f"📥 دانلود شده توسط {tag}"


def _is_admin(user_id: Optional[int]) -> bool:
    return bool(user_id and user_id in ADMIN_IDS)


def _has_music_intent(text: str) -> bool:
    return bool(text and MUSIC_INTENT_RE.search(text))


async def _maybe_await(val: Any) -> Any:
    if inspect.isawaitable(val):
        return await val
    return val


def _cache_key_for_quality(url_hash: str, quality: str = "standard") -> str:
    return f"{url_hash}:hd" if quality == "hd" else url_hash


# =========================================================
# ۳. منطق هوشمند موزیک، کیفیت بالاتر و کیبورد متوازن ۵۰/۵۰
# =========================================================

def resolve_music_button_mode(source: Any) -> str:
    if source is None:
        return "none"

    if isinstance(source, dict):
        saved_mode = str(source.get("music_button_mode") or "").strip().lower()
        if saved_mode in ("official", "detect", "none"):
            return saved_mode
        return determine_music_button_mode(
            has_video=bool(source.get("has_video")),
            music_title=str(source.get("music_title") or ""),
            max_video_duration=int(source.get("max_video_duration") or 0),
        )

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
    is_hd = quality == "hd"
    if isinstance(source, dict):
        cur_h = int(source.get("current_height") or 0)
        max_h = int(source.get("max_available_height") or 0)
        hd_target = int(source.get("hd_target_height") or 0)
        has_higher = bool(source.get("has_higher_quality")) and not is_hd
    else:
        cur_h = int(getattr(source, "current_height", 0) or 0)
        max_h = int(getattr(source, "max_available_height", 0) or 0)
        hd_target = int(getattr(source, "hd_target_height", 0) or 0)
        has_higher = bool(getattr(source, "has_higher_quality", False)) and not is_hd

    return {
        "quality_mode": "hd" if is_hd else "standard",
        "current_height": cur_h,
        "max_available_height": max_h,
        "has_higher_quality": has_higher,
        "hd_target_height": hd_target,
    }


def build_post_keyboard(
    url_hash: str,
    has_caption: bool = False,
    music_button_mode: Optional[str] = None,
    has_video: bool = False,
    has_higher_quality: bool = False,
    hd_target_height: int = 0,
    is_hd: bool = False,
) -> Optional[Dict[str, Any]]:
    """
    کیبورد شیشه‌ای متوازن و مدرن:
    - ردیف ۱ (۵۰/۵۰): سمت چپ دکمه موزیک (rec:) | سمت راست «📝 دریافت کپشن» (cap:)
    - ردیف ۲ (در صورت وجود نسخه 1080p یا 720p): «✨ دریافت با کیفیت بالاتر (1080p/720p)» (hd:)
    """
    mode = music_button_mode if music_button_mode is not None else ("detect" if has_video else "none")
    rows: List[List[Dict[str, str]]] = []
    row1: List[Dict[str, str]] = []

    if mode == "official":
        row1.append({"text": "🎵 دانلود موزیک", "callback_data": f"rec:{url_hash}"})
    elif mode == "detect":
        row1.append({"text": "🎵 تشخیص موزیک", "callback_data": f"rec:{url_hash}"})

    if has_caption:
        row1.append({"text": "📝 دریافت کپشن", "callback_data": f"cap:{url_hash}"})

    if row1:
        rows.append(row1)

    if has_higher_quality and not is_hd:
        hd_lbl = (
            f"✨ دریافت با کیفیت بالاتر ({hd_target_height}p)"
            if hd_target_height >= 720
            else "✨ دریافت با کیفیت بالاتر"
        )
        rows.append([{"text": hd_lbl, "callback_data": f"hd:{url_hash}"}])

    return {"inline_keyboard": rows} if rows else None


def _build_cancel_keyboard(job_id: str) -> Dict[str, Any]:
    return {
        "inline_keyboard": [
            [{"text": "❌ لغو عملیات", "callback_data": f"cancel:{job_id}"}]
        ]
    }


# =========================================================
# ۴. لایه ارتباط مستقیم با Telegram Bot API + ناظر پیشرفت زنده
# =========================================================

def _get_tg_http() -> httpx.AsyncClient:
    global _tg_http
    if _tg_http is None or _tg_http.is_closed:
        _tg_http = httpx.AsyncClient(
            http2=False,
            timeout=httpx.Timeout(180.0, connect=15.0),
            limits=httpx.Limits(max_connections=40, max_keepalive_connections=15),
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
# ۵. ارسال رسانه (تکی، اسلایدر بومی sendRichMessage، آلبوم و کانال پل)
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

    try:
        with ProgressFileReader(file_path, job_id=job_id, quality_label=quality_label) as fh:
            res = await tg_api(
                method,
                payload=payload,
                files={field_name: (file_path.name, fh, mime)},
                timeout=180.0,
            )
    except DownloadCancelledError:
        raise
    except Exception as exc:
        return False, None, "", str(exc)

    if res.get("ok") and isinstance(res.get("result"), dict):
        msg_obj = res["result"]
        msg_id = int(msg_obj.get("message_id") or 0) or None
        _, fid = _extract_file_id_from_msg(msg_obj)
        return True, msg_id, fid, ""
    return False, None, "", str(res.get("description") or "خطا در آپلود فایل به تلگرام")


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
) -> Tuple[bool, Optional[int], str, str]:
    if not media_ref:
        return False, None, "", "لینک رسانه خالی است."

    if media_type == "photo":
        method, field_name = "sendPhoto", "photo"
    else:
        method, field_name = "sendVideo", "video"

    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        field_name: media_ref,
        "caption": caption[:1024],
    }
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
# ۶. جریان تشخیص و ارسال موزیک برای @octadownloaderbot
# =========================================================

async def _run_dl_music_flow(
    chat_id: int,
    user_id: int,
    raw_url: str,
    reply_to_id: Optional[int] = None,
    force_audio_scan: bool = False,
) -> None:
    if not _is_admin(user_id):
        allowed, used, limit = await redis_pool.check_and_consume_quota(user_id, action="rec")
        if not allowed:
            await _tg_send_text(
                chat_id,
                f"⚠️ سقف روزانه تشخیص موزیک شما ({used}/{limit}) پر شده است. فردا دوباره تلاش کنید.",
                reply_to_id=reply_to_id,
            )
            return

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
        if not _is_admin(user_id):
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


# =========================================================
# ۷. پردازش لینک ارسالی کاربران در @octadownloaderbot (با پیشرفت زنده و Cancel)
# =========================================================

async def _handle_user_social_link(
    chat_id: int,
    user_id: int,
    message_id: Optional[int],
    raw_url: str,
    want_music_directly: bool = False,
    quality: str = "standard",
) -> None:
    if want_music_directly:
        await _run_dl_music_flow(
            chat_id=chat_id,
            user_id=user_id,
            raw_url=raw_url,
            reply_to_id=message_id,
            force_audio_scan=True,
        )
        return

    is_hd = quality == "hd"

    if not _is_admin(user_id):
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
    cache_hash = _cache_key_for_quality(url_hash, quality)

    # ۱) بررسی کش فوری Redis برای @octadownloaderbot (مجزا برای استاندارد و HD)
    cached_media = await redis_pool.get_social_media_cache(cache_hash, bot_tag=BOT_TAG)
    meta = await redis_pool.get_social_meta(url_hash) or {}
    q_meta = extract_quality_meta_fields(meta, quality=quality)

    if cached_media:
        await redis_pool.save_callback_ref(url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL)
        cached_h = int(
            cached_media.get("quality_height")
            or q_meta.get("hd_target_height" if is_hd else "current_height")
            or 0
        )
        footer_cached = _brand_footer(quality_height=cached_h, is_hd=is_hd)
        kb = build_post_keyboard(
            url_hash=url_hash,
            has_caption=bool(meta.get("caption")),
            music_button_mode=resolve_music_button_mode(meta),
            has_higher_quality=bool(q_meta.get("has_higher_quality")),
            hd_target_height=int(q_meta.get("hd_target_height") or 0),
            is_hd=is_hd,
        )
        if cached_media.get("is_slideshow") and cached_media.get("slides"):
            items = [
                {"media_type": s.get("media_type", "photo"), "value": s.get("file_id", "")}
                for s in cached_media["slides"]
                if s.get("file_id")
            ]
            if items:
                ok_c, _, _ = await _deliver_slideshow(chat_id, items, footer_cached, kb, message_id)
                if ok_c:
                    await redis_pool.bump_stat("cache_hits", 1)
                    return
        elif cached_media.get("file_id"):
            ok_c, _, _, _ = await _send_single_by_ref(
                chat_id=chat_id,
                media_type=str(cached_media.get("media_type") or "video"),
                media_ref=str(cached_media["file_id"]),
                caption=footer_cached,
                reply_markup=kb,
                reply_to_id=message_id,
            )
            if ok_c:
                await redis_pool.bump_stat("cache_hits", 1)
                return

    # ۲) بررسی کش کانال پل (برای فایل‌های سنگین‌تر از ۲۰ مگابایت)
    bridge_cached = await redis_pool.get_bridge_cache(cache_hash)
    if bridge_cached and bridge_cached.get("items"):
        await redis_pool.save_callback_ref(url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL)
        br_h = int((bridge_cached["items"][0] or {}).get("quality_height") or 0)
        footer_br = _brand_footer(quality_height=br_h, is_hd=is_hd)
        kb = build_post_keyboard(
            url_hash=url_hash,
            has_caption=bool(meta.get("caption")),
            music_button_mode=resolve_music_button_mode(meta),
            has_higher_quality=bool(q_meta.get("has_higher_quality")),
            hd_target_height=int(q_meta.get("hd_target_height") or 0),
            is_hd=is_hd,
        )
        ok_br, _ = await _deliver_from_bridge(
            chat_id, bridge_cached["items"], footer_br, kb, message_id
        )
        if ok_br:
            await redis_pool.bump_stat("cache_hits", 1)
            return

    # ۳) استخراج و دانلود زنده با کارت پیشرفت گرافیکی + دکمه لغو عملیات
    await _tg_chat_action(chat_id, "upload_video")
    job = job_registry.create(quality_label="کیفیت بالا" if is_hd else "")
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
            raw_url, quality=quality, job_id=job.job_id
        )
        if not result.ok or not result.slides:
            await _stop_progress_ui()
            if not _is_admin(user_id):
                await redis_pool.refund_quota(user_id, action="dl")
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
        footer = _brand_footer(quality_height=result.current_height, is_hd=is_hd)
        kb = build_post_keyboard(
            url_hash=result.url_hash,
            has_caption=bool(result.caption),
            music_button_mode=resolve_music_button_mode(result),
            has_higher_quality=result.has_higher_quality,
            hd_target_height=result.hd_target_height,
            is_hd=is_hd,
        )

        valid_slides = [s for s in result.slides if not s.too_large]
        if not valid_slides:
            await _stop_progress_ui()
            if not _is_admin(user_id):
                await redis_pool.refund_quota(user_id, action="dl")
            await _tg_edit_text(
                chat_id,
                status_id,
                "❌ حجم فایل بیش از سقف مجاز تلگرام (۵۰ مگابایت) است.",
                reply_markup={"inline_keyboard": []},
            )
            return

        # ۳-الف) پست تک‌رسانه‌ای
        if len(valid_slides) == 1:
            s0 = valid_slides[0]
            sent_ok = False
            saved_fid = ""
            last_err = ""
            q_lbl = f"{s0.quality_height}p" if s0.quality_height > 0 else (
                f"{result.current_height}p" if result.current_height > 0 else ""
            )

            if s0.telegram_direct_safe and not s0.needs_bridge and s0.direct_url:
                job_registry.update(job.job_id, stage="uploading", percent=65.0, quality_label=q_lbl or None)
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
                    quality=quality,
                    job_id=job.job_id,
                )
                if s0.too_large:
                    await _stop_progress_ui()
                    if not _is_admin(user_id):
                        await redis_pool.refund_quota(user_id, action="dl")
                    await _tg_edit_text(
                        chat_id,
                        status_id,
                        "❌ حجم فایل بیش از سقف مجاز ۵۰ مگابایت تلگرام است.",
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
                                quality=quality,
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
                if not _is_admin(user_id):
                    await redis_pool.refund_quota(user_id, action="dl")
                await _tg_edit_text(
                    chat_id,
                    status_id,
                    f"❌ ارسال فایل ناموفق بود: {last_err or 'خطای موقت'}",
                    reply_markup={"inline_keyboard": []},
                )
            return

        # ۳-ب) پست چنداسلایدی (Slideshow)
        slide_items: List[Dict[str, str]] = []
        bridge_items: List[Dict[str, Any]] = []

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
                    quality=quality,
                    job_id=job.job_id,
                )
                if not rec:
                    continue
                used_bridge = False
                if sl.needs_bridge and BRIDGE_CHANNEL_ID:
                    br = await _upload_slide_to_bridge(
                        sl,
                        result.canonical_url,
                        result.platform,
                        quality=quality,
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
                    quality=quality,
                    job_id=job.job_id,
                )
                if rec and rec.signed_url:
                    retry_items.append({"media_type": sl.media_type, "value": rec.signed_url})
            if retry_items:
                ok_sl, fids_sl, err_sl = await _deliver_slideshow(
                    chat_id, retry_items, footer, kb, message_id
                )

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
            if not _is_admin(user_id):
                await redis_pool.refund_quota(user_id, action="dl")
            await _tg_edit_text(
                chat_id,
                status_id,
                f"❌ ارسال پست اسلایدی ناموفق بود: {err_sl or 'خطای موقت تلگرام'}",
                reply_markup={"inline_keyboard": []},
            )

    except DownloadCancelledError:
        await _stop_progress_ui()
        if not _is_admin(user_id):
            await redis_pool.refund_quota(user_id, action="dl")
        await _tg_edit_text(
            chat_id,
            status_id,
            "🚫 عملیات دانلود توسط شما لغو شد.",
            reply_markup={"inline_keyboard": []},
        )
    except Exception as exc:
        await _stop_progress_ui()
        job_registry.finish(job.job_id, "error")
        log.exception("Error in _handle_user_social_link: %s", exc)
        if not _is_admin(user_id):
            await redis_pool.refund_quota(user_id, action="dl")
        await _tg_edit_text(
            chat_id,
            status_id,
            "❌ خطای غیرمنتظره در پردازش لینک رخ داد؛ لطفاً دوباره تلاش کنید.",
            reply_markup={"inline_keyboard": []},
        )


# =========================================================
# ۸. هندلر دستورات ادمین، پیام‌ها و دکمه‌های شیشه‌ای تلگرام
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
            if cb.startswith(("cap:", "rec:", "hd:")):
                return cb.split(":", 1)[1].strip()
    return ""


async def _handle_admin_command(
    chat_id: int, message_id: int, text: str, reply_msg: Optional[Dict[str, Any]]
) -> bool:
    parts = text.strip().split(maxsplit=1)
    cmd = parts[0].split("@", 1)[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""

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
                "فرمت صحیح:\n<code>/clearcache https://instagram.com/...</code>",
                reply_to_id=message_id,
                parse_mode="HTML",
            )
            return True

        canonical = normalize_social_url(target)
        h = compute_url_hash(canonical)
        keys = [
            f"octa:soc:dl:{h}",
            f"octa:soc:dl:{h}:hd",
            f"octa:soc:main:{h}",
            f"octa:soc:main:{h}:hd",
            f"octa:socmeta:{h}",
            f"octa:bridge:{h}",
            f"octa:bridge:{h}:hd",
            f"octa:cb:{h}",
        ]
        deleted = 0
        for k in keys:
            try:
                if await redis_pool.delete_key(k):
                    deleted += 1
            except Exception:
                pass
        await _tg_send_text(
            chat_id,
            f"🧹 کش لینک (استاندارد + HD) پاک شد.\n🔗 <code>{html.escape(canonical)}</code>\n🆔 Hash: <code>{h}</code>\n🗑 کلیدهای حذف‌شده: <code>{deleted}</code>",
            reply_to_id=message_id,
            parse_mode="HTML",
        )
        return True

    if cmd in ("/debug", "/status"):
        uptime_min = int((time.time() - START_TIME) // 60)
        t_stats = temp_store.stats()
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
            f"📊 آمار کل: <code>{html.escape(json.dumps(stats, ensure_ascii=False))}</code>",
            f"🗄 وضعیت Redis: <code>{html.escape(json.dumps(r_report, ensure_ascii=False)[:1200])}</code>",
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

    if cmd == "/broadcast":
        msg_text = arg or ((reply_msg or {}).get("text") or "").strip()
        if not msg_text:
            await _tg_send_text(
                chat_id,
                "متن پیام را بعد از /broadcast بنویسید یا روی یک پیام ریپلای کنید.",
                reply_to_id=message_id,
            )
            return True
        user_ids = await _maybe_await(redis_pool.get_all_user_ids()) or []
        sent, failed = 0, 0
        for uid in user_ids:
            try:
                ok_id = await _tg_send_text(int(uid), msg_text)
                if ok_id:
                    sent += 1
                else:
                    failed += 1
                await asyncio.sleep(0.05)
            except Exception:
                failed += 1
        await _tg_send_text(
            chat_id,
            f"📢 ارسال همگانی تمام شد.\n✅ موفق: <code>{sent}</code> | ❌ ناموفق: <code>{failed}</code>",
            reply_to_id=message_id,
            parse_mode="HTML",
        )
        return True

    return False


async def _process_callback_query(cq: Dict[str, Any]) -> None:
    cq_id = str(cq.get("id") or "")
    data = str(cq.get("data") or "")
    from_user = cq.get("from") or {}
    user_id = int(from_user.get("id") or 0)
    msg = cq.get("message") or {}
    chat_id = int((msg.get("chat") or {}).get("id") or 0)
    reply_to_id = int(msg.get("message_id") or 0) or None

    if not chat_id or not data:
        await tg_api("answerCallbackQuery", {"callback_query_id": cq_id})
        return

    # ۱) دکمه لغو عملیات دانلود/آپلود
    if data.startswith("cancel:"):
        job_id = data.split(":", 1)[1].strip()
        job_registry.cancel(job_id)
        await tg_api(
            "answerCallbackQuery",
            {"callback_query_id": cq_id, "text": "در حال لغو عملیات..."},
        )
        await _tg_edit_text(
            chat_id,
            reply_to_id,
            "🚫 عملیات دانلود لغو شد.",
            reply_markup={"inline_keyboard": []},
        )
        return

    # ۲) دکمه دریافت کپشن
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

    # ۳) دکمه دریافت با کیفیت بالاتر (1080p ← 720p)
    if data.startswith("hd:"):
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
            {"callback_query_id": cq_id, "text": "در حال آماده‌سازی نسخه باکیفیت..."},
        )
        await _handle_user_social_link(
            chat_id=chat_id,
            user_id=user_id,
            message_id=reply_to_id,
            raw_url=target_url,
            want_music_directly=False,
            quality="hd",
        )
        return

    # ۴) دکمه تشخیص/دانلود موزیک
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
        chat_type = str(chat.get("type") or "")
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

        if text.startswith("/") and _is_admin(user_id):
            if await _handle_admin_command(chat_id, message_id, text, reply_msg):
                return

        if text.split()[0].split("@")[0].lower() == "/start":
            welcome = (
                f"👋 سلام! به <b>{html.escape(BOT_USERNAME)}</b> خوش آمدید.\n\n"
                "🔗 کافیست لینک پست، ریلز یا ویدیو از <b>اینستاگرام، یوتیوب، تیک‌تاک، X (توییتر)، پینترست، آپارات</b> و سایر شبکه‌ها را بفرستید تا با بهترین کیفیت برایتان دانلود کنم.\n\n"
                "✨ در ویدیوهای چندکیفیتی می‌توانید با دکمه «دریافت با کیفیت بالاتر» نسخه 1080p یا 720p را نیز دریافت کنید.\n"
                "🎵 همچنین هر زمان روی هر ویدیو یا لینکی <b>ریپلای کنید و بنویسید «آهنگ»</b>، موزیک آن را برایتان پیدا می‌کنم.\n\n"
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
    quality: str = "standard"  # "standard" | "hd"
    job_id: str = ""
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


def _verify_worker_secret(secret_header: Optional[str]) -> None:
    if not WORKER_API_SECRET:
        raise HTTPException(status_code=503, detail="WORKER_API_SECRET is not configured")
    if not secret_header or not hmac.compare_digest(secret_header.strip(), WORKER_API_SECRET):
        raise HTTPException(status_code=401, detail="Invalid X-Worker-Secret")


# =========================================================
# ۱۰. چرخه حیات FastAPI و پاکسازی دوره‌ای فایل‌های موقت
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
    return {
        "ok": True,
        "uptime_sec": int(time.time() - START_TIME),
        "temp_store": temp_store.stats(),
        "redis": r_report,
        "config": {
            "bridge_channel_enabled": bool(BRIDGE_CHANNEL_ID),
            "public_base_url": PUBLIC_BASE_URL,
            "max_slides": MAX_SLIDES_PER_POST,
        },
    }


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
    _verify_worker_secret(x_worker_secret)

    quality = "hd" if (req.quality or "").lower() == "hd" else "standard"
    is_hd = quality == "hd"
    canonical = normalize_social_url(req.url)
    url_hash = compute_url_hash(canonical)
    cache_hash = _cache_key_for_quality(url_hash, quality)
    force_set = set(req.force_download_indices or [])
    job_id = (req.job_id or "").strip()

    if job_id:
        job_registry.create(job_id=job_id, quality_label="کیفیت بالا" if is_hd else "")

    try:
        if job_id and job_registry.is_cancelled(job_id):
            raise DownloadCancelledError("CANCELLED_BY_USER")

        # ۱) بررسی کش اختصاصی bot_tag در Redis (مجزا برای standard و hd)
        if not force_set:
            cached_media = await redis_pool.get_social_media_cache(cache_hash, bot_tag=req.bot_tag)
            meta = await redis_pool.get_social_meta(url_hash) or {}
            enriched_meta = {
                **meta,
                **extract_music_meta_fields(meta),
                **extract_quality_meta_fields(meta, quality=quality),
            }
            if cached_media:
                await redis_pool.save_callback_ref(
                    url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL
                )
                if job_id:
                    job_registry.finish(job_id, "done")
                return {
                    "ok": True,
                    "mode": "redis_cache",
                    "url_hash": url_hash,
                    "cache_hash": cache_hash,
                    "canonical_url": canonical,
                    "quality": quality,
                    "cached_media": cached_media,
                    "meta": enriched_meta,
                }

            # ۲) بررسی کش کانال پل (برای فایل‌های سنگین)
            if req.use_bridge and BRIDGE_CHANNEL_ID:
                bridge_cached = await redis_pool.get_bridge_cache(cache_hash)
                if bridge_cached and bridge_cached.get("items"):
                    await redis_pool.save_callback_ref(
                        url_hash, {"url": canonical}, ttl_seconds=CALLBACK_REF_TTL
                    )
                    if job_id:
                        job_registry.finish(job_id, "done")
                    return {
                        "ok": True,
                        "mode": "bridge_cache",
                        "url_hash": url_hash,
                        "cache_hash": cache_hash,
                        "canonical_url": canonical,
                        "quality": quality,
                        "bridge": bridge_cached,
                        "meta": enriched_meta,
                    }

        # ۳) استخراج زنده
        result: ExtractionResult = await extract_social_media(
            req.url, quality=quality, job_id=job_id
        )
        if not result.ok or not result.slides:
            if job_id:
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

        out_slides: List[Dict[str, Any]] = []
        bridge_items_all: List[Dict[str, Any]] = []

        for sl in result.slides:
            if job_id and job_registry.is_cancelled(job_id):
                raise DownloadCancelledError("CANCELLED_BY_USER")

            sdict = sl.to_public_dict()
            if sl.too_large:
                sdict["delivery"] = "too_large"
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
                quality=quality,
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
                    quality=quality,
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

        if job_id:
            job_registry.update(job_id, stage="uploading", percent=96.0, speed_bps=0.0)

        return {
            "ok": True,
            "mode": "extracted",
            "url_hash": result.url_hash,
            "cache_hash": cache_hash,
            "canonical_url": result.canonical_url,
            "platform": result.platform,
            "source_layer": result.source_layer,
            "caption": result.caption,
            "author": result.author,
            "is_slideshow": result.is_slideshow,
            "quality": quality,
            "slides": out_slides,
            **extract_music_meta_fields(result),
            **extract_quality_meta_fields(result, quality=quality),
        }
    except DownloadCancelledError:
        return {
            "ok": False,
            "cancelled": True,
            "url_hash": url_hash,
            "error": "عملیات دانلود توسط شما لغو شد.",
        }


@app.post("/api/prepare_temp")
async def worker_prepare_temp(
    req: WorkerPrepareTempRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)

    quality = "hd" if (req.quality or "").lower() == "hd" else "standard"
    job_id = (req.job_id or "").strip()

    try:
        result: ExtractionResult = await extract_social_media(
            req.url, quality=quality, job_id=job_id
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
                quality=quality,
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
                    quality=quality,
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
