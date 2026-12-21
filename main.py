"""
هسته اصلی سرویس دانلودر عمومی (Telegram Webhook) + موتور دانلودر (Worker API) روی Railway دوم.
تست
اصلاحات نسخه جدید:
- تطبیق ساختار JSON متد sendRichMessage با استاندارد رسمی Telegram Bot API:
  * InputRichBlockPhoto ← photo به صورت آبجکت InputMediaPhoto
  * InputRichBlockVideo ← video به صورت آبجکت InputMediaVideo
  * InputRichBlockSlideshow ← caption به صورت آبجکت RichBlockCaption ({"text": ...})
- ثبت آخرین خطای احتمالی sendRichMessage در /debug و لاگ Railway برای عیب‌یابی شفاف
- افزودن دستور ادمینی /inspect <لینک> جهت تست زنده و لحظه‌ای تمام ۷ لایه استخراج اینستاگرام داخل تلگرام
- افزودن دستور ادمینی /clearcache <لینک> جهت پاک کردن فوری کش قدیمی یک پست در Redis
"""

from __future__ import annotations

import asyncio
import hmac
import html
import json
import logging
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from config import (
    ADMIN_USER_ID,
    BOT_CACHE_TAG,
    BRAND_NAME,
    BRIDGE_CHANNEL_ID,
    DAILY_DOWNLOAD_LIMIT,
    DAILY_RECOGNIZE_LIMIT,
    DOWNLOADER_BOT_TOKEN,
    DOWNLOADER_BOT_USERNAME,
    MAIN_BOT_USERNAME,
    MAX_SLIDES_PER_POST,
    MAX_UPLOAD_PHOTO_BYTES,
    MAX_UPLOAD_VIDEO_BYTES,
    PUBLIC_BASE_URL,
    TELEGRAM_URL_PHOTO_MAX_BYTES,
    TELEGRAM_URL_VIDEO_MAX_BYTES,
    TEMP_URL_TTL_SECONDS,
    WEBHOOK_SECRET_TOKEN,
    WORKER_API_SECRET,
    get_config_summary,
)
from downloader import (
    ExtractionResult,
    MediaSlide,
    close_downloader,
    download_slide_to_temp,
    extract_social_media,
    extract_social_url,
    inspect_instagram_layers,
    recognize_music_for_social_url,
    temp_store,
)
from music_engine import (
    close_music_engine,
    download_from_recognized_track,
    resolve_and_download_music,
)
from redis_pool import compute_url_hash, normalize_social_url, redis_pool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("octa.main")

START_TIME = time.time()

# ثبت آخرین خطای متد sendRichMessage برای نمایش در دستور /debug
_last_rich_error: str = ""

# الگوهای تشخیص درخواست موزیک روی ریپلای یا کنار لینک
MUSIC_INTENT_RE = re.compile(
    r"(آهنگ|اهنگ|موزیک|موزیك|موسيقى|موسیقی|ترانه|اسمش\s*چیه|اسم\s*آهنگ|اسم\s*اهنگ|"
    r"آهنگشو|اهنگشو|آهنگش|اهنگش|شزم|شازم|shazam|song|music|track)",
    re.IGNORECASE,
)

_background_tasks: Set[asyncio.Task] = set()
_cleanup_task: Optional[asyncio.Task] = None

# کلاینت HTTP اختصاصی برای تماس با Telegram Bot API (صرفاً با DOWNLOADER_BOT_TOKEN)
_tg_http: Optional[httpx.AsyncClient] = None
_tg_loop_id: Optional[int] = None


def _spawn_bg(coro: Any) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)

    def _done(t: asyncio.Task) -> None:
        _background_tasks.discard(t)
        if not t.cancelled():
            exc = t.exception()
            if exc:
                log.exception("Unhandled background task error: %s", exc)

    task.add_done_callback(_done)
    return task


def _get_tg_client() -> httpx.AsyncClient:
    global _tg_http, _tg_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _tg_http is None or _tg_http.is_closed or _tg_loop_id != loop_id:
        _tg_http = httpx.AsyncClient(
            http2=True,
            timeout=httpx.Timeout(60.0, connect=10.0),
            limits=httpx.Limits(max_connections=30, max_keepalive_connections=12),
        )
        _tg_loop_id = loop_id
    return _tg_http


async def _close_tg_client() -> None:
    global _tg_http, _tg_loop_id
    if _tg_http and not _tg_http.is_closed:
        try:
            await _tg_http.aclose()
        except Exception:
            pass
    _tg_http = None
    _tg_loop_id = None


# =========================================================
# ۱. لایه فراخوانی مستقیم Telegram Bot API (صرفاً با توکن ربات دانلودر)
# =========================================================

async def tg_api(
    method: str,
    json_payload: Optional[Dict[str, Any]] = None,
    data: Optional[Dict[str, Any]] = None,
    files: Optional[Dict[str, Any]] = None,
    timeout: float = 55.0,
) -> Dict[str, Any]:
    if not DOWNLOADER_BOT_TOKEN:
        return {"ok": False, "description": "DOWNLOADER_BOT_TOKEN is not configured"}

    url = f"https://api.telegram.org/bot{DOWNLOADER_BOT_TOKEN}/{method}"
    client = _get_tg_client()
    try:
        if files:
            resp = await client.post(url, data=data or {}, files=files, timeout=timeout)
        else:
            resp = await client.post(url, json=json_payload or {}, timeout=timeout)
        try:
            parsed = resp.json()
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            pass
        return {"ok": False, "error_code": resp.status_code, "description": resp.text[:250]}
    except Exception as exc:
        return {"ok": False, "description": f"{type(exc).__name__}: {exc}"}


async def tg_send_message(
    chat_id: int,
    text: str,
    reply_to: Optional[int] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
    parse_mode: str = "HTML",
    disable_preview: bool = True,
) -> Optional[Dict[str, Any]]:
    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "text": text[:4096],
        "disable_web_page_preview": disable_preview,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_to:
        payload["reply_parameters"] = {
            "message_id": reply_to,
            "allow_sending_without_reply": True,
        }
    if reply_markup:
        payload["reply_markup"] = reply_markup

    res = await tg_api("sendMessage", json_payload=payload, timeout=20.0)
    if not res.get("ok") and parse_mode:
        payload.pop("parse_mode", None)
        res = await tg_api("sendMessage", json_payload=payload, timeout=20.0)
    return res.get("result") if res.get("ok") else None


async def tg_edit_message(
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup: Optional[Dict[str, Any]] = None,
    parse_mode: str = "HTML",
) -> bool:
    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text[:4096],
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    res = await tg_api("editMessageText", json_payload=payload, timeout=15.0)
    return bool(res.get("ok"))


async def tg_delete_message(chat_id: int, message_id: int) -> None:
    if not message_id:
        return
    await tg_api(
        "deleteMessage",
        json_payload={"chat_id": chat_id, "message_id": message_id},
        timeout=10.0,
    )


async def tg_chat_action(chat_id: int, action: str = "upload_video") -> None:
    await tg_api(
        "sendChatAction",
        json_payload={"chat_id": chat_id, "action": action},
        timeout=8.0,
    )


async def tg_answer_callback(
    callback_id: str, text: str = "", show_alert: bool = False
) -> None:
    payload: Dict[str, Any] = {"callback_query_id": callback_id}
    if text:
        payload["text"] = text[:190]
        payload["show_alert"] = show_alert
    await tg_api("answerCallbackQuery", json_payload=payload, timeout=10.0)


async def tg_register_webhook() -> Dict[str, Any]:
    if not DOWNLOADER_BOT_TOKEN or not PUBLIC_BASE_URL:
        return {"ok": False, "reason": "DOWNLOADER_BOT_TOKEN or PUBLIC_BASE_URL missing"}

    webhook_url = f"{PUBLIC_BASE_URL}/webhook/telegram"
    res = await tg_api(
        "setWebhook",
        json_payload={
            "url": webhook_url,
            "secret_token": WEBHOOK_SECRET_TOKEN,
            "allowed_updates": ["message", "callback_query"],
            "drop_pending_updates": False,
        },
        timeout=20.0,
    )
    if res.get("ok"):
        log.info("Telegram webhook registered at %s", webhook_url)
    else:
        log.warning("Telegram setWebhook failed: %s", res)
    return res


def _extract_file_id_from_message(msg: Dict[str, Any]) -> Tuple[str, str]:
    if not isinstance(msg, dict):
        return "", ""
    if msg.get("video") and isinstance(msg["video"], dict):
        return "video", str(msg["video"].get("file_id") or "")
    if msg.get("photo") and isinstance(msg["photo"], list) and msg["photo"]:
        return "photo", str(msg["photo"][-1].get("file_id") or "")
    if msg.get("animation") and isinstance(msg["animation"], dict):
        return "video", str(msg["animation"].get("file_id") or "")
    if msg.get("audio") and isinstance(msg["audio"], dict):
        return "audio", str(msg["audio"].get("file_id") or "")
    return "", ""


def _extract_slides_file_ids_from_rich_response(
    msg: Dict[str, Any]
) -> List[Dict[str, str]]:
    """استخراج لیست file_idهای اسلایدها از پاسخ sendRichMessage جهت کش کردن در Redis."""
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


# =========================================================
# ۲. ساخت دکمه‌های شیشه‌ای و کپشن استاندارد ربات دانلودر
# =========================================================

def _build_action_keyboard(
    url_hash: str, has_video: bool, has_caption: bool
) -> Optional[Dict[str, Any]]:
    row: List[Dict[str, str]] = []
    if has_video:
        row.append(
            {"text": "🎵 تشخیص موزیک این محتوا", "callback_data": f"rec:{url_hash}"}
        )
    if has_caption:
        row.append({"text": "📝 دریافت کپشن", "callback_data": f"cap:{url_hash}"})
    if not row:
        return None
    return {"inline_keyboard": [row]}


def _brand_footer() -> str:
    return f"📥 دانلود شده توسط {DOWNLOADER_BOT_USERNAME}"


# =========================================================
# ۳. ارسال رسانه در ربات دانلودر (تکی + اسلایدشو بومی sendRichMessage + Fallback)
# =========================================================

async def _send_single_media_to_user(
    chat_id: int,
    slide: MediaSlide,
    caption: str,
    reply_markup: Optional[Dict[str, Any]],
    reply_to: Optional[int],
    fallback_page_url: str = "",
    platform: str = "social",
    cached_file_id: str = "",
) -> Tuple[bool, str, str]:
    is_photo = slide.media_type == "photo"
    method = "sendPhoto" if is_photo else "sendVideo"
    field_name = "photo" if is_photo else "video"

    direct_value = cached_file_id or (slide.direct_url if slide.telegram_direct_safe else "")
    if direct_value:
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            field_name: direct_value,
            "caption": caption[:1024],
        }
        if not is_photo:
            payload["supports_streaming"] = True
            if slide.width:
                payload["width"] = slide.width
            if slide.height:
                payload["height"] = slide.height
            if slide.duration:
                payload["duration"] = slide.duration
        if reply_to:
            payload["reply_parameters"] = {
                "message_id": reply_to,
                "allow_sending_without_reply": True,
            }
        if reply_markup:
            payload["reply_markup"] = reply_markup

        res = await tg_api(method, json_payload=payload, timeout=45.0)
        if res.get("ok"):
            _, fid = _extract_file_id_from_message(res.get("result") or {})
            return True, fid or cached_file_id, ""
        log.info("Direct URL %s failed (%s); falling back to upload", method, res.get("description"))

    if slide.too_large:
        max_mb = (
            MAX_UPLOAD_PHOTO_BYTES if is_photo else MAX_UPLOAD_VIDEO_BYTES
        ) // (1024 * 1024)
        return False, "", f"حجم فایل بیشتر از سقف مجاز ({max_mb} مگابایت) است."

    rec = await download_slide_to_temp(
        slide, fallback_page_url=fallback_page_url, platform=platform
    )
    if not rec or not rec.path.exists():
        if slide.too_large:
            max_mb = (
                MAX_UPLOAD_PHOTO_BYTES if is_photo else MAX_UPLOAD_VIDEO_BYTES
            ) // (1024 * 1024)
            return False, "", f"حجم فایل بیشتر از سقف مجاز ({max_mb} مگابایت) است."
        return False, "", "دانلود فایل از سرور مبدا ناموفق بود."

    try:
        form_data: Dict[str, Any] = {
            "chat_id": str(chat_id),
            "caption": caption[:1024],
        }
        if not is_photo:
            form_data["supports_streaming"] = "true"
            if slide.width:
                form_data["width"] = str(slide.width)
            if slide.height:
                form_data["height"] = str(slide.height)
            if slide.duration:
                form_data["duration"] = str(slide.duration)
        if reply_to:
            form_data["reply_parameters"] = json.dumps(
                {"message_id": reply_to, "allow_sending_without_reply": True}
            )
        if reply_markup:
            form_data["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)

        with open(rec.path, "rb") as fp:
            files = {field_name: (rec.filename, fp, rec.mime_type)}
            res = await tg_api(method, data=form_data, files=files, timeout=120.0)

        if res.get("ok"):
            _, fid = _extract_file_id_from_message(res.get("result") or {})
            return True, fid, ""
        return False, "", str(res.get("description") or "خطا در آپلود به تلگرام")
    finally:
        temp_store.delete_file(rec.file_id)


async def _send_slideshow_rich_message(
    chat_id: int,
    items: List[Dict[str, Any]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]],
    reply_to: Optional[int],
) -> Tuple[bool, List[Dict[str, str]], str]:
    """
    ارسال پست اسلایدی بومی تلگرام با ساختار رسمی Telegram Bot API برای sendRichMessage:
    - InputRichBlockPhoto: {"type": "photo", "photo": {"type": "photo", "media": "..."}}
    - InputRichBlockVideo: {"type": "video", "video": {"type": "video", "media": "...", "supports_streaming": true}}
    - InputRichBlockSlideshow: {"type": "slideshow", "blocks": [...], "caption": {"text": "..."}}
    """
    global _last_rich_error
    blocks: List[Dict[str, Any]] = []
    open_handles: List[Any] = []
    multipart_files: Dict[str, Any] = {}

    try:
        for idx, item in enumerate(items[:MAX_SLIDES_PER_POST]):
            mtype = item["media_type"]
            local_path: Optional[Path] = item.get("local_path")

            if local_path and local_path.exists():
                attach_key = f"slide_{idx}"
                fh = open(local_path, "rb")
                open_handles.append(fh)
                multipart_files[attach_key] = (
                    item.get("filename") or f"{attach_key}.bin",
                    fh,
                    item.get("mime") or "application/octet-stream",
                )
                media_ref = f"attach://{attach_key}"
            else:
                media_ref = str(item.get("value") or "")
                if not media_ref:
                    continue

            if mtype == "photo":
                blocks.append(
                    {
                        "type": "photo",
                        "photo": {
                            "type": "photo",
                            "media": media_ref,
                        },
                    }
                )
            else:
                blocks.append(
                    {
                        "type": "video",
                        "video": {
                            "type": "video",
                            "media": media_ref,
                            "supports_streaming": True,
                        },
                    }
                )

        if len(blocks) < 2:
            return False, [], "NOT_ENOUGH_SLIDES"

        slideshow_block: Dict[str, Any] = {
            "type": "slideshow",
            "blocks": blocks,
        }
        if caption:
            slideshow_block["caption"] = {"text": caption[:1024]}

        rich_message_obj: Dict[str, Any] = {
            "is_rtl": True,
            "blocks": [slideshow_block],
        }

        if multipart_files:
            form_data: Dict[str, Any] = {
                "chat_id": str(chat_id),
                "rich_message": json.dumps(rich_message_obj, ensure_ascii=False),
            }
            if reply_to:
                form_data["reply_parameters"] = json.dumps(
                    {"message_id": reply_to, "allow_sending_without_reply": True}
                )
            if reply_markup:
                form_data["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
            res = await tg_api(
                "sendRichMessage", data=form_data, files=multipart_files, timeout=140.0
            )
        else:
            payload: Dict[str, Any] = {
                "chat_id": chat_id,
                "rich_message": rich_message_obj,
            }
            if reply_to:
                payload["reply_parameters"] = {
                    "message_id": reply_to,
                    "allow_sending_without_reply": True,
                }
            if reply_markup:
                payload["reply_markup"] = reply_markup
            res = await tg_api("sendRichMessage", json_payload=payload, timeout=75.0)

        if res.get("ok"):
            _last_rich_error = ""
            fids = _extract_slides_file_ids_from_rich_response(res.get("result") or {})
            return True, fids, ""

        err_desc = str(res.get("description") or "sendRichMessage rejected")
        _last_rich_error = f"{res.get('error_code', '')} {err_desc}".strip()[:220]
        log.warning("sendRichMessage rejected: %s", _last_rich_error)
        return False, [], err_desc
    finally:
        for fh in open_handles:
            try:
                fh.close()
            except Exception:
                pass


async def _send_media_group_fallback(
    chat_id: int,
    items: List[Dict[str, Any]],
    caption: str,
    reply_markup: Optional[Dict[str, Any]],
    reply_to: Optional[int],
) -> Tuple[bool, List[Dict[str, str]], str]:
    """
    لایه پشتیبان خودکار برای پست‌های اسلایدی در صورتی که sendRichMessage خطا بدهد:
    ارسال در دسته‌های حداکثر ۱۰تایی با sendMediaGroup + پیام دکمه‌های شیشه‌ای زیر آلبوم.
    """
    collected_fids: List[Dict[str, str]] = []
    any_sent = False
    last_err = ""

    for chunk_start in range(0, len(items), 10):
        chunk = items[chunk_start : chunk_start + 10]
        if len(chunk) == 1:
            single = chunk[0]
            mtype = single["media_type"]
            method = "sendPhoto" if mtype == "photo" else "sendVideo"
            field = "photo" if mtype == "photo" else "video"
            lp: Optional[Path] = single.get("local_path")
            if lp and lp.exists():
                with open(lp, "rb") as fp:
                    res = await tg_api(
                        method,
                        data={"chat_id": str(chat_id), "caption": caption if chunk_start == 0 else ""},
                        files={
                            field: (
                                single.get("filename") or "media.bin",
                                fp,
                                single.get("mime") or "application/octet-stream",
                            )
                        },
                        timeout=120.0,
                    )
            else:
                res = await tg_api(
                    method,
                    json_payload={
                        "chat_id": chat_id,
                        field: single.get("value"),
                        "caption": caption if chunk_start == 0 else "",
                    },
                    timeout=50.0,
                )
            if res.get("ok"):
                any_sent = True
                mt, fid = _extract_file_id_from_message(res.get("result") or {})
                if fid:
                    collected_fids.append({"media_type": mt or mtype, "file_id": fid})
            continue

        media_list: List[Dict[str, Any]] = []
        multipart_files: Dict[str, Any] = {}
        open_handles: List[Any] = []

        try:
            for i, item in enumerate(chunk):
                mtype = item["media_type"]
                lp = item.get("local_path")
                if lp and lp.exists():
                    akey = f"mg_{i}"
                    fh = open(lp, "rb")
                    open_handles.append(fh)
                    multipart_files[akey] = (
                        item.get("filename") or f"{akey}.bin",
                        fh,
                        item.get("mime") or "application/octet-stream",
                    )
                    m_ref = f"attach://{akey}"
                else:
                    m_ref = str(item.get("value") or "")
                    if not m_ref:
                        continue

                entry: Dict[str, Any] = {"type": mtype, "media": m_ref}
                if mtype == "video":
                    entry["supports_streaming"] = True
                if chunk_start == 0 and i == 0 and caption:
                    entry["caption"] = caption[:1024]
                media_list.append(entry)

            if len(media_list) < 2:
                continue

            if multipart_files:
                form_data: Dict[str, Any] = {
                    "chat_id": str(chat_id),
                    "media": json.dumps(media_list, ensure_ascii=False),
                }
                if chunk_start == 0 and reply_to:
                    form_data["reply_parameters"] = json.dumps(
                        {"message_id": reply_to, "allow_sending_without_reply": True}
                    )
                res = await tg_api(
                    "sendMediaGroup", data=form_data, files=multipart_files, timeout=140.0
                )
            else:
                payload: Dict[str, Any] = {"chat_id": chat_id, "media": media_list}
                if chunk_start == 0 and reply_to:
                    payload["reply_parameters"] = {
                        "message_id": reply_to,
                        "allow_sending_without_reply": True,
                    }
                res = await tg_api("sendMediaGroup", json_payload=payload, timeout=75.0)

            if res.get("ok") and isinstance(res.get("result"), list):
                any_sent = True
                for m in res["result"]:
                    mt, fid = _extract_file_id_from_message(m)
                    if fid:
                        collected_fids.append({"media_type": mt, "file_id": fid})
            else:
                last_err = str(res.get("description") or "sendMediaGroup failed")
        finally:
            for fh in open_handles:
                try:
                    fh.close()
                except Exception:
                    pass

    if any_sent and reply_markup:
        await tg_send_message(
            chat_id=chat_id,
            text="⬇️ گزینه‌های این پست:",
            reply_markup=reply_markup,
            parse_mode="",
        )

    return any_sent, collected_fids, last_err


async def _deliver_slideshow_to_user(
    chat_id: int,
    extracted: ExtractionResult,
    reply_markup: Optional[Dict[str, Any]],
    reply_to: Optional[int],
    cached_slides: Optional[List[Dict[str, str]]] = None,
) -> Tuple[bool, List[Dict[str, str]], str]:
    caption = _brand_footer()
    temp_ids_to_clean: List[str] = []

    try:
        # حالت ۱: ارسال فوری از کش Redis (ترافیک صفر)
        if cached_slides and len(cached_slides) >= 2:
            cached_items = [
                {
                    "media_type": s.get("media_type", "photo"),
                    "value": s.get("file_id", ""),
                    "local_path": None,
                }
                for s in cached_slides
                if s.get("file_id")
            ]
            ok, fids, err = await _send_slideshow_rich_message(
                chat_id, cached_items, caption, reply_markup, reply_to
            )
            if ok:
                return True, (fids or cached_slides), ""
            ok2, fids2, err2 = await _send_media_group_fallback(
                chat_id, cached_items, caption, reply_markup, reply_to
            )
            if ok2:
                return True, (fids2 or cached_slides), ""
            log.info("Cached slideshow send failed (%s / %s); re-extracting", err, err2)

        valid_slides = [s for s in extracted.slides if not s.too_large]
        if not valid_slides:
            return False, [], "حجم فایل‌های این پست بیش از سقف مجاز تلگرام است."

        prepared_items: List[Dict[str, Any]] = []
        total_upload_bytes = 0
        max_total_multipart = 46 * 1024 * 1024

        for slide in valid_slides:
            if slide.telegram_direct_safe and not slide.needs_bridge:
                prepared_items.append(
                    {
                        "slide": slide,
                        "media_type": slide.media_type,
                        "value": slide.direct_url,
                        "local_path": None,
                    }
                )
            else:
                rec = await download_slide_to_temp(
                    slide, fallback_page_url=extracted.canonical_url, platform=extracted.platform
                )
                if rec and rec.path.exists():
                    if total_upload_bytes + rec.size_bytes <= max_total_multipart:
                        total_upload_bytes += rec.size_bytes
                        temp_ids_to_clean.append(rec.file_id)
                        prepared_items.append(
                            {
                                "slide": slide,
                                "media_type": slide.media_type,
                                "value": "",
                                "local_path": rec.path,
                                "mime": rec.mime_type,
                                "filename": rec.filename,
                            }
                        )
                    else:
                        temp_store.delete_file(rec.file_id)

        if len(prepared_items) == 1:
            only_slide: MediaSlide = prepared_items[0]["slide"]
            ok_s, fid_s, err_s = await _send_single_media_to_user(
                chat_id=chat_id,
                slide=only_slide,
                caption=caption,
                reply_markup=reply_markup,
                reply_to=reply_to,
                fallback_page_url=extracted.canonical_url,
                platform=extracted.platform,
            )
            return ok_s, ([{"media_type": only_slide.media_type, "file_id": fid_s}] if fid_s else []), err_s

        # تلاش ۱: ارسال اسلایدر بومی تلگرام با sendRichMessage
        ok, fids, err = await _send_slideshow_rich_message(
            chat_id, prepared_items, caption, reply_markup, reply_to
        )
        if ok:
            return True, fids, ""

        # اگر خطا از نوع دانلود نشدن HTTP URL توسط تلگرام بود، اسلایدها دانلود شده و دوباره با sendRichMessage تست می‌شوند
        err_low = err.lower()
        url_fetch_error = any(
            k in err_low for k in ("http", "url", "webpage", "failed to get", "wrong file")
        )
        if url_fetch_error and any(p["local_path"] is None for p in prepared_items):
            for item in prepared_items:
                if item["local_path"] is not None:
                    continue
                rec = await download_slide_to_temp(
                    item["slide"],
                    fallback_page_url=extracted.canonical_url,
                    platform=extracted.platform,
                )
                if rec and rec.path.exists() and (total_upload_bytes + rec.size_bytes <= max_total_multipart):
                    total_upload_bytes += rec.size_bytes
                    temp_ids_to_clean.append(rec.file_id)
                    item["local_path"] = rec.path
                    item["mime"] = rec.mime_type
                    item["filename"] = rec.filename

            ok_retry, fids_retry, err_retry = await _send_slideshow_rich_message(
                chat_id, prepared_items, caption, reply_markup, reply_to
            )
            if ok_retry:
                return True, fids_retry, ""
            err = err_retry

        # تلاش ۲ (Fallback قطعی): ارسال با sendMediaGroup + دکمه‌های شیشه‌ای زیر آلبوم
        ok_mg, fids_mg, err_mg = await _send_media_group_fallback(
            chat_id, prepared_items, caption, reply_markup, reply_to
        )
        if ok_mg:
            return True, fids_mg, ""

        # اگر sendMediaGroup هم با URL خطا داد، دانلود محلی انجام شده و با فایل‌های لوکال sendMediaGroup زده می‌شود
        if any(p["local_path"] is None for p in prepared_items):
            for item in prepared_items:
                if item["local_path"] is not None:
                    continue
                rec = await download_slide_to_temp(
                    item["slide"],
                    fallback_page_url=extracted.canonical_url,
                    platform=extracted.platform,
                )
                if rec and rec.path.exists() and (total_upload_bytes + rec.size_bytes <= max_total_multipart):
                    total_upload_bytes += rec.size_bytes
                    temp_ids_to_clean.append(rec.file_id)
                    item["local_path"] = rec.path
                    item["mime"] = rec.mime_type
                    item["filename"] = rec.filename

            ok_mg2, fids_mg2, err_mg2 = await _send_media_group_fallback(
                chat_id, prepared_items, caption, reply_markup, reply_to
            )
            if ok_mg2:
                return True, fids_mg2, ""
            return False, [], err_mg2 or err_mg or err

        return False, [], err_mg or err
    finally:
        for fid in temp_ids_to_clean:
            temp_store.delete_file(fid)


# =========================================================
# ۴. آپلود فایل سنگین (>20MB ویدیو / >5MB عکس) در کانال خصوصی پل
# =========================================================

async def _upload_slide_to_bridge_channel(
    slide: MediaSlide,
    url_hash: str,
    fallback_page_url: str = "",
    platform: str = "social",
) -> Optional[Dict[str, Any]]:
    if not BRIDGE_CHANNEL_ID or not DOWNLOADER_BOT_TOKEN:
        return None
    if slide.too_large:
        return None

    local_path: Optional[Path] = Path(slide.local_path) if slide.local_path else None
    temp_fid_created = ""

    if not local_path or not local_path.exists():
        rec = await download_slide_to_temp(
            slide, fallback_page_url=fallback_page_url, platform=platform
        )
        if not rec or not rec.path.exists():
            return None
        local_path = rec.path
        temp_fid_created = rec.file_id
        mime_type = rec.mime_type
        filename = rec.filename
    else:
        rec_existing = temp_store.get_record(slide.temp_file_id)
        mime_type = rec_existing.mime_type if rec_existing else "application/octet-stream"
        filename = rec_existing.filename if rec_existing else local_path.name

    is_photo = slide.media_type == "photo"
    method = "sendPhoto" if is_photo else "sendVideo"
    field_name = "photo" if is_photo else "video"

    try:
        form_data: Dict[str, Any] = {
            "chat_id": str(BRIDGE_CHANNEL_ID),
            "caption": f"#bridge #{url_hash} #{platform}",
        }
        if not is_photo:
            form_data["supports_streaming"] = "true"
            if slide.width:
                form_data["width"] = str(slide.width)
            if slide.height:
                form_data["height"] = str(slide.height)
            if slide.duration:
                form_data["duration"] = str(slide.duration)

        with open(local_path, "rb") as fp:
            res = await tg_api(
                method,
                data=form_data,
                files={field_name: (filename, fp, mime_type)},
                timeout=150.0,
            )

        if res.get("ok") and isinstance(res.get("result"), dict):
            msg = res["result"]
            _, fid = _extract_file_id_from_message(msg)
            return {
                "index": slide.index,
                "media_type": slide.media_type,
                "channel_id": BRIDGE_CHANNEL_ID,
                "message_id": int(msg["message_id"]),
                "dl_file_id": fid,
                "size_bytes": slide.size_bytes,
            }
        log.warning("Bridge upload failed for %s: %s", url_hash, res.get("description"))
        return None
    finally:
        if temp_fid_created:
            temp_store.delete_file(temp_fid_created)
        elif slide.temp_file_id:
            temp_store.delete_file(slide.temp_file_id)
            slide.temp_file_id = ""
            slide.temp_url = ""
            slide.local_path = ""


# =========================================================
# ۵. پردازشگر پیام‌ها، دستورات ادمین و دکمه‌های ربات دانلودر عمومی
# =========================================================

async def _handle_public_download(
    chat_id: int,
    user_id: int,
    message_id: int,
    raw_url: str,
    want_music_directly: bool = False,
) -> None:
    canonical = normalize_social_url(raw_url)
    url_hash = compute_url_hash(canonical)

    if want_music_directly:
        await _handle_public_recognize_flow(
            chat_id=chat_id,
            user_id=user_id,
            reply_to=message_id,
            raw_url=canonical,
            url_hash=url_hash,
        )
        return

    allowed, _, limit = await redis_pool.check_and_consume_quota(user_id, action="dl")
    if not allowed:
        await tg_send_message(
            chat_id=chat_id,
            text=(
                f"⏳ سهمیه روزانه دانلود شما ({limit} مورد در روز) به پایان رسیده است.\n"
                f"سهمیه راس ساعت ۰۰:۰۰ به وقت تهران دوباره شارژ می‌شود."
            ),
            reply_to=message_id,
        )
        return

    await tg_chat_action(chat_id, "upload_video")

    # لایه ۰: بررسی کش file_id اختصاصی ربات دانلودر در استخر چنداکانتی Redis
    cached_media = await redis_pool.get_social_media_cache(url_hash, bot_tag=BOT_CACHE_TAG)
    meta = await redis_pool.get_social_meta(url_hash) or {}

    if cached_media:
        has_cap = bool(meta.get("caption"))
        has_vid = bool(meta.get("has_video", True))
        kb = _build_action_keyboard(url_hash, has_video=has_vid, has_caption=has_cap)

        if cached_media.get("is_slideshow") and cached_media.get("slides"):
            dummy_ext = ExtractionResult(
                ok=True,
                url=raw_url,
                canonical_url=canonical,
                url_hash=url_hash,
                platform=str(meta.get("platform") or "social"),
                is_slideshow=True,
                has_video=has_vid,
            )
            ok, _, _ = await _deliver_slideshow_to_user(
                chat_id=chat_id,
                extracted=dummy_ext,
                reply_markup=kb,
                reply_to=message_id,
                cached_slides=cached_media["slides"],
            )
            if ok:
                await redis_pool.bump_stat("dl_cache_hit")
                return
        elif cached_media.get("file_id"):
            single_slide = MediaSlide(
                index=0,
                media_type=str(cached_media.get("media_type") or "video"),
                direct_url="",
            )
            ok, _, _ = await _send_single_media_to_user(
                chat_id=chat_id,
                slide=single_slide,
                caption=_brand_footer(),
                reply_markup=kb,
                reply_to=message_id,
                cached_file_id=str(cached_media["file_id"]),
            )
            if ok:
                await redis_pool.bump_stat("dl_cache_hit")
                return

    status_msg = await tg_send_message(
        chat_id=chat_id,
        text="⏳ در حال بررسی و دریافت محتوا...",
        reply_to=message_id,
        parse_mode="",
    )
    status_mid = int(status_msg["message_id"]) if status_msg else 0

    try:
        extracted = await extract_social_media(canonical)
        if not extracted.ok or not extracted.slides:
            await redis_pool.refund_quota(user_id, action="dl")
            err_txt = f"❌ {extracted.error or 'دریافت محتوا از این لینک ناموفق بود.'}"
            if status_mid:
                await tg_edit_message(chat_id, status_mid, err_txt, parse_mode="")
            else:
                await tg_send_message(chat_id, err_txt, reply_to=message_id, parse_mode="")
            return

        await redis_pool.save_callback_ref(
            url_hash,
            {
                "url": extracted.canonical_url,
                "url_hash": url_hash,
                "platform": extracted.platform,
            },
        )

        kb = _build_action_keyboard(
            url_hash=url_hash,
            has_video=extracted.has_video,
            has_caption=bool(extracted.caption),
        )

        if extracted.is_slideshow:
            ok, sent_fids, err = await _deliver_slideshow_to_user(
                chat_id=chat_id,
                extracted=extracted,
                reply_markup=kb,
                reply_to=message_id,
            )
            if ok:
                await tg_delete_message(chat_id, status_mid)
                await redis_pool.bump_stat("dl_ok_slideshow")
                if sent_fids:
                    await redis_pool.save_social_media_cache(
                        url_hash,
                        {"is_slideshow": True, "slides": sent_fids},
                        bot_tag=BOT_CACHE_TAG,
                    )
                return
        else:
            slide0 = extracted.slides[0]
            ok, fid, err = await _send_single_media_to_user(
                chat_id=chat_id,
                slide=slide0,
                caption=_brand_footer(),
                reply_markup=kb,
                reply_to=message_id,
                fallback_page_url=extracted.canonical_url,
                platform=extracted.platform,
            )
            if ok:
                await tg_delete_message(chat_id, status_mid)
                await redis_pool.bump_stat("dl_ok_single")
                if fid:
                    await redis_pool.save_social_media_cache(
                        url_hash,
                        {
                            "is_slideshow": False,
                            "media_type": slide0.media_type,
                            "file_id": fid,
                        },
                        bot_tag=BOT_CACHE_TAG,
                    )
                return

        await redis_pool.refund_quota(user_id, action="dl")
        await redis_pool.bump_stat("dl_failed")
        fail_text = f"❌ خطا در ارسال فایل: {err or 'مشکل موقت در ارتباط با تلگرام یا سرور مبدا.'}"
        if status_mid:
            await tg_edit_message(chat_id, status_mid, fail_text, parse_mode="")
        else:
            await tg_send_message(chat_id, fail_text, reply_to=message_id, parse_mode="")

    except Exception as exc:
        log.exception("Public download error for %s: %s", raw_url, exc)
        await redis_pool.refund_quota(user_id, action="dl")
        if status_mid:
            await tg_edit_message(
                chat_id, status_mid, "❌ خطای غیرمنتظره‌ای هنگام پردازش لینک رخ داد.", parse_mode=""
            )


async def _handle_public_recognize_flow(
    chat_id: int,
    user_id: int,
    reply_to: Optional[int],
    raw_url: str,
    url_hash: str,
) -> None:
    allowed, _, limit = await redis_pool.check_and_consume_quota(user_id, action="rec")
    if not allowed:
        await tg_send_message(
            chat_id=chat_id,
            text=f"⏳ سهمیه روزانه تشخیص موزیک شما ({limit} مورد در روز) به پایان رسیده است.",
            reply_to=reply_to,
        )
        return

    status_msg = await tg_send_message(
        chat_id=chat_id,
        text="🎵 در حال تحلیل صدا و شناسایی موزیک...",
        reply_to=reply_to,
        parse_mode="",
    )
    status_mid = int(status_msg["message_id"]) if status_msg else 0

    try:
        await tg_chat_action(chat_id, "upload_audio")
        recognized = await recognize_music_for_social_url(raw_url)
        if not recognized.ok:
            await redis_pool.refund_quota(user_id, action="rec")
            msg = f"❌ {recognized.error or 'موزیک مشخصی شناسایی نشد.'}"
            if status_mid:
                await tg_edit_message(chat_id, status_mid, msg, parse_mode="")
            return

        display = recognized.display_name()
        if status_mid:
            await tg_edit_message(
                chat_id,
                status_mid,
                f"🔎 موزیک شناسایی شد: {display}\n⏳ در حال دریافت فایل کامل MP3...",
                parse_mode="",
            )

        music_res = await download_from_recognized_track(
            recognized=recognized,
            bot_tag=BOT_CACHE_TAG,
            brand_tag=DOWNLOADER_BOT_USERNAME,
        )
        if not music_res.ok:
            await redis_pool.refund_quota(user_id, action="rec")
            txt = f"🎵 نام آهنگ شناسایی‌شده:\n<b>{html.escape(display)}</b>\n\n⚠️ فایل کامل این آهنگ در منابع پیدا نشد."
            if status_mid:
                await tg_edit_message(chat_id, status_mid, txt, parse_mode="HTML")
            return

        caption_audio = f"🎵 <b>{html.escape(music_res.display_name())}</b>\n{_brand_footer()}"

        if music_res.cached_file_id:
            audio_payload: Dict[str, Any] = {
                "chat_id": chat_id,
                "audio": music_res.cached_file_id,
                "caption": caption_audio,
                "parse_mode": "HTML",
            }
            if reply_to:
                audio_payload["reply_parameters"] = {
                    "message_id": reply_to,
                    "allow_sending_without_reply": True,
                }
            res = await tg_api("sendAudio", json_payload=audio_payload, timeout=30.0)
            if res.get("ok"):
                await tg_delete_message(chat_id, status_mid)
                await redis_pool.bump_stat("rec_cache_hit")
                return

        local_p = Path(music_res.local_path) if music_res.local_path else None
        try:
            if local_p and local_p.exists():
                form_data: Dict[str, Any] = {
                    "chat_id": str(chat_id),
                    "caption": caption_audio,
                    "parse_mode": "HTML",
                    "title": music_res.title or music_res.display_name(),
                    "performer": music_res.artist or BRAND_NAME,
                }
                if music_res.duration:
                    form_data["duration"] = str(music_res.duration)
                if reply_to:
                    form_data["reply_parameters"] = json.dumps(
                        {"message_id": reply_to, "allow_sending_without_reply": True}
                    )
                with open(local_p, "rb") as fp:
                    res = await tg_api(
                        "sendAudio",
                        data=form_data,
                        files={"audio": (music_res.filename or "music.mp3", fp, "audio/mpeg")},
                        timeout=120.0,
                    )
                if res.get("ok"):
                    await tg_delete_message(chat_id, status_mid)
                    await redis_pool.bump_stat("rec_ok")
                    _, fid = _extract_file_id_from_message(res.get("result") or {})
                    if fid and music_res.track_hash:
                        await redis_pool.save_music_file_cache(
                            music_res.track_hash,
                            {
                                "file_id": fid,
                                "artist": music_res.artist,
                                "title": music_res.title,
                                "duration": music_res.duration,
                                "size_bytes": music_res.size_bytes,
                                "cover_url": music_res.cover_url,
                            },
                            bot_tag=BOT_CACHE_TAG,
                        )
                    return

            await redis_pool.refund_quota(user_id, action="rec")
            if status_mid:
                await tg_edit_message(
                    chat_id,
                    status_mid,
                    f"🎵 <b>{html.escape(music_res.display_name())}</b>\n❌ خطا در ارسال فایل صوتی.",
                    parse_mode="HTML",
                )
        finally:
            if music_res.temp_file_id:
                temp_store.delete_file(music_res.temp_file_id)

    except Exception as exc:
        log.exception("Public recognize flow failed: %s", exc)
        await redis_pool.refund_quota(user_id, action="rec")
        if status_mid:
            await tg_edit_message(
                chat_id, status_mid, "❌ خطای غیرمنتظره هنگام تشخیص موزیک.", parse_mode=""
            )


async def _handle_caption_callback(
    chat_id: int, reply_to: Optional[int], url_hash: str
) -> None:
    meta = await redis_pool.get_social_meta(url_hash)
    caption = (meta or {}).get("caption") or ""
    if not caption:
        await tg_send_message(
            chat_id=chat_id,
            text="📝 این پست کپشنی ندارد یا کپشن آن در دسترس نیست.",
            reply_to=reply_to,
            parse_mode="",
        )
        return

    header = "📝 کپشن پست:\n\n"
    full_text = f"{header}{caption}"
    for i in range(0, len(full_text), 3800):
        await tg_send_message(
            chat_id=chat_id,
            text=full_text[i : i + 3800],
            reply_to=reply_to if i == 0 else None,
            parse_mode="",
        )
    await redis_pool.bump_stat("caption_sent")


async def _handle_admin_debug(chat_id: int, reply_to: int) -> None:
    uptime_min = int((time.time() - START_TIME) // 60)
    cfg = get_config_summary()
    pings = await redis_pool.ping_all()
    users_count = await redis_pool.get_users_count()
    stats = await redis_pool.get_stats()
    tmp_stats = temp_store.stats()

    lines = [
        f"🛠 <b>گزارش وضعیت {html.escape(BRAND_NAME)} ({html.escape(DOWNLOADER_BOT_USERNAME)})</b>",
        f"⏱ آپتایم: <code>{uptime_min}</code> دقیقه | کاربران ثبت‌شده: <code>{users_count}</code>",
        f"🌐 دامنه عمومی: <code>{html.escape(str(cfg['public_base_url']))}</code>",
        f"🔐 Worker Secret: {'✅ فعال' if cfg['worker_secret_configured'] else '❌ تنظیم نشده'}",
        f"🌉 کانال خصوصی پل (&gt;20MB): {'✅ فعال' if cfg['bridge_channel_enabled'] else '⚪ غیرفعال'}",
        f"🗂 فایل‌های موقت فعال: <code>{tmp_stats['active_files']}</code> ({tmp_stats['total_mb']} MB)",
    ]

    if _last_rich_error:
        lines.append(f"⚠️ آخرین خطای sendRichMessage: <code>{html.escape(_last_rich_error)}</code>")

    lines.append("")
    lines.append("🗄 <b>وضعیت استخر Upstash Redis:</b>")
    if not pings:
        lines.append("• ❌ هیچ اکانت Redis تنظیم نشده است.")
    else:
        for p in pings:
            icon = "✅" if p.get("ping_ok") else "❌"
            lines.append(
                f"• {icon} <b>{html.escape(p['name'])}</b> ({p['role']}) — "
                f"<code>{p['last_latency_ms']}ms</code> | OK: {p['commands_ok']} | Err: {p['errors']}"
                + (f" | ⏳ CD: {p['cooldown_sec']}s" if p.get("cooldown_sec") else "")
            )

    if stats:
        lines.append("")
        lines.append("📊 <b>آمار سرویس:</b>")
        for k, v in sorted(stats.items()):
            lines.append(f"• <code>{html.escape(k)}</code>: {v}")

    lines.append("")
    lines.append("🔎 دستورات ادمین: <code>/inspect &lt;لینک&gt;</code> | <code>/clearcache &lt;لینک&gt;</code>")

    await tg_send_message(chat_id, "\n".join(lines), reply_to=reply_to, parse_mode="HTML")


async def _handle_admin_inspect(chat_id: int, reply_to: int, target_url: str) -> None:
    """تست زنده تمام لایه‌های استخراج اینستاگرام و نمایش گزارش دقیق در تلگرام."""
    wait_msg = await tg_send_message(
        chat_id, "🔍 در حال تست هم‌زمان تمام ۷ لایه استخراج اینستاگرام...", reply_to=reply_to, parse_mode=""
    )
    wait_mid = int(wait_msg["message_id"]) if wait_msg else 0

    report = await inspect_instagram_layers(target_url)
    url_hash = str(report.get("url_hash") or "")
    cached_dl = await redis_pool.get_social_media_cache(url_hash, bot_tag=BOT_CACHE_TAG) if url_hash else None
    meta = await redis_pool.get_social_meta(url_hash) if url_hash else None

    lines = [
        "🔬 <b>گزارش زنده لایه‌های استخراج اینستاگرام</b>",
        f"🔗 لینک نرمال: <code>{html.escape(str(report.get('canonical', '')))}</code>",
        f"🆔 Shortcode: <code>{html.escape(str(report.get('shortcode', '')))}</code> | Hash: <code>{html.escape(url_hash)}</code>",
    ]
    if cached_dl:
        c_slides = len(cached_dl.get("slides") or []) if cached_dl.get("is_slideshow") else 1
        lines.append(f"💾 کش فعلی در Redis (dl): <code>{c_slides}</code> اسلاید (slideshow={cached_dl.get('is_slideshow')})")
    else:
        lines.append("💾 کش فعلی در Redis (dl): خالی")

    if meta:
        lines.append(f"📝 کپشن در متادیتا: <code>{len(str(meta.get('caption') or ''))}</code> کاراکتر")

    lines.append("")
    layers = report.get("layers") or {}
    if report.get("error"):
        lines.append(f"❌ {html.escape(str(report['error']))}")
    else:
        for name, status in layers.items():
            icon = "✅" if str(status).startswith("OK") else ("⚠️" if str(status).startswith("EMPTY") else "❌")
            lines.append(f"• {icon} <b>{html.escape(name)}</b>: <code>{html.escape(str(status))}</code>")

    if _last_rich_error:
        lines.append("")
        lines.append(f"⚠️ آخرین خطای sendRichMessage: <code>{html.escape(_last_rich_error)}</code>")

    out_text = "\n".join(lines)
    if wait_mid:
        await tg_edit_message(chat_id, wait_mid, out_text, parse_mode="HTML")
    else:
        await tg_send_message(chat_id, out_text, reply_to=reply_to, parse_mode="HTML")


async def _handle_admin_clearcache(chat_id: int, reply_to: int, target_url: str) -> None:
    """پاک کردن کش قدیمی یک لینک از Redis (برای هر دو ربات، متادیتا و کانال پل)."""
    canonical = normalize_social_url(target_url)
    url_hash = compute_url_hash(canonical)
    keys = [
        f"octa:soc:{BOT_CACHE_TAG}:{url_hash}",
        f"octa:soc:main:{url_hash}",
        f"octa:socmeta:{url_hash}",
        f"octa:bridge:{url_hash}",
        f"octa:cb:{url_hash}",
    ]
    for k in keys:
        await redis_pool.delete_key(k, use_core=False)
    await tg_send_message(
        chat_id,
        f"🧹 کش Redis برای لینک زیر پاک شد:\n<code>{html.escape(canonical)}</code>\nHash: <code>{url_hash}</code>",
        reply_to=reply_to,
        parse_mode="HTML",
    )


async def _process_telegram_update(update: Dict[str, Any]) -> None:
    cb = update.get("callback_query")
    if isinstance(cb, dict):
        cb_id = str(cb.get("id") or "")
        data = str(cb.get("data") or "")
        user = cb.get("from") or {}
        user_id = int(user.get("id") or 0)
        msg = cb.get("message") or {}
        chat_id = int((msg.get("chat") or {}).get("id") or 0)
        msg_id = int(msg.get("message_id") or 0)

        if user_id:
            await redis_pool.register_user(user_id)

        if data.startswith("cap:"):
            url_hash = data.split(":", 1)[1].strip()
            await tg_answer_callback(cb_id, "در حال ارسال کپشن...")
            await _handle_caption_callback(chat_id, msg_id, url_hash)
            return

        if data.startswith("rec:"):
            url_hash = data.split(":", 1)[1].strip()
            ref = await redis_pool.get_callback_ref(url_hash)
            if not ref or not ref.get("url"):
                await tg_answer_callback(
                    cb_id, "اطلاعات این لینک منقضی شده؛ لطفاً لینک را دوباره بفرستید.", show_alert=True
                )
                return
            await tg_answer_callback(cb_id, "در حال بررسی موزیک...")
            await _handle_public_recognize_flow(
                chat_id=chat_id,
                user_id=user_id,
                reply_to=msg_id,
                raw_url=str(ref["url"]),
                url_hash=url_hash,
            )
            return

        await tg_answer_callback(cb_id)
        return

    msg = update.get("message")
    if not isinstance(msg, dict):
        return

    chat = msg.get("chat") or {}
    chat_id = int(chat.get("id") or 0)
    if not chat_id:
        return
    user = msg.get("from") or {}
    user_id = int(user.get("id") or 0)
    message_id = int(msg.get("message_id") or 0)
    text = (msg.get("text") or msg.get("caption") or "").strip()

    if user_id:
        await redis_pool.register_user(user_id)

    if text.startswith("/start"):
        welcome = (
            f"👋 سلام! به ربات دانلودر هوشمند <b>{html.escape(BRAND_NAME)}</b> خوش آمدید.\n\n"
            f"کافیه لینک پست، ریلز، اسلایدشو یا ویدیو از شبکه‌های اجتماعی زیر را بفرستید:\n"
            f"• اینستاگرام (ریلز، پست تکی و اسلایدی ورق‌زدنی)\n"
            f"• تیک‌تاک، یوتیوب شورتس، ایکس (توییتر)، پینترست، آپارات و...\n\n"
            f"✨ امکانات ویژه:\n"
            f"• <b>🎵 تشخیص موزیک این محتوا</b> و ارسال فایل MP3 کامل با یک کلیک\n"
            f"• <b>📝 دریافت متن کامل کپشن</b> پست‌ها\n\n"
            f"🤖 برای چت با هوش مصنوعی، ساخت عکس و صدا به {html.escape(MAIN_BOT_USERNAME)} سر بزنید."
        )
        await tg_send_message(chat_id, welcome, reply_to=message_id, parse_mode="HTML")
        return

    if text.startswith("/help"):
        quota_txt = (
            f"{DAILY_DOWNLOAD_LIMIT} دانلود و {DAILY_RECOGNIZE_LIMIT} تشخیص موزیک در روز"
            if DAILY_DOWNLOAD_LIMIT > 0
            else "نامحدود"
        )
        help_txt = (
            "📘 <b>راهنمای استفاده سریع:</b>\n\n"
            "1️⃣ لینک پست یا ویدیوی عمومی را مستقیم در چت ارسال کنید.\n"
            "2️⃣ برای پست‌های اسلایدی، تمام اسلایدها یکجا به شکل اسلایدر ورق‌زدنی ارسال می‌شوند.\n"
            "3️⃣ با دکمه‌های زیر هر پست می‌توانید <b>موزیک اصلی</b> یا <b>کپشن کامل</b> آن را بگیرید.\n"
            "4️⃣ همچنین می‌توانید روی لینک ریپلای کنید و بنویسید «آهنگشو بفرست».\n\n"
            f"📊 سهمیه فعلی: {quota_txt}"
        )
        await tg_send_message(chat_id, help_txt, reply_to=message_id, parse_mode="HTML")
        return

    # دستورات اختصاصی ادمین
    if ADMIN_USER_ID and user_id == ADMIN_USER_ID:
        if text.startswith("/debug"):
            await _handle_admin_debug(chat_id, message_id)
            return

        if text.startswith("/setwebhook"):
            wh_res = await tg_register_webhook()
            await tg_send_message(
                chat_id,
                f"🔗 نتیجه ثبت Webhook:\n<code>{html.escape(json.dumps(wh_res, ensure_ascii=False)[:1000])}</code>",
                reply_to=message_id,
                parse_mode="HTML",
            )
            return

        if text.startswith("/inspect"):
            target = extract_social_url(text)
            if not target and isinstance(msg.get("reply_to_message"), dict):
                rep = msg["reply_to_message"]
                target = extract_social_url((rep.get("text") or rep.get("caption") or "").strip())
            if not target:
                await tg_send_message(
                    chat_id,
                    "لطفاً لینک اینستاگرام را جلوی دستور بفرستید (یا روی پیام لینک ریپلای کنید):\n<code>/inspect https://www.instagram.com/p/...</code>",
                    reply_to=message_id,
                    parse_mode="HTML",
                )
                return
            await _handle_admin_inspect(chat_id, message_id, target)
            return

        if text.startswith("/clearcache"):
            target = extract_social_url(text)
            if not target and isinstance(msg.get("reply_to_message"), dict):
                rep = msg["reply_to_message"]
                target = extract_social_url((rep.get("text") or rep.get("caption") or "").strip())
            if not target:
                await tg_send_message(
                    chat_id,
                    "لطفاً لینک را جلوی دستور بفرستید (یا روی لینک ریپلای کنید):\n<code>/clearcache https://www.instagram.com/p/...</code>",
                    reply_to=message_id,
                    parse_mode="HTML",
                )
                return
            await _handle_admin_clearcache(chat_id, message_id, target)
            return

    reply_msg = msg.get("reply_to_message")
    if isinstance(reply_msg, dict) and MUSIC_INTENT_RE.search(text):
        replied_text = (reply_msg.get("text") or reply_msg.get("caption") or "").strip()
        replied_url = extract_social_url(replied_text)
        if replied_url:
            await _handle_public_download(
                chat_id=chat_id,
                user_id=user_id,
                message_id=message_id,
                raw_url=replied_url,
                want_music_directly=True,
            )
            return

    found_url = extract_social_url(text)
    if found_url:
        want_music = bool(MUSIC_INTENT_RE.search(text.replace(found_url, "")))
        await _handle_public_download(
            chat_id=chat_id,
            user_id=user_id,
            message_id=message_id,
            raw_url=found_url,
            want_music_directly=want_music,
        )
        return

    if chat.get("type") == "private" and text and not text.startswith("/"):
        await tg_send_message(
            chat_id=chat_id,
            text=(
                "🔗 لطفاً لینک معتبر یک پست یا ویدیو (اینستاگرام، تیک‌تاک، یوتیوب، ایکس و...) را ارسال کنید.\n"
                f"برای گفت‌وگو با هوش مصنوعی می‌توانید از {MAIN_BOT_USERNAME} استفاده کنید."
            ),
            reply_to=message_id,
            parse_mode="",
        )


# =========================================================
# ۶. مدل‌های ورودی و احراز هویت Worker API برای @AIOctabot
# =========================================================

def _verify_worker_secret(x_worker_secret: Optional[str]) -> None:
    if not WORKER_API_SECRET:
        raise HTTPException(status_code=503, detail="WORKER_API_SECRET is not configured on worker")
    if not x_worker_secret or not hmac.compare_digest(x_worker_secret.strip(), WORKER_API_SECRET):
        raise HTTPException(status_code=401, detail="Unauthorized worker secret")


class WorkerDownloadRequest(BaseModel):
    url: str
    bot_tag: str = Field(default="main", max_length=20)
    brand_tag: str = Field(default=MAIN_BOT_USERNAME, max_length=64)
    force_download_indices: List[int] = Field(default_factory=list)
    use_bridge: bool = True


class WorkerPrepareTempRequest(BaseModel):
    url: str
    slide_indices: List[int] = Field(default_factory=lambda: [0])
    use_bridge: bool = True


class WorkerRecognizeRequest(BaseModel):
    url: str
    slide_index: int = 0
    bot_tag: str = Field(default="main", max_length=20)
    brand_tag: str = Field(default=MAIN_BOT_USERNAME, max_length=64)
    download_mp3: bool = True
    force_audio_scan: bool = False


class WorkerMusicSearchRequest(BaseModel):
    query: str = ""
    artist: str = ""
    title: str = ""
    bot_tag: str = Field(default="main", max_length=20)
    brand_tag: str = Field(default=MAIN_BOT_USERNAME, max_length=64)


# =========================================================
# ۷. راه‌اندازی FastAPI و مدیریت چرخه عمر (Lifespan + App Sleeping)
# =========================================================

async def _periodic_temp_cleanup() -> None:
    while True:
        try:
            await asyncio.sleep(60)
            removed = temp_store.cleanup_expired()
            if removed:
                log.debug("Cleaned %d expired temp files", removed)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            log.debug("Temp cleanup error: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _cleanup_task
    log.info("Starting Octa-Downloader service (App Sleeping ready)...")
    _cleanup_task = asyncio.create_task(_periodic_temp_cleanup())

    if DOWNLOADER_BOT_TOKEN and PUBLIC_BASE_URL:
        _spawn_bg(tg_register_webhook())

    try:
        yield
    finally:
        log.info("Shutting down Octa-Downloader service...")
        if _cleanup_task:
            _cleanup_task.cancel()
        for t in list(_background_tasks):
            t.cancel()
        temp_store.cleanup_expired()
        await _close_tg_client()
        await close_downloader()
        await close_music_engine()
        await redis_pool.close()


app = FastAPI(
    title="Octa Downloader Bot & Worker API",
    version="1.1.0",
    lifespan=lifespan,
)


# =========================================================
# ۸. اندپوینت‌های عمومی (سلامت، Webhook تلگرام و فایل موقت امضاشده)
# =========================================================

@app.get("/")
@app.get("/health")
async def health_check() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "octa-downloader",
        "brand": BRAND_NAME,
        "bot": DOWNLOADER_BOT_USERNAME,
        "uptime_sec": int(time.time() - START_TIME),
        "temp_store": temp_store.stats(),
    }


@app.post("/webhook/telegram")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: Optional[str] = Header(default=None),
) -> Dict[str, bool]:
    if WEBHOOK_SECRET_TOKEN:
        if not x_telegram_bot_api_secret_token or not hmac.compare_digest(
            x_telegram_bot_api_secret_token, WEBHOOK_SECRET_TOKEN
        ):
            raise HTTPException(status_code=403, detail="Invalid webhook secret token")

    try:
        update = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    if isinstance(update, dict):
        _spawn_bg(_process_telegram_update(update))
    return {"ok": True}


@app.api_route("/temp/{file_name}", methods=["GET", "HEAD"])
async def serve_signed_temp_file(
    file_name: str,
    request: Request,
    exp: int = Query(...),
    sig: str = Query(...),
):
    rec = temp_store.verify_and_get(file_name, exp=exp, sig=sig)
    if not rec or not rec.path.exists():
        raise HTTPException(status_code=404, detail="Temp file expired or invalid signature")

    if request.method == "HEAD":
        return Response(
            status_code=200,
            headers={
                "Content-Type": rec.mime_type,
                "Content-Length": str(rec.size_bytes),
                "Accept-Ranges": "bytes",
                "Cache-Control": "private, max-age=120",
            },
        )

    return FileResponse(
        path=str(rec.path),
        media_type=rec.mime_type,
        filename=rec.filename,
        headers={
            "Accept-Ranges": "bytes",
            "Cache-Control": "private, max-age=120",
        },
    )


# =========================================================
# ۹. اندپوینت‌های Worker API (اختصاصی @AIOctabot با X-Worker-Secret)
# =========================================================

@app.get("/api/status")
async def worker_status(
    ping: bool = Query(default=False),
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    redis_report = redis_pool.get_status_report()
    if ping:
        redis_report["live_ping"] = await redis_pool.ping_all()
    return {
        "ok": True,
        "uptime_sec": int(time.time() - START_TIME),
        "config": get_config_summary(),
        "redis": redis_report,
        "temp_store": temp_store.stats(),
        "stats": await redis_pool.get_stats(),
        "last_rich_error": _last_rich_error,
    }


@app.post("/api/download")
async def worker_download(
    req: WorkerDownloadRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    await redis_pool.bump_stat("api_download_calls")

    canonical = normalize_social_url(req.url)
    url_hash = compute_url_hash(canonical)
    bot_tag = (req.bot_tag or "main").lower()

    if not req.force_download_indices:
        cached_media = await redis_pool.get_social_media_cache(url_hash, bot_tag=bot_tag)
        if cached_media:
            meta = await redis_pool.get_social_meta(url_hash) or {}
            await redis_pool.bump_stat("api_cache_hit")
            return {
                "ok": True,
                "mode": "redis_cache",
                "url_hash": url_hash,
                "canonical_url": canonical,
                "cached_media": cached_media,
                "meta": meta,
            }

        if req.use_bridge and BRIDGE_CHANNEL_ID:
            bridge_cached = await redis_pool.get_bridge_cache(url_hash)
            if bridge_cached and bridge_cached.get("items"):
                meta = await redis_pool.get_social_meta(url_hash) or {}
                await redis_pool.bump_stat("api_bridge_cache_hit")
                return {
                    "ok": True,
                    "mode": "bridge_cache",
                    "url_hash": url_hash,
                    "canonical_url": canonical,
                    "bridge": bridge_cached,
                    "meta": meta,
                }

    extracted = await extract_social_media(canonical)
    if not extracted.ok or not extracted.slides:
        return extracted.to_public_dict()

    await redis_pool.save_callback_ref(
        url_hash,
        {
            "url": extracted.canonical_url,
            "url_hash": url_hash,
            "platform": extracted.platform,
        },
    )

    forced_set = set(req.force_download_indices or [])
    enriched_slides: List[Dict[str, Any]] = []
    bridge_records: List[Dict[str, Any]] = []

    for slide in extracted.slides:
        slide_dict = slide.to_public_dict()
        slide_dict["delivery"] = "direct_url"
        slide_dict["bridge"] = None

        if slide.too_large:
            slide_dict["delivery"] = "too_large"
            enriched_slides.append(slide_dict)
            continue

        must_download = (
            slide.needs_bridge
            or (not slide.telegram_direct_safe)
            or (slide.index in forced_set)
        )

        if must_download:
            rec = await download_slide_to_temp(
                slide,
                fallback_page_url=extracted.canonical_url,
                platform=extracted.platform,
            )
            if not rec:
                if slide.too_large:
                    slide_dict["too_large"] = True
                    slide_dict["delivery"] = "too_large"
                else:
                    slide_dict["delivery"] = "direct_url"
                enriched_slides.append(slide_dict)
                continue

            slide_dict["size_bytes"] = slide.size_bytes
            slide_dict["needs_bridge"] = slide.needs_bridge

            if slide.needs_bridge and req.use_bridge and BRIDGE_CHANNEL_ID and DOWNLOADER_BOT_TOKEN:
                br = await _upload_slide_to_bridge_channel(
                    slide=slide,
                    url_hash=url_hash,
                    fallback_page_url=extracted.canonical_url,
                    platform=extracted.platform,
                )
                if br:
                    slide_dict["delivery"] = "bridge"
                    slide_dict["bridge"] = br
                    slide_dict["temp_url"] = ""
                    slide_dict["temp_file_id"] = ""
                    bridge_records.append(br)
                    enriched_slides.append(slide_dict)
                    continue

            slide_dict["delivery"] = "temp_url"
            slide_dict["temp_file_id"] = rec.file_id
            slide_dict["temp_url"] = rec.signed_url
            enriched_slides.append(slide_dict)
        else:
            slide_dict["delivery"] = "direct_url"
            enriched_slides.append(slide_dict)

    if bridge_records and len(bridge_records) == len(extracted.slides):
        await redis_pool.save_bridge_cache(
            url_hash,
            {
                "is_slideshow": extracted.is_slideshow,
                "items": bridge_records,
            },
        )

    out = extracted.to_public_dict()
    out["mode"] = "extracted"
    out["slides"] = enriched_slides
    out["temp_ttl_sec"] = TEMP_URL_TTL_SECONDS
    return out


@app.post("/api/prepare_temp")
async def worker_prepare_temp(
    req: WorkerPrepareTempRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    await redis_pool.bump_stat("api_prepare_temp_calls")

    dl_req = WorkerDownloadRequest(
        url=req.url,
        force_download_indices=req.slide_indices or [0],
        use_bridge=req.use_bridge,
    )
    return await worker_download(dl_req, x_worker_secret=x_worker_secret)


@app.post("/api/recognize")
async def worker_recognize_music(
    req: WorkerRecognizeRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    await redis_pool.bump_stat("api_recognize_calls")

    recognized = await recognize_music_for_social_url(
        raw_url=req.url,
        slide_index=req.slide_index,
        force_audio_scan=req.force_audio_scan,
    )
    if not recognized.ok:
        return {
            "ok": False,
            "recognized": recognized.to_dict(),
            "music": None,
            "error": recognized.error,
        }

    music_payload: Optional[Dict[str, Any]] = None
    if req.download_mp3:
        music_res = await download_from_recognized_track(
            recognized=recognized,
            bot_tag=req.bot_tag,
            brand_tag=req.brand_tag,
        )
        music_payload = music_res.to_public_dict()

    return {
        "ok": True,
        "recognized": recognized.to_dict(),
        "music": music_payload,
    }


@app.post("/api/music_search")
async def worker_music_search(
    req: WorkerMusicSearchRequest,
    x_worker_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_worker_secret(x_worker_secret)
    await redis_pool.bump_stat("api_music_search_calls")

    res = await resolve_and_download_music(
        artist=req.artist,
        title=req.title,
        raw_query=req.query,
        bot_tag=req.bot_tag,
        brand_tag=req.brand_tag,
    )
    return res.to_public_dict()
