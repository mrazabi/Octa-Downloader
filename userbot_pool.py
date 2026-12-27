"""
استخر چنداکانتی Userbot (MTProto / Telethon) جهت اتصال فوق‌سریع به @VoiceShazamBot به‌عنوان لایه ۰:
- کش مستقیم شیء پیام ویدیو (bot_msg) در RAM و کلیک آنی بدون درخواست اضافه get_messages و بدون مکث ۱.۲ ثانیه‌ای
- تفکیک دقیق شناسه پیام مبنا (baseline_id) پیش از کلیک دکمه موزیک جهت جلوگیری ۱۰۰٪ از قاطی شدن آهنگ کاربران
- همگام‌سازی فوری وضعیت آپدیت‌ها (GetStateRequest) روی StringSession پس از هر اتصال جهت دریافت آنی Eventها
- موتور پیش‌واکشی خودکار پس‌زمینه (Background Music Pre-Fetch) بدون ایجاد Cooldown کاذب روی اکانت‌های سالم استخر
- جمع‌آوری کامل پست‌های چنداسلایدی (آلبوم) و ویرایش دکمه موزیک حتی در حالت Fallback Polling
- انتقال فوق‌سریع سمت سرور تلگرام با forward_messages(drop_author=True) (~80ms و ۰ بایت ترافیک Railway)
- اتصال گرم با قطع خودکار پس از بیکاری (Idle Disconnect) جهت سازگاری کامل با Enable Serverless در Railway
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from config import (
    BRIDGE_CHANNEL_ID,
    MUSIC_ARCHIVE_CHANNEL_ID,
    TG_API_HASH,
    TG_API_ID,
    USERBOT_ENABLED,
    USERBOT_IDLE_DISCONNECT_SECONDS,
    USERBOT_MIN_GAP_SECONDS,
    USERBOT_STRING_SESSIONS,
    USERBOT_TARGET_BOT,
    USERBOT_TIMEOUT_SECONDS,
)

try:
    from telethon import TelegramClient, events
    from telethon.errors import (
        AuthKeyUnregisteredError,
        FloodWaitError,
        UserDeactivatedBanError,
        UserDeactivatedError,
    )
    from telethon.sessions import StringSession
    from telethon.tl.functions.updates import GetStateRequest
    from telethon.tl.types import (
        DocumentAttributeAudio,
        DocumentAttributeVideo,
    )

    _TELETHON_AVAILABLE = True
except ImportError:
    _TELETHON_AVAILABLE = False

log = logging.getLogger("octa.userbot_pool")

_DEVICE_PROFILES: Tuple[Tuple[str, str, str], ...] = (
    ("Windows Desktop", "Windows 10", "5.10.3"),
    ("MacBook Pro", "macOS 14.5", "11.2.1"),
    ("Samsung Galaxy S23", "Android 14", "11.4.0"),
    ("Lenovo ThinkPad", "Windows 11", "5.11.1"),
    ("iPhone 15", "iOS 17.6", "11.3.0"),
)

_AD_TEXT_RE = re.compile(
    r"(?:ربات\s*مشابه|ربات\s*خودتو\s*بساز|ربات\s*خود\s*را\s*ایجاد|"
    r"similar\s*bot|create\s*your\s*(?:own\s*)?bot|похож.*бот)",
    re.IGNORECASE,
)

_IGNORE_BTN_RE = re.compile(
    r"(?:اشتباه|غلط|wrong|incorrect|هنرمند|artist|متن\s*ترانه|متن\s*آهنگ|lyrics?|"
    r"ربات\s*خود|ایجاد\s*کنید|ربات\s*مشابه|create\s*bot|similar\s*bot|"
    r"کانال|channel|تبلیغ|report|گزارش|پشتیبانی|support|بستن|close|cancel|لغو|"
    r"неверн|ошибк|текст\s*песн|исполнител)",
    re.IGNORECASE,
)

_PROGRESS_TEXT_RE = re.compile(
    r"(?:loading|downloading|searching|processing|wait|please\s+wait|در\s*حال|کمی\s*صبر|لطفا\s*صبر|"
    r"загруз|подожд|поиск|обработ|⏳|🔎|🔍|🔄)",
    re.IGNORECASE,
)

_LIMIT_OR_SUB_RE = re.compile(
    r"(?:subscribe|join\s+(?:the\s+|our\s+)?channel|must\s+join|limit\s+reached|daily\s+limit|"
    r"buy\s+premium|upgrade|عضو\s*(?:کانال|چنل)|عضویت\s*اجباری|سقف\s*(?:روزانه|مجاز)|محدودیت|"
    r"подпиш|лимит|премиум|ограничен)",
    re.IGNORECASE,
)

_NOT_FOUND_RE = re.compile(
    r"(?:not\s+found|no\s+results|nothing\s+found|couldn'?t\s+(?:find|recognize|identify)|"
    r"failed\s+to\s+recognize|پیدا\s*نشد|یافت\s*نشد|شناسایی\s*نشد|موزیک.*ندار|آهنگ.*پیدا\s*نشد|"
    r"не\s*найден|ничего\s*не\s*найдено|не\s*удалось\s*распознать)",
    re.IGNORECASE,
)

_MUSIC_BTN_RE = re.compile(
    r"(?:شناسایی\s*(?:موسیقی|موزیک|آهنگ|اهنگ)|یافتن\s*(?:موسیقی|موزیک|آهنگ)|"
    r"find\s*music|find\s*song|recognize|shazam|найти\s*музык|🎵|🎶|🎧|🎼)",
    re.IGNORECASE,
)

_MAX_REF_CACHE = 400
_REF_TTL_SEC = 1800.0
_MAX_PREFETCH_CACHE = 300
_PREFETCH_TTL_SEC = 1800.0
_FALLBACK_POLL_INTERVAL = 2.6


@dataclass
class UserbotMediaResult:
    ok: bool
    bridge_items: List[Dict[str, Any]] = field(default_factory=list)
    has_video: bool = False
    has_music_button: bool = False
    is_slideshow: bool = False
    max_duration: int = 0
    account_index: int = -1
    bot_msg_id: int = 0
    error: str = ""


@dataclass
class UserbotMusicResult:
    ok: bool
    not_found: bool = False
    channel_id: int = 0
    message_id: int = 0
    artist: str = ""
    title: str = ""
    duration: int = 0
    account_index: int = -1
    from_prefetch: bool = False
    error: str = ""


class _UserbotSlot:
    """نماینده یک اکانت واسط مستقل با اتصال گرم، کش access_hash کانال‌ها و Circuit Breaker."""

    def __init__(self, index: int, session_str: str) -> None:
        self.index = index
        self.name = f"ub-{index + 1}"
        self._session_str = session_str.strip()
        self.lock = asyncio.Lock()

        self.client: Optional[Any] = None
        self._target_entity: Optional[Any] = None
        self._target_id: int = 0
        self._channel_cache: Dict[int, Any] = {}
        self._dialogs_loaded: bool = False

        self._active_queue: Optional[asyncio.Queue] = None
        self._handler_registered: bool = False
        self.last_chat_msg_id: int = 0

        self.last_used_at: float = 0.0
        self.last_request_end: float = 0.0
        self.blocked_until: float = 0.0
        self.disabled_permanently: bool = False
        self.last_error: str = ""
        self.ok_count: int = 0
        self.err_count: int = 0
        self.account_label: str = ""

    @property
    def is_available(self) -> bool:
        if self.disabled_permanently:
            return False
        if time.monotonic() < self.blocked_until:
            return False
        return True

    @property
    def is_connected(self) -> bool:
        return bool(self.client and self.client.is_connected())

    def mark_cooldown(self, seconds: float, reason: str, permanent: bool = False) -> None:
        self.err_count += 1
        self.last_error = (reason or "error")[:160]
        if permanent:
            self.disabled_permanently = True
            self.blocked_until = float("inf")
            log.error("Userbot [%s] permanently disabled: %s", self.name, self.last_error)
        else:
            self.blocked_until = max(self.blocked_until, time.monotonic() + float(seconds))
            log.warning(
                "Userbot [%s] paused for %ds: %s",
                self.name,
                int(seconds),
                self.last_error,
            )

    def mark_success(self) -> None:
        self.ok_count += 1
        self.last_error = ""
        now = time.monotonic()
        self.last_used_at = now
        self.last_request_end = now

    async def _load_dialogs_cache(self, force: bool = False) -> None:
        """بارگذاری دیالوگ‌های اکانت برای پر کردن access_hash واقعی کانال‌های خصوصی روی StringSession."""
        if not self.client or (self._dialogs_loaded and not force):
            return
        try:
            dialogs = await self.client.get_dialogs(limit=150)
            self._dialogs_loaded = True
            target_uname = USERBOT_TARGET_BOT.lstrip("@").lower()
            for d in dialogs:
                did = int(getattr(d, "id", 0) or 0)
                inp = getattr(d, "input_entity", None)
                ent = getattr(d, "entity", None)
                if did and inp is not None:
                    self._channel_cache[did] = inp
                if ent is not None:
                    uname = str(getattr(ent, "username", "") or "").lower()
                    if uname and uname == target_uname and self._target_entity is None:
                        self._target_entity = inp or ent
                        self._target_id = int(getattr(ent, "id", 0) or 0)
        except Exception as exc:
            log.warning("Userbot [%s] get_dialogs warning: %s", self.name, exc)

    async def ensure_connected(self) -> bool:
        if not _TELETHON_AVAILABLE or self.disabled_permanently:
            return False

        if self.client is None:
            dev_model, sys_ver, app_ver = _DEVICE_PROFILES[self.index % len(_DEVICE_PROFILES)]
            self.client = TelegramClient(
                StringSession(self._session_str),
                TG_API_ID,
                TG_API_HASH,
                device_model=dev_model,
                system_version=sys_ver,
                app_version=app_ver,
                lang_code="en",
                system_lang_code="en-US",
                receive_updates=True,
                connection_retries=2,
                retry_delay=1,
                timeout=10,
            )

        just_connected = False
        if not self.client.is_connected():
            await self.client.connect()
            just_connected = True
            if not await self.client.is_user_authorized():
                self.mark_cooldown(0, "Session expired or unauthorized", permanent=True)
                await self.disconnect()
                return False
            if not self.account_label:
                try:
                    me = await self.client.get_me()
                    self.account_label = f"{me.first_name or 'user'} ({me.id})"
                except Exception:
                    self.account_label = self.name

        if not self._dialogs_loaded:
            await self._load_dialogs_cache()

        if self._target_entity is None:
            ent = await self.client.get_entity(USERBOT_TARGET_BOT)
            self._target_entity = ent
            self._target_id = int(getattr(ent, "id", 0) or 0)

        if not self._handler_registered and self._target_id:
            async def _on_bot_event(ev: Any) -> None:
                q = self._active_queue
                if q is None:
                    return
                msg = getattr(ev, "message", None)
                if msg is not None:
                    try:
                        q.put_nowait(msg)
                    except Exception:
                        pass

            self.client.add_event_handler(
                _on_bot_event, events.NewMessage(chats=self._target_id, incoming=True)
            )
            self.client.add_event_handler(
                _on_bot_event, events.MessageEdited(chats=self._target_id, incoming=True)
            )
            self._handler_registered = True

        # همگام‌سازی اجباری وضعیت آپدیت‌ها روی StringSession پس از اتصال/اتصال مجدد
        # تا سرور تلگرام Eventهای NewMessage و MessageEdited را بلافاصله پوش کند
        if just_connected:
            try:
                await self.client(GetStateRequest())
            except Exception as st_exc:
                log.debug("Userbot [%s] GetStateRequest warning: %s", self.name, st_exc)

        self.last_used_at = time.monotonic()
        return True

    async def resolve_channel(self, channel_id: int) -> Any:
        if channel_id in self._channel_cache:
            return self._channel_cache[channel_id]
        assert self.client is not None

        try:
            ent = await self.client.get_input_entity(channel_id)
            self._channel_cache[channel_id] = ent
            return ent
        except Exception:
            pass

        await self._load_dialogs_cache(force=True)
        if channel_id in self._channel_cache:
            return self._channel_cache[channel_id]

        try:
            ent = await self.client.get_input_entity(channel_id)
            self._channel_cache[channel_id] = ent
            return ent
        except Exception as exc:
            raise RuntimeError(
                f"Channel {channel_id} not in account dialogs (add account as admin)"
            ) from exc

    async def disconnect(self) -> None:
        self._active_queue = None
        if self.client and self.client.is_connected():
            try:
                await self.client.disconnect()
            except Exception:
                pass

    def snapshot(self) -> Dict[str, Any]:
        rem = 0
        if self.disabled_permanently:
            rem = -1
        elif self.blocked_until > time.monotonic():
            rem = int(self.blocked_until - time.monotonic())
        return {
            "name": self.name,
            "account": self.account_label or "not_connected_yet",
            "connected": self.is_connected,
            "busy": self.lock.locked(),
            "healthy": self.is_available,
            "disabled": self.disabled_permanently,
            "cooldown_sec": rem,
            "ok": self.ok_count,
            "errors": self.err_count,
            "last_error": self.last_error,
        }


# =========================================================
# توابع کمکی تشخیص نوع رسانه، دکمه موزیک و انتقال سمت سرور
# =========================================================

def _classify_tg_message_media(msg: Any) -> Tuple[str, int, int, int, str, str]:
    if not msg or not getattr(msg, "media", None):
        return "none", 0, 0, 0, "", ""

    if getattr(msg, "photo", None):
        return "photo", 0, 0, 0, "", ""

    doc = getattr(msg, "document", None)
    if not doc:
        return "none", 0, 0, 0, "", ""

    mime = str(getattr(doc, "mime_type", "") or "").lower()
    attrs = getattr(doc, "attributes", None) or []

    for attr in attrs:
        if _TELETHON_AVAILABLE and isinstance(attr, DocumentAttributeVideo):
            return (
                "video",
                int(getattr(attr, "w", 0) or 0),
                int(getattr(attr, "h", 0) or 0),
                int(getattr(attr, "duration", 0) or 0),
                "",
                "",
            )
        if _TELETHON_AVAILABLE and isinstance(attr, DocumentAttributeAudio):
            if getattr(attr, "voice", False):
                return "audio", 0, 0, int(getattr(attr, "duration", 0) or 0), "", ""
            return (
                "audio",
                0,
                0,
                int(getattr(attr, "duration", 0) or 0),
                str(getattr(attr, "performer", "") or "").strip(),
                str(getattr(attr, "title", "") or "").strip(),
            )

    if mime.startswith("video/"):
        return "video", 0, 0, 0, "", ""
    if mime.startswith("audio/"):
        return "audio", 0, 0, 0, "", ""
    if mime.startswith("image/"):
        return "photo", 0, 0, 0, "", ""
    return "none", 0, 0, 0, "", ""


def _find_music_button_coords(msg: Any, allow_fallback: bool = False) -> Optional[Tuple[int, int]]:
    buttons = getattr(msg, "buttons", None)
    if not buttons:
        return None

    fallback_cb: Optional[Tuple[int, int]] = None
    for r_idx, row in enumerate(buttons):
        for c_idx, btn in enumerate(row):
            if getattr(btn, "url", None):
                continue
            if not getattr(btn, "data", None):
                continue
            text = str(getattr(btn, "text", "") or "").strip()
            if not text or _IGNORE_BTN_RE.search(text):
                continue
            if _MUSIC_BTN_RE.search(text):
                return (r_idx, c_idx)
            if allow_fallback and fallback_cb is None:
                fallback_cb = (r_idx, c_idx)

    return fallback_cb if allow_fallback else None


def _clean_audio_artist_title(
    artist: str, title: str, caption: str, fallback_hint: Tuple[str, str] = ("", "")
) -> Tuple[str, str]:
    a = re.sub(r"@\w+", "", artist or "").strip(" -_|•")
    t = re.sub(r"@\w+", "", title or "").strip(" -_|•")
    if not t and caption:
        for line in caption.strip().splitlines():
            clean_line = re.sub(r"@\w+", "", line).strip(" -_|•🎵🎶🎧🔎🔍")
            if not clean_line or "shazam" in clean_line.lower():
                continue
            if " - " in clean_line:
                p1, p2 = clean_line.split(" - ", 1)
                a = a or p1.strip()
                t = p2.strip()
            else:
                t = clean_line[:120]
            break
    if not a and fallback_hint[0]:
        a = fallback_hint[0]
    if not t and fallback_hint[1]:
        t = fallback_hint[1]
    return a[:100], t[:120]


def _extract_hint_from_edited_caption(txt: str) -> Tuple[str, str]:
    if not txt:
        return "", ""
    for line in txt.strip().splitlines():
        clean = re.sub(r"@\w+", "", line).strip(" -_|•🎵🎶🎧🔎🔍")
        if not clean or "shazam" in clean.lower() or "source" in clean.lower():
            continue
        if " - " in clean:
            p1, p2 = clean.split(" - ", 1)
            return p1.strip()[:100], p2.strip()[:120]
        return "", clean[:120]
    return "", ""


async def _transfer_media_server_side(
    slot: _UserbotSlot,
    target_channel_id: int,
    source_msg: Any,
    clean_caption: str,
    is_video: bool = True,
) -> Tuple[Optional[int], str]:
    """
    انتقال فوق‌سریع سمت سرور تلگرام (~80ms و ۰ بایت ترافیک روی Railway):
    روش اول: forward_messages با drop_author=True (یک RPC مستقیم برای ویدیو، عکس و MP3).
    روش دوم (پشتیبان): send_file با مرجع فایل سمت سرور.
    """
    assert slot.client is not None
    try:
        dest = await slot.resolve_channel(target_channel_id)
    except Exception as exc:
        return None, str(exc)

    last_err = ""
    try:
        fwd = await slot.client.forward_messages(
            entity=dest,
            messages=source_msg,
            drop_author=True,
        )
        msg_obj = fwd[0] if isinstance(fwd, list) and fwd else fwd
        mid = int(getattr(msg_obj, "id", 0) or 0)
        if mid:
            return mid, ""
    except Exception as exc1:
        last_err = f"fwd:{type(exc1).__name__}:{str(exc1)[:80]}"
        log.debug("Userbot [%s] forward_messages failed (%s); trying send_file", slot.name, last_err)

    try:
        kwargs: Dict[str, Any] = {
            "entity": dest,
            "file": source_msg.media,
            "caption": clean_caption[:200],
        }
        if is_video:
            kwargs["supports_streaming"] = True
        sent = await slot.client.send_file(**kwargs)
        mid = int(getattr(sent, "id", 0) or 0)
        if mid:
            return mid, ""
    except Exception as exc2:
        last_err = f"send:{type(exc2).__name__}:{str(exc2)[:80]}"
        log.warning("Userbot [%s] channel transfer failed: %s", slot.name, last_err)

    return None, last_err or "transfer_failed"


# =========================================================
# مدیر استخر چنداکانتی Userbot (با پیش‌واکشی پس‌زمینه)
# =========================================================

class UserbotPool:
    def __init__(self) -> None:
        self._slots: List[_UserbotSlot] = []
        self._rr_index: int = 0
        self._watchdog_task: Optional[asyncio.Task] = None
        # url_hash -> (slot_idx, bot_msg_id, bot_msg_obj, monotonic_ts)
        self._msg_refs: OrderedDict[str, Tuple[int, int, Any, float]] = OrderedDict()
        # پیش‌واکشی پس‌زمینه موزیک (جلوگیری از کلیک تکراری + تحویل آنی)
        self._prefetch_tasks: Dict[str, asyncio.Task] = {}
        self._prefetch_results: OrderedDict[str, Tuple[UserbotMusicResult, float]] = OrderedDict()

        if _TELETHON_AVAILABLE and TG_API_ID and TG_API_HASH and USERBOT_STRING_SESSIONS:
            for idx, sess in enumerate(USERBOT_STRING_SESSIONS):
                if sess.strip():
                    self._slots.append(_UserbotSlot(idx, sess))

    @property
    def is_configured(self) -> bool:
        return bool(self._slots and USERBOT_ENABLED and BRIDGE_CHANNEL_ID)

    @property
    def total_accounts(self) -> int:
        return len(self._slots)

    def healthy_count(self) -> int:
        return sum(1 for s in self._slots if s.is_available)

    def start_watchdog(self) -> None:
        if not self._slots:
            return
        if self._watchdog_task is None or self._watchdog_task.done():
            self._watchdog_task = asyncio.create_task(self._idle_disconnect_loop())

    async def _idle_disconnect_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(60)
                now = time.monotonic()
                for slot in self._slots:
                    if (
                        slot.is_connected
                        and not slot.lock.locked()
                        and slot.last_used_at > 0
                        and (now - slot.last_used_at) >= USERBOT_IDLE_DISCONNECT_SECONDS
                    ):
                        log.info("Userbot [%s] idle; disconnecting for serverless sleep", slot.name)
                        await slot.disconnect()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.debug("Userbot watchdog error: %s", exc)

    async def close(self) -> None:
        for task in list(self._prefetch_tasks.values()):
            if not task.done():
                task.cancel()
        if self._prefetch_tasks:
            await asyncio.gather(*self._prefetch_tasks.values(), return_exceptions=True)
        self._prefetch_tasks.clear()

        if self._watchdog_task and not self._watchdog_task.done():
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass
        await asyncio.gather(*(s.disconnect() for s in self._slots), return_exceptions=True)

    # ---------- کش پیام ویدیو و کش پیش‌واکشی موزیک ----------

    def _save_msg_ref(self, url_hash: str, slot_idx: int, bot_msg_id: int, bot_msg: Any = None) -> None:
        if not url_hash or not bot_msg_id:
            return
        self._msg_refs[url_hash] = (slot_idx, bot_msg_id, bot_msg, time.monotonic())
        self._msg_refs.move_to_end(url_hash)
        while len(self._msg_refs) > _MAX_REF_CACHE:
            self._msg_refs.popitem(last=False)

    def _get_msg_ref(self, url_hash: str) -> Optional[Tuple[int, int, Any]]:
        item = self._msg_refs.get(url_hash)
        if not item:
            return None
        slot_idx, bot_msg_id, bot_msg, ts = item
        if (time.monotonic() - ts) > _REF_TTL_SEC:
            self._msg_refs.pop(url_hash, None)
            return None
        self._msg_refs.move_to_end(url_hash)
        return slot_idx, bot_msg_id, bot_msg

    def _save_prefetched_music(self, url_hash: str, res: UserbotMusicResult) -> None:
        if not url_hash:
            return
        cached_copy = UserbotMusicResult(
            ok=res.ok,
            not_found=res.not_found,
            channel_id=res.channel_id,
            message_id=res.message_id,
            artist=res.artist,
            title=res.title,
            duration=res.duration,
            account_index=res.account_index,
            from_prefetch=True,
            error=res.error,
        )
        self._prefetch_results[url_hash] = (cached_copy, time.monotonic())
        self._prefetch_results.move_to_end(url_hash)
        while len(self._prefetch_results) > _MAX_PREFETCH_CACHE:
            self._prefetch_results.popitem(last=False)

    def _get_prefetched_music(self, url_hash: str) -> Optional[UserbotMusicResult]:
        item = self._prefetch_results.get(url_hash)
        if not item:
            return None
        res, ts = item
        if (time.monotonic() - ts) > _PREFETCH_TTL_SEC:
            self._prefetch_results.pop(url_hash, None)
            return None
        self._prefetch_results.move_to_end(url_hash)
        return res

    def schedule_music_prefetch(
        self,
        url: str,
        url_hash: str,
        archive_channel_id: int = 0,
        on_complete: Optional[Callable[[UserbotMusicResult], Awaitable[None]]] = None,
    ) -> bool:
        """
        زمان‌بندی غیرمسدودکننده پیش‌واکشی موزیک در پس‌زمینه بلافاصله پس از تحویل ویدیو:
        - اگر قبلاً پیش‌واکشی شده یا در حال اجرا باشد، کار تکراری انجام نمی‌دهد.
        - هنگام کلیک کاربر روی دکمه «🎵 تشخیص موزیک»، متد fetch_music خودکار از نتیجه آماده استفاده می‌کند.
        """
        if not self.is_configured or not url or not url_hash:
            return False
        if self._get_prefetched_music(url_hash) is not None:
            return False
        existing = self._prefetch_tasks.get(url_hash)
        if existing and not existing.done():
            return False

        async def _runner() -> UserbotMusicResult:
            try:
                res = await self.fetch_music(
                    url=url,
                    url_hash=url_hash,
                    archive_channel_id=archive_channel_id,
                    _from_prefetch=True,
                )
                if res.ok or res.not_found:
                    self._save_prefetched_music(url_hash, res)
                if res.ok and on_complete is not None:
                    try:
                        await on_complete(res)
                    except Exception as cb_exc:
                        log.debug("Prefetch on_complete callback warning: %s", cb_exc)
                return res
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.debug("Background prefetch failed for %s: %s", url_hash[:10], exc)
                return UserbotMusicResult(ok=False, error=str(exc)[:100])
            finally:
                self._prefetch_tasks.pop(url_hash, None)

        task = asyncio.create_task(_runner())
        task.add_done_callback(lambda t: t.exception() if not t.cancelled() and t.exception() else None)
        self._prefetch_tasks[url_hash] = task
        return True

    # ---------- انتخاب اکانت و کنترل فاصله ----------

    def _pick_slot_order(self, preferred_idx: Optional[int] = None) -> List[_UserbotSlot]:
        if not self._slots:
            return []
        n = len(self._slots)
        start = self._rr_index % n
        self._rr_index = (self._rr_index + 1) % n

        ordered = [self._slots[(start + i) % n] for i in range(n) if self._slots[(start + i) % n].is_available]
        idle_slots = [s for s in ordered if not s.lock.locked()]
        busy_slots = [s for s in ordered if s.lock.locked()]
        result = idle_slots + busy_slots

        if preferred_idx is not None and 0 <= preferred_idx < n:
            pref = self._slots[preferred_idx]
            if pref.is_available:
                result = [pref] + [s for s in result if s.index != preferred_idx]
        return result

    async def _respect_min_gap(self, slot: _UserbotSlot) -> None:
        if slot.last_request_end <= 0:
            return
        gap = time.monotonic() - slot.last_request_end
        if gap < USERBOT_MIN_GAP_SECONDS:
            await asyncio.sleep(USERBOT_MIN_GAP_SECONDS - gap)

    # ---------- ارتباط ترکیبی (Event + Fallback Poll) با ربات مقصد ----------

    async def _send_url_and_collect_media(
        self,
        slot: _UserbotSlot,
        url: str,
        timeout_sec: float,
    ) -> Tuple[List[Any], str]:
        assert slot.client is not None and slot._target_entity is not None
        q: asyncio.Queue = asyncio.Queue()
        slot._active_queue = q
        try:
            sent = await slot.client.send_message(slot._target_entity, url, link_preview=False)
            sent_id = int(sent.id)
            slot.last_chat_msg_id = max(slot.last_chat_msg_id, sent_id)

            collected: Dict[int, Any] = {}
            deadline = time.monotonic() + timeout_sec
            settle_deadline: Optional[float] = None
            limit_err = ""
            not_found_hit = False
            last_bot_text = ""

            def _inspect_message(msg: Any) -> str:
                nonlocal settle_deadline, limit_err, not_found_hit, last_bot_text
                mid = int(getattr(msg, "id", 0) or 0)
                if mid > slot.last_chat_msg_id:
                    slot.last_chat_msg_id = mid
                if getattr(msg, "out", False) or mid <= sent_id:
                    return "continue"

                mtype, _, _, _, _, _ = _classify_tg_message_media(msg)
                txt = str(getattr(msg, "raw_text", "") or "").strip()

                if mtype == "none" and _AD_TEXT_RE.search(txt):
                    return "continue"

                if mtype in ("video", "photo"):
                    is_new_slide = mid not in collected
                    collected[mid] = msg
                    gid = getattr(msg, "grouped_id", None)
                    if gid:
                        if is_new_slide or settle_deadline is None:
                            settle_deadline = time.monotonic() + 1.10
                    elif _find_music_button_coords(msg) is not None:
                        return "break_ok"
                    else:
                        if is_new_slide or settle_deadline is None:
                            settle_deadline = time.monotonic() + 0.65
                    return "continue"

                if txt and not collected:
                    if _LIMIT_OR_SUB_RE.search(txt):
                        limit_err = f"LIMIT_OR_SUB:{txt[:100]}"
                        return "break_err"
                    if _NOT_FOUND_RE.search(txt):
                        not_found_hit = True
                        return "break_not_found"
                    if not _PROGRESS_TEXT_RE.search(txt):
                        last_bot_text = txt[:100]
                return "continue"

            async def _poll_history_fallback() -> str:
                try:
                    hist = await slot.client.get_messages(slot._target_entity, min_id=sent_id, limit=12)
                    for hmsg in reversed(hist or []):
                        st = _inspect_message(hmsg)
                        if st != "continue":
                            return st
                except Exception as p_exc:
                    log.debug("Userbot [%s] fallback poll error: %s", slot.name, p_exc)
                return "continue"

            while True:
                now = time.monotonic()
                eff_deadline = min(deadline, settle_deadline) if settle_deadline is not None else deadline
                rem = eff_deadline - now
                if rem <= 0:
                    if collected:
                        await _poll_history_fallback()
                    break

                wait_slice = min(rem, _FALLBACK_POLL_INTERVAL) if not collected else rem
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=wait_slice)
                    st = _inspect_message(msg)
                    if st != "continue":
                        break
                except asyncio.TimeoutError:
                    if collected:
                        prev_count = len(collected)
                        st = await _poll_history_fallback()
                        if st == "break_ok":
                            break
                        # اگر در Fallback Polling اسلاید جدیدی از آلبوم پیدا شد و هنوز وقت هست، کمی دیگر صبر کن
                        if len(collected) > prev_count and time.monotonic() < deadline:
                            continue
                        break

                    # اگر در ۲.۶ ثانیه رویدادی نیامد، مستقیماً تاریخچه چت را چک کن
                    st = await _poll_history_fallback()
                    if st in ("break_ok", "break_err", "break_not_found"):
                        break
                    if collected and settle_deadline is not None and time.monotonic() >= settle_deadline:
                        break

            # یک چک نهایی سریع در صورت خالی بودن خروجی قبل از اعلام تایم‌اوت
            if not collected and not limit_err and not not_found_hit:
                await _poll_history_fallback()

            if limit_err:
                return [], limit_err
            if not_found_hit:
                return [], "NOT_FOUND"

            items = [collected[k] for k in sorted(collected.keys())]
            if not items and last_bot_text:
                return [], f"BOT_REPLY:{last_bot_text}"
            return items, ""
        finally:
            slot._active_queue = None

    async def _click_and_collect_audio(
        self,
        slot: _UserbotSlot,
        bot_msg: Any,
        timeout_sec: float,
    ) -> Tuple[Optional[Any], str, Tuple[str, str]]:
        assert slot.client is not None and slot._target_entity is not None
        coords = _find_music_button_coords(bot_msg, allow_fallback=True)
        if coords is None:
            return None, "NO_BUTTON", ("", "")

        bot_msg_id = int(getattr(bot_msg, "id", 0) or 0)
        # ثبت دقیق آخرین شناسه پیام موجود در چت قبل از کلیک برای جلوگیری قطعی از قاطی شدن آهنگ کاربران
        baseline_id = max(bot_msg_id, slot.last_chat_msg_id)
        try:
            latest_msgs = await slot.client.get_messages(slot._target_entity, limit=1)
            if latest_msgs:
                baseline_id = max(baseline_id, int(getattr(latest_msgs[0], "id", 0) or 0))
        except Exception as b_exc:
            log.debug("Userbot [%s] baseline read warning: %s", slot.name, b_exc)

        slot.last_chat_msg_id = max(slot.last_chat_msg_id, baseline_id)
        edited_hint: Tuple[str, str] = ("", "")
        last_bot_text = ""

        q: asyncio.Queue = asyncio.Queue()
        slot._active_queue = q
        try:
            r_idx, c_idx = coords
            try:
                await bot_msg.click(r_idx, c_idx)
            except Exception as click_exc:
                return None, f"CLICK_ERR:{click_exc}", edited_hint

            deadline = time.monotonic() + timeout_sec
            clicked_extra = False
            found_audio: Optional[Any] = None
            err_code = ""

            async def _inspect_audio_msg(msg: Any) -> bool:
                nonlocal edited_hint, last_bot_text, clicked_extra, found_audio, err_code
                mid = int(getattr(msg, "id", 0) or 0)
                if mid > slot.last_chat_msg_id:
                    slot.last_chat_msg_id = mid
                if getattr(msg, "out", False):
                    return False

                mtype, _, _, _, _, _ = _classify_tg_message_media(msg)
                txt = str(getattr(msg, "raw_text", "") or "").strip()

                # فقط فایل صوتی که دقیقاً پس از baseline_id ارسال شده پذیرفته می‌شود
                if mtype == "audio" and mid > baseline_id:
                    found_audio = msg
                    return True

                if mtype == "none" and _AD_TEXT_RE.search(txt):
                    return False

                # بررسی ویرایش روی خود پیام ویدیوی کلیک‌شده (استخراج نام آهنگ یا خطای پیدا نشدن)
                if mid == bot_msg_id:
                    if txt:
                        if _LIMIT_OR_SUB_RE.search(txt):
                            err_code = f"LIMIT_OR_SUB:{txt[:100]}"
                            return True
                        if _NOT_FOUND_RE.search(txt):
                            err_code = "NOT_FOUND"
                            return True
                        hint = _extract_hint_from_edited_caption(txt)
                        if hint[0] or hint[1]:
                            edited_hint = hint
                    return False

                # نادیده گرفتن مطلق تمام پیام‌های قدیمی‌تر یا متعلق به درخواست‌های قبلی کاربران دیگر
                if mid <= baseline_id or mtype in ("video", "photo"):
                    return False

                if txt:
                    if _LIMIT_OR_SUB_RE.search(txt):
                        err_code = f"LIMIT_OR_SUB:{txt[:100]}"
                        return True
                    if _NOT_FOUND_RE.search(txt):
                        err_code = "NOT_FOUND"
                        return True
                    if not _PROGRESS_TEXT_RE.search(txt):
                        last_bot_text = txt[:100]

                if not clicked_extra and mtype == "none" and mid > baseline_id and getattr(msg, "buttons", None):
                    first_btn = _find_music_button_coords(msg, allow_fallback=True)
                    if first_btn is not None:
                        clicked_extra = True
                        try:
                            await msg.click(first_btn[0], first_btn[1])
                        except Exception:
                            pass
                return False

            async def _poll_audio_fallback() -> bool:
                try:
                    hist = await slot.client.get_messages(
                        slot._target_entity, min_id=baseline_id, limit=8
                    )
                    for hmsg in reversed(hist or []):
                        if await _inspect_audio_msg(hmsg):
                            return True
                except Exception as p_exc:
                    log.debug("Userbot [%s] audio fallback poll error: %s", slot.name, p_exc)
                return False

            while True:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                wait_slice = min(rem, _FALLBACK_POLL_INTERVAL)
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=wait_slice)
                    if await _inspect_audio_msg(msg):
                        break
                except asyncio.TimeoutError:
                    if await _poll_audio_fallback():
                        break

            if not found_audio and not err_code:
                await _poll_audio_fallback()

            if found_audio:
                return found_audio, "", edited_hint
            if err_code:
                return None, err_code, edited_hint
            if last_bot_text:
                return None, f"TIMEOUT:{last_bot_text}", edited_hint
            return None, "TIMEOUT", edited_hint
        finally:
            slot._active_queue = None

    # ---------- متدهای اصلی: دریافت رسانه و دریافت موزیک ----------

    async def fetch_media(
        self,
        url: str,
        url_hash: str,
        bridge_channel_id: int = 0,
        timeout_sec: Optional[float] = None,
    ) -> UserbotMediaResult:
        target_ch = int(bridge_channel_id or BRIDGE_CHANNEL_ID or 0)
        if not self.is_configured or not target_ch:
            return UserbotMediaResult(ok=False, error="USERBOT_NOT_CONFIGURED")

        eff_timeout = float(timeout_sec or USERBOT_TIMEOUT_SECONDS)
        candidates = self._pick_slot_order()
        if not candidates:
            return UserbotMediaResult(ok=False, error="NO_HEALTHY_USERBOT")

        for slot in candidates[:2]:
            try:
                await asyncio.wait_for(slot.lock.acquire(), timeout=2.5)
            except asyncio.TimeoutError:
                continue

            try:
                if not slot.is_available:
                    continue
                if not await slot.ensure_connected():
                    continue
                await self._respect_min_gap(slot)

                msgs, err = await self._send_url_and_collect_media(slot, url, timeout_sec=eff_timeout)
                if err.startswith("LIMIT_OR_SUB:"):
                    slot.mark_cooldown(6 * 3600, err)
                    continue
                if err == "NOT_FOUND":
                    slot.mark_success()
                    return UserbotMediaResult(ok=False, error="NOT_FOUND")
                if not msgs:
                    if err.startswith("BOT_REPLY:"):
                        # پاسخ متنی ربات مقصد برای لینک نامعتبر/خصوصی نباید اکانت سالم را طولانی مسدود کند
                        slot.last_error = err[:160]
                        slot.last_request_end = time.monotonic()
                        return UserbotMediaResult(ok=False, error=err)
                    reason = err if err else "No media response (timeout)"
                    slot.mark_cooldown(60, reason)
                    continue

                bridge_items: List[Dict[str, Any]] = []
                has_video = False
                max_dur = 0
                has_music_btn = False
                main_bot_msg_id = 0
                main_bot_msg: Any = None
                last_transfer_err = ""

                for m in msgs:
                    mtype, _, h, dur, _, _ = _classify_tg_message_media(m)
                    if mtype not in ("video", "photo"):
                        continue
                    mid_in_ch, t_err = await _transfer_media_server_side(
                        slot, target_ch, m, clean_caption=f"ub:{mtype}", is_video=(mtype == "video")
                    )
                    if not mid_in_ch:
                        last_transfer_err = t_err
                        continue
                    bridge_items.append(
                        {
                            "channel_id": target_ch,
                            "message_id": mid_in_ch,
                            "media_type": mtype,
                            "dl_file_id": "",
                            "size_bytes": 0,
                            "quality_height": h,
                            "via_userbot": True,
                        }
                    )
                    if mtype == "video":
                        has_video = True
                        max_dur = max(max_dur, dur)
                        if not main_bot_msg_id:
                            main_bot_msg_id = int(m.id)
                            main_bot_msg = m
                    if _find_music_button_coords(m) is not None:
                        has_music_btn = True
                        main_bot_msg_id = int(m.id)
                        main_bot_msg = m

                if not bridge_items:
                    slot.mark_cooldown(120, f"Transfer failed: {last_transfer_err}")
                    continue

                slot.mark_success()
                if main_bot_msg_id:
                    self._save_msg_ref(url_hash, slot.index, main_bot_msg_id, main_bot_msg)

                log.info(
                    "Userbot [%s] delivered %d item(s) for %s (music_btn=%s)",
                    slot.name,
                    len(bridge_items),
                    url_hash[:10],
                    has_music_btn,
                )
                return UserbotMediaResult(
                    ok=True,
                    bridge_items=bridge_items,
                    has_video=has_video,
                    has_music_button=has_music_btn,
                    is_slideshow=len(bridge_items) > 1,
                    max_duration=max_dur,
                    account_index=slot.index,
                    bot_msg_id=main_bot_msg_id,
                )

            except FloodWaitError as fw:
                wait_s = max(60, int(getattr(fw, "seconds", 300) or 300) + 15)
                slot.mark_cooldown(wait_s, f"FloodWait {wait_s}s")
                continue
            except (AuthKeyUnregisteredError, UserDeactivatedBanError, UserDeactivatedError) as auth_exc:
                slot.mark_cooldown(0, f"Auth error: {type(auth_exc).__name__}", permanent=True)
                await slot.disconnect()
                continue
            except Exception as exc:
                slot.mark_cooldown(180, f"{type(exc).__name__}: {str(exc)[:100]}")
                continue
            finally:
                if slot.lock.locked():
                    slot.lock.release()

        return UserbotMediaResult(ok=False, error="USERBOT_POOL_EXHAUSTED")

    async def fetch_music(
        self,
        url: str,
        url_hash: str,
        archive_channel_id: int = 0,
        timeout_sec: Optional[float] = None,
        _from_prefetch: bool = False,
    ) -> UserbotMusicResult:
        target_ch = int(archive_channel_id or MUSIC_ARCHIVE_CHANNEL_ID or BRIDGE_CHANNEL_ID or 0)
        if not self.is_configured or not target_ch:
            return UserbotMusicResult(ok=False, error="USERBOT_NOT_CONFIGURED")

        eff_timeout = float(timeout_sec or max(12.0, USERBOT_TIMEOUT_SECONDS + 4.0))

        # اگر درخواست از سمت کاربر واقعی است، ابتدا کش یا تسک پیش‌واکشی در حال اجرا را چک کن
        if not _from_prefetch:
            cached_pf = self._get_prefetched_music(url_hash)
            if cached_pf is not None:
                return cached_pf

            pending_task = self._prefetch_tasks.get(url_hash)
            if pending_task is not None and not pending_task.done():
                try:
                    pf_res = await asyncio.wait_for(asyncio.shield(pending_task), timeout=eff_timeout)
                    if isinstance(pf_res, UserbotMusicResult) and (pf_res.ok or pf_res.not_found):
                        return pf_res
                except Exception:
                    pass
                cached_pf = self._get_prefetched_music(url_hash)
                if cached_pf is not None:
                    return cached_pf

        ref = self._get_msg_ref(url_hash)
        preferred_idx = ref[0] if ref else None
        cached_bot_msg_id = ref[1] if ref else 0
        cached_bot_msg = ref[2] if ref else None

        candidates = self._pick_slot_order(preferred_idx=preferred_idx)
        if not candidates:
            return UserbotMusicResult(ok=False, error="NO_HEALTHY_USERBOT")

        lock_wait = 0.8 if _from_prefetch else 2.5
        max_tries = 1 if _from_prefetch else 2

        for slot in candidates[:max_tries]:
            try:
                await asyncio.wait_for(slot.lock.acquire(), timeout=lock_wait)
            except asyncio.TimeoutError:
                continue

            try:
                if not slot.is_available:
                    continue
                if not await slot.ensure_connected():
                    continue

                bot_msg = None
                used_cached_msg = False
                if cached_bot_msg is not None and slot.index == preferred_idx:
                    # پیام ویدیو از قبل در RAM آماده است: بدون get_messages و بدون مکث ۱.۲ ثانیه‌ای
                    bot_msg = cached_bot_msg
                    used_cached_msg = True
                    gap = time.monotonic() - slot.last_request_end
                    if slot.last_request_end > 0 and gap < 0.15:
                        await asyncio.sleep(0.15 - gap)
                else:
                    await self._respect_min_gap(slot)
                    if cached_bot_msg_id and slot.index == preferred_idx:
                        try:
                            fetched = await slot.client.get_messages(slot._target_entity, ids=cached_bot_msg_id)
                            if fetched and _find_music_button_coords(fetched) is not None:
                                bot_msg = fetched
                                used_cached_msg = True
                        except Exception:
                            bot_msg = None

                if bot_msg is None:
                    if _from_prefetch:
                        # پیش‌واکشی نباید دوباره لینک را ارسال کند؛ فقط روی پیام ویدیوی آماده کلیک می‌کند
                        return UserbotMusicResult(ok=False, error="PREFETCH_NO_MSG_REF")

                    msgs, err = await self._send_url_and_collect_media(slot, url, timeout_sec=eff_timeout)
                    if err.startswith("LIMIT_OR_SUB:"):
                        slot.mark_cooldown(6 * 3600, err)
                        continue
                    if err == "NOT_FOUND":
                        slot.mark_success()
                        return UserbotMusicResult(ok=False, not_found=True, error="NOT_FOUND")
                    for m in msgs:
                        if _find_music_button_coords(m) is not None:
                            bot_msg = m
                            break
                    if bot_msg is None:
                        slot.mark_success()
                        return UserbotMusicResult(ok=False, error="NO_MUSIC_BUTTON")

                audio_msg, click_err, edited_hint = await self._click_and_collect_audio(
                    slot, bot_msg, timeout_sec=eff_timeout
                )

                # اگر دکمه پیام کش‌شده منقضی شده بود، مرجع کش را پاک کن و برای کاربر واقعی یک‌بار لینک را تازه بفرست
                if (
                    not audio_msg
                    and used_cached_msg
                    and click_err.startswith(("CLICK_ERR:", "NO_BUTTON"))
                ):
                    self._msg_refs.pop(url_hash, None)
                    if _from_prefetch:
                        return UserbotMusicResult(ok=False, error=click_err)
                    await self._respect_min_gap(slot)
                    msgs, err = await self._send_url_and_collect_media(slot, url, timeout_sec=eff_timeout)
                    if err.startswith("LIMIT_OR_SUB:"):
                        slot.mark_cooldown(6 * 3600, err)
                        continue
                    if err == "NOT_FOUND":
                        slot.mark_success()
                        return UserbotMusicResult(ok=False, not_found=True, error="NOT_FOUND")
                    fresh_bot_msg = next(
                        (m for m in msgs if _find_music_button_coords(m) is not None), None
                    )
                    if fresh_bot_msg is None:
                        slot.mark_success()
                        return UserbotMusicResult(ok=False, error="NO_MUSIC_BUTTON")
                    self._save_msg_ref(url_hash, slot.index, int(fresh_bot_msg.id), fresh_bot_msg)
                    audio_msg, click_err, edited_hint = await self._click_and_collect_audio(
                        slot, fresh_bot_msg, timeout_sec=eff_timeout
                    )

                if click_err.startswith("LIMIT_OR_SUB:"):
                    slot.mark_cooldown(6 * 3600, click_err)
                    continue
                if click_err == "NOT_FOUND":
                    slot.mark_success()
                    return UserbotMusicResult(ok=False, not_found=True, error="NOT_FOUND")
                if not audio_msg:
                    # پیش‌واکشی پس‌زمینه هرگز نباید اکانت سالم را به‌خاطر نبود موزیک در ویدیو وارد Cooldown کند
                    if _from_prefetch:
                        slot.last_request_end = time.monotonic()
                        return UserbotMusicResult(ok=False, error=click_err)
                    slot.mark_cooldown(30, f"Music click failed: {click_err}")
                    continue

                _, _, _, dur, raw_artist, raw_title = _classify_tg_message_media(audio_msg)
                artist, title = _clean_audio_artist_title(
                    raw_artist,
                    raw_title,
                    str(getattr(audio_msg, "raw_text", "") or ""),
                    fallback_hint=edited_hint,
                )

                ch_mid, t_err = await _transfer_media_server_side(
                    slot,
                    target_ch,
                    audio_msg,
                    clean_caption=f"🎵 {artist} - {title}".strip(" -") if (artist or title) else "🎵 Archive Track",
                    is_video=False,
                )
                if not ch_mid:
                    slot.mark_cooldown(120, f"Audio transfer failed: {t_err}")
                    continue

                slot.mark_success()
                res = UserbotMusicResult(
                    ok=True,
                    channel_id=target_ch,
                    message_id=ch_mid,
                    artist=artist,
                    title=title,
                    duration=dur,
                    account_index=slot.index,
                    from_prefetch=_from_prefetch,
                )
                self._save_prefetched_music(url_hash, res)

                log.info(
                    "Userbot [%s] %s music for %s -> ch=%s mid=%s (%s - %s)",
                    slot.name,
                    "prefetched" if _from_prefetch else "fetched",
                    url_hash[:10],
                    target_ch,
                    ch_mid,
                    artist,
                    title,
                )
                return res

            except FloodWaitError as fw:
                wait_s = max(60, int(getattr(fw, "seconds", 300) or 300) + 15)
                slot.mark_cooldown(wait_s, f"FloodWait {wait_s}s")
                continue
            except (AuthKeyUnregisteredError, UserDeactivatedBanError, UserDeactivatedError) as auth_exc:
                slot.mark_cooldown(0, f"Auth error: {type(auth_exc).__name__}", permanent=True)
                await slot.disconnect()
                continue
            except Exception as exc:
                slot.mark_cooldown(180, f"{type(exc).__name__}: {str(exc)[:100]}")
                continue
            finally:
                if slot.lock.locked():
                    slot.lock.release()

        return UserbotMusicResult(ok=False, error="USERBOT_MUSIC_FAILED")

    def get_status_report(self) -> Dict[str, Any]:
        return {
            "telethon_installed": _TELETHON_AVAILABLE,
            "enabled": USERBOT_ENABLED,
            "configured": self.is_configured,
            "target_bot": f"@{USERBOT_TARGET_BOT}",
            "total_accounts": len(self._slots),
            "healthy_accounts": self.healthy_count(),
            "prefetch_cached": len(self._prefetch_results),
            "prefetch_inflight": len(self._prefetch_tasks),
            "accounts": [s.snapshot() for s in self._slots],
        }


userbot_pool = UserbotPool()
