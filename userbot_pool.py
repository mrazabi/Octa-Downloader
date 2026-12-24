"""
استخر چنداکانتی Userbot (MTProto / Telethon) جهت اتصال فوق‌سریع به @VoiceShazamBot:
- رفع قطعی باگ کلیک ناخواسته روی دکمه «❌ آهنگ اشتباه ❌» و پیام‌های تبلیغاتی ربات مقصد
- استخراج دقیق نام خواننده و آهنگ هم از تگ فایل MP3 و هم از کپشن ویرایش‌شده @VoiceShazamBot
- انتقال آنی سمت سرور تلگرام با forward_messages(drop_author=True) (~150ms، صفر بایت ترافیک Railway)
- پیش‌اتصال خودکار (Warmup) در استارتاپ برای حذف تأخیر Handshake و get_entity در اولین درخواست
- بازگشت فوری بدون مکث اضافه به محض رسیدن ویدیوی تکی + قطع خودکار پس از بیکاری برای Serverless
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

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
    from telethon.tl.functions.channels import GetChannelsRequest
    from telethon.tl.types import (
        DocumentAttributeAudio,
        DocumentAttributeVideo,
        InputChannel,
        InputPeerChannel,
        PeerChannel,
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

# پیام‌های تبلیغاتی ربات مقصد که باید کاملاً نادیده گرفته شوند
_AD_TEXT_RE = re.compile(
    r"(?:ربات\s*مشابه|ربات\s*خودتو\s*بساز|ربات\s*خود\s*را\s*ایجاد|رایگان|"
    r"create\s*your\s*own\s*bot|similar\s*bot|make\s*your\s*bot|реклам|создать\s*бот)",
    re.IGNORECASE,
)

# پیام‌های موقت/انتظار ربات مقصد
_PROGRESS_TEXT_RE = re.compile(
    r"(?:loading|downloading|searching|processing|wait|please\s+wait|در\s*حال|کمی\s*صبر|لطفا\s*صبر|"
    r"загруз|подожд|поиск|обработ|⏳|🔎|🔍|🔄)",
    re.IGNORECASE,
)

# محدودیت، عضویت اجباری (Force-Sub) یا سقف روزانه
_LIMIT_OR_SUB_RE = re.compile(
    r"(?:subscribe|join\s+(?:the\s+|our\s+)?channel|must\s+join|limit\s+reached|daily\s+limit|"
    r"buy\s+premium|upgrade|عضو\s*(?:کانال|چنل)|عضویت\s*اجباری|سقف\s*(?:روزانه|مجاز)|محدودیت|"
    r"подпиш|лимит|премиум|ограничен)",
    re.IGNORECASE,
)

# پاسخ قطعی «آهنگ پیدا نشد»
_NOT_FOUND_RE = re.compile(
    r"(?:not\s+found|no\s+results|nothing\s+found|couldn'?t\s+(?:find|recognize|identify)|"
    r"failed\s+to\s+recognize|پیدا\s*نشد|یافت\s*نشد|شناسایی\s*نشد|موزیک.*ندار|آهنگ.*پیدا\s*نشد|"
    r"не\s*найден|ничего\s*не\s*найдено|не\s*удалось\s*распознать)",
    re.IGNORECASE,
)

# دکمه‌های منفی/غیرمرتبط که هرگز نباید رویشان کلیک شود (جلوگیری از کلیک روی «❌ آهنگ اشتباه ❌»)
_NEGATIVE_BTN_RE = re.compile(
    r"(?:❌|👎|🚫|اشتباه|غلط|نادرست|wrong|incorrect|bad|error|هنرمند|خواننده|artist|"
    r"متن|شعر|lyrics|ایجاد|بساز|ربات|create|similar|channel|کانال|تبلیغ|حمایت|donate|"
    r"premium|buy|google|spotify|youtube|apple|deezer|yandex|vk\b|неправильн|ошибк)",
    re.IGNORECASE,
)

# دکمه مثبت شناسایی موسیقی زیر ویدیوی @VoiceShazamBot
_POSITIVE_MUSIC_BTN_RE = re.compile(
    r"(?:شناسایی\s*موسیقی|شناسایی\s*موزیک|تشخیص\s*موسیقی|تشخیص\s*موزیک|پیدا\s*کردن\s*موسیقی|"
    r"find\s*music|recognize|shazam|🎵|🎶|найти\s*музык|распознат)",
    re.IGNORECASE,
)

_MAX_REF_CACHE = 500
_REF_TTL_SEC = 1800.0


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
    error: str = ""


class _UserbotSlot:
    """نماینده یک اکانت واسط مستقل با اتصال گرم، قفل مجزا و Circuit Breaker."""

    def __init__(self, index: int, session_str: str) -> None:
        self.index = index
        self.name = f"ub-{index + 1}"
        self._session_str = session_str.strip()
        self.lock = asyncio.Lock()

        self.client: Optional[Any] = None
        self._target_entity: Optional[Any] = None
        self._target_id: int = 0
        self._channel_cache: Dict[int, Any] = {}

        self._active_queue: Optional[asyncio.Queue] = None
        self._handler_registered: bool = False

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

        if not self.client.is_connected():
            await self.client.connect()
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

        if self._target_entity is None:
            self._target_entity = await self.client.get_entity(USERBOT_TARGET_BOT)
            self._target_id = int(getattr(self._target_entity, "id", 0) or 0)

        if not self._handler_registered and self._target_id:
            async def _on_new_msg(ev: Any) -> None:
                q = self._active_queue
                if q is not None and getattr(ev, "message", None) is not None:
                    try:
                        q.put_nowait(("new", ev.message))
                    except Exception:
                        pass

            async def _on_edit_msg(ev: Any) -> None:
                q = self._active_queue
                if q is not None and getattr(ev, "message", None) is not None:
                    try:
                        q.put_nowait(("edit", ev.message))
                    except Exception:
                        pass

            self.client.add_event_handler(
                _on_new_msg, events.NewMessage(chats=self._target_id, incoming=True)
            )
            self.client.add_event_handler(
                _on_edit_msg, events.MessageEdited(chats=self._target_id, incoming=True)
            )
            self._handler_registered = True

        self.last_used_at = time.monotonic()
        return True

    async def resolve_channel(self, channel_id: int) -> Any:
        if channel_id in self._channel_cache:
            return self._channel_cache[channel_id]
        assert self.client is not None

        entity = None
        try:
            entity = await self.client.get_input_entity(channel_id)
        except Exception:
            pass

        if entity is None:
            s = str(channel_id)
            raw_id = int(s[4:]) if s.startswith("-100") else abs(int(channel_id))
            try:
                entity = await self.client.get_entity(PeerChannel(raw_id))
            except Exception:
                try:
                    res = await self.client(GetChannelsRequest([InputChannel(raw_id, 0)]))
                    if getattr(res, "chats", None):
                        ch = res.chats[0]
                        entity = InputPeerChannel(ch.id, ch.access_hash)
                except Exception as exc:
                    log.warning("Userbot [%s] channel resolve failed for %s: %s", self.name, channel_id, exc)
                    entity = InputPeerChannel(raw_id, 0)

        self._channel_cache[channel_id] = entity
        return entity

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
# توابع کمکی تشخیص نوع رسانه، دکمه موزیک و انتقال آنی سمت سرور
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


def _find_music_button_coords(msg: Any, allow_list_fallback: bool = False) -> Optional[Tuple[int, int]]:
    """
    پیدا کردن دکمه «شناسایی موسیقی» با محافظت کامل در برابر دکمه‌های منفی
    (هرگز روی «❌ آهنگ اشتباه ❌»، «جستجو بر اساس هنرمند»، یا دکمه‌های تبلیغاتی کلیک نمی‌کند).
    """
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
            if not text or _NEGATIVE_BTN_RE.search(text):
                continue
            if _POSITIVE_MUSIC_BTN_RE.search(text):
                return (r_idx, c_idx)
            if allow_list_fallback and fallback_cb is None and text not in ("🔎", "🔍"):
                fallback_cb = (r_idx, c_idx)

    return fallback_cb if allow_list_fallback else None


def _parse_artist_title_from_text(text: str) -> Tuple[str, str]:
    """استخراج نام آهنگ و خواننده از کپشن ویرایش‌شده @VoiceShazamBot (مثل Akharin Didar — AzizSolMusic)."""
    if not text:
        return "", ""
    for line in text.strip().splitlines():
        clean = re.sub(r"@\w+", "", line).strip(" -_|•🎵🎶🎧🎙🎤")
        if not clean or "shazam" in clean.lower() or "source" in clean.lower():
            continue
        for sep in (" — ", " – ", " - "):
            if sep in clean:
                left, right = clean.split(sep, 1)
                left, right = left.strip(), right.strip()
                if left and right:
                    # در @VoiceShazamBot فرمت معمولاً «Title — Artist» است
                    return right[:100], left[:120]
        return "", clean[:120]
    return "", ""


def _clean_audio_artist_title(
    raw_artist: str,
    raw_title: str,
    audio_caption: str,
    hint_artist: str = "",
    hint_title: str = "",
) -> Tuple[str, str]:
    """پاک‌سازی آیدی @VoiceShazamBot و جایگزینی با نام واقعی خواننده و آهنگ."""
    a = re.sub(r"@\w+", "", raw_artist or "").strip(" -_|•")
    t = re.sub(r"@\w+", "", raw_title or "").strip(" -_|•")

    if not a and hint_artist:
        a = hint_artist.strip()
    if not t and hint_title:
        t = hint_title.strip()

    if not t and audio_caption:
        ca, ct = _parse_artist_title_from_text(audio_caption)
        a = a or ca
        t = t or ct

    return a[:100], t[:120]


async def _transfer_media_server_side(
    slot: _UserbotSlot,
    target_channel_id: int,
    source_msg: Any,
    clean_caption: str,
) -> Optional[int]:
    """
    انتقال فوق‌سریع سمت سرور تلگرام (~150ms، صفر بایت ترافیک Railway):
    ابتدا forward_messages با drop_author=True (یک RPC سبک) اجرا می‌شود؛
    چون ربات هنگام تحویل به کاربر با copyMessage کپشن اختصاصی خودش را جایگزین می‌کند.
    """
    assert slot.client is not None
    dest = await slot.resolve_channel(target_channel_id)
    try:
        fwd = await slot.client.forward_messages(
            entity=dest,
            messages=source_msg,
            drop_author=True,
        )
        msg_obj = fwd[0] if isinstance(fwd, list) and fwd else fwd
        mid = int(getattr(msg_obj, "id", 0) or 0)
        if mid:
            return mid
    except Exception as exc:
        log.debug("Userbot [%s] drop_author forward failed (%s); trying send_file", slot.name, exc)

    try:
        sent = await slot.client.send_file(
            entity=dest,
            file=source_msg.media,
            caption=clean_caption[:200],
            supports_streaming=True,
        )
        mid = int(getattr(sent, "id", 0) or 0)
        if mid:
            return mid
    except Exception as exc2:
        log.warning("Userbot [%s] channel transfer failed: %s", slot.name, exc2)
    return None


# =========================================================
# مدیر استخر چنداکانتی Userbot
# =========================================================

class UserbotPool:
    def __init__(self) -> None:
        self._slots: List[_UserbotSlot] = []
        self._rr_index: int = 0
        self._watchdog_task: Optional[asyncio.Task] = None
        self._warmup_task: Optional[asyncio.Task] = None
        self._msg_refs: OrderedDict[str, Tuple[int, int, float]] = OrderedDict()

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

    async def warmup(self) -> None:
        """پیش‌اتصال گرم اکانت‌ها در پس‌زمینه جهت حذف تأخیر ۲ تا ۴ ثانیه‌ای اولین درخواست."""
        if not self.is_configured:
            return
        for slot in self._slots:
            if not slot.is_available:
                continue
            try:
                async with slot.lock:
                    if await slot.ensure_connected():
                        if BRIDGE_CHANNEL_ID:
                            await slot.resolve_channel(BRIDGE_CHANNEL_ID)
                        if MUSIC_ARCHIVE_CHANNEL_ID and MUSIC_ARCHIVE_CHANNEL_ID != BRIDGE_CHANNEL_ID:
                            await slot.resolve_channel(MUSIC_ARCHIVE_CHANNEL_ID)
                        log.info("Userbot [%s] warmed up (%s)", slot.name, slot.account_label)
            except Exception as exc:
                log.warning("Userbot [%s] warmup skipped: %s", slot.name, exc)

    def start_watchdog(self) -> None:
        if not self._slots:
            return
        if self._warmup_task is None or self._warmup_task.done():
            self._warmup_task = asyncio.create_task(self.warmup())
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
                        log.info(
                            "Userbot [%s] idle for %ds; disconnecting for serverless sleep",
                            slot.name,
                            USERBOT_IDLE_DISCONNECT_SECONDS,
                        )
                        await slot.disconnect()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.debug("Userbot watchdog error: %s", exc)

    async def close(self) -> None:
        for task in (self._warmup_task, self._watchdog_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await asyncio.gather(*(s.disconnect() for s in self._slots), return_exceptions=True)

    def _save_msg_ref(self, url_hash: str, slot_idx: int, bot_msg_id: int) -> None:
        if not url_hash or not bot_msg_id:
            return
        self._msg_refs[url_hash] = (slot_idx, bot_msg_id, time.monotonic())
        self._msg_refs.move_to_end(url_hash)
        while len(self._msg_refs) > _MAX_REF_CACHE:
            self._msg_refs.popitem(last=False)

    def _get_msg_ref(self, url_hash: str) -> Optional[Tuple[int, int]]:
        item = self._msg_refs.get(url_hash)
        if not item:
            return None
        slot_idx, bot_msg_id, ts = item
        if (time.monotonic() - ts) > _REF_TTL_SEC:
            self._msg_refs.pop(url_hash, None)
            return None
        self._msg_refs.move_to_end(url_hash)
        return slot_idx, bot_msg_id

    def _pick_slot_order(self, preferred_idx: Optional[int] = None) -> List[_UserbotSlot]:
        if not self._slots:
            return []
        n = len(self._slots)
        start = self._rr_index % n
        self._rr_index = (self._rr_index + 1) % n

        ordered = [
            self._slots[(start + i) % n]
            for i in range(n)
            if self._slots[(start + i) % n].is_available
        ]
        # اولویت با اکانت‌های متصل و آزاد برای حداکثر سرعت
        idle_connected = [s for s in ordered if not s.lock.locked() and s.is_connected]
        idle_cold = [s for s in ordered if not s.lock.locked() and not s.is_connected]
        busy_slots = [s for s in ordered if s.lock.locked()]
        result = idle_connected + idle_cold + busy_slots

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

            collected: Dict[int, Any] = {}
            deadline = time.monotonic() + timeout_sec
            settle_deadline: Optional[float] = None
            limit_err = ""

            while True:
                now = time.monotonic()
                eff_deadline = min(deadline, settle_deadline) if settle_deadline is not None else deadline
                rem = eff_deadline - now
                if rem <= 0:
                    break

                try:
                    ev_kind, msg = await asyncio.wait_for(q.get(), timeout=rem)
                except asyncio.TimeoutError:
                    break

                mid = int(getattr(msg, "id", 0) or 0)
                if mid <= sent_id:
                    continue

                mtype, _, _, _, _, _ = _classify_tg_message_media(msg)
                txt = str(getattr(msg, "raw_text", "") or "").strip()

                if mtype in ("video", "photo"):
                    collected[mid] = msg
                    gid = getattr(msg, "grouped_id", None)
                    if gid:
                        settle_deadline = time.monotonic() + 0.75
                    elif _find_music_button_coords(msg) is not None:
                        # ویدیوی تکی همراه با دکمه موزیک آماده است؛ بدون مکث اضافی فوری برگرد!
                        break
                    else:
                        settle_deadline = time.monotonic() + 0.25
                    continue

                if txt and not collected:
                    if _AD_TEXT_RE.search(txt):
                        continue
                    if _LIMIT_OR_SUB_RE.search(txt):
                        limit_err = f"LIMIT_OR_SUB:{txt[:100]}"
                        break
                    if _NOT_FOUND_RE.search(txt):
                        return [], "NOT_FOUND"
                    if _PROGRESS_TEXT_RE.search(txt):
                        continue

            if limit_err:
                return [], limit_err

            items = [collected[k] for k in sorted(collected.keys())]
            return items, ""
        finally:
            slot._active_queue = None

    async def _click_and_collect_audio(
        self,
        slot: _UserbotSlot,
        bot_msg: Any,
        timeout_sec: float,
    ) -> Tuple[Optional[Any], str, str, str]:
        """
        کلیک دقیق روی دکمه «🎵 شناسایی موسیقی 🎵» و دریافت فایل MP3 برگشتی:
        - پیام ویرایش‌شده ویدیو (edit روی bot_msg.id) هرگز دوباره کلیک نمی‌شود (رفع باگ کلیک روی «❌ آهنگ اشتباه ❌»)
        - نام خواننده و آهنگ از کپشن ویرایش‌شده ویدیو نیز استخراج می‌شود تا عنوان فایل کامل و تمیز باشد.
        خروجی: (audio_msg, error, hint_artist, hint_title)
        """
        assert slot.client is not None
        coords = _find_music_button_coords(bot_msg, allow_list_fallback=False)
        if coords is None:
            return None, "NO_BUTTON", "", ""

        bot_msg_id = int(getattr(bot_msg, "id", 0) or 0)
        q: asyncio.Queue = asyncio.Queue()
        slot._active_queue = q
        hint_artist = ""
        hint_title = ""

        try:
            r_idx, c_idx = coords
            try:
                await bot_msg.click(r_idx, c_idx)
            except Exception as click_exc:
                return None, f"CLICK_ERR:{click_exc}", "", ""

            deadline = time.monotonic() + timeout_sec
            clicked_list_item = False

            while True:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    ev_kind, msg = await asyncio.wait_for(q.get(), timeout=rem)
                except asyncio.TimeoutError:
                    break

                mid = int(getattr(msg, "id", 0) or 0)
                mtype, _, _, _, _, _ = _classify_tg_message_media(msg)
                txt = str(getattr(msg, "raw_text", "") or "").strip()

                # ۱) فایل صوتی MP3 رسید!
                if mtype == "audio":
                    return msg, "", hint_artist, hint_title

                # ۲) اگر همان پیام ویدیوی قبلی ویرایش شد، فقط نام خواننده/آهنگ را از کپشن جدیدش بخوان و هرگز رویش کلیک نکن!
                if mid <= bot_msg_id or ev_kind == "edit":
                    if mid == bot_msg_id and txt:
                        ha, ht = _parse_artist_title_from_text(txt)
                        if ha:
                            hint_artist = ha
                        if ht:
                            hint_title = ht
                    continue

                # ۳) پیام‌های تبلیغاتی ربات مقصد را نادیده بگیر
                if txt and _AD_TEXT_RE.search(txt):
                    continue

                # ۴) بررسی پیام‌های متنی جدید (محدودیت / پیدا نشد / در حال جستجو)
                if txt:
                    if _LIMIT_OR_SUB_RE.search(txt):
                        return None, f"LIMIT_OR_SUB:{txt[:100]}", hint_artist, hint_title
                    if _NOT_FOUND_RE.search(txt):
                        return None, "NOT_FOUND", hint_artist, hint_title
                    if _PROGRESS_TEXT_RE.search(txt):
                        continue

                # ۵) فقط اگر یک پیام متنی جدید با لیست انتخاب چند آهنگ آمد، روی گزینه اول کلیک کن
                if not clicked_list_item and mtype == "none" and getattr(msg, "buttons", None):
                    first_btn = _find_music_button_coords(msg, allow_list_fallback=True)
                    if first_btn is not None:
                        clicked_list_item = True
                        try:
                            await msg.click(first_btn[0], first_btn[1])
                        except Exception:
                            pass
                        continue

            return None, "TIMEOUT", hint_artist, hint_title
        finally:
            slot._active_queue = None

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
                await asyncio.wait_for(slot.lock.acquire(), timeout=2.0)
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
                    slot.mark_cooldown(25, "No media response (timeout)")
                    continue

                bridge_items: List[Dict[str, Any]] = []
                has_video = False
                max_dur = 0
                has_music_btn = False
                main_bot_msg_id = 0

                for m in msgs:
                    mtype, _, h, dur, _, _ = _classify_tg_message_media(m)
                    if mtype not in ("video", "photo"):
                        continue
                    mid_in_ch = await _transfer_media_server_side(
                        slot, target_ch, m, clean_caption=f"ub:{mtype}"
                    )
                    if not mid_in_ch:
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
                    if _find_music_button_coords(m) is not None:
                        has_music_btn = True
                        main_bot_msg_id = int(m.id)

                if not bridge_items:
                    slot.mark_cooldown(45, "Failed to transfer media to bridge channel")
                    continue

                slot.mark_success()
                if main_bot_msg_id:
                    self._save_msg_ref(url_hash, slot.index, main_bot_msg_id)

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
                slot.mark_cooldown(60, f"{type(exc).__name__}: {str(exc)[:100]}")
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
    ) -> UserbotMusicResult:
        target_ch = int(archive_channel_id or MUSIC_ARCHIVE_CHANNEL_ID or BRIDGE_CHANNEL_ID or 0)
        if not self.is_configured or not target_ch:
            return UserbotMusicResult(ok=False, error="USERBOT_NOT_CONFIGURED")

        eff_timeout = float(timeout_sec or (USERBOT_TIMEOUT_SECONDS + 2.0))
        ref = self._get_msg_ref(url_hash)
        preferred_idx = ref[0] if ref else None
        cached_bot_msg_id = ref[1] if ref else 0

        candidates = self._pick_slot_order(preferred_idx=preferred_idx)
        if not candidates:
            return UserbotMusicResult(ok=False, error="NO_HEALTHY_USERBOT")

        for slot in candidates[:2]:
            try:
                await asyncio.wait_for(slot.lock.acquire(), timeout=2.0)
            except asyncio.TimeoutError:
                continue

            try:
                if not slot.is_available:
                    continue
                if not await slot.ensure_connected():
                    continue
                await self._respect_min_gap(slot)

                bot_msg = None
                if cached_bot_msg_id and slot.index == preferred_idx:
                    try:
                        fetched = await slot.client.get_messages(slot._target_entity, ids=cached_bot_msg_id)
                        if fetched and _find_music_button_coords(fetched) is not None:
                            bot_msg = fetched
                    except Exception:
                        bot_msg = None

                if bot_msg is None:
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
                            self._save_msg_ref(url_hash, slot.index, int(m.id))
                            break
                    if bot_msg is None:
                        slot.mark_success()
                        return UserbotMusicResult(ok=False, error="NO_MUSIC_BUTTON")

                audio_msg, click_err, hint_artist, hint_title = await self._click_and_collect_audio(
                    slot, bot_msg, timeout_sec=eff_timeout
                )
                if click_err.startswith("LIMIT_OR_SUB:"):
                    slot.mark_cooldown(6 * 3600, click_err)
                    continue
                if click_err == "NOT_FOUND":
                    slot.mark_success()
                    return UserbotMusicResult(ok=False, not_found=True, error="NOT_FOUND")
                if not audio_msg:
                    slot.mark_cooldown(25, f"Music click failed: {click_err}")
                    continue

                _, _, _, dur, raw_artist, raw_title = _classify_tg_message_media(audio_msg)
                artist, title = _clean_audio_artist_title(
                    raw_artist=raw_artist,
                    raw_title=raw_title,
                    audio_caption=str(getattr(audio_msg, "raw_text", "") or ""),
                    hint_artist=hint_artist,
                    hint_title=hint_title,
                )

                ch_mid = await _transfer_media_server_side(
                    slot,
                    target_ch,
                    audio_msg,
                    clean_caption=f"🎵 {artist} - {title}".strip(" -") if (artist or title) else "🎵 Archive Track",
                )
                if not ch_mid:
                    slot.mark_cooldown(45, "Failed to transfer audio to archive channel")
                    continue

                slot.mark_success()
                log.info(
                    "Userbot [%s] fetched music for %s -> ch=%s mid=%s (%s - %s)",
                    slot.name,
                    url_hash[:10],
                    target_ch,
                    ch_mid,
                    artist,
                    title,
                )
                return UserbotMusicResult(
                    ok=True,
                    channel_id=target_ch,
                    message_id=ch_mid,
                    artist=artist,
                    title=title,
                    duration=dur,
                    account_index=slot.index,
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
                slot.mark_cooldown(60, f"{type(exc).__name__}: {str(exc)[:100]}")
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
            "accounts": [s.snapshot() for s in self._slots],
        }


userbot_pool = UserbotPool()
