"""
ماژول مدیریت کردیت ثابت، تنظیمات پویا (Dynamic Config با کش رم ۶۰ ثانیه‌ای)،
محافظ‌های سرور رایگان Railway و پنل شیشه‌ای خوانا و تمام‌عرض ادمین (/panel).

ویژگی‌های کلیدی:
- ریست روزانه ساعت ۰۰:۰۰ به وقت رسمی تهران (UTC+03:30)
- اشتراک کامل کردیت و تنظیمات بین @octadownloaderbot و @AIOctabot از طریق Upstash Redis
- سیاست Core-First همراه با Retry آنی و ردیابی نود مبدأ (حذف قطعی Split-Brain در قفل‌ها و Refund کردیت)
- مصرف حداقلی دستورات Core Redis با پیش‌بررسی MGET، اجرای EXPIRE فقط در اولین ثبت روز و حذف کلیدهای منفی hd_bonus
- پنل دو مرحله‌ای کاملاً خوانا: دکمه‌های تمام‌عرض در هر تب + صفحه ویرایش اختصاصی با دکمه‌های بزرگ ۵۰/۵۰
- کلید زنده روشن/خاموش کردن لایه سریع Userbot و پیش‌واکشی خودکار موزیک در تب حفاظت سرور
- محدوده‌های امن سخت‌کدشده (Hard Guardrails) و پاک‌سازی خودکار دیکشنری‌های پشتیبان روزانه در RAM
"""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx

from config import CORE_REDIS_ACCOUNT, EXTRA_REDIS_ACCOUNTS
from redis_pool import redis_pool

log = logging.getLogger("octa.credits")

TEHRAN_TZ = timezone(timedelta(hours=3, minutes=30))

CONFIG_REDIS_KEY = "octa:config:credits"
CONFIG_CACHE_TTL_SEC = 60.0
DAILY_KEY_EXPIRE_SEC = 48 * 3600
USER_LOCK_TTL_SEC = 360
GENERAL_LOCK_TTL_SEC = 240
QUOTA_COOLDOWN_SEC = 1800.0
MAX_MEM_TRACKED = 2000


# =========================================================
# ۱. اسکیمای تنظیمات پویا و محدوده‌های امن (Hard Guardrails)
# =========================================================

def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def _has_force_sub_channel() -> bool:
    return bool(os.getenv("FORCE_SUB_CHANNEL_ID", "").strip())


@dataclass
class CreditSettings:
    daily_credits: int = 4
    cost_720: int = 1
    cost_1080: int = 2
    cost_long_mp3: int = 1
    mp3_free_max_min: int = 20
    max_mp3_min: int = 90
    max_720_min: int = 25
    max_720_mb: int = 180
    max_1080_min: int = 15
    max_1080_mb: int = 250
    global_daily_mb: int = 2500
    cooldown_sec: int = 120
    userbot_enabled: bool = True
    userbot_prefetch_music: bool = True
    mtproto_enabled: bool = True
    private_only_1080: bool = True
    force_sub_1080: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# مشخصات هر فیلد برای پنل ادمین و Guardrails:
# (emoji, label_fa, min_val, max_val, step, unit_fa, tab)
NUMERIC_FIELD_SPECS: Dict[str, Tuple[str, str, int, int, int, str, str]] = {
    "daily_credits": ("💳", "کردیت روزانه هر کاربر", 1, 50, 1, "کردیت", "credits"),
    "cost_720": ("🎬", "هزینه کیفیت 720p", 0, 10, 1, "کردیت", "credits"),
    "cost_1080": ("💎", "هزینه کیفیت 1080p", 0, 10, 1, "کردیت", "credits"),
    "cost_long_mp3": ("🎧", "هزینه MP3 طولانی", 0, 10, 1, "کردیت", "credits"),
    "mp3_free_max_min": ("🆓", "مرز MP3 رایگان", 1, 60, 5, "دقیقه", "limits"),
    "max_mp3_min": ("⏱", "سقف مدت MP3", 20, 180, 10, "دقیقه", "limits"),
    "max_720_min": ("🎬", "سقف مدت 720p", 5, 60, 5, "دقیقه", "limits"),
    "max_720_mb": ("📦", "سقف حجم 720p", 50, 350, 25, "MB", "limits"),
    "max_1080_min": ("💎", "سقف مدت 1080p", 5, 45, 5, "دقیقه", "limits"),
    "max_1080_mb": ("📦", "سقف حجم 1080p", 50, 350, 25, "MB", "limits"),
    "global_daily_mb": ("📊", "قطع‌کن ترافیک روزانه کل", 250, 10000, 250, "MB", "guard"),
    "cooldown_sec": ("⏳", "فاصله Cooldown دانلود HD", 0, 600, 30, "ثانیه", "guard"),
}

# (emoji, label_fa, tab)
BOOL_FIELD_SPECS: Dict[str, Tuple[str, str, str]] = {
    "userbot_enabled": ("⚡", "لایه سریع Userbot", "guard"),
    "userbot_prefetch_music": ("🎵", "پیش‌واکشی خودکار موزیک", "guard"),
    "mtproto_enabled": ("🚀", "سرویس کمکی بالای 50MB", "guard"),
    "private_only_1080": ("🔒", "1080p فقط در پی‌وی", "guard"),
    "force_sub_1080": ("📢", "قفل عضویت کانال 1080p", "guard"),
}


def build_default_settings() -> CreditSettings:
    raw = {
        "daily_credits": _env_int("DAILY_HD_CREDITS", 4),
        "cost_720": _env_int("COST_720_CREDITS", 1),
        "cost_1080": _env_int("COST_1080_CREDITS", 2),
        "cost_long_mp3": _env_int("COST_LONG_MP3_CREDITS", 1),
        "mp3_free_max_min": _env_int("MP3_FREE_MAX_MINUTES", 20),
        "max_mp3_min": _env_int("MAX_MP3_MINUTES", 90),
        "max_720_min": _env_int("MAX_720_MINUTES", 25),
        "max_720_mb": _env_int("MAX_720_MB", 180),
        "max_1080_min": _env_int("MAX_1080_MINUTES", 15),
        "max_1080_mb": _env_int("MAX_1080_MB", 250),
        "global_daily_mb": _env_int("GLOBAL_DAILY_HD_MB", 2500),
        "cooldown_sec": _env_int("HD_COOLDOWN_SECONDS", 120),
        "userbot_enabled": _env_bool("USERBOT_ENABLED", True),
        "userbot_prefetch_music": _env_bool("USERBOT_PREFETCH_MUSIC", True),
        "mtproto_enabled": _env_bool("MTPROTO_UPLOADER_ENABLED", True),
        "private_only_1080": _env_bool("PRIVATE_ONLY_1080", True),
        "force_sub_1080": _has_force_sub_channel(),
    }
    return sanitize_settings(raw)


def sanitize_settings(data: Dict[str, Any]) -> CreditSettings:
    base = CreditSettings()
    clean: Dict[str, Any] = base.to_dict()

    for field_name, (_, _, min_v, max_v, _, _, _) in NUMERIC_FIELD_SPECS.items():
        val = data.get(field_name, clean[field_name])
        try:
            iv = int(val)
        except (TypeError, ValueError):
            iv = int(clean[field_name])
        clean[field_name] = max(min_v, min(max_v, iv))

    for field_name in BOOL_FIELD_SPECS:
        val = data.get(field_name, clean[field_name])
        if isinstance(val, bool):
            clean[field_name] = val
        elif isinstance(val, str):
            clean[field_name] = val.strip().lower() in ("1", "true", "yes", "on")
        else:
            clean[field_name] = bool(val)

    if clean["max_mp3_min"] < clean["mp3_free_max_min"]:
        clean["max_mp3_min"] = clean["mp3_free_max_min"]

    return CreditSettings(**clean)


# =========================================================
# ۲. لایه ارتباط Core-First و ضد-Split-Brain با Upstash Redis
# =========================================================

def _discover_upstash_endpoints() -> List[Tuple[str, str]]:
    found: List[Tuple[str, str]] = []
    seen_urls = set()

    def _add(url: Any, token: Any) -> None:
        u = str(url or "").strip().rstrip("/")
        t = str(token or "").strip()
        if u.startswith("http") and t and u not in seen_urls:
            seen_urls.add(u)
            found.append((u, t))

    if CORE_REDIS_ACCOUNT:
        _add(CORE_REDIS_ACCOUNT.url, CORE_REDIS_ACCOUNT.token)
    for acc in EXTRA_REDIS_ACCOUNTS:
        _add(acc.url, acc.token)

    core_node = getattr(redis_pool, "_core", None)
    if core_node and getattr(core_node, "account", None):
        _add(core_node.account.url, core_node.account.token)
    for node in getattr(redis_pool, "_pool", None) or ():
        acc = getattr(node, "account", None)
        if acc:
            _add(acc.url, acc.token)

    _add(os.getenv("UPSTASH_REDIS_REST_URL"), os.getenv("UPSTASH_REDIS_REST_TOKEN"))
    raw_extra = os.getenv("UPSTASH_EXTRA_REDIS", "").strip()
    if raw_extra:
        for entry in re.split(r"[,;\n]+", raw_extra):
            if "|" in entry:
                u, t = entry.split("|", 1)
                _add(u, t)
    for i in range(2, 11):
        _add(os.getenv(f"UPSTASH_REDIS_REST_URL_{i}"), os.getenv(f"UPSTASH_REDIS_REST_TOKEN_{i}"))

    return found


@dataclass
class CreditReservation:
    ok: bool
    user_id: int
    date_str: str
    cost: int
    daily_spent: int = 0
    bonus_spent: int = 0
    remaining_daily: int = 0
    remaining_bonus: int = 0
    daily_limit: int = 4
    is_admin: bool = False
    error: str = ""
    endpoint_idx: int = 0


class CreditsManager:
    """مدیریت مرکزی تنظیمات پویا، کردیت ثابت، قفل هم‌زمانی، Cooldown و سقف سراسری."""

    def __init__(self) -> None:
        self._http: Optional[httpx.AsyncClient] = None
        self._http_loop_id: Optional[int] = None
        self._endpoints: List[Tuple[str, str]] = []
        self._quota_blocked_until: Dict[int, float] = {}

        self._cached_settings: CreditSettings = build_default_settings()
        self._cache_loaded_at: float = 0.0
        self._config_lock = asyncio.Lock()

        self._mem_date: str = self.today_str()
        self._mem_daily: Dict[str, int] = {}
        self._mem_global_mb: Dict[str, int] = {}
        self._mem_locks: Dict[int, Tuple[str, float]] = {}
        self._mem_gen_locks: Dict[int, Tuple[str, float]] = {}
        self._mem_cooldowns: Dict[int, float] = {}
        self._hd_lock_nodes: Dict[int, int] = {}
        self._gen_lock_nodes: Dict[int, int] = {}

    def _get_http(self) -> httpx.AsyncClient:
        loop_id = id(asyncio.get_running_loop())
        if self._http is None or self._http.is_closed or self._http_loop_id != loop_id:
            self._http = httpx.AsyncClient(
                http2=False,
                timeout=httpx.Timeout(8.0, connect=4.0),
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=8),
            )
            self._http_loop_id = loop_id
        return self._http

    async def close(self) -> None:
        if self._http and not self._http.is_closed:
            try:
                await self._http.aclose()
            except Exception:
                pass
        self._http = None
        self._http_loop_id = None

    def _ensure_endpoints(self) -> List[Tuple[str, str]]:
        if not self._endpoints:
            self._endpoints = _discover_upstash_endpoints()
        return self._endpoints

    def _prune_mem_caches(self, today: str) -> None:
        """پاک‌سازی خودکار کش‌های روزانه و منقضی در RAM برای جلوگیری از نشت حافظه."""
        if today != self._mem_date:
            self._mem_daily.clear()
            self._mem_global_mb.clear()
            self._mem_date = today

        now = time.time()
        if len(self._mem_locks) > MAX_MEM_TRACKED:
            for uid in [u for u, (_, exp) in self._mem_locks.items() if exp <= now]:
                self._mem_locks.pop(uid, None)
                self._hd_lock_nodes.pop(uid, None)
        if len(self._mem_gen_locks) > MAX_MEM_TRACKED:
            for uid in [u for u, (_, exp) in self._mem_gen_locks.items() if exp <= now]:
                self._mem_gen_locks.pop(uid, None)
                self._gen_lock_nodes.pop(uid, None)
        if len(self._mem_cooldowns) > MAX_MEM_TRACKED:
            for uid in [u for u, exp in self._mem_cooldowns.items() if exp <= now]:
                self._mem_cooldowns.pop(uid, None)

    @staticmethod
    def _is_quota_err(status_code: int, text: str) -> bool:
        if status_code in (402, 429):
            return True
        low = (text or "").lower()
        return any(
            k in low
            for k in (
                "max requests",
                "limit exceeded",
                "daily request",
                "monthly request",
                "quota",
                "rate limit",
                "too many requests",
                "over limit",
                "readonly",
            )
        )

    def _is_quota_blocked(self, idx: int) -> bool:
        return time.monotonic() < self._quota_blocked_until.get(idx, 0.0)

    def _active_primary_idx(self) -> int:
        endpoints = self._ensure_endpoints()
        if not endpoints:
            return -1
        for i in range(len(endpoints)):
            if not self._is_quota_blocked(i):
                return i
        return min(range(len(endpoints)), key=lambda i: self._quota_blocked_until.get(i, 0.0))

    async def _send_to_endpoint(
        self, idx: int, cmd: List[Any]
    ) -> Tuple[bool, Any, bool]:
        """ارسال یک دستور به نود مشخص همراه با یک Retry آنی برای خطاهای موقت کانکشن.
        خروجی: (ok, result, quota_tripped)
        """
        endpoints = self._ensure_endpoints()
        if idx < 0 or idx >= len(endpoints):
            return False, None, False

        url, token = endpoints[idx]
        client = self._get_http()
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

        for attempt in range(2):
            try:
                resp = await client.post(url, headers=headers, json=cmd, timeout=6.0)
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict) and not data.get("error"):
                        self._quota_blocked_until.pop(idx, None)
                        return True, data.get("result"), False
                    err_txt = str((data or {}).get("error") or "")
                    if self._is_quota_err(200, err_txt):
                        self._quota_blocked_until[idx] = time.monotonic() + QUOTA_COOLDOWN_SEC
                        log.warning("Credits Redis endpoint #%d quota exceeded: %s", idx, err_txt[:120])
                        return False, None, True
                    log.warning("Credits Redis endpoint #%d error: %s", idx, err_txt[:120])
                    return False, None, False

                if self._is_quota_err(resp.status_code, resp.text):
                    self._quota_blocked_until[idx] = time.monotonic() + QUOTA_COOLDOWN_SEC
                    log.warning("Credits Redis endpoint #%d HTTP %d (quota)", idx, resp.status_code)
                    return False, None, True

                if attempt == 0 and resp.status_code >= 500:
                    await asyncio.sleep(0.15)
                    continue
                log.warning("Credits Redis endpoint #%d HTTP %d", idx, resp.status_code)
                return False, None, False
            except (httpx.RemoteProtocolError, httpx.ReadError, httpx.ConnectError, httpx.TimeoutException) as exc:
                if attempt == 0:
                    await asyncio.sleep(0.15)
                    continue
                log.debug("Credits Redis endpoint #%d transient error: %s", idx, exc)
                return False, None, False
            except Exception as exc:
                log.debug("Credits Redis endpoint #%d unexpected error: %s", idx, exc)
                return False, None, False

        return False, None, False

    async def _redis_cmd_with_node(
        self,
        cmd: List[Any],
        preferred_idx: Optional[int] = None,
        failover_only_on_quota: bool = True,
    ) -> Tuple[bool, Any, int]:
        """
        اجرای ایمن دستور Redis با جلوگیری از Split-Brain:
        - اگر preferred_idx داده شده باشد (مثل آزادسازی قفل یا Refund)، مستقیماً روی همان نود اجرا می‌شود.
        - در حالت عادی همیشه نود فعال اصلی (Core=0) را با یک Retry آنی می‌زند و فقط هنگام خطای واقعی سهمیه (Quota)
          روی نود پشتیبان سوییچ می‌کند تا در خطاهای لحظه‌ای شبکه، داده بین دو دیتابیس دوپاره نشود.
        """
        endpoints = self._ensure_endpoints()
        if not endpoints:
            return False, None, -1

        if preferred_idx is not None and 0 <= preferred_idx < len(endpoints):
            ok, res, quota_hit = await self._send_to_endpoint(preferred_idx, cmd)
            if ok:
                return True, res, preferred_idx
            if not quota_hit:
                return False, None, -1

        start_idx = self._active_primary_idx()
        if start_idx < 0:
            return False, None, -1

        order = [start_idx] + [i for i in range(len(endpoints)) if i != start_idx]
        for idx in order:
            if idx == preferred_idx:
                continue
            if idx != start_idx and self._is_quota_blocked(idx):
                continue
            ok, res, quota_hit = await self._send_to_endpoint(idx, cmd)
            if ok:
                return True, res, idx
            if failover_only_on_quota and not quota_hit:
                # خطای لحظه‌ای شبکه روی نود اصلی: به نود دیگری سوییچ نکن تا Split-Brain رخ ندهد
                return False, None, -1

        return False, None, -1

    async def _redis_cmd(self, cmd: List[Any]) -> Tuple[bool, Any]:
        ok, res, _ = await self._redis_cmd_with_node(cmd)
        return ok, res

    @staticmethod
    def tehran_now() -> datetime:
        return datetime.now(TEHRAN_TZ)

    @classmethod
    def today_str(cls) -> str:
        return cls.tehran_now().strftime("%Y-%m-%d")

    @classmethod
    def time_until_reset_fa(cls) -> str:
        now = cls.tehran_now()
        tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        delta_sec = max(60, int((tomorrow - now).total_seconds()))
        hours = delta_sec // 3600
        mins = (delta_sec % 3600) // 60
        if hours > 0 and mins > 0:
            return f"{hours} ساعت و {mins} دقیقه"
        if hours > 0:
            return f"{hours} ساعت"
        return f"{mins} دقیقه"

    # ---------------------------------------------------------
    # خواندن و نوشتن تنظیمات پویا (Dynamic Config + کش رم ۶۰ ثانیه‌ای)
    # ---------------------------------------------------------

    async def get_settings(self, force_refresh: bool = False) -> CreditSettings:
        now = time.monotonic()
        if (
            not force_refresh
            and self._cache_loaded_at > 0
            and (now - self._cache_loaded_at) < CONFIG_CACHE_TTL_SEC
        ):
            return self._cached_settings

        async with self._config_lock:
            now = time.monotonic()
            if (
                not force_refresh
                and self._cache_loaded_at > 0
                and (now - self._cache_loaded_at) < CONFIG_CACHE_TTL_SEC
            ):
                return self._cached_settings

            ok, raw = await self._redis_cmd(["GET", CONFIG_REDIS_KEY])
            if ok and raw:
                try:
                    parsed = json.loads(str(raw))
                    if isinstance(parsed, dict):
                        self._cached_settings = sanitize_settings(parsed)
                        self._cache_loaded_at = time.monotonic()
                        return self._cached_settings
                except Exception as exc:
                    log.warning("Invalid JSON in %s; falling back to defaults: %s", CONFIG_REDIS_KEY, exc)

            if self._cache_loaded_at == 0:
                self._cached_settings = build_default_settings()
            self._cache_loaded_at = time.monotonic()
            return self._cached_settings

    async def save_settings(self, new_settings: CreditSettings) -> Tuple[CreditSettings, int]:
        """ذخیره تنظیمات فقط روی نود اصلی فعال (حذف Broadcast دوازده‌نودی و حفظ سهمیه Upstash)."""
        sanitized = sanitize_settings(new_settings.to_dict())
        encoded = json.dumps(sanitized.to_dict(), ensure_ascii=False, separators=(",", ":"))
        ok, _, _ = await self._redis_cmd_with_node(["SET", CONFIG_REDIS_KEY, encoded])
        self._cached_settings = sanitized
        self._cache_loaded_at = time.monotonic()
        return sanitized, (1 if ok else 0)

    async def step_numeric_setting(
        self, field_name: str, direction: int, multiplier: int = 1
    ) -> Tuple[CreditSettings, str]:
        if field_name not in NUMERIC_FIELD_SPECS:
            return await self.get_settings(), "تنظیم نامعتبر است."

        _, label, min_v, max_v, step, unit, _ = NUMERIC_FIELD_SPECS[field_name]
        mult = max(1, min(10, int(multiplier or 1)))
        cur = await self.get_settings(force_refresh=True)
        d = cur.to_dict()
        old_val = int(d[field_name])
        delta = step * mult * (1 if direction >= 0 else -1)
        new_val = max(min_v, min(max_v, old_val + delta))
        if new_val == old_val:
            bound_msg = f"حداکثر مجاز ({max_v} {unit})" if direction >= 0 else f"حداقل مجاز ({min_v} {unit})"
            return cur, f"⚠️ {label} در {bound_msg} قرار دارد."

        d[field_name] = new_val
        saved, _ = await self.save_settings(sanitize_settings(d))
        actual_val = getattr(saved, field_name)
        return saved, f"✅ {label}: {actual_val} {unit}"

    async def toggle_bool_setting(self, field_name: str) -> Tuple[CreditSettings, str]:
        if field_name not in BOOL_FIELD_SPECS:
            return await self.get_settings(), "تنظیم نامعتبر است."

        _, label, _ = BOOL_FIELD_SPECS[field_name]
        cur = await self.get_settings(force_refresh=True)
        d = cur.to_dict()
        next_val = not bool(d[field_name])

        if field_name == "force_sub_1080" and next_val and not _has_force_sub_channel():
            return cur, "⚠️ ابتدا متغیر FORCE_SUB_CHANNEL_ID را در Railway تنظیم کنید."

        d[field_name] = next_val
        saved, _ = await self.save_settings(sanitize_settings(d))
        state_fa = "روشن ✅" if getattr(saved, field_name) else "خاموش ⚪"
        return saved, f"{label}: {state_fa}"

    async def reset_to_defaults(self) -> CreditSettings:
        defaults = build_default_settings()
        saved, _ = await self.save_settings(defaults)
        return saved

    # ---------------------------------------------------------
    # محاسبه هزینه هر درخواست (مدل کردیت ثابت)
    # ---------------------------------------------------------

    def compute_action_cost(
        self,
        settings: CreditSettings,
        action_kind: str,
        duration_sec: int = 0,
    ) -> int:
        kind = (action_kind or "").strip().lower()
        if kind in ("480", "standard"):
            return 0
        if kind == "720":
            return int(settings.cost_720)
        if kind in ("1080", "hd"):
            return int(settings.cost_1080)
        if kind == "mp3":
            if duration_sec <= 0 or duration_sec <= (int(settings.mp3_free_max_min) * 60):
                return 0
            return int(settings.cost_long_mp3)
        return 0

    # ---------------------------------------------------------
    # موجودی، رزرو اتمیک و بازگشت کردیت (MGET بهینه + بدون ساخت کلید منفی)
    # ---------------------------------------------------------

    async def get_user_balance(self, user_id: int) -> Dict[str, Any]:
        settings = await self.get_settings()
        date_str = self.today_str()
        self._prune_mem_caches(date_str)
        daily_key = f"octa:hd_credit:{date_str}:{user_id}"
        bonus_key = f"octa:hd_bonus:{user_id}"

        ok_m, raw_pair = await self._redis_cmd(["MGET", daily_key, bonus_key])
        if ok_m and isinstance(raw_pair, list) and len(raw_pair) >= 2:
            used_daily = max(0, int(raw_pair[0] or 0))
            bonus = max(0, int(raw_pair[1] or 0))
        else:
            used_daily = max(0, int(self._mem_daily.get(daily_key, 0)))
            bonus = 0

        daily_limit = int(settings.daily_credits)
        rem_daily = max(0, daily_limit - used_daily)

        return {
            "date": date_str,
            "daily_limit": daily_limit,
            "used_daily": used_daily,
            "remaining_daily": rem_daily,
            "bonus_credits": bonus,
            "total_available": rem_daily + bonus,
            "reset_in_fa": self.time_until_reset_fa(),
        }

    def _insufficient_credit_error(
        self, cost: int, total_avail: int, daily_limit: int
    ) -> str:
        return (
            f"🔋 کردیت کیفیت بالای شما برای این درخواست کافی نیست.\n"
            f"• هزینه این گزینه: {cost} کردیت\n"
            f"• موجودی فعلی شما: {total_avail} از {daily_limit} کردیت\n"
            f"🕒 ریست خودکار: {self.time_until_reset_fa()} دیگر (ساعت ۰۰:۰۰ تهران)"
        )

    async def reserve_credits(
        self,
        user_id: int,
        cost: int,
        is_admin: bool = False,
    ) -> CreditReservation:
        settings = await self.get_settings()
        date_str = self.today_str()
        self._prune_mem_caches(date_str)
        daily_limit = int(settings.daily_credits)

        if is_admin or cost <= 0:
            return CreditReservation(
                ok=True,
                user_id=user_id,
                date_str=date_str,
                cost=0,
                remaining_daily=daily_limit,
                daily_limit=daily_limit,
                is_admin=is_admin,
            )

        daily_key = f"octa:hd_credit:{date_str}:{user_id}"
        bonus_key = f"octa:hd_bonus:{user_id}"

        # ۱) پیش‌بررسی سریع با یک دستور واحد MGET (رد کردن درخواست فاقد موجودی با ۱ دستور و بدون ساخت کلید منفی)
        ok_m, raw_pair, used_idx = await self._redis_cmd_with_node(["MGET", daily_key, bonus_key])
        if not ok_m or not isinstance(raw_pair, list) or len(raw_pair) < 2:
            cur_mem = int(self._mem_daily.get(daily_key, 0))
            if cur_mem + cost > daily_limit:
                rem = max(0, daily_limit - cur_mem)
                return CreditReservation(
                    ok=False,
                    user_id=user_id,
                    date_str=date_str,
                    cost=cost,
                    remaining_daily=rem,
                    daily_limit=daily_limit,
                    error=self._insufficient_credit_error(cost, rem, daily_limit),
                )
            self._mem_daily[daily_key] = cur_mem + cost
            return CreditReservation(
                ok=True,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                daily_spent=cost,
                remaining_daily=max(0, daily_limit - (cur_mem + cost)),
                daily_limit=daily_limit,
                endpoint_idx=-1,
            )

        cur_daily = max(0, int(raw_pair[0] or 0))
        cur_bonus = max(0, int(raw_pair[1] or 0))
        rem_daily_est = max(0, daily_limit - cur_daily)

        if (rem_daily_est + cur_bonus) < cost:
            return CreditReservation(
                ok=False,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                remaining_daily=rem_daily_est,
                remaining_bonus=cur_bonus,
                daily_limit=daily_limit,
                error=self._insufficient_credit_error(cost, rem_daily_est + cur_bonus, daily_limit),
            )

        # ۲) حالت صرفاً برداشت از کردیت هدیه (سهمیه روزانه از قبل تمام شده)
        if rem_daily_est == 0:
            ok_bd, new_bonus_raw, _ = await self._redis_cmd_with_node(
                ["DECRBY", bonus_key, int(cost)], preferred_idx=used_idx
            )
            new_bonus = int(new_bonus_raw or -1) if ok_bd else -1
            if ok_bd and new_bonus >= 0:
                return CreditReservation(
                    ok=True,
                    user_id=user_id,
                    date_str=date_str,
                    cost=cost,
                    daily_spent=0,
                    bonus_spent=cost,
                    remaining_daily=0,
                    remaining_bonus=new_bonus,
                    daily_limit=daily_limit,
                    endpoint_idx=used_idx,
                )
            if ok_bd:
                await self._redis_cmd_with_node(
                    ["INCRBY", bonus_key, int(cost)], preferred_idx=used_idx
                )
            bal = await self.get_user_balance(user_id)
            return CreditReservation(
                ok=False,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                remaining_daily=bal["remaining_daily"],
                remaining_bonus=bal["bonus_credits"],
                daily_limit=daily_limit,
                error=self._insufficient_credit_error(cost, bal["total_available"], daily_limit),
            )

        # ۳) کسر اتمیک از سهمیه روزانه (و در صورت نیاز تکمیل از کردیت هدیه)
        ok_inc, new_used_raw, _ = await self._redis_cmd_with_node(
            ["INCRBY", daily_key, int(cost)], preferred_idx=used_idx
        )
        if not ok_inc:
            return CreditReservation(
                ok=False,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                remaining_daily=rem_daily_est,
                remaining_bonus=cur_bonus,
                daily_limit=daily_limit,
                error="⚠️ خطای موقت در بررسی اعتبار؛ لطفاً چند ثانیه بعد دوباره تلاش کنید.",
            )

        new_used = int(new_used_raw or 0)
        if new_used == int(cost):
            await self._redis_cmd_with_node(
                ["EXPIRE", daily_key, DAILY_KEY_EXPIRE_SEC], preferred_idx=used_idx
            )

        if new_used <= daily_limit:
            return CreditReservation(
                ok=True,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                daily_spent=cost,
                bonus_spent=0,
                remaining_daily=max(0, daily_limit - new_used),
                remaining_bonus=cur_bonus,
                daily_limit=daily_limit,
                endpoint_idx=used_idx,
            )

        # بخش مازاد بر سهمیه روزانه (مثلاً ۱ کردیت از روزانه + ۱ کردیت از هدیه)
        overflow = min(cost, new_used - daily_limit)
        daily_part = cost - overflow
        await self._redis_cmd_with_node(
            ["DECRBY", daily_key, int(overflow)], preferred_idx=used_idx
        )

        if cur_bonus >= overflow:
            ok_bd, new_bonus_raw, _ = await self._redis_cmd_with_node(
                ["DECRBY", bonus_key, int(overflow)], preferred_idx=used_idx
            )
            new_bonus = int(new_bonus_raw or -1) if ok_bd else -1
            if ok_bd and new_bonus >= 0:
                return CreditReservation(
                    ok=True,
                    user_id=user_id,
                    date_str=date_str,
                    cost=cost,
                    daily_spent=daily_part,
                    bonus_spent=overflow,
                    remaining_daily=0,
                    remaining_bonus=new_bonus,
                    daily_limit=daily_limit,
                    endpoint_idx=used_idx,
                )
            if ok_bd:
                await self._redis_cmd_with_node(
                    ["INCRBY", bonus_key, int(overflow)], preferred_idx=used_idx
                )

        if daily_part > 0:
            await self._redis_cmd_with_node(
                ["DECRBY", daily_key, int(daily_part)], preferred_idx=used_idx
            )

        bal = await self.get_user_balance(user_id)
        return CreditReservation(
            ok=False,
            user_id=user_id,
            date_str=date_str,
            cost=cost,
            remaining_daily=bal["remaining_daily"],
            remaining_bonus=bal["bonus_credits"],
            daily_limit=daily_limit,
            error=self._insufficient_credit_error(cost, bal["total_available"], daily_limit),
        )

    async def refund_credits(self, reservation: Optional[CreditReservation]) -> None:
        if not reservation or not reservation.ok or reservation.is_admin:
            return

        target_idx: Optional[int] = (
            reservation.endpoint_idx
            if (reservation.endpoint_idx >= 0 and not self._is_quota_blocked(reservation.endpoint_idx))
            else None
        )

        if reservation.daily_spent > 0:
            daily_key = f"octa:hd_credit:{reservation.date_str}:{reservation.user_id}"
            if reservation.endpoint_idx == -1:
                self._mem_daily[daily_key] = max(
                    0, int(self._mem_daily.get(daily_key, 0)) - reservation.daily_spent
                )
            else:
                ok, new_val, used_idx = await self._redis_cmd_with_node(
                    ["DECRBY", daily_key, int(reservation.daily_spent)],
                    preferred_idx=target_idx,
                )
                if ok and int(new_val or 0) < 0:
                    await self._redis_cmd_with_node(
                        ["SET", daily_key, "0", "EX", DAILY_KEY_EXPIRE_SEC],
                        preferred_idx=used_idx,
                    )
                elif not ok:
                    self._mem_daily[daily_key] = max(
                        0, int(self._mem_daily.get(daily_key, 0)) - reservation.daily_spent
                    )

        if reservation.bonus_spent > 0 and reservation.endpoint_idx != -1:
            bonus_key = f"octa:hd_bonus:{reservation.user_id}"
            await self._redis_cmd_with_node(
                ["INCRBY", bonus_key, int(reservation.bonus_spent)],
                preferred_idx=target_idx,
            )

    # ---------------------------------------------------------
    # قفل هم‌زمانی فردی (با ردیابی نود مبدأ)، Cooldown و قطع‌کن سراسری ترافیک
    # ---------------------------------------------------------

    async def acquire_user_lock(
        self, user_id: int, job_id: str, is_admin: bool = False
    ) -> Tuple[bool, str]:
        if is_admin or not user_id:
            return True, ""
        self._prune_mem_caches(self.today_str())
        lock_key = f"octa:hd_lock:{user_id}"
        ok, res, used_idx = await self._redis_cmd_with_node(
            ["SET", lock_key, job_id or "active", "NX", "EX", USER_LOCK_TTL_SEC]
        )
        if ok:
            if res == "OK":
                self._hd_lock_nodes[user_id] = used_idx
                return True, ""
            return False, "⏳ شما هم‌اکنون یک دانلود باکیفیت در حال اجرا دارید. لطفاً تا پایان آن صبر کنید یا ابتدا آن را لغو نمایید."

        now = time.time()
        existing = self._mem_locks.get(user_id)
        if existing and existing[1] > now:
            return False, "⏳ شما هم‌اکنون یک دانلود باکیفیت در حال اجرا دارید. لطفاً تا پایان آن صبر کنید."
        self._mem_locks[user_id] = (job_id or "active", now + USER_LOCK_TTL_SEC)
        self._hd_lock_nodes.pop(user_id, None)
        return True, ""

    async def release_user_lock(self, user_id: int, is_admin: bool = False) -> None:
        if is_admin or not user_id:
            return
        self._mem_locks.pop(user_id, None)
        node_idx = self._hd_lock_nodes.pop(user_id, None)
        await self._redis_cmd_with_node(
            ["DEL", f"octa:hd_lock:{user_id}"],
            preferred_idx=node_idx,
        )

    async def acquire_general_lock(
        self, user_id: int, job_id: str, is_admin: bool = False
    ) -> Tuple[bool, str]:
        if is_admin or not user_id:
            return True, ""
        self._prune_mem_caches(self.today_str())
        lock_key = f"octa:dl_lock:{user_id}"
        ok, res, used_idx = await self._redis_cmd_with_node(
            ["SET", lock_key, job_id or "active", "NX", "EX", GENERAL_LOCK_TTL_SEC]
        )
        if ok:
            if res == "OK":
                self._gen_lock_nodes[user_id] = used_idx
                return True, ""
            return False, "⏳ یک لینک دیگر برای شما در حال دانلود است؛ لطفاً چند لحظه تا پایان آن صبر کنید."

        now = time.time()
        existing = self._mem_gen_locks.get(user_id)
        if existing and existing[1] > now:
            return False, "⏳ یک لینک دیگر برای شما در حال دانلود است؛ لطفاً چند لحظه تا پایان آن صبر کنید."
        self._mem_gen_locks[user_id] = (job_id or "active", now + GENERAL_LOCK_TTL_SEC)
        self._gen_lock_nodes.pop(user_id, None)
        return True, ""

    async def release_general_lock(self, user_id: int, is_admin: bool = False) -> None:
        if is_admin or not user_id:
            return
        self._mem_gen_locks.pop(user_id, None)
        node_idx = self._gen_lock_nodes.pop(user_id, None)
        await self._redis_cmd_with_node(
            ["DEL", f"octa:dl_lock:{user_id}"],
            preferred_idx=node_idx,
        )

    async def check_cooldown(self, user_id: int, is_admin: bool = False) -> Tuple[bool, int]:
        if is_admin or not user_id:
            return True, 0
        settings = await self.get_settings()
        if settings.cooldown_sec <= 0:
            return True, 0

        cd_key = f"octa:hd_cd:{user_id}"
        ok, ttl_raw = await self._redis_cmd(["TTL", cd_key])
        if ok:
            ttl = int(ttl_raw or -2)
            if ttl > 0:
                return False, ttl
            return True, 0

        exp = self._mem_cooldowns.get(user_id, 0.0)
        rem = int(exp - time.time())
        return (rem <= 0), max(0, rem)

    async def set_cooldown(self, user_id: int, is_admin: bool = False) -> None:
        if is_admin or not user_id:
            return
        settings = await self.get_settings()
        if settings.cooldown_sec <= 0:
            return
        self._prune_mem_caches(self.today_str())
        cd_key = f"octa:hd_cd:{user_id}"
        self._mem_cooldowns[user_id] = time.time() + int(settings.cooldown_sec)
        await self._redis_cmd(["SET", cd_key, "1", "EX", int(settings.cooldown_sec)])

    async def get_global_daily_mb_used(self) -> int:
        date_str = self.today_str()
        self._prune_mem_caches(date_str)
        key = f"octa:hd_global_mb:{date_str}"
        ok, raw = await self._redis_cmd(["GET", key])
        if ok:
            return max(0, int(raw or 0))
        return max(0, int(self._mem_global_mb.get(key, 0)))

    async def check_global_daily_cap(
        self, estimated_mb: int = 0, is_admin: bool = False
    ) -> Tuple[bool, int, int]:
        settings = await self.get_settings()
        cap_mb = int(settings.global_daily_mb)
        used_mb = await self.get_global_daily_mb_used()
        if is_admin:
            return True, used_mb, cap_mb
        if used_mb >= cap_mb or (estimated_mb > 0 and (used_mb + estimated_mb) > int(cap_mb * 1.15)):
            return False, used_mb, cap_mb
        return True, used_mb, cap_mb

    async def record_global_upload_mb(self, size_bytes: int) -> int:
        mb = max(1, int(round(size_bytes / (1024 * 1024)))) if size_bytes > 0 else 0
        if mb <= 0:
            return await self.get_global_daily_mb_used()
        date_str = self.today_str()
        self._prune_mem_caches(date_str)
        key = f"octa:hd_global_mb:{date_str}"
        ok, new_val, used_idx = await self._redis_cmd_with_node(["INCRBY", key, mb])
        if ok:
            total_mb = int(new_val or 0)
            if total_mb == mb:
                await self._redis_cmd_with_node(
                    ["EXPIRE", key, DAILY_KEY_EXPIRE_SEC], preferred_idx=used_idx
                )
            return total_mb
        self._mem_global_mb[key] = int(self._mem_global_mb.get(key, 0)) + mb
        return self._mem_global_mb[key]

    # ---------------------------------------------------------
    # قالب متن دستور /credits برای کاربران
    # ---------------------------------------------------------

    async def format_user_credits_text(self, user_id: int, is_admin: bool = False) -> str:
        s = await self.get_settings()
        bal = await self.get_user_balance(user_id)
        bonus_line = (
            f"\n🎁 کردیت هدیه: <b>{bal['bonus_credits']}</b>"
            if bal["bonus_credits"] > 0
            else ""
        )
        admin_badge = " (مدیر سیستم — نامحدود ♾️)" if is_admin else ""
        return (
            f"🔋 <b>وضعیت کردیت کیفیت بالای شما</b>{admin_badge}\n\n"
            f"• باقی‌مانده امروز: <b>{bal['remaining_daily']} از {bal['daily_limit']}</b> کردیت{bonus_line}\n"
            f"• ریست خودکار: <b>{bal['reset_in_fa']} دیگر</b> (ساعت ۰۰:۰۰ تهران)\n\n"
            f"📋 <b>نرخ ثابت دانلودها:</b>\n"
            f"• ویدیوی 480p (پیش‌فرض): <b>رایگان</b>\n"
            f"• فایل صوتی MP3 تا {s.mp3_free_max_min} دقیقه: <b>رایگان</b>\n"
            f"• فایل صوتی MP3 ({s.mp3_free_max_min} تا {s.max_mp3_min} دقیقه): <b>{s.cost_long_mp3} کردیت</b>\n"
            f"• ویدیوی 720p (تا {s.max_720_min} دقیقه / {s.max_720_mb}MB): <b>{s.cost_720} کردیت</b>\n"
            f"• ویدیوی 1080p (تا {s.max_1080_min} دقیقه / {s.max_1080_mb}MB): <b>{s.cost_1080} کردیت</b>\n\n"
            f"💡 این سهمیه بین هر دو ربات <b>@octadownloaderbot</b> و <b>@AIOctabot</b> مشترک است."
        )

    # ---------------------------------------------------------
    # پنل مدیریتی تمام‌عرض و خوانا (/panel) + صفحه ویرایش اختصاصی هر تنظیم
    # ---------------------------------------------------------

    async def render_admin_panel(
        self, tab: str = "credits", confirm_reset: bool = False
    ) -> Tuple[str, Dict[str, Any]]:
        s = await self.get_settings(force_refresh=True)
        used_mb = await self.get_global_daily_mb_used()
        pct_global = int(round((used_mb / max(1, s.global_daily_mb)) * 100))

        tab_norm = tab if tab in ("credits", "limits", "guard") else "credits"
        tab_titles = {
            "credits": "💳 نرخ‌ها و سهمیه کردیت",
            "limits": "📏 سقف‌های مدت، حجم و MP3",
            "guard": "🛡 حفاظت و سرعت سرور",
        }

        lines = [
            f"⚙️ <b>پنل تنظیمات دانلودر — {tab_titles[tab_norm]}</b>",
            f"• مصرف امروز فایل‌های سنگین: <code>{used_mb} / {s.global_daily_mb} MB</code> ({pct_global}%)",
            f"• ریست خودکار: <code>{self.time_until_reset_fa()}</code> دیگر (۰۰:۰۰ تهران)",
            "",
        ]

        if confirm_reset:
            lines.append("⚠️ <b>آیا مطمئن هستید تمام تنظیمات به حالت پیش‌فرض برگردد؟</b>")
            kb = {
                "inline_keyboard": [
                    [
                        {"text": "✅ بله، ریست شود", "callback_data": "adm_cfg:reset_yes"},
                        {"text": "↩️ انصراف", "callback_data": f"adm_cfg:tab:{tab_norm}"},
                    ]
                ]
            }
            return "\n".join(lines), kb

        # خلاصه متنی خوانا از مقادیر تب فعال بالای دکمه‌ها
        lines.append("<b>مقادیر فعلی این بخش:</b>")
        for fname, (em, label, _, _, _, unit, ftab) in NUMERIC_FIELD_SPECS.items():
            if ftab == tab_norm:
                val = getattr(s, fname)
                lines.append(f"• {em} {html.escape(label)}: <code>{val} {unit}</code>")

        if tab_norm == "guard":
            for fname, (em, label, _) in BOOL_FIELD_SPECS.items():
                is_on = bool(getattr(s, fname))
                if fname == "force_sub_1080" and not _has_force_sub_channel():
                    st_txt = "بدون کانال ⚪"
                else:
                    st_txt = "روشن ✅" if is_on else "خاموش ⚪"
                lines.append(f"• {em} {html.escape(label)}: <b>{st_txt}</b>")

        lines.append("")
        lines.append("👇 برای ویرایش هر مورد، روی دکمه آن بزنید:")

        rows: List[List[Dict[str, str]]] = [
            [
                {
                    "text": ("• 🛡 سرور •" if tab_norm == "guard" else "🛡 سرور"),
                    "callback_data": "adm_cfg:tab:guard",
                },
                {
                    "text": ("• 📏 سقف‌ها •" if tab_norm == "limits" else "📏 سقف‌ها"),
                    "callback_data": "adm_cfg:tab:limits",
                },
                {
                    "text": ("• 💳 کردیت‌ها •" if tab_norm == "credits" else "💳 کردیت‌ها"),
                    "callback_data": "adm_cfg:tab:credits",
                },
            ]
        ]

        # دکمه‌های تمام‌عرض (۱ دکمه در هر ردیف) — بدون کوچک‌ترین بریدگی متن فارسی
        for fname, (em, label, _, _, _, unit, ftab) in NUMERIC_FIELD_SPECS.items():
            if ftab != tab_norm:
                continue
            val = getattr(s, fname)
            rows.append(
                [
                    {
                        "text": f"{em} {label}: {val} {unit}  ◀️",
                        "callback_data": f"adm_cfg:edit:{fname}:{tab_norm}",
                    }
                ]
            )

        if tab_norm == "guard":
            for fname, (em, label, _) in BOOL_FIELD_SPECS.items():
                is_on = bool(getattr(s, fname))
                if fname == "force_sub_1080" and not _has_force_sub_channel():
                    icon = "⚪ بدون کانال"
                else:
                    icon = "✅ روشن" if is_on else "⚪ خاموش"
                rows.append(
                    [
                        {
                            "text": f"{em} {label}: {icon}",
                            "callback_data": f"adm_cfg:tog:{fname}:{tab_norm}",
                        }
                    ]
                )

        rows.append(
            [
                {"text": "✖️ بستن", "callback_data": "adm_cfg:close"},
                {"text": "♻️ پیش‌فرض", "callback_data": f"adm_cfg:reset_ask:{tab_norm}"},
                {"text": "🔄 بروزرسانی", "callback_data": f"adm_cfg:tab:{tab_norm}"},
            ]
        )

        return "\n".join(lines), {"inline_keyboard": rows}

    async def render_setting_editor(
        self, field_name: str, tab: str = "credits"
    ) -> Tuple[str, Dict[str, Any]]:
        """صفحه ویرایش اختصاصی یک تنظیم عددی با دکمه‌های بزرگ و خوانای ۵۰/۵۰."""
        if field_name not in NUMERIC_FIELD_SPECS:
            return await self.render_admin_panel(tab=tab)

        s = await self.get_settings(force_refresh=True)
        em, label, min_v, max_v, step, unit, spec_tab = NUMERIC_FIELD_SPECS[field_name]
        back_tab = tab if tab in ("credits", "limits", "guard") else spec_tab
        val = int(getattr(s, field_name))

        text = (
            f"{em} <b>ویرایش تنظیم: {html.escape(label)}</b>\n\n"
            f"• مقدار فعلی: <b><code>{val} {unit}</code></b>\n"
            f"• بازه مجاز: از <code>{min_v}</code> تا <code>{max_v} {unit}</code>\n"
            f"• گام تغییر: <code>{step} {unit}</code>\n\n"
            "تغییرات بلافاصله در دیتابیس مشترک ذخیره و روی هر دو ربات اعمال می‌شوند:"
        )

        rows: List[List[Dict[str, str]]] = [
            [
                {
                    "text": f"➖ کاهش ({step}- {unit})",
                    "callback_data": f"adm_cfg:dec:{field_name}:{back_tab}:1",
                },
                {
                    "text": f"➕ افزایش (+{step} {unit})",
                    "callback_data": f"adm_cfg:inc:{field_name}:{back_tab}:1",
                },
            ]
        ]

        # برای مقادیر با بازه گسترده، دکمه جهش سریع (۳ یا ۴ برابری) هم اضافه می‌کنیم
        if (max_v - min_v) >= (step * 6):
            big_mult = 4 if (max_v - min_v) >= (step * 12) else 3
            big_step = step * big_mult
            rows.append(
                [
                    {
                        "text": f"⏪ کاهش سریع ({big_step}-)",
                        "callback_data": f"adm_cfg:dec:{field_name}:{back_tab}:{big_mult}",
                    },
                    {
                        "text": f"⏩ افزایش سریع (+{big_step})",
                        "callback_data": f"adm_cfg:inc:{field_name}:{back_tab}:{big_mult}",
                    },
                ]
            )

        rows.append(
            [
                {
                    "text": "↩️ بازگشت به لیست تنظیمات",
                    "callback_data": f"adm_cfg:tab:{back_tab}",
                }
            ]
        )
        return text, {"inline_keyboard": rows}


credits_manager = CreditsManager()
