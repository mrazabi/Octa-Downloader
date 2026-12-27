"""
ماژول مدیریت کردیت ثابت، تنظیمات پویا (Dynamic Config با کش رم ۶۰ ثانیه‌ای)،
محافظ‌های سرور رایگان Railway و پنل شیشه‌ای خوانا و تمام‌عرض ادمین (/panel).

ویژگی‌های کلیدی:
- ریست روزانه ساعت ۰۰:۰۰ به وقت رسمی تهران (UTC+03:30)
- اشتراک کامل کردیت و تنظیمات بین @octadownloaderbot و @AIOctabot از طریق Upstash Redis
- پنل دو مرحله‌ای کاملاً خوانا: دکمه‌های تمام‌عرض در هر تب + صفحه ویرایش اختصاصی با دکمه‌های بزرگ ۵۰/۵۰
- کلید زنده روشن/خاموش کردن لایه سریع Userbot و پیش‌واکشی خودکار موزیک در تب حفاظت سرور
- محدوده‌های امن سخت‌کدشده (Hard Guardrails) و قفل هم‌زمانی فردی (HD و دانلود رایگان)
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
# ۲. لایه ارتباط ایمن و همگام با تمام اکانت‌های Upstash Redis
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


class CreditsManager:
    """مدیریت مرکزی تنظیمات پویا، کردیت ثابت، قفل هم‌زمانی، Cooldown و سقف سراسری."""

    def __init__(self) -> None:
        self._http: Optional[httpx.AsyncClient] = None
        self._http_loop_id: Optional[int] = None
        self._endpoints: List[Tuple[str, str]] = []
        self._endpoint_cooldowns: Dict[int, float] = {}

        self._cached_settings: CreditSettings = build_default_settings()
        self._cache_loaded_at: float = 0.0
        self._config_lock = asyncio.Lock()

        self._mem_daily: Dict[str, int] = {}
        self._mem_global_mb: Dict[str, int] = {}
        self._mem_locks: Dict[int, Tuple[str, float]] = {}
        self._mem_gen_locks: Dict[int, Tuple[str, float]] = {}
        self._mem_cooldowns: Dict[int, float] = {}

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

    @staticmethod
    def _is_quota_err(status_code: int, text: str) -> bool:
        if status_code in (402, 429):
            return True
        low = (text or "").lower()
        return any(
            k in low
            for k in ("max requests", "limit exceeded", "quota", "rate limit", "too many requests", "over limit")
        )

    async def _redis_cmd(self, cmd: List[Any]) -> Tuple[bool, Any]:
        """اولویت همیشگی با اکانت Core (اندیس ۰) و Fallback موقت روی Extra فقط هنگام Cooldown کوتاه."""
        endpoints = self._ensure_endpoints()
        if not endpoints:
            return False, None

        client = self._get_http()
        now = time.monotonic()
        indices = list(range(len(endpoints)))
        ready = [i for i in indices if self._endpoint_cooldowns.get(i, 0.0) <= now]
        cooling = sorted(
            (i for i in indices if self._endpoint_cooldowns.get(i, 0.0) > now),
            key=lambda i: (self._endpoint_cooldowns.get(i, 0.0), i),
        )
        # همیشه ابتدا نودهای آماده به ترتیب اولویت (Core=0 اول) و در صورت اختلال همگی، نزدیک‌ترین به آزادشدن
        order = ready if ready else cooling

        for idx in order:
            url, token = endpoints[idx]
            try:
                resp = await client.post(
                    url,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    json=cmd,
                    timeout=6.0,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict) and not data.get("error"):
                        self._endpoint_cooldowns.pop(idx, None)
                        return True, data.get("result")
                    err_txt = str((data or {}).get("error") or "")
                    cd = 1800.0 if self._is_quota_err(200, err_txt) else 45.0
                    self._endpoint_cooldowns[idx] = time.monotonic() + cd
                    log.warning("Credits Redis endpoint #%d error (cd=%ds): %s", idx, int(cd), err_txt[:120])
                else:
                    cd = 1800.0 if self._is_quota_err(resp.status_code, resp.text) else 45.0
                    self._endpoint_cooldowns[idx] = time.monotonic() + cd
                    log.warning("Credits Redis endpoint #%d HTTP %d (cd=%ds)", idx, resp.status_code, int(cd))
            except Exception as exc:
                self._endpoint_cooldowns[idx] = time.monotonic() + 45.0
                log.debug("Upstash endpoint #%d error (cd=45s): %s", idx, exc)
                continue
        return False, None

    async def _redis_broadcast_set(self, key: str, value: str) -> int:
        endpoints = self._ensure_endpoints()
        if not endpoints:
            return 0
        client = self._get_http()

        async def _write_one(url: str, token: str) -> bool:
            try:
                resp = await client.post(
                    url,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    json=["SET", key, value],
                    timeout=6.0,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    return isinstance(data, dict) and not data.get("error")
            except Exception:
                pass
            return False

        results = await asyncio.gather(
            *(_write_one(u, t) for u, t in endpoints), return_exceptions=True
        )
        return sum(1 for r in results if r is True)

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
        sanitized = sanitize_settings(new_settings.to_dict())
        encoded = json.dumps(sanitized.to_dict(), ensure_ascii=False, separators=(",", ":"))
        written = await self._redis_broadcast_set(CONFIG_REDIS_KEY, encoded)
        self._cached_settings = sanitized
        self._cache_loaded_at = time.monotonic()
        return sanitized, written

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
    # موجودی، رزرو اتمیک و بازگشت کردیت (Daily + Bonus)
    # ---------------------------------------------------------

    async def get_user_balance(self, user_id: int) -> Dict[str, Any]:
        settings = await self.get_settings()
        date_str = self.today_str()
        daily_key = f"octa:hd_credit:{date_str}:{user_id}"
        bonus_key = f"octa:hd_bonus:{user_id}"

        ok_d, raw_d = await self._redis_cmd(["GET", daily_key])
        if ok_d:
            used_daily = max(0, int(raw_d or 0))
        else:
            used_daily = max(0, int(self._mem_daily.get(daily_key, 0)))

        ok_b, raw_b = await self._redis_cmd(["GET", bonus_key])
        bonus = max(0, int(raw_b or 0)) if ok_b else 0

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

    async def reserve_credits(
        self,
        user_id: int,
        cost: int,
        is_admin: bool = False,
    ) -> CreditReservation:
        settings = await self.get_settings()
        date_str = self.today_str()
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

        ok_inc, new_used_raw = await self._redis_cmd(["INCRBY", daily_key, int(cost)])
        if not ok_inc:
            cur_mem = int(self._mem_daily.get(daily_key, 0))
            if cur_mem + cost > daily_limit:
                return CreditReservation(
                    ok=False,
                    user_id=user_id,
                    date_str=date_str,
                    cost=cost,
                    remaining_daily=max(0, daily_limit - cur_mem),
                    daily_limit=daily_limit,
                    error=(
                        f"🔋 اعتبار کیفیت بالای امروز شما کافی نیست.\n"
                        f"• نیاز این درخواست: {cost} کردیت | باقی‌مانده شما: {max(0, daily_limit - cur_mem)} از {daily_limit}\n"
                        f"🕒 ریست خودکار: {self.time_until_reset_fa()} دیگر (ساعت ۰۰:۰۰ تهران)"
                    ),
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
            )

        new_used = int(new_used_raw or 0)
        await self._redis_cmd(["EXPIRE", daily_key, DAILY_KEY_EXPIRE_SEC])

        if new_used <= daily_limit:
            ok_b, raw_b = await self._redis_cmd(["GET", bonus_key])
            rem_bonus = max(0, int(raw_b or 0)) if ok_b else 0
            return CreditReservation(
                ok=True,
                user_id=user_id,
                date_str=date_str,
                cost=cost,
                daily_spent=cost,
                bonus_spent=0,
                remaining_daily=max(0, daily_limit - new_used),
                remaining_bonus=rem_bonus,
                daily_limit=daily_limit,
            )

        overflow = min(cost, new_used - daily_limit)
        daily_part = cost - overflow
        await self._redis_cmd(["DECRBY", daily_key, overflow])

        ok_bd, new_bonus_raw = await self._redis_cmd(["DECRBY", bonus_key, overflow])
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
            )

        if ok_bd:
            await self._redis_cmd(["INCRBY", bonus_key, overflow])
        if daily_part > 0:
            await self._redis_cmd(["DECRBY", daily_key, daily_part])

        bal = await self.get_user_balance(user_id)
        return CreditReservation(
            ok=False,
            user_id=user_id,
            date_str=date_str,
            cost=cost,
            remaining_daily=bal["remaining_daily"],
            remaining_bonus=bal["bonus_credits"],
            daily_limit=daily_limit,
            error=(
                f"🔋 کردیت کیفیت بالای شما برای این درخواست کافی نیست.\n"
                f"• هزینه این گزینه: {cost} کردیت\n"
                f"• موجودی فعلی شما: {bal['total_available']} از {daily_limit} کردیت\n"
                f"🕒 ریست خودکار: {bal['reset_in_fa']} دیگر (ساعت ۰۰:۰۰ تهران)"
            ),
        )

    async def refund_credits(self, reservation: Optional[CreditReservation]) -> None:
        if not reservation or not reservation.ok or reservation.is_admin:
            return
        if reservation.daily_spent > 0:
            daily_key = f"octa:hd_credit:{reservation.date_str}:{reservation.user_id}"
            ok, new_val = await self._redis_cmd(["DECRBY", daily_key, int(reservation.daily_spent)])
            if ok and int(new_val or 0) < 0:
                await self._redis_cmd(["SET", daily_key, "0", "EX", DAILY_KEY_EXPIRE_SEC])
            elif not ok:
                self._mem_daily[daily_key] = max(
                    0, int(self._mem_daily.get(daily_key, 0)) - reservation.daily_spent
                )
        if reservation.bonus_spent > 0:
            bonus_key = f"octa:hd_bonus:{reservation.user_id}"
            await self._redis_cmd(["INCRBY", bonus_key, int(reservation.bonus_spent)])

    # ---------------------------------------------------------
    # قفل هم‌زمانی فردی (HD و دانلود رایگان)، Cooldown و قطع‌کن سراسری ترافیک
    # ---------------------------------------------------------

    async def acquire_user_lock(
        self, user_id: int, job_id: str, is_admin: bool = False
    ) -> Tuple[bool, str]:
        if is_admin or not user_id:
            return True, ""
        lock_key = f"octa:hd_lock:{user_id}"
        ok, res = await self._redis_cmd(
            ["SET", lock_key, job_id or "active", "NX", "EX", USER_LOCK_TTL_SEC]
        )
        if ok:
            if res == "OK":
                return True, ""
            return False, "⏳ شما هم‌اکنون یک دانلود باکیفیت در حال اجرا دارید. لطفاً تا پایان آن صبر کنید یا ابتدا آن را لغو نمایید."

        now = time.time()
        existing = self._mem_locks.get(user_id)
        if existing and existing[1] > now:
            return False, "⏳ شما هم‌اکنون یک دانلود باکیفیت در حال اجرا دارید. لطفاً تا پایان آن صبر کنید."
        self._mem_locks[user_id] = (job_id or "active", now + USER_LOCK_TTL_SEC)
        return True, ""

    async def release_user_lock(self, user_id: int, is_admin: bool = False) -> None:
        if is_admin or not user_id:
            return
        self._mem_locks.pop(user_id, None)
        await self._redis_cmd(["DEL", f"octa:hd_lock:{user_id}"])

    async def acquire_general_lock(
        self, user_id: int, job_id: str, is_admin: bool = False
    ) -> Tuple[bool, str]:
        if is_admin or not user_id:
            return True, ""
        lock_key = f"octa:dl_lock:{user_id}"
        ok, res = await self._redis_cmd(
            ["SET", lock_key, job_id or "active", "NX", "EX", GENERAL_LOCK_TTL_SEC]
        )
        if ok:
            if res == "OK":
                return True, ""
            return False, "⏳ یک لینک دیگر برای شما در حال دانلود است؛ لطفاً چند لحظه تا پایان آن صبر کنید."

        now = time.time()
        existing = self._mem_gen_locks.get(user_id)
        if existing and existing[1] > now:
            return False, "⏳ یک لینک دیگر برای شما در حال دانلود است؛ لطفاً چند لحظه تا پایان آن صبر کنید."
        self._mem_gen_locks[user_id] = (job_id or "active", now + GENERAL_LOCK_TTL_SEC)
        return True, ""

    async def release_general_lock(self, user_id: int, is_admin: bool = False) -> None:
        if is_admin or not user_id:
            return
        self._mem_gen_locks.pop(user_id, None)
        await self._redis_cmd(["DEL", f"octa:dl_lock:{user_id}"])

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
        cd_key = f"octa:hd_cd:{user_id}"
        self._mem_cooldowns[user_id] = time.time() + int(settings.cooldown_sec)
        await self._redis_cmd(["SET", cd_key, "1", "EX", int(settings.cooldown_sec)])

    async def get_global_daily_mb_used(self) -> int:
        date_str = self.today_str()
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
        key = f"octa:hd_global_mb:{date_str}"
        ok, new_val = await self._redis_cmd(["INCRBY", key, mb])
        if ok:
            await self._redis_cmd(["EXPIRE", key, DAILY_KEY_EXPIRE_SEC])
            return int(new_val or 0)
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

        # برای مقادیر با بازه گسترده، دکمه جهش سریع (۳ برابری) هم اضافه می‌کنیم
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
