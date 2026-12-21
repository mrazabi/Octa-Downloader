"""
مدیریت متمرکز استخر چنداکانتی Upstash Redis (REST API)
ویژگی‌ها:
- تفکیک اکانت اصلی (داده‌های حیاتی مثل کاربران و سهمیه) از استخر کش‌ها
- توزیع ثابت (Consistent Hash Sharding با blake2b) روی اکانت‌های اضافه
- سوییچ خودکار (Auto-Failover) با مدارقطع‌کن (Cooldown) در صورت اتمام سقف ۵۰۰ هزار دستور یا خطای شبکه
- کش لایه اول در RAM (LRU) برای به صفر رساندن دستورات تکراری Redis
- جداسازی کلیدهای file_id بر اساس برچسب هر ربات (bot_tag) جهت جلوگیری از خطای wrong file identifier
- اشتراک‌گذاری کلیدهای متادیتا (کپشن، نام موزیک و نتیجه تشخیص Shazam) بین هر دو ربات
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

import config
from config import RedisAccount

logger = logging.getLogger("octa_dl.redis")

# پارامترهای ردیابی/اضافی که روی محتوای اصلی پست اثری ندارند و برای یکسان‌سازی کلید کش حذف می‌شوند
_TRACKING_PARAMS: Set[str] = {
    "igsh",
    "igshid",
    "fqnt",
    "fbclid",
    "gclid",
    "si",
    "ref",
    "ref_src",
    "ref_url",
    "s",
    "context",
    "share_id",
    "sender_device",
    "is_from_webapp",
    "is_copy_url",
    "web_id",
    "feature",
    "app",
}

# عبارت‌هایی که نشان‌دهنده اتمام سهمیه دستورات ماهانه/روزانه یا Rate Limit در Upstash هستند
_QUOTA_ERROR_MARKERS: Tuple[str, ...] = (
    "max requests limit",
    "limit exceeded",
    "daily request limit",
    "monthly request limit",
    "too many requests",
    "rate limit",
    "quota",
)

# مدت استراحت اکانت در انواع مختلف خطا (ثانیه)
_COOLDOWN_QUOTA_SECONDS = 1800    # ۳۰ دقیقه برای اتمام سهمیه
_COOLDOWN_AUTH_SECONDS = 3600     # ۶۰ دقیقه برای خطای توکن/احراز هویت
_COOLDOWN_TRANSIENT_SECONDS = 60  # ۶۰ ثانیه برای خطای موقت شبکه یا 5xx


# =========================
# یکسان‌سازی URL و تولید کلید هش ثابت
# =========================

def normalize_url(url: str) -> str:
    """
    یکسان‌سازی لینک شبکه‌های اجتماعی تا لینک‌های هم‌محتوا با پارامترهای ردیابی متفاوت
    به یک کلید کش مشترک تبدیل شوند.
    """
    raw = (url or "").strip()
    if not raw:
        return ""

    if not raw.startswith(("http://", "https://")):
        raw = f"https://{raw}"

    parts = urlsplit(raw)
    host = (parts.netloc or "").lower().strip()
    # حذف www و m از ابتدای دامنه
    for prefix in ("www.", "m.", "mobile."):
        if host.startswith(prefix):
            host = host[len(prefix):]

    # نگاشت دامنه‌های هم‌ارز به دامنه اصلی
    if host in {"instagr.am", "ddinstagram.com", "d.ddinstagram.com", "kkinstagram.com", "d.kkinstagram.com"}:
        host = "instagram.com"
    elif host in {"twitter.com", "vxtwitter.com", "fxtwitter.com"}:
        host = "x.com"
    elif host in {"vxtiktok.com", "tnktok.com"}:
        host = "tiktok.com"

    path = re.sub(r"/{2,}", "/", parts.path or "/")
    if len(path) > 1 and path.endswith("/"):
        path = path[:-1]

    # یکسان‌سازی مسیر /reels/CODE اینستاگرام به /reel/CODE
    if host == "instagram.com":
        path = re.sub(r"^/reels/([^/]+)$", r"/reel/\1", path)

    # تبدیل youtu.be/ID و youtube.com/shorts/ID به قالب استاندارد (برای کلید کش)
    query_pairs = parse_qsl(parts.query, keep_blank_values=False)
    filtered_query = [
        (k, v)
        for k, v in query_pairs
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    ]

    if host == "youtu.be" and len(path) > 1:
        vid_id = path.lstrip("/").split("/")[0]
        if vid_id:
            host = "youtube.com"
            path = "/watch"
            filtered_query = [("v", vid_id)]
    elif host == "youtube.com":
        m_shorts = re.match(r"^/shorts/([A-Za-z0-9_-]+)$", path)
        if m_shorts:
            path = "/watch"
            filtered_query = [("v", m_shorts.group(1))]
        else:
            # در لینک‌های یوتیوب فقط پارامتر v نگه داشته می‌شود
            filtered_query = [(k, v) for k, v in filtered_query if k in {"v"}]
    elif host == "instagram.com":
        # در پست‌های اینستاگرام فقط img_index (در صورت وجود) ممکن است اهمیت داشته باشد
        filtered_query = [(k, v) for k, v in filtered_query if k in {"img_index"}]

    filtered_query.sort(key=lambda kv: (kv[0], kv[1]))
    clean_query = urlencode(filtered_query)

    return urlunsplit(("https", host, path, clean_query, ""))


def hash_url(url: str) -> str:
    """تولید هش کوتاه و قطعی (۲۰ کاراکتر هگز) از لینک یکسان‌شده."""
    canonical = normalize_url(url)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:20]


def hash_track(track_key: str) -> str:
    """تولید هش کوتاه و قطعی برای نام/شناسه موزیک."""
    norm = re.sub(r"\s+", " ", (track_key or "").strip().lower())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:20]


def normalize_bot_tag(bot_tag: Optional[str]) -> str:
    """پاک‌سازی برچسب ربات برای استفاده امن در کلیدهای Redis."""
    raw = (bot_tag or config.BOT_CACHE_TAG or "dl").strip().lower()
    cleaned = re.sub(r"[^a-z0-9_-]", "", raw)[:16]
    return cleaned or "dl"


def _stable_shard_index(key: str, pool_size: int) -> int:
    """
    محاسبه اندیس ثابت شارد با blake2b (برخلاف تابع hash داخلی پایتون،
    پس از ری‌استارت کانتینر هیچ‌وقت تغییر نمی‌کند).
    """
    if pool_size <= 1:
        return 0
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % pool_size


def _mask_url(url: str) -> str:
    """مخفی‌سازی بخشی از دامنه برای نمایش امن در لاگ و /debug."""
    try:
        parts = urlsplit(url)
        host = parts.netloc
        if len(host) > 12:
            host = f"{host[:6]}***{host[-10:]}"
        return f"{parts.scheme}://{host}"
    except Exception:
        return "***"


# =========================
# کش لایه اول در RAM (LRU با انقضا)
# =========================

class _RamLRUCache:
    """کش سریع در حافظه رم (مقدارها به‌صورت رشته ذخیره می‌شوند تا از تغییر ناخواسته جلوگیری شود)."""

    def __init__(self, max_items: int = 500) -> None:
        self._max_items = max(50, max_items)
        self._data: OrderedDict[str, Tuple[float, str]] = OrderedDict()
        self.hits: int = 0
        self.misses: int = 0

    def get(self, key: str) -> Optional[str]:
        item = self._data.get(key)
        if item is None:
            self.misses += 1
            return None
        expires_at, value = item
        if expires_at > 0 and time.monotonic() > expires_at:
            self._data.pop(key, None)
            self.misses += 1
            return None
        self._data.move_to_end(key)
        self.hits += 1
        return value

    def set(self, key: str, value: str, ttl: Optional[int] = None) -> None:
        expires_at = (time.monotonic() + ttl) if (ttl and ttl > 0) else 0.0
        self._data[key] = (expires_at, value)
        self._data.move_to_end(key)
        while len(self._data) > self._max_items:
            self._data.popitem(last=False)

    def delete(self, key: str) -> None:
        self._data.pop(key, None)

    def stats(self) -> Dict[str, int]:
        return {
            "items": len(self._data),
            "max_items": self._max_items,
            "hits": self.hits,
            "misses": self.misses,
        }


# =========================
# وضعیت سلامت هر اکانت Redis
# =========================

@dataclass
class _AccountState:
    account: RedisAccount
    ok_count: int = 0
    err_count: int = 0
    cooldown_until: float = 0.0
    quota_exhausted: bool = False
    last_error: str = ""
    last_latency_ms: float = 0.0

    def is_available(self) -> bool:
        return time.monotonic() >= self.cooldown_until

    def mark_ok(self, latency_ms: float) -> None:
        self.ok_count += 1
        self.last_latency_ms = round(latency_ms, 1)
        if self.quota_exhausted:
            self.quota_exhausted = False
        self.last_error = ""

    def mark_error(self, message: str, status_code: int = 0) -> None:
        self.err_count += 1
        msg_short = (message or "unknown_error")[:160]
        self.last_error = msg_short
        low = msg_short.lower()

        if status_code == 429 or any(m in low for m in _QUOTA_ERROR_MARKERS):
            self.quota_exhausted = True
            self.cooldown_until = time.monotonic() + _COOLDOWN_QUOTA_SECONDS
            logger.warning(
                "Upstash account '%s' hit quota/rate limit; cooling down for %ss: %s",
                self.account.name,
                _COOLDOWN_QUOTA_SECONDS,
                msg_short,
            )
        elif status_code in (401, 403):
            self.cooldown_until = time.monotonic() + _COOLDOWN_AUTH_SECONDS
            logger.error(
                "Upstash account '%s' auth error (%s); cooling down for %ss",
                self.account.name,
                status_code,
                _COOLDOWN_AUTH_SECONDS,
            )
        else:
            self.cooldown_until = time.monotonic() + _COOLDOWN_TRANSIENT_SECONDS
            logger.warning(
                "Upstash account '%s' transient error; cooling down for %ss: %s",
                self.account.name,
                _COOLDOWN_TRANSIENT_SECONDS,
                msg_short,
            )

    def cooldown_remaining_sec(self) -> int:
        rem = self.cooldown_until - time.monotonic()
        return max(0, int(rem))


# =========================
# مدیر اصلی استخر چنداکانتی Redis
# =========================

class RedisPoolManager:
    """مدیریت هوشمند اکانت اصلی و استخر کش‌های Upstash Redis با کش لایه اول RAM."""

    def __init__(self) -> None:
        self._core: Optional[_AccountState] = (
            _AccountState(config.CORE_REDIS_ACCOUNT)
            if config.CORE_REDIS_ACCOUNT
            else None
        )
        self._extra_pool: List[_AccountState] = [
            _AccountState(acc) for acc in config.EXTRA_REDIS_ACCOUNTS
        ]
        # اگر اکانت اضافه‌ای ست نشده باشد، کش‌ها خودکار روی اکانت اصلی قرار می‌گیرند
        # و با اضافه شدن اکانت‌های بعدی، توزیع روی استخر جدید فعال می‌شود
        self._cache_pool: List[_AccountState] = (
            list(self._extra_pool)
            if self._extra_pool
            else ([self._core] if self._core else [])
        )
        self._all_accounts: List[_AccountState] = []
        if self._core:
            self._all_accounts.append(self._core)
        self._all_accounts.extend(self._extra_pool)

        self._ram = _RamLRUCache(max_items=config.RAM_CACHE_MAX_ITEMS)
        # جلوگیری از ثبت تکراری کاربر با SADD در هر پیام (صرفه‌جویی در دستورات Upstash)
        self._registered_users_ram: Set[int] = set()
        # پشتیبان سهمیه موقت در RAM فقط برای زمانی که تمام اکانت‌های Redis قطع باشند
        self._ram_quotas: Dict[str, int] = {}

        self._client: Optional[httpx.AsyncClient] = None
        self._client_lock = asyncio.Lock()

        if not self._all_accounts:
            logger.warning(
                "No Upstash Redis account configured; operating with in-memory L1 cache only."
            )

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            async with self._client_lock:
                if self._client is None or self._client.is_closed:
                    self._client = httpx.AsyncClient(
                        http2=True,
                        timeout=httpx.Timeout(connect=5.0, read=6.0, write=6.0, pool=5.0),
                        limits=httpx.Limits(max_connections=30, max_keepalive_connections=15),
                    )
        return self._client

    async def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
            self._client = None

    def _ordered_candidates(self, key: str, use_core: bool = False) -> List[_AccountState]:
        """انتخاب ترتیب اکانت‌ها بر اساس کلید (Core یا شارد ثابت روی استخر کش)."""
        if use_core:
            candidates: List[_AccountState] = []
            if self._core:
                candidates.append(self._core)
            for acc in self._extra_pool:
                if acc not in candidates:
                    candidates.append(acc)
            return [c for c in candidates if c.is_available()] or candidates

        pool = list(self._cache_pool)
        # در صورتی که اکانت‌های استخر اضافه همگی به سقف رسیده باشند، اکانت Core آخرین پشتیبان است
        if self._core and self._core not in pool:
            fallback_list = [self._core]
        else:
            fallback_list = []

        if not pool and not fallback_list:
            return []

        ordered: List[_AccountState] = []
        if pool:
            start = _stable_shard_index(key, len(pool))
            rotated = pool[start:] + pool[:start]
            healthy = [c for c in rotated if c.is_available()]
            ordered.extend(healthy)

        if fallback_list:
            ordered.extend([c for c in fallback_list if c.is_available()])

        # اگر هیچ اکانتی خارج از Cooldown نبود، فقط یک تلاش روی اکانتی که زودتر آزاد می‌شود نکنیم
        # تا درخواست معطل نشود؛ مگر اینکه خطای موقت تماماً به اتمام رسیده باشد.
        return ordered

    async def _exec_command(
        self, state: _AccountState, command: List[Any]
    ) -> Tuple[bool, Any]:
        """اجرای یک دستور REST روی یک اکانت مشخص Upstash."""
        client = await self._get_client()
        started = time.monotonic()
        try:
            resp = await client.post(
                state.account.url,
                headers={
                    "Authorization": f"Bearer {state.account.token}",
                    "Content-Type": "application/json",
                },
                json=command,
            )
            elapsed_ms = (time.monotonic() - started) * 1000.0

            if resp.status_code != 200:
                err_text = resp.text[:200]
                try:
                    j = resp.json()
                    if isinstance(j, dict) and j.get("error"):
                        err_text = str(j["error"])
                except Exception:
                    pass
                state.mark_error(err_text, status_code=resp.status_code)
                return False, None

            data = resp.json()
            if isinstance(data, dict) and data.get("error"):
                state.mark_error(str(data["error"]), status_code=200)
                return False, None

            state.mark_ok(elapsed_ms)
            return True, data.get("result") if isinstance(data, dict) else None
        except Exception as exc:
            state.mark_error(f"{type(exc).__name__}: {exc}")
            return False, None

    # -------------------------
    # عملیات پایه GET / SET / DEL
    # -------------------------

    async def get_raw(self, key: str, use_core: bool = False) -> Optional[str]:
        cached = self._ram.get(key)
        if cached is not None:
            return cached

        candidates = self._ordered_candidates(key, use_core=use_core)
        for idx, state in enumerate(candidates):
            ok, result = await self._exec_command(state, ["GET", key])
            if not ok:
                continue
            if result is not None:
                val = result if isinstance(result, str) else str(result)
                # ذخیره کوتاه‌مدت در RAM برای کاهش شدید تعداد دستورات GET
                self._ram.set(key, val, ttl=600)
                return val
            # اگر شارد اول سالم بود ولی مقدار نداشت (idx == 0)،
            # فقط زمانی سراغ اکانت بعدی می‌رویم که اکانت اصلی استخر در Cooldown باشد
            if idx == 0 and not self._has_degraded_cache_account(use_core):
                return None
        return None

    def _has_degraded_cache_account(self, use_core: bool) -> bool:
        target = self._all_accounts if use_core else self._cache_pool
        return any(not s.is_available() for s in target)

    async def set_raw(
        self,
        key: str,
        value: str,
        ttl: Optional[int] = None,
        use_core: bool = False,
    ) -> bool:
        ram_ttl = min(ttl, 1800) if (ttl and ttl > 0) else 600
        self._ram.set(key, value, ttl=ram_ttl)

        candidates = self._ordered_candidates(key, use_core=use_core)
        cmd: List[Any] = ["SET", key, value]
        if ttl and ttl > 0:
            cmd.extend(["EX", str(int(ttl))])

        for state in candidates:
            ok, _ = await self._exec_command(state, cmd)
            if ok:
                return True
        return False

    async def delete_raw(self, key: str, use_core: bool = False) -> bool:
        self._ram.delete(key)
        candidates = self._ordered_candidates(key, use_core=use_core)
        deleted_any = False
        for state in candidates:
            ok, _ = await self._exec_command(state, ["DEL", key])
            if ok:
                deleted_any = True
                if not self._has_degraded_cache_account(use_core):
                    break
        return deleted_any

    async def get_json(self, key: str, use_core: bool = False) -> Optional[Dict[str, Any]]:
        raw = await self.get_raw(key, use_core=use_core)
        if not raw:
            return None
        try:
            obj = json.loads(raw)
            return obj if isinstance(obj, dict) else None
        except Exception:
            return None

    async def set_json(
        self,
        key: str,
        data: Dict[str, Any],
        ttl: Optional[int] = None,
        use_core: bool = False,
    ) -> bool:
        try:
            raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        except Exception as exc:
            logger.warning("Failed to serialize JSON for Redis key %s: %s", key, exc)
            return False
        return await self.set_raw(key, raw, ttl=ttl, use_core=use_core)

    # -------------------------
    # کش محتوای شبکه‌های اجتماعی (file_id اختصاصی + متادیتای مشترک)
    # -------------------------

    def _social_media_key(self, url: str, bot_tag: Optional[str] = None) -> str:
        return f"octa:soc:{normalize_bot_tag(bot_tag)}:{hash_url(url)}"

    def _shared_meta_key(self, url: str) -> str:
        return f"octa:socmeta:{hash_url(url)}"

    def _shared_music_info_key(self, url: str) -> str:
        return f"octa:socmusic:{hash_url(url)}"

    def _music_fid_key(self, track_key: str, bot_tag: Optional[str] = None) -> str:
        return f"octa:music_fid:{normalize_bot_tag(bot_tag)}:{hash_track(track_key)}"

    async def get_social_media_cache(
        self, url: str, bot_tag: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """دریافت file_idهای کش‌شده اختصاصی یک ربات برای لینک داده‌شده."""
        if not url:
            return None
        return await self.get_json(self._social_media_key(url, bot_tag), use_core=False)

    async def set_social_media_cache(
        self,
        url: str,
        payload: Dict[str, Any],
        bot_tag: Optional[str] = None,
        ttl: Optional[int] = None,
    ) -> bool:
        """ذخیره file_idهای اختصاصی یک ربات برای لینک داده‌شده."""
        if not url:
            return False
        data = dict(payload)
        data.setdefault("url", normalize_url(url))
        data.setdefault("cached_at", int(time.time()))
        return await self.set_json(
            self._social_media_key(url, bot_tag),
            data,
            ttl=ttl or config.SOCIAL_CACHE_TTL_SECONDS,
            use_core=False,
        )

    async def get_shared_social_meta(self, url: str) -> Optional[Dict[str, Any]]:
        """دریافت متادیتای مشترک (کپشن، پلتفرم، نوع پست و نام موزیک) بین هر دو ربات."""
        if not url:
            return None
        return await self.get_json(self._shared_meta_key(url), use_core=False)

    async def set_shared_social_meta(
        self,
        url: str,
        meta: Dict[str, Any],
        ttl: Optional[int] = None,
    ) -> bool:
        if not url:
            return False
        data = dict(meta)
        data["url"] = normalize_url(url)
        data["updated_at"] = int(time.time())
        return await self.set_json(
            self._shared_meta_key(url),
            data,
            ttl=ttl or config.SOCIAL_CACHE_TTL_SECONDS,
            use_core=False,
        )

    async def merge_shared_social_meta(
        self,
        url: str,
        updates: Dict[str, Any],
        ttl: Optional[int] = None,
    ) -> Dict[str, Any]:
        """ادغام امن اطلاعات جدید (مثلاً کپشن یا متادیتای موزیک) در کش مشترک."""
        current = await self.get_shared_social_meta(url) or {}
        for k, v in updates.items():
            if v is not None and v != "":
                current[k] = v
        await self.set_shared_social_meta(url, current, ttl=ttl)
        return current

    async def get_url_music_info(self, url: str) -> Optional[Dict[str, Any]]:
        """
        دریافت نتیجه تشخیص موزیک (Shazam/ACRCloud/متادیتا) برای یک لینک.
        مقدار {"found": False} هم کوتاه‌مدت کش می‌شود تا روی ویدیوهای بدون موزیک فشار تکراری نیاید.
        """
        if not url:
            return None
        return await self.get_json(self._shared_music_info_key(url), use_core=False)

    async def set_url_music_info(self, url: str, info: Dict[str, Any]) -> bool:
        if not url:
            return False
        found = bool(info.get("found"))
        # اگر موزیک پیدا شد ۳۰ روز کش شود؛ اگر پیدا نشد ۲۴ ساعت (تا در صورت خطای موقت قفل نشود)
        ttl = config.SOCIAL_CACHE_TTL_SECONDS if found else 86400
        data = dict(info)
        data["checked_at"] = int(time.time())
        return await self.set_json(
            self._shared_music_info_key(url), data, ttl=ttl, use_core=False
        )

    async def get_music_file_id(
        self, track_key: str, bot_tag: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """دریافت file_id کش‌شده یک فایل MP3 برای ربات مشخص."""
        if not track_key:
            return None
        return await self.get_json(self._music_fid_key(track_key, bot_tag), use_core=False)

    async def set_music_file_id(
        self,
        track_key: str,
        data: Dict[str, Any],
        bot_tag: Optional[str] = None,
        ttl: Optional[int] = None,
    ) -> bool:
        if not track_key:
            return False
        return await self.set_json(
            self._music_fid_key(track_key, bot_tag),
            data,
            ttl=ttl or config.MUSIC_CACHE_TTL_SECONDS,
            use_core=False,
        )

    # -------------------------
    # مدیریت کاربران و سهمیه ربات دانلودر عمومی (روی اکانت Core)
    # -------------------------

    async def register_user(self, user_id: int) -> None:
        if user_id <= 0 or user_id in self._registered_users_ram:
            return
        if len(self._registered_users_ram) > 10000:
            self._registered_users_ram.clear()
        self._registered_users_ram.add(user_id)

        candidates = self._ordered_candidates("octa:dl:users", use_core=True)
        for state in candidates:
            ok, _ = await self._exec_command(state, ["SADD", "octa:dl:users", str(user_id)])
            if ok:
                break

    async def get_user_count(self) -> int:
        candidates = self._ordered_candidates("octa:dl:users", use_core=True)
        for state in candidates:
            ok, result = await self._exec_command(state, ["SCARD", "octa:dl:users"])
            if ok and result is not None:
                try:
                    return int(result)
                except (TypeError, ValueError):
                    pass
        return len(self._registered_users_ram)

    async def check_and_consume_quota(
        self, user_id: int, action: str = "download"
    ) -> Tuple[bool, int, int]:
        """
        بررسی و مصرف اتمیک یک واحد از سهمیه روزانه کاربر عادی.
        خروجی: (allowed, used, limit)
        مدیر ربات (ADMIN_USER_ID) همیشه معاف است.
        """
        if config.ADMIN_USER_ID > 0 and user_id == config.ADMIN_USER_ID:
            return True, 0, 0

        limit = (
            config.DAILY_RECOGNIZE_LIMIT
            if action == "recognize"
            else config.DAILY_DOWNLOAD_LIMIT
        )
        if limit <= 0:
            return True, 0, 0

        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        key = f"octa:dl:quota:{action}:{today}:{user_id}"

        # محاسبه ثانیه باقی‌مانده تا پایان روز + ۱ ساعت حاشیه امن
        now_utc = datetime.now(timezone.utc)
        secs_passed = now_utc.hour * 3600 + now_utc.minute * 60 + now_utc.second
        ttl = max(3600, 86400 - secs_passed + 3600)

        candidates = self._ordered_candidates(key, use_core=True)
        for state in candidates:
            ok, val = await self._exec_command(state, ["INCR", key])
            if not ok or val is None:
                continue
            try:
                used = int(val)
            except (TypeError, ValueError):
                return True, 0, limit
            if used == 1:
                await self._exec_command(state, ["EXPIRE", key, str(ttl)])
            if used > limit:
                return False, limit, limit
            return True, used, limit

        # پشتیبان موقت در RAM فقط در صورت قطع بودن همه اکانت‌های Redis (Fail-Open با سقف سبک)
        if len(self._ram_quotas) > 5000:
            self._ram_quotas.clear()
        used_ram = self._ram_quotas.get(key, 0) + 1
        self._ram_quotas[key] = used_ram
        if used_ram > limit:
            return False, limit, limit
        return True, used_ram, limit

    # -------------------------
    # گزارش سلامت و وضعیت تمام اکانت‌ها (برای /debug و /health)
    # -------------------------

    async def get_status(self, ping: bool = False) -> Dict[str, Any]:
        accounts_report: List[Dict[str, Any]] = []
        for state in self._all_accounts:
            ping_ok: Optional[bool] = None
            if ping:
                ok, res = await self._exec_command(state, ["PING"])
                ping_ok = bool(ok and str(res).upper() == "PONG")

            accounts_report.append(
                {
                    "name": state.account.name,
                    "role": "core" if state.account.is_core else "cache_pool",
                    "endpoint": _mask_url(state.account.url),
                    "available": state.is_available(),
                    "quota_exhausted": state.quota_exhausted,
                    "cooldown_remaining_sec": state.cooldown_remaining_sec(),
                    "ok_count": state.ok_count,
                    "err_count": state.err_count,
                    "last_latency_ms": state.last_latency_ms,
                    "last_error": state.last_error or None,
                    "ping_ok": ping_ok,
                }
            )

        return {
            "total_accounts": len(self._all_accounts),
            "healthy_accounts": sum(1 for s in self._all_accounts if s.is_available()),
            "cache_pool_size": len(self._cache_pool),
            "using_shared_core_for_cache": bool(self._core and not self._extra_pool),
            "ram_cache": self._ram.stats(),
            "accounts": accounts_report,
        }


# نمونه سراسری قابل استفاده در تمام ماژول‌های پروژه
redis_pool = RedisPoolManager()
