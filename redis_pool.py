"""
لایه مدیریت استخر چنداکانتی Upstash Redis (از طریق REST API) همراه با کش لایه اول در RAM.

مسئولیت‌ها:
1. یکسان‌سازی کامل لینک‌های سوشال (حذف قطعی تمام پارامترهای ردیابی اینستاگرام و ایکس برای جلوگیری از تکرار در کش).
2. نگهداری داده‌های حیاتی (کاربران، سهمیه روزانه، آمار) روی اکانت اصلی (Core).
3. پخش هوشمند کش‌های پرمصرف روی استخر اکانت‌های اضافه با SHA-256 Hash Sharding.
4. جابه‌جایی خودکار (Auto-Failover) در صورت پر شدن سقف ۵۰۰ هزار دستور ماهانه یا خطای شبکه.
5. جداسازی کامل file_id هر ربات (dl در برابر main) و اشتراک‌گذاری کپشن، متادیتا و کانال پل.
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
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx

from config import (
    ADMIN_USER_ID,
    BOT_CACHE_TAG,
    CORE_REDIS_ACCOUNT,
    DAILY_DOWNLOAD_LIMIT,
    DAILY_RECOGNIZE_LIMIT,
    EXTRA_REDIS_ACCOUNTS,
    MUSIC_CACHE_TTL_SECONDS,
    RAM_CACHE_MAX_ITEMS,
    SOCIAL_CACHE_TTL_SECONDS,
    RedisAccount,
)

log = logging.getLogger("octa.redis_pool")

# ساعت رسمی ایران (+03:30) جهت صفر شدن دقیق سهمیه‌ها در نیمه‌شب تهران
TEHRAN_TZ = timezone(timedelta(hours=3, minutes=30))

# کلیدواژه‌های خطای اتمام سقف Upstash یا محدودیت نرخ درخواست
QUOTA_HINTS: Tuple[str, ...] = (
    "max requests",
    "limit exceeded",
    "daily request",
    "monthly request",
    "max daily",
    "quota",
    "rate limit",
    "too many requests",
    "over limit",
    "readonly",
)

# پارامترهای ردیابی و تبلیغاتی برای سایر پلتفرم‌ها
NOISE_QUERY_KEYS: Set[str] = {
    "fbclid", "gclid", "dclid", "msclkid", "igsh", "igshid", "fqnt",
    "avpt", "cnvx", "gwpx", "si", "feature", "ref", "ref_src", "ref_url",
    "s", "t", "is_from_webapp", "sender_device", "sender_web_id",
    "_t", "_r", "img_index", "share_id", "share_app_id", "u_code",
    "timestamp", "checksum",
}

# نقشه دامنه‌های معادل و میرورها برای تبدیل به دامنه مرجع واحد
INSTAGRAM_ALIASES: Set[str] = {
    "instagram.com", "instagr.am",
    "ddinstagram.com", "d.ddinstagram.com",
    "kkinstagram.com", "d.kkinstagram.com",
    "vxinstagram.com", "eeinstagram.com", "zzinstagram.com",
}
X_ALIASES: Set[str] = {"x.com", "twitter.com", "fxtwitter.com", "vxtwitter.com", "fixupx.com"}

# الگوهای یکسان‌سازی قطعی مسیر پست‌های اینستاگرام و ایکس
_IG_MEDIA_PATH_RE = re.compile(
    r"^/(?:[^/]+/)?(p|reel|reels|tv)/([A-Za-z0-9_-]+)/?$",
    re.IGNORECASE,
)
_X_STATUS_PATH_RE = re.compile(
    r"^/([^/]+)/status/(\d+)/?$",
    re.IGNORECASE,
)

# زمان‌های استراحت اکانت معیوب (ثانیه)
COOLDOWN_QUOTA_SEC = 3600.0
COOLDOWN_NET_MIN_SEC = 40.0
COOLDOWN_NET_MAX_SEC = 600.0
MAX_SEEN_USERS_RAM = 20000


# =========================================================
# ۱. ابزارهای نرمال‌سازی متن و لینک (تولید کلیدهای یکتا)
# =========================================================

def normalize_persian_text(raw: str) -> str:
    """یکدست‌سازی حروف فارسی/عربی، حذف اعراب و نشانه‌گذاری برای تطبیق دقیق نام آهنگ."""
    if not raw:
        return ""
    text = (
        raw.strip()
        .lower()
        .replace("\u200c", " ")
        .replace("ي", "ی")
        .replace("ى", "ی")
        .replace("ك", "ک")
        .replace("ۀ", "ه")
        .replace("ة", "ه")
    )
    text = re.sub(r"[\u064b-\u065f\u0670]", "", text)
    text = re.sub(r"[^\w\s\u0600-\u06ff]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def normalize_social_url(raw_url: str) -> str:
    """
    پاک‌سازی کامل لینک شبکه اجتماعی تا تمام نسخه‌های یک پست واحد، هش کاملاً یکسانی بسازند:
    - در اینستاگرام (/p/, /reel/, /tv/) تمام پارامترهای بعد از ? (مثل gwpx, avpt, cnvx, igsh و...) حذف می‌شوند
      و نام کاربری احتمالی پیش از /p/ یا /reel/ نیز نرمال‌سازی می‌شود.
    - در ایکس (/status/...) تمام پارامترهای ردیابی حذف می‌شوند.
    """
    cleaned = (raw_url or "").strip()
    if not cleaned:
        return ""
    if not cleaned.startswith(("http://", "https://")):
        cleaned = f"https://{cleaned}"

    parts = urlparse(cleaned)
    host = (parts.hostname or "").lower()
    path = re.sub(r"/{2,}", "/", parts.path or "/")

    for sub in ("www.", "m.", "mobile."):
        if host.startswith(sub):
            host = host[len(sub):]

    if host in INSTAGRAM_ALIASES:
        host = "instagram.com"
        m_ig = _IG_MEDIA_PATH_RE.match(path)
        if m_ig:
            kind = m_ig.group(1).lower()
            if kind == "reels":
                kind = "reel"
            shortcode = m_ig.group(2)
            # حذف قطعی تمام query parameters برای پست‌ها و ریلزهای اینستاگرام
            return f"https://instagram.com/{kind}/{shortcode}/"
        path = re.sub(r"^/reels/", "/reel/", path)
        if len(path) > 1 and not path.endswith("/"):
            path = f"{path}/"
    elif host in X_ALIASES:
        host = "x.com"
        path = path.rstrip("/")
        m_x = _X_STATUS_PATH_RE.match(path)
        if m_x:
            return f"https://x.com/{m_x.group(1)}/status/{m_x.group(2)}"
    elif host == "youtu.be":
        video_id = path.strip("/").split("/")[0]
        if video_id:
            return f"https://youtube.com/watch?v={video_id}"
    elif host in {"youtube.com", "music.youtube.com"}:
        host = "youtube.com"
        if path.startswith("/shorts/"):
            short_id = path.split("/shorts/", 1)[1].strip("/").split("/")[0]
            if short_id:
                return f"https://youtube.com/shorts/{short_id}"
        query_map = dict(parse_qsl(parts.query, keep_blank_values=False))
        if query_map.get("v"):
            return f"https://youtube.com/watch?v={query_map['v']}"

    filtered_query = sorted(
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=False)
        if k.lower() not in NOISE_QUERY_KEYS and not k.lower().startswith("utm_")
    )

    if host != "instagram.com" and len(path) > 1:
        path = path.rstrip("/")

    return urlunparse(("https", host, path, "", urlencode(filtered_query), ""))


def compute_url_hash(raw_url: str) -> str:
    """هش قطعی ۲۰ کاراکتری از لینک تمیزشده (مناسب کلید Redis و callback_data)."""
    canonical = normalize_social_url(raw_url)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:20]


def compute_track_hash(artist: str, title: str) -> str:
    """هش قطعی ۱۶ کاراکتری از نام خواننده و آهنگ."""
    seed = f"{normalize_persian_text(artist)}|{normalize_persian_text(title)}"
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]


def today_tehran_str() -> str:
    """برگرداندن تاریخ جاری به وقت تهران (YYYY-MM-DD)."""
    return datetime.now(TEHRAN_TZ).strftime("%Y-%m-%d")


# =========================================================
# ۲. کش لایه اول در RAM با سیاست LRU و انقضا
# =========================================================

class MemoryCache:
    """جلوگیری از ارسال درخواست‌های تکراری به Upstash جهت حفظ سهمیه ۵۰۰ هزار دستور ماهانه."""

    def __init__(self, capacity: int) -> None:
        self._capacity = max(50, capacity)
        self._store: OrderedDict[str, Tuple[str, float]] = OrderedDict()

    def read(self, key: str) -> Optional[str]:
        entry = self._store.get(key)
        if entry is None:
            return None
        val, expires_at = entry
        if expires_at and time.monotonic() >= expires_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return val

    def write(self, key: str, value: str, ttl_sec: float = 300.0) -> None:
        if not isinstance(value, str):
            return
        expires_at = (time.monotonic() + ttl_sec) if ttl_sec > 0 else 0.0
        self._store[key] = (value, expires_at)
        self._store.move_to_end(key)
        self._evict_if_full()

    def remove(self, key: str) -> None:
        self._store.pop(key, None)

    def count(self) -> int:
        return len(self._store)

    def _evict_if_full(self) -> None:
        now = time.monotonic()
        while len(self._store) > self._capacity:
            first_key, (_, exp) = next(iter(self._store.items()))
            if exp and now >= exp:
                self._store.pop(first_key, None)
            else:
                self._store.popitem(last=False)


# =========================================================
# ۳. وضعیت سلامت و آمار لحظه‌ای هر نود Upstash
# =========================================================

@dataclass
class RedisNode:
    account: RedisAccount
    ok_count: int = 0
    err_count: int = 0
    quota_trips: int = 0
    fail_streak: int = 0
    blocked_until: float = 0.0
    last_err: str = ""
    last_ms: float = 0.0

    @property
    def is_blocked(self) -> bool:
        return time.monotonic() < self.blocked_until

    @property
    def host_label(self) -> str:
        try:
            return urlparse(self.account.url).hostname or "unknown"
        except Exception:
            return "unknown"

    def record_ok(self, elapsed_ms: float) -> None:
        self.ok_count += 1
        self.fail_streak = 0
        self.blocked_until = 0.0
        self.last_ms = round(elapsed_ms, 1)

    def record_error(self, message: str, quota_exceeded: bool) -> None:
        self.err_count += 1
        self.fail_streak += 1
        self.last_err = (message or "unknown")[:180]
        if quota_exceeded:
            self.quota_trips += 1
            wait_sec = COOLDOWN_QUOTA_SEC
        else:
            wait_sec = min(
                COOLDOWN_NET_MIN_SEC * (2 ** min(self.fail_streak - 1, 4)),
                COOLDOWN_NET_MAX_SEC,
            )
        self.blocked_until = time.monotonic() + wait_sec
        log.warning(
            "Redis node [%s] paused for %ds (quota=%s): %s",
            self.account.name,
            int(wait_sec),
            quota_exceeded,
            self.last_err,
        )

    def snapshot(self) -> Dict[str, Any]:
        remaining = max(0, int(self.blocked_until - time.monotonic()))
        return {
            "name": self.account.name,
            "role": "core" if self.account.is_core else "pool",
            "host": self.host_label,
            "healthy": not self.is_blocked,
            "cooldown_sec": remaining,
            "commands_ok": self.ok_count,
            "errors": self.err_count,
            "quota_hits": self.quota_trips,
            "last_latency_ms": self.last_ms,
            "last_error": self.last_err,
        }


# =========================================================
# ۴. موتور اصلی استخر چنداکانتی Redis
# =========================================================

class MultiAccountRedisPool:
    def __init__(
        self,
        core_account: Optional[RedisAccount],
        extra_accounts: Sequence[RedisAccount],
        request_timeout: float = 6.0,
    ) -> None:
        self._core: Optional[RedisNode] = RedisNode(core_account) if core_account else None
        self._pool: List[RedisNode] = [RedisNode(acc) for acc in extra_accounts]
        self._timeout = request_timeout

        self._ram = MemoryCache(RAM_CACHE_MAX_ITEMS)
        self._seen_users: Set[int] = set()
        self._fallback_quotas: Dict[str, int] = {}
        self._fallback_stats: Dict[str, int] = {}
        self._quota_day: str = today_tehran_str()

        self._http: Optional[httpx.AsyncClient] = None
        self._loop_id: Optional[int] = None

    @property
    def is_configured(self) -> bool:
        return bool(self._core or self._pool)

    def _client(self) -> httpx.AsyncClient:
        current_loop = id(asyncio.get_running_loop())
        if self._http is None or self._http.is_closed or self._loop_id != current_loop:
            self._http = httpx.AsyncClient(
                http2=True,
                timeout=httpx.Timeout(self._timeout, connect=4.0),
                limits=httpx.Limits(max_connections=32, max_keepalive_connections=12),
            )
            self._loop_id = current_loop
        return self._http

    async def close(self) -> None:
        if self._http and not self._http.is_closed:
            try:
                await self._http.aclose()
            except Exception:
                pass
        self._http = None
        self._loop_id = None

    @staticmethod
    def _detect_quota_error(http_code: int, text: str) -> bool:
        if http_code in (402, 429):
            return True
        lower = (text or "").lower()
        return any(hint in lower for hint in QUOTA_HINTS)

    def _select_nodes(self, route_key: str, prefer_core: bool) -> List[RedisNode]:
        """انتخاب نود مقصد با SHA-256 ثابت و ساخت صف Failover از نودهای سالم."""
        ordered: List[RedisNode] = []

        if prefer_core:
            if self._core:
                ordered.append(self._core)
            if self._pool:
                idx = int(hashlib.sha256(route_key.encode("utf-8")).hexdigest()[:8], 16) % len(self._pool)
                ordered.extend(self._pool[idx:] + self._pool[:idx])
        else:
            if self._pool:
                idx = int(hashlib.sha256(route_key.encode("utf-8")).hexdigest()[:8], 16) % len(self._pool)
                ordered.extend(self._pool[idx:] + self._pool[:idx])
                if self._core:
                    ordered.append(self._core)
            elif self._core:
                ordered.append(self._core)

        if not ordered:
            return []

        active = [node for node in ordered if not node.is_blocked]
        if active:
            return active

        return [min(ordered, key=lambda n: n.blocked_until)]

    async def _send_command(self, node: RedisNode, cmd: List[Any]) -> Tuple[bool, Any, str]:
        headers = {
            "Authorization": f"Bearer {node.account.token}",
            "Content-Type": "application/json",
        }
        started = time.monotonic()
        try:
            resp = await self._client().post(node.account.url, headers=headers, json=cmd)
            ms = (time.monotonic() - started) * 1000.0
            raw = resp.text or ""

            if resp.status_code != 200:
                err = f"HTTP {resp.status_code}: {raw[:140]}"
                node.record_error(err, self._detect_quota_error(resp.status_code, raw))
                return False, None, err

            payload = resp.json()
            if isinstance(payload, dict) and payload.get("error"):
                err = str(payload["error"])
                node.record_error(err, self._detect_quota_error(200, err))
                return False, None, err

            node.record_ok(ms)
            return True, (payload.get("result") if isinstance(payload, dict) else None), ""
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            node.record_error(err, quota_exceeded=False)
            return False, None, err

    async def _send_pipeline(
        self, node: RedisNode, cmds: List[List[Any]]
    ) -> Tuple[bool, List[Any], str]:
        headers = {
            "Authorization": f"Bearer {node.account.token}",
            "Content-Type": "application/json",
        }
        started = time.monotonic()
        try:
            resp = await self._client().post(f"{node.account.url}/pipeline", headers=headers, json=cmds)
            ms = (time.monotonic() - started) * 1000.0
            raw = resp.text or ""

            if resp.status_code != 200:
                err = f"HTTP {resp.status_code}: {raw[:140]}"
                node.record_error(err, self._detect_quota_error(resp.status_code, raw))
                return False, [], err

            items = resp.json()
            if not isinstance(items, list):
                err = str(items)[:150]
                node.record_error(err, self._detect_quota_error(200, err))
                return False, [], err

            parsed: List[Any] = []
            for item in items:
                if isinstance(item, dict) and item.get("error"):
                    err = str(item["error"])
                    if self._detect_quota_error(200, err):
                        node.record_error(err, quota_exceeded=True)
                        return False, [], err
                    parsed.append(None)
                elif isinstance(item, dict):
                    parsed.append(item.get("result"))
                else:
                    parsed.append(None)

            node.record_ok(ms)
            return True, parsed, ""
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            node.record_error(err, quota_exceeded=False)
            return False, [], err

    async def execute(
        self, cmd: List[Any], route_key: str = "", use_core: bool = False
    ) -> Tuple[bool, Any]:
        rk = route_key or (str(cmd[1]) if len(cmd) > 1 else str(cmd[0]))
        for node in self._select_nodes(rk, prefer_core=use_core):
            ok, result, _ = await self._send_command(node, cmd)
            if ok:
                return True, result
        return False, None

    async def execute_pipeline(
        self, cmds: List[List[Any]], route_key: str = "", use_core: bool = False
    ) -> Tuple[bool, List[Any]]:
        if not cmds:
            return True, []
        rk = route_key or (str(cmds[0][1]) if len(cmds[0]) > 1 else "batch")
        for node in self._select_nodes(rk, prefer_core=use_core):
            ok, results, _ = await self._send_pipeline(node, cmds)
            if ok:
                return True, results
        return False, []

    # ---------------------------------------------------------
    # عملیات پایه خواندن و نوشتن (همراه با کش RAM)
    # ---------------------------------------------------------

    async def get_str(
        self, key: str, use_core: bool = False, ram_ttl: float = 300.0
    ) -> Optional[str]:
        hit = self._ram.read(key)
        if hit is not None:
            return hit
        ok, val = await self.execute(["GET", key], route_key=key, use_core=use_core)
        if ok and val is not None:
            text = str(val)
            if ram_ttl > 0:
                self._ram.write(key, text, ttl_sec=ram_ttl)
            return text
        return None

    async def set_str(
        self,
        key: str,
        value: str,
        ttl: Optional[int] = None,
        use_core: bool = False,
        ram_ttl: float = 300.0,
    ) -> bool:
        if ram_ttl > 0:
            self._ram.write(key, value, ttl_sec=ram_ttl)
        cmd: List[Any] = ["SET", key, value]
        if ttl and ttl > 0:
            cmd.extend(["EX", int(ttl)])
        ok, _ = await self.execute(cmd, route_key=key, use_core=use_core)
        return ok

    async def delete_key(self, key: str, use_core: bool = False) -> bool:
        self._ram.remove(key)
        ok, _ = await self.execute(["DEL", key], route_key=key, use_core=use_core)
        return ok

    async def get_json(
        self, key: str, use_core: bool = False, ram_ttl: float = 300.0
    ) -> Optional[Any]:
        raw = await self.get_str(key, use_core=use_core, ram_ttl=ram_ttl)
        if not raw:
            return None
        try:
            return json.loads(raw)
        except Exception:
            self._ram.remove(key)
            return None

    async def set_json(
        self,
        key: str,
        obj: Any,
        ttl: Optional[int] = None,
        use_core: bool = False,
        ram_ttl: float = 300.0,
    ) -> bool:
        try:
            encoded = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        except Exception as exc:
            log.error("JSON serialization failed for %s: %s", key, exc)
            return False
        return await self.set_str(key, encoded, ttl=ttl, use_core=use_core, ram_ttl=ram_ttl)

    # ---------------------------------------------------------
    # کش‌های اختصاصی هر ربات + کش‌های مشترک دو ربات
    # ---------------------------------------------------------

    async def get_social_media_cache(
        self, url_hash: str, bot_tag: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        tag = (bot_tag or BOT_CACHE_TAG).lower()
        data = await self.get_json(f"octa:soc:{tag}:{url_hash}", use_core=False, ram_ttl=600.0)
        return data if isinstance(data, dict) else None

    async def save_social_media_cache(
        self, url_hash: str, payload: Dict[str, Any], bot_tag: Optional[str] = None
    ) -> bool:
        tag = (bot_tag or BOT_CACHE_TAG).lower()
        body = {**payload, "ts": int(time.time())}
        return await self.set_json(
            f"octa:soc:{tag}:{url_hash}",
            body,
            ttl=SOCIAL_CACHE_TTL_SECONDS,
            use_core=False,
            ram_ttl=600.0,
        )

    async def get_social_meta(self, url_hash: str) -> Optional[Dict[str, Any]]:
        data = await self.get_json(f"octa:socmeta:{url_hash}", use_core=False, ram_ttl=900.0)
        return data if isinstance(data, dict) else None

    async def save_social_meta(self, url_hash: str, updates: Dict[str, Any]) -> bool:
        current = await self.get_social_meta(url_hash) or {}
        merged = dict(current)
        for k, v in updates.items():
            if v not in (None, ""):
                merged[k] = v
            elif k not in merged:
                merged[k] = v
        merged["updated_at"] = int(time.time())
        return await self.set_json(
            f"octa:socmeta:{url_hash}",
            merged,
            ttl=SOCIAL_CACHE_TTL_SECONDS,
            use_core=False,
            ram_ttl=900.0,
        )

    async def get_bridge_cache(self, url_hash: str) -> Optional[Dict[str, Any]]:
        data = await self.get_json(f"octa:bridge:{url_hash}", use_core=False, ram_ttl=900.0)
        return data if isinstance(data, dict) else None

    async def save_bridge_cache(self, url_hash: str, payload: Dict[str, Any]) -> bool:
        body = {**payload, "ts": int(time.time())}
        return await self.set_json(
            f"octa:bridge:{url_hash}",
            body,
            ttl=SOCIAL_CACHE_TTL_SECONDS,
            use_core=False,
            ram_ttl=900.0,
        )

    async def get_music_file_cache(
        self, track_hash: str, bot_tag: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        tag = (bot_tag or BOT_CACHE_TAG).lower()
        data = await self.get_json(f"octa:music_fid:{tag}:{track_hash}", use_core=False, ram_ttl=900.0)
        return data if isinstance(data, dict) else None

    async def save_music_file_cache(
        self, track_hash: str, payload: Dict[str, Any], bot_tag: Optional[str] = None
    ) -> bool:
        tag = (bot_tag or BOT_CACHE_TAG).lower()
        body = {**payload, "ts": int(time.time())}
        return await self.set_json(
            f"octa:music_fid:{tag}:{track_hash}",
            body,
            ttl=MUSIC_CACHE_TTL_SECONDS,
            use_core=False,
            ram_ttl=900.0,
        )

    async def get_music_meta(self, track_hash: str) -> Optional[Dict[str, Any]]:
        data = await self.get_json(f"octa:music_meta:{track_hash}", use_core=False, ram_ttl=1200.0)
        return data if isinstance(data, dict) else None

    async def save_music_meta(self, track_hash: str, meta: Dict[str, Any]) -> bool:
        body = {**meta, "updated_at": int(time.time())}
        return await self.set_json(
            f"octa:music_meta:{track_hash}",
            body,
            ttl=MUSIC_CACHE_TTL_SECONDS,
            use_core=False,
            ram_ttl=1200.0,
        )

    async def save_callback_ref(
        self, token: str, payload: Dict[str, Any], ttl_seconds: int = 7 * 86400
    ) -> bool:
        return await self.set_json(
            f"octa:cb:{token}",
            payload,
            ttl=ttl_seconds,
            use_core=False,
            ram_ttl=3600.0,
        )

    async def get_callback_ref(self, token: str) -> Optional[Dict[str, Any]]:
        data = await self.get_json(f"octa:cb:{token}", use_core=False, ram_ttl=3600.0)
        if isinstance(data, dict):
            return data
        meta = await self.get_social_meta(token)
        if meta and meta.get("canonical_url"):
            return {
                "url": meta["canonical_url"],
                "url_hash": token,
                "platform": meta.get("platform", ""),
            }
        return None

    # ---------------------------------------------------------
    # کاربران، سهمیه روزانه و آمار ربات دانلودر (روی اکانت Core)
    # ---------------------------------------------------------

    async def register_user(self, user_id: int) -> bool:
        if not user_id or user_id <= 0:
            return False
        if user_id in self._seen_users:
            return True
        if len(self._seen_users) >= MAX_SEEN_USERS_RAM:
            self._seen_users.clear()
        self._seen_users.add(user_id)
        ok, _ = await self.execute(
            ["SADD", "octa:dl:users", str(user_id)],
            route_key="octa:dl:users",
            use_core=True,
        )
        return ok

    async def remove_user(self, user_id: int) -> bool:
        """حذف کاربری که ربات را بلاک کرده از لیست ارسال همگانی."""
        if not user_id or user_id <= 0:
            return False
        self._seen_users.discard(user_id)
        ok, _ = await self.execute(
            ["SREM", "octa:dl:users", str(user_id)],
            route_key="octa:dl:users",
            use_core=True,
        )
        return ok

    async def get_users_count(self) -> int:
        ok, count = await self.execute(
            ["SCARD", "octa:dl:users"], route_key="octa:dl:users", use_core=True
        )
        if ok and count is not None:
            try:
                return int(count)
            except (TypeError, ValueError):
                pass
        return len(self._seen_users)

    async def get_all_user_ids(self) -> List[int]:
        ok, raw_list = await self.execute(
            ["SMEMBERS", "octa:dl:users"], route_key="octa:dl:users", use_core=True
        )
        if ok and isinstance(raw_list, list):
            ids: List[int] = []
            for item in raw_list:
                try:
                    ids.append(int(item))
                except (TypeError, ValueError):
                    continue
            return ids
        return list(self._seen_users)

    @staticmethod
    def _limit_of(action: str) -> int:
        return DAILY_RECOGNIZE_LIMIT if action == "rec" else DAILY_DOWNLOAD_LIMIT

    async def check_and_consume_quota(
        self, user_id: int, action: str = "dl"
    ) -> Tuple[bool, int, int]:
        limit = self._limit_of(action)
        if limit <= 0 or (ADMIN_USER_ID and user_id == ADMIN_USER_ID):
            return True, 0, limit

        day = today_tehran_str()
        if day != self._quota_day:
            self._fallback_quotas.clear()
            self._quota_day = day

        key = f"octa:dl:quota:{action}:{day}:{user_id}"
        ok, res = await self.execute_pipeline(
            [["INCR", key], ["EXPIRE", key, 172800]],
            route_key=key,
            use_core=True,
        )

        if ok and res and res[0] is not None:
            try:
                used = int(res[0])
            except (TypeError, ValueError):
                used = 1
            self._fallback_quotas[key] = used
            if used > limit:
                await self.execute(["DECR", key], route_key=key, use_core=True)
                self._fallback_quotas[key] = limit
                return False, limit, limit
            return True, used, limit

        used = self._fallback_quotas.get(key, 0) + 1
        if used > limit:
            return False, limit, limit
        self._fallback_quotas[key] = used
        return True, used, limit

    async def refund_quota(self, user_id: int, action: str = "dl") -> None:
        limit = self._limit_of(action)
        if limit <= 0 or (ADMIN_USER_ID and user_id == ADMIN_USER_ID):
            return
        key = f"octa:dl:quota:{action}:{today_tehran_str()}:{user_id}"
        if self._fallback_quotas.get(key, 0) > 0:
            self._fallback_quotas[key] -= 1
        ok, new_val = await self.execute(["DECR", key], route_key=key, use_core=True)
        if ok and new_val is not None:
            try:
                if int(new_val) < 0:
                    await self.execute(["SET", key, "0", "EX", 172800], route_key=key, use_core=True)
            except (TypeError, ValueError):
                pass

    async def bump_stat(self, metric: str, step: int = 1) -> None:
        self._fallback_stats[metric] = self._fallback_stats.get(metric, 0) + step
        if not self.is_configured:
            return
        await self.execute(
            ["HINCRBY", "octa:dl:stats", metric, int(step)],
            route_key="octa:dl:stats",
            use_core=True,
        )

    async def get_stats(self) -> Dict[str, int]:
        ok, raw = await self.execute(
            ["HGETALL", "octa:dl:stats"], route_key="octa:dl:stats", use_core=True
        )
        if ok and isinstance(raw, list):
            result: Dict[str, int] = {}
            for i in range(0, len(raw) - 1, 2):
                try:
                    result[str(raw[i])] = int(raw[i + 1])
                except (TypeError, ValueError):
                    continue
            return result
        return dict(self._fallback_stats)

    # ---------------------------------------------------------
    # تست سلامت و گزارش‌دهی برای /debug و /health
    # ---------------------------------------------------------

    async def ping_all(self) -> List[Dict[str, Any]]:
        nodes = ([self._core] if self._core else []) + list(self._pool)
        if not nodes:
            return []
        checks = await asyncio.gather(*(self._send_command(n, ["PING"]) for n in nodes))
        output: List[Dict[str, Any]] = []
        for node, (ok, val, err) in zip(nodes, checks):
            info = node.snapshot()
            info["ping_ok"] = bool(ok and str(val).upper() == "PONG")
            if err:
                info["ping_error"] = err
            output.append(info)
        return output

    def get_status_report(self) -> Dict[str, Any]:
        nodes = ([self._core] if self._core else []) + list(self._pool)
        snaps = [n.snapshot() for n in nodes]
        return {
            "configured": self.is_configured,
            "total_accounts": len(snaps),
            "healthy_accounts": sum(1 for s in snaps if s["healthy"]),
            "core_enabled": bool(self._core),
            "extra_pool_count": len(self._pool),
            "ram_cache_items": self._ram.count(),
            "accounts": snaps,
        }


# نمونه سراسری قابل ایمپورت در فایل‌های downloader.py، music_engine.py و main.py
redis_pool = MultiAccountRedisPool(
    core_account=CORE_REDIS_ACCOUNT,
    extra_accounts=EXTRA_REDIS_ACCOUNTS,
)
