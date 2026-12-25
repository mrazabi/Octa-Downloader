"""
تنظیمات مرکزی سرویس Octa-Downloader:
- خواندن و اعتبارسنجی تمام متغیرهای محیطی (Railway / GitHub Actions / Local)
- پشتیبانی از استخر چنداکانتی Upstash Redis (۱ دیتابیس Core + هر تعداد دیتابیس Extra در UPSTASH_EXTRA_REDIS)
- پشتیبانی کامل از استخر چنداکانتی Userbot (لایه ۰ متصل به @VoiceShazamBot) و جداکننده کاما یا خط جدید
- پشتیبانی از کانال پل (BRIDGE_CHANNEL_ID) و کانال آرشیو دائمی موزیک (MUSIC_ARCHIVE_CHANNEL_ID)
- سازگاری کامل با تمام ایمپورت‌های redis_pool.py، credits_manager.py، downloader.py، music_engine.py و userbot_pool.py
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from typing import List, Optional, Tuple


# =========================================================
# ۱. توابع کمکی خواندن متغیرهای محیطی
# =========================================================

def _env_str(name: str, default: str = "", *aliases: str) -> str:
    for key in (name, *aliases):
        val = os.getenv(key)
        if val is not None and val.strip():
            return val.strip().strip('"').strip("'")
    return default


def _env_int(name: str, default: int = 0, *aliases: str) -> int:
    raw = _env_str(name, "", *aliases)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float = 0.0, *aliases: str) -> float:
    raw = _env_str(name, "", *aliases)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False, *aliases: str) -> bool:
    raw = _env_str(name, "", *aliases).lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def _env_list(name: str, *aliases: str) -> List[str]:
    """جدا کردن مقادیر لیستی با کاما، سمی‌کالن یا خط جدید (Enter) با حذف موارد تکراری."""
    items: List[str] = []
    seen = set()
    for key in (name, *aliases):
        raw = os.getenv(key, "")
        if not raw or not raw.strip():
            continue
        cleaned = raw.strip().strip('"').strip("'")
        for part in re.split(r"[,;\n\r]+", cleaned):
            val = part.strip().strip('"').strip("'")
            if val and val not in seen:
                seen.add(val)
                items.append(val)
    return items


# =========================================================
# ۲. تنظیمات ربات تلگرام، وب‌هوک، Worker API و ادمین‌ها
# =========================================================

DOWNLOADER_BOT_TOKEN: str = _env_str("DOWNLOADER_BOT_TOKEN", "", "BOT_TOKEN")
DOWNLOADER_BOT_USERNAME: str = _env_str("DOWNLOADER_BOT_USERNAME", "@octadownloaderbot")
if DOWNLOADER_BOT_USERNAME and not DOWNLOADER_BOT_USERNAME.startswith("@"):
    DOWNLOADER_BOT_USERNAME = f"@{DOWNLOADER_BOT_USERNAME}"

MAIN_BOT_USERNAME: str = _env_str("MAIN_BOT_USERNAME", "@AIOctabot")
if MAIN_BOT_USERNAME and not MAIN_BOT_USERNAME.startswith("@"):
    MAIN_BOT_USERNAME = f"@{MAIN_BOT_USERNAME}"

PUBLIC_BASE_URL: str = _env_str("PUBLIC_BASE_URL", "", "RAILWAY_STATIC_URL").rstrip("/")
if PUBLIC_BASE_URL and not PUBLIC_BASE_URL.startswith(("http://", "https://")):
    PUBLIC_BASE_URL = f"https://{PUBLIC_BASE_URL}"

WORKER_API_SECRET: str = _env_str("WORKER_API_SECRET", "", "DOWNLOADER_WORKER_SECRET")
WEBHOOK_SECRET_TOKEN: str = _env_str("WEBHOOK_SECRET_TOKEN", "")

ADMIN_USER_ID: int = _env_int("ADMIN_USER_ID", 0, "ADMIN_ID", "OWNER_ID")
ADMIN_USER_IDS: List[int] = []
for _raw_adm in _env_list("ADMIN_USER_IDS", "ADMIN_IDS", "ADMIN_USER_ID", "ADMIN_ID", "OWNER_ID"):
    try:
        _aid = int(_raw_adm)
        if _aid and _aid not in ADMIN_USER_IDS:
            ADMIN_USER_IDS.append(_aid)
    except ValueError:
        continue
if not ADMIN_USER_ID and ADMIN_USER_IDS:
    ADMIN_USER_ID = ADMIN_USER_IDS[0]


# =========================================================
# ۳. کانال پل (Bridge) و کانال آرشیو دائمی موزیک
# =========================================================

BRIDGE_CHANNEL_ID: int = _env_int("BRIDGE_CHANNEL_ID", 0)
MUSIC_ARCHIVE_CHANNEL_ID: int = _env_int("MUSIC_ARCHIVE_CHANNEL_ID", 0) or BRIDGE_CHANNEL_ID

FORCE_SUB_CHANNEL_ID: str = _env_str("FORCE_SUB_CHANNEL_ID", "")
FORCE_SUB_CHANNEL_URL: str = _env_str("FORCE_SUB_CHANNEL_URL", "")


# =========================================================
# ۴. تنظیمات استخر چنداکانتی Userbot (لایه ۰ متصل به @VoiceShazamBot)
# =========================================================

TG_API_ID: int = _env_int("TG_API_ID", 0, "API_ID", "TELEGRAM_API_ID")
TG_API_HASH: str = _env_str("TG_API_HASH", "", "API_HASH", "TELEGRAM_API_HASH")

USERBOT_STRING_SESSIONS: List[str] = _env_list(
    "USERBOT_STRING_SESSIONS",
    "USERBOT_STRING_SESSION",
)
USERBOT_ENABLED: bool = _env_bool("USERBOT_ENABLED", True)
USERBOT_TARGET_BOT: str = _env_str("USERBOT_TARGET_BOT", "VoiceShazamBot").lstrip("@")
USERBOT_TIMEOUT_SECONDS: float = max(4.0, _env_float("USERBOT_TIMEOUT_SECONDS", 10.0))
USERBOT_MIN_GAP_SECONDS: float = max(0.0, _env_float("USERBOT_MIN_GAP_SECONDS", 1.2))
USERBOT_IDLE_DISCONNECT_SECONDS: int = max(60, _env_int("USERBOT_IDLE_DISCONNECT_SECONDS", 300))


# =========================================================
# ۵. تنظیمات استخر چنداکانتی Upstash Redis (Core + Extra Sharding)
# =========================================================

@dataclass(frozen=True)
class RedisAccount:
    name: str
    url: str
    token: str
    is_core: bool = False


def _load_redis_accounts() -> Tuple[Optional[RedisAccount], List[RedisAccount]]:
    core_url = _env_str("UPSTASH_REDIS_REST_URL", "").rstrip("/")
    core_token = _env_str("UPSTASH_REDIS_REST_TOKEN", "")
    core_acc: Optional[RedisAccount] = None
    seen_urls = set()

    if core_url.startswith("http") and core_token:
        core_acc = RedisAccount(name="core", url=core_url, token=core_token, is_core=True)
        seen_urls.add(core_url)

    extras: List[RedisAccount] = []

    # خواندن لیست ترکیبی URL_1|TOKEN_1,URL_2|TOKEN_2,...
    raw_extra = os.getenv("UPSTASH_EXTRA_REDIS", "").strip().strip('"').strip("'")
    if raw_extra:
        for entry in re.split(r"[,;\n\r]+", raw_extra):
            if "|" not in entry:
                continue
            u, t = entry.split("|", 1)
            u_clean = u.strip().rstrip("/")
            t_clean = t.strip()
            if u_clean.startswith("http") and t_clean and u_clean not in seen_urls:
                seen_urls.add(u_clean)
                extras.append(
                    RedisAccount(
                        name=f"extra-{len(extras) + 1}",
                        url=u_clean,
                        token=t_clean,
                        is_core=False,
                    )
                )

    # پشتیبانی اختیاری از متغیرهای شماره‌دار UPSTASH_REDIS_REST_URL_2..20
    for idx in range(2, 21):
        u_clean = _env_str(f"UPSTASH_REDIS_REST_URL_{idx}", "").rstrip("/")
        t_clean = _env_str(f"UPSTASH_REDIS_REST_TOKEN_{idx}", "")
        if u_clean.startswith("http") and t_clean and u_clean not in seen_urls:
            seen_urls.add(u_clean)
            extras.append(
                RedisAccount(
                    name=f"extra-{len(extras) + 1}",
                    url=u_clean,
                    token=t_clean,
                    is_core=False,
                )
            )

    return core_acc, extras


CORE_REDIS_ACCOUNT, EXTRA_REDIS_ACCOUNTS = _load_redis_accounts()
ALL_REDIS_ACCOUNTS: List[RedisAccount] = (
    ([CORE_REDIS_ACCOUNT] if CORE_REDIS_ACCOUNT else []) + EXTRA_REDIS_ACCOUNTS
)
REDIS_ACCOUNTS: List[RedisAccount] = ALL_REDIS_ACCOUNTS

# انقضای کش‌ها و سهمیه‌های روزانه
SOCIAL_CACHE_TTL_SECONDS: int = _env_int("SOCIAL_CACHE_TTL_SECONDS", 30 * 86400)
BRIDGE_CACHE_TTL_SECONDS: int = _env_int("BRIDGE_CACHE_TTL_SECONDS", 30 * 86400)
META_CACHE_TTL_SECONDS: int = _env_int("META_CACHE_TTL_SECONDS", 30 * 86400)
MUSIC_CACHE_TTL_SECONDS: int = _env_int("MUSIC_CACHE_TTL_SECONDS", 60 * 86400)
CALLBACK_REF_TTL_SECONDS: int = _env_int("CALLBACK_REF_TTL_SECONDS", 7 * 86400)
MUSIC_RETRY_TTL_SECONDS: int = _env_int("MUSIC_RETRY_TTL_SECONDS", 1800)

REDIS_RAM_CACHE_MAX_ITEMS: int = _env_int("REDIS_RAM_CACHE_MAX_ITEMS", 600)
REDIS_RAM_CACHE_TTL_SECONDS: int = _env_int("REDIS_RAM_CACHE_TTL_SECONDS", 600)

DAILY_DL_QUOTA: int = _env_int("DAILY_DL_QUOTA", 60, "DAILY_DOWNLOAD_LIMIT")
DAILY_REC_QUOTA: int = _env_int("DAILY_REC_QUOTA", 25, "DAILY_RECOGNIZE_LIMIT")
DAILY_MUSIC_QUOTA: int = _env_int("DAILY_MUSIC_QUOTA", 25, "DAILY_MUSIC_LIMIT")
DAILY_DOWNLOAD_LIMIT: int = DAILY_DL_QUOTA
DAILY_RECOGNIZE_LIMIT: int = DAILY_REC_QUOTA


# =========================================================
# ۶. تنظیمات دانلودر، فایل‌های موقت، پروکسی، کوکی‌ها و تشخیص موزیک
# =========================================================

HTTP_TIMEOUT_SECONDS: float = _env_float("HTTP_TIMEOUT_SECONDS", 25.0)
DOWNLOAD_TIMEOUT_SECONDS: float = _env_float("DOWNLOAD_TIMEOUT_SECONDS", 120.0)
MAX_CONCURRENT_HEAVY_JOBS: int = max(1, _env_int("MAX_CONCURRENT_HEAVY_JOBS", 3))
MAX_SLIDES_PER_POST: int = max(1, min(20, _env_int("MAX_SLIDES_PER_POST", 20)))

MAX_UPLOAD_VIDEO_BYTES: int = _env_int("MAX_UPLOAD_VIDEO_BYTES", 50 * 1024 * 1024)
MAX_UPLOAD_PHOTO_BYTES: int = _env_int("MAX_UPLOAD_PHOTO_BYTES", 10 * 1024 * 1024)
TELEGRAM_URL_VIDEO_MAX_BYTES: int = _env_int("TELEGRAM_URL_VIDEO_MAX_BYTES", 19 * 1024 * 1024)
TELEGRAM_URL_PHOTO_MAX_BYTES: int = _env_int("TELEGRAM_URL_PHOTO_MAX_BYTES", 4 * 1024 * 1024)
MAX_MUSIC_BYTES: int = _env_int("MAX_MUSIC_BYTES", 20 * 1024 * 1024)

TEMP_MEDIA_DIR: str = _env_str("TEMP_MEDIA_DIR", "/tmp/octa_media")
TEMP_URL_TTL_SECONDS: int = max(120, _env_int("TEMP_URL_TTL_SECONDS", 900))
_raw_sign_key = _env_str("TEMP_URL_SIGNING_KEY", "") or WORKER_API_SECRET or DOWNLOADER_BOT_TOKEN or "octa-temp-key"
TEMP_URL_SIGNING_KEY: str = hashlib.sha256(_raw_sign_key.encode("utf-8")).hexdigest()

EXTRACTOR_PROXY: str = _env_str("EXTRACTOR_PROXY", "")
IG_COOKIES_B64: str = _env_str("IG_COOKIES_B64", "")
YT_COOKIES_B64: str = _env_str("YT_COOKIES_B64", "")

COBALT_API_URLS: List[str] = _env_list("COBALT_API_URLS", "COBALT_API_URL")
SERPER_API_KEYS: List[str] = _env_list("SERPER_API_KEYS", "SERPER_API_KEY")

ACRCLOUD_HOST: str = _env_str("ACRCLOUD_HOST", "")
ACRCLOUD_ACCESS_KEY: str = _env_str("ACRCLOUD_ACCESS_KEY", "")
ACRCLOUD_ACCESS_SECRET: str = _env_str("ACRCLOUD_ACCESS_SECRET", "")


# =========================================================
# ۷. سازگاری کامل با تمام ایمپورت‌های redis_pool.py (نام‌های مستعار)
# =========================================================

BOT_CACHE_TAG: str = _env_str("BOT_CACHE_TAG", "dl")
REDIS_KEY_PREFIX: str = _env_str("REDIS_KEY_PREFIX", "octa")

SOCIAL_TTL_SECONDS: int = SOCIAL_CACHE_TTL_SECONDS
SOCIAL_META_TTL_SECONDS: int = META_CACHE_TTL_SECONDS
SOCIAL_MEDIA_CACHE_TTL_SECONDS: int = SOCIAL_CACHE_TTL_SECONDS
BRIDGE_TTL_SECONDS: int = BRIDGE_CACHE_TTL_SECONDS
MUSIC_TTL_SECONDS: int = MUSIC_CACHE_TTL_SECONDS
MUSIC_FILE_CACHE_TTL_SECONDS: int = MUSIC_CACHE_TTL_SECONDS
MUSIC_ARCHIVE_TTL_SECONDS: int = _env_int("MUSIC_ARCHIVE_TTL_SECONDS", 0)
CACHE_TTL_SECONDS: int = SOCIAL_CACHE_TTL_SECONDS

RAM_CACHE_MAX_ITEMS: int = REDIS_RAM_CACHE_MAX_ITEMS
RAM_CACHE_TTL_SECONDS: int = REDIS_RAM_CACHE_TTL_SECONDS
LOCAL_CACHE_MAX_ITEMS: int = REDIS_RAM_CACHE_MAX_ITEMS
LOCAL_CACHE_TTL_SECONDS: int = REDIS_RAM_CACHE_TTL_SECONDS
MAX_RAM_CACHE_ITEMS: int = REDIS_RAM_CACHE_MAX_ITEMS

REDIS_TIMEOUT_SECONDS: float = _env_float("REDIS_TIMEOUT_SECONDS", 6.0)
REDIS_HTTP_TIMEOUT_SECONDS: float = REDIS_TIMEOUT_SECONDS
REDIS_COOLDOWN_SECONDS: int = _env_int("REDIS_COOLDOWN_SECONDS", 180)
REDIS_NODE_COOLDOWN_SECONDS: int = REDIS_COOLDOWN_SECONDS
REDIS_FAIL_THRESHOLD: int = _env_int("REDIS_FAIL_THRESHOLD", 3)

DAILY_MUSIC_LIMIT: int = DAILY_MUSIC_QUOTA
DAILY_DOWNLOAD_QUOTA: int = DAILY_DL_QUOTA
DAILY_RECOGNIZE_QUOTA: int = DAILY_REC_QUOTA
USER_DAILY_DOWNLOAD_LIMIT: int = DAILY_DL_QUOTA
USER_DAILY_RECOGNIZE_LIMIT: int = DAILY_REC_QUOTA
