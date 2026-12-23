"""
تنظیمات مرکزی سرویس ربات دانلودر عمومی و موتور دانلودر (Worker API)
تمام متغیرها از Railway Environment Variables خوانده می‌شوند.
نکته امنیتی: توکن ربات اصلی (@AIOctabot) به هیچ عنوان روی این سرور قرار نمی‌گیرد.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from typing import Dict, List, Optional

from dotenv import load_dotenv

load_dotenv()


# =========================
# توابع کمکی پارس متغیرها
# =========================

def _env_str(key: str, default: str = "") -> str:
    return (os.getenv(key) or default).strip()


def _env_int(key: str, default: int = 0) -> int:
    raw = _env_str(key)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_bool(key: str, default: bool = False) -> bool:
    raw = _env_str(key).lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def _env_list(key: str) -> List[str]:
    """جدا کردن لیست مقادیر با کاما، سمی‌کالن یا خط جدید (حذف مقادیر خالی و تکراری)."""
    raw = _env_str(key)
    if not raw:
        return []
    parts = [item.strip() for item in re.split(r"[,;\n]+", raw) if item.strip()]
    seen = set()
    unique: List[str] = []
    for item in parts:
        if item not in seen:
            seen.add(item)
            unique.append(item)
    return unique


def _normalize_username(raw: str, fallback: str = "") -> str:
    val = (raw or fallback).strip()
    if not val:
        return ""
    val = val.lstrip("@").strip()
    return f"@{val}" if val else ""


def _normalize_base_url(raw: str) -> str:
    val = (raw or "").strip().rstrip("/")
    if not val:
        return ""
    if not val.startswith(("http://", "https://")):
        val = f"https://{val}"
    return val


# =========================
# ۱. تنظیمات ربات دانلودر و برندینگ
# =========================

DOWNLOADER_BOT_TOKEN: str = _env_str("DOWNLOADER_BOT_TOKEN")
DOWNLOADER_BOT_USERNAME: str = _normalize_username(
    _env_str("DOWNLOADER_BOT_USERNAME"), fallback="OctaDLBot"
)

# فقط نام کاربری ربات اصلی جهت برچسب‌گذاری پیش‌فرض در پاسخ Worker API (بدون نیاز به توکن آن)
MAIN_BOT_USERNAME: str = _normalize_username(
    _env_str("MAIN_BOT_USERNAME"), fallback="AIOctabot"
)

BRAND_NAME: str = _env_str("BRAND_NAME", "استودیو اکتا")
ADMIN_USER_ID: int = _env_int("ADMIN_USER_ID", 0)

# برچسب اختصاصی این ربات در کلیدهای Redis جهت جداسازی file_id از ربات اصلی
BOT_CACHE_TAG: str = _env_str("BOT_CACHE_TAG", "dl").lower()

# آدرس عمومی سرور روی Railway (برای Webhook و ساخت لینک‌های موقت امضاشده)
# اگر PUBLIC_BASE_URL ست نشود، خودکار از متغیر داخلی RAILWAY_PUBLIC_DOMAIN استفاده می‌کند
PUBLIC_BASE_URL: str = _normalize_base_url(
    _env_str("PUBLIC_BASE_URL") or _env_str("RAILWAY_PUBLIC_DOMAIN")
)


# =========================
# ۲. امنیت Worker API و Webhook
# =========================

# رمز مشترک بین @AIOctabot و این سرور (ارسال‌شده در هدر X-Worker-Secret)
WORKER_API_SECRET: str = _env_str("WORKER_API_SECRET")

# توکن مخفی Webhook تلگرام (فقط مجاز به حروف، عدد، _ و - با سقف ۶۴ کاراکتر)
_raw_webhook_secret = _env_str("WEBHOOK_SECRET_TOKEN")
if _raw_webhook_secret:
    WEBHOOK_SECRET_TOKEN: str = re.sub(r"[^A-Za-z0-9_-]", "", _raw_webhook_secret)[:64]
else:
    _seed = WORKER_API_SECRET or DOWNLOADER_BOT_TOKEN or "octa-dl-default-seed"
    WEBHOOK_SECRET_TOKEN = hashlib.sha256(f"wh:{_seed}".encode("utf-8")).hexdigest()[:48]

# کلید امضای HMAC برای لینک‌های موقت فایل‌ها (/temp/{file_id}?exp=...&sig=...)
# ابتدا از متغیر محیطی TEMP_URL_SIGNING_KEY خوانده می‌شود و در نبود آن به‌صورت خودکار مشتق می‌گردد
_raw_temp_signing_key = _env_str("TEMP_URL_SIGNING_KEY")
if _raw_temp_signing_key:
    TEMP_URL_SIGNING_KEY: str = _raw_temp_signing_key
else:
    _sign_seed = WORKER_API_SECRET or DOWNLOADER_BOT_TOKEN or "octa-temp-sign-seed"
    TEMP_URL_SIGNING_KEY = hashlib.sha256(
        f"tmp-sign:{_sign_seed}".encode("utf-8")
    ).hexdigest()


# =========================
# ۳. کانال خصوصی پل (Bridge Channel)
# =========================

# آیدی عددی کانال خصوصی (مثلاً -1001234567890) که هر دو ربات در آن ادمین هستند
# کاربرد: انتقال فایل‌های بالای ۲۰ مگابایت (ویدیو) یا ۵ مگابایت (عکس) با ترافیک صفر روی Railway اول
BRIDGE_CHANNEL_ID: int = _env_int("BRIDGE_CHANNEL_ID", 0)


# =========================
# ۴. سقف‌های حجم، شرط HTTP URL و مدیریت حافظه
# =========================

# سقف رسمی Bot API تلگرام برای ارسال مستقیم با HTTP URL (ترافیک خروجی صفر)
TELEGRAM_URL_VIDEO_MAX_BYTES: int = 20 * 1024 * 1024   # 20 MB
TELEGRAM_URL_PHOTO_MAX_BYTES: int = 5 * 1024 * 1024    # 5 MB

# سقف آپلود مستقیم از سرور Railway دوم (باید زیر ۵۰MB ویدیو و ۱۰MB عکس بماند)
MAX_UPLOAD_VIDEO_MB: int = min(max(_env_int("MAX_UPLOAD_VIDEO_MB", 45), 20), 49)
MAX_UPLOAD_PHOTO_MB: int = min(max(_env_int("MAX_UPLOAD_PHOTO_MB", 10), 5), 10)
MAX_UPLOAD_VIDEO_BYTES: int = MAX_UPLOAD_VIDEO_MB * 1024 * 1024
MAX_UPLOAD_PHOTO_BYTES: int = MAX_UPLOAD_PHOTO_MB * 1024 * 1024

# سقف فایل MP3 دانلودی (زیر ۲۰ مگابایت تا همیشه با لینک موقت و ترافیک صفر روی سرور اول تحویل شود)
MAX_MUSIC_BYTES: int = 19 * 1024 * 1024                # 19 MB

# سقف تعداد اسلاید در یک پست اسلایدی (اینستاگرام تا ۲۰، متد sendRichMessage تا ۵۰ پشتیبانی می‌کند)
MAX_SLIDES_PER_POST: int = min(max(_env_int("MAX_SLIDES_PER_POST", 20), 2), 50)

# پوشه فایل‌های موقت و مدت اعتبار لینک امضاشده (ثانیه)
TEMP_MEDIA_DIR: str = _env_str("TMP_MEDIA_DIR", "/tmp/octa_dl")
TEMP_URL_TTL_SECONDS: int = max(_env_int("TEMP_URL_TTL_SECONDS", 180), 60)

# محدودیت تعداد دانلود/پردازش سنگین هم‌زمان (جلوگیری از پر شدن RAM روی پلن رایگان)
MAX_CONCURRENT_HEAVY_JOBS: int = max(_env_int("MAX_CONCURRENT_HEAVY_JOBS", 2), 1)
HTTP_TIMEOUT_SECONDS: float = float(_env_int("HTTP_TIMEOUT_SECONDS", 25))
DOWNLOAD_TIMEOUT_SECONDS: float = float(_env_int("DOWNLOAD_TIMEOUT_SECONDS", 90))


# =========================
# ۵. تنظیمات استخر چنداکانتی Upstash Redis
# =========================

@dataclass(frozen=True)
class RedisAccount:
    name: str
    url: str
    token: str
    is_core: bool = False


UPSTASH_REDIS_REST_URL: str = _env_str("UPSTASH_REDIS_REST_URL").rstrip("/")
UPSTASH_REDIS_REST_TOKEN: str = _env_str("UPSTASH_REDIS_REST_TOKEN")


def _parse_extra_redis_accounts() -> List[RedisAccount]:
    """
    پشتیبانی از دو روش تعریف اکانت‌های اضافه Upstash در Railway:
    1) متغیر یکجا: UPSTASH_EXTRA_REDIS="https://a.upstash.io|tokenA, https://b.upstash.io|tokenB"
    2) متغیرهای شماره‌دار: UPSTASH_REDIS_REST_URL_2 و UPSTASH_REDIS_REST_TOKEN_2 (تا 10 اکانت)
    """
    accounts: List[RedisAccount] = []
    seen_urls = {UPSTASH_REDIS_REST_URL} if UPSTASH_REDIS_REST_URL else set()

    # روش ۱: متغیر یکجا با جداکننده |
    raw_extra = _env_str("UPSTASH_EXTRA_REDIS")
    if raw_extra:
        entries = [e.strip() for e in re.split(r"[,;\n]+", raw_extra) if e.strip()]
        for idx, entry in enumerate(entries, start=1):
            if "|" not in entry:
                continue
            url_part, token_part = entry.split("|", 1)
            url_clean = url_part.strip().rstrip("/")
            token_clean = token_part.strip()
            if url_clean and token_clean and url_clean not in seen_urls:
                seen_urls.add(url_clean)
                accounts.append(
                    RedisAccount(
                        name=f"pool-{idx}",
                        url=url_clean,
                        token=token_clean,
                        is_core=False,
                    )
                )

    # روش ۲: متغیرهای شماره‌دار UPSTASH_REDIS_REST_URL_2..10
    for n in range(2, 11):
        u = _env_str(f"UPSTASH_REDIS_REST_URL_{n}").rstrip("/")
        t = _env_str(f"UPSTASH_REDIS_REST_TOKEN_{n}")
        if u and t and u not in seen_urls:
            seen_urls.add(u)
            accounts.append(
                RedisAccount(
                    name=f"pool-n{n}",
                    url=u,
                    token=t,
                    is_core=False,
                )
            )

    return accounts


CORE_REDIS_ACCOUNT: Optional[RedisAccount] = (
    RedisAccount(
        name="core",
        url=UPSTASH_REDIS_REST_URL,
        token=UPSTASH_REDIS_REST_TOKEN,
        is_core=True,
    )
    if (UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN)
    else None
)

EXTRA_REDIS_ACCOUNTS: List[RedisAccount] = _parse_extra_redis_accounts()

# زمان انقضای کش‌ها (ثانیه)
SOCIAL_CACHE_TTL_SECONDS: int = _env_int("SOCIAL_CACHE_TTL_SECONDS", 30 * 86400)  # 30 روز
MUSIC_CACHE_TTL_SECONDS: int = _env_int("MUSIC_CACHE_TTL_SECONDS", 60 * 86400)    # 60 روز
RAM_CACHE_MAX_ITEMS: int = _env_int("RAM_CACHE_MAX_ITEMS", 500)


# =========================
# ۶. سرویس‌های کمکی استخراج و تشخیص/جستجوی موزیک
# =========================

# کلیدهای چرخشی Serper برای جستجوی سریع موزیک
SERPER_API_KEYS: List[str] = _env_list("SERPER_API_KEYS") or _env_list("SERPER_API_KEY")

# کلیدهای اختیاری Groq (جهت تشخیص شعر/متن آهنگ در صورت نیافتن با Shazam)
GROQ_API_KEYS: List[str] = _env_list("GROQ_API_KEYS") or _env_list("GROQ_API_KEY")

# تنظیمات اختیاری ACRCloud (لایه دوم تشخیص موزیک پس از Shazam)
ACRCLOUD_HOST: str = _env_str("ACRCLOUD_HOST")
ACRCLOUD_ACCESS_KEY: str = _env_str("ACRCLOUD_ACCESS_KEY")
ACRCLOUD_ACCESS_SECRET: str = _env_str("ACRCLOUD_ACCESS_SECRET")

# آدرس‌های اختیاری سرورهای Cobalt (جداشده با کاما)
COBALT_API_URLS: List[str] = _env_list("COBALT_API_URLS")

# کوکی‌های اختیاری (کدگذاری‌شده به Base64) جهت عبور از محدودیت‌های احتمالی آینده
IG_COOKIES_B64: str = _env_str("IG_COOKIES_B64")
YT_COOKIES_B64: str = _env_str("YT_COOKIES_B64")

# پروکسی اختیاری برای درخواست‌های دانلود
EXTRACTOR_PROXY: str = _env_str("EXTRACTOR_PROXY")


# =========================
# ۷. سهمیه روزانه کاربران ربات دانلودر عمومی
# =========================

# عدد 0 یعنی نامحدود؛ مدیر ربات (ADMIN_USER_ID) همیشه معاف است
DAILY_DOWNLOAD_LIMIT: int = _env_int("DAILY_DOWNLOAD_LIMIT", 30)
DAILY_RECOGNIZE_LIMIT: int = _env_int("DAILY_RECOGNIZE_LIMIT", 15)


# =========================
# ۸. گزارش امن تنظیمات (برای /debug و /health)
# =========================

def get_config_summary() -> Dict[str, object]:
    """خلاصه غیرمحرمانه وضعیت تنظیمات جهت نمایش در /debug و بررسی سلامت سرویس."""
    return {
        "brand_name": BRAND_NAME,
        "downloader_bot": DOWNLOADER_BOT_USERNAME,
        "downloader_bot_configured": bool(DOWNLOADER_BOT_TOKEN),
        "main_bot_username": MAIN_BOT_USERNAME,
        "public_base_url": PUBLIC_BASE_URL or "NOT_SET",
        "worker_secret_configured": bool(WORKER_API_SECRET),
        "temp_url_signing_key_custom": bool(_raw_temp_signing_key),
        "bridge_channel_enabled": bool(BRIDGE_CHANNEL_ID),
        "redis_core_configured": bool(CORE_REDIS_ACCOUNT),
        "redis_extra_pool_count": len(EXTRA_REDIS_ACCOUNTS),
        "redis_total_accounts": (1 if CORE_REDIS_ACCOUNT else 0) + len(EXTRA_REDIS_ACCOUNTS),
        "limits": {
            "url_video_max_mb": TELEGRAM_URL_VIDEO_MAX_BYTES // (1024 * 1024),
            "url_photo_max_mb": TELEGRAM_URL_PHOTO_MAX_BYTES // (1024 * 1024),
            "upload_video_max_mb": MAX_UPLOAD_VIDEO_MB,
            "upload_photo_max_mb": MAX_UPLOAD_PHOTO_MB,
            "max_slides": MAX_SLIDES_PER_POST,
            "temp_url_ttl_sec": TEMP_URL_TTL_SECONDS,
            "max_concurrent_heavy_jobs": MAX_CONCURRENT_HEAVY_JOBS,
        },
        "music_tools": {
            "serper_keys_count": len(SERPER_API_KEYS),
            "groq_keys_count": len(GROQ_API_KEYS),
            "acrcloud_enabled": bool(
                ACRCLOUD_HOST and ACRCLOUD_ACCESS_KEY and ACRCLOUD_ACCESS_SECRET
            ),
            "cobalt_instances_count": len(COBALT_API_URLS),
        },
        "quotas": {
            "daily_download": DAILY_DOWNLOAD_LIMIT,
            "daily_recognize": DAILY_RECOGNIZE_LIMIT,
        },
    }
