# پایه سبک و پایدار پایتون ۳.۱۱ (سازگار کامل با چرخ‌های آماده shazamio و yt-dlp)
FROM python:3.11-slim

# جلوگیری از ساخت فایل‌های کش pyc و نمایش آنی لاگ‌ها در کنسول Railway
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TMP_MEDIA_DIR=/tmp/octa_dl

# نصب پیش‌نیازهای سیستمی:
# - ffmpeg: استخراج ۱۳ ثانیه صدا برای Shazam، تبدیل فرمت و تگ‌گذاری MP3
# - nodejs: اجرای چالش‌های جاوااسکریپت yt-dlp برای یوتیوب و سوشال‌ها
# - ca-certificates و curl: اتصال امن HTTPS و بررسی سلامت سرویس
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    nodejs \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# تنظیم پوشه کاری و ساخت پوشه موقت برای لینک‌های امضاشده (Temp URLs)
WORKDIR /app
RUN mkdir -p /tmp/octa_dl

# نصب وابستگی‌ها پیش از کپی کل کد (برای استفاده از لایه کش Docker در بیلدهای بعدی)
COPY requirements.txt .
RUN pip install --upgrade pip && pip install --no-cache-dir -r requirements.txt

# کپی تمام فایل‌های پروژه
COPY . .

# اجرای سرور FastAPI روی پورت پویا (تزریق‌شده توسط Railway) با ۱ ورکر جهت حداقل مصرف RAM
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers --forwarded-allow-ips='*' --timeout-keep-alive 30"]
