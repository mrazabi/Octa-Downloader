FROM python:3.11-slim-bookworm

# جلوگیری از ساخت فایل‌های کش پایتون، نمایش آنی لاگ‌ها و تنظیم ساعت تهران
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Tehran

# کپی مستقیم باینری رسمی Deno برای حل چالش‌های جاوااسکریپتی یوتیوب (yt-dlp EJS)
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

WORKDIR /app

COPY requirements.txt .

# نصب وابستگی‌های سیستمی + کامپایل ایمن cryptg و سپس حذف ابزارهای کامپایل برای سبک ماندن ایمیج
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    curl \
    tzdata \
    gcc \
    python3-dev \
    libssl-dev \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime \
    && echo $TZ > /etc/timezone \
    && pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt \
    && python -c "import cryptg, shazamio, yt_dlp, httpx; print('deps ok')" \
    && apt-get purge -y --auto-remove gcc python3-dev libssl-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && deno --version \
    && ffmpeg -version | head -n 1

# کپی کل سورس پروژه و ساخت پوشه فایل‌های موقت منطبق با TEMP_MEDIA_DIR در config.py
COPY . .
RUN mkdir -p /tmp/octa_media

EXPOSE 8080

# اجرای تک‌ورکری آسنکرون جهت حداقل مصرف رم و حفظ هماهنگی TempMediaStore در رم
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080} --workers 1 --proxy-headers --forwarded-allow-ips='*'"]
