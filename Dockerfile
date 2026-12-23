FROM python:3.11-slim

# جلوگیری از ساخت فایل‌های کش پایتون، نمایش آنی لاگ‌ها و تنظیم ساعت تهران
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Tehran

# کپی مستقیم باینری رسمی Deno برای حل چالش‌های جاوااسکریپتی یوتیوب (yt-dlp EJS)
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

# نصب ffmpeg (ادغام استریم‌های DASH و پردازش صوت)، گواهی‌های SSL و تنظیمات منطقه زمانی
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    curl \
    tzdata \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime \
    && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/* \
    && deno --version \
    && ffmpeg -version | head -n 1

WORKDIR /app

# نصب وابستگی‌های پایتون (کپی جداگانه requirements.txt برای استفاده از کش لایه‌های Docker)
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# کپی کل سورس پروژه و ساخت پوشه فایل‌های موقت منطبق با TEMP_MEDIA_DIR
COPY . .
RUN mkdir -p /tmp/octa_dl

EXPOSE 8080

# اجرای تک‌ورکری آسنکرون جهت حداقل مصرف رم و حفظ هماهنگی TempMediaStore در رم
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080} --workers 1 --proxy-headers --forwarded-allow-ips='*'"]
