"""
ماژول جستجوی Inline خواننده و آهنگ برای @octadownloaderbot:
- جستجوی موازی و سریع روی Deezer (آهنگ‌های برتر رسمی خواننده) + iTunes (پوشش کامل فارسی و خارجی)
- کش RAM برای اسکرول آنی و صفحه‌بندی (next_offset) تا ۵۰ آهنگ برای هر خواننده
- نمایش کاور مربعی آلبوم در لیست Inline دقیقاً مشابه @VoiceShazamBot
- پشتیبانی از استفاده هم در چت خود ربات (ارسال آنی MP3) و هم در سایر چت‌ها/گروه‌ها (CachedAudio یا لینک مستقیم)
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import httpx

from redis_pool import compute_track_hash, normalize_persian_text, redis_pool

log = logging.getLogger("octa.inline_music")

_http: Optional[httpx.AsyncClient] = None
_http_loop_id: Optional[int] = None

# کش نتایج جستجوی Inline در RAM (query_norm -> (ts, list_of_tracks))
_QUERY_CACHE: OrderedDict[str, Tuple[float, List[Dict[str, Any]]]] = OrderedDict()
# کش متادیتای آهنگ‌های نمایش‌داده‌شده (track_hash -> track_dict) برای دانلود دقیق پس از کلیک کاربر
_TRACK_META_CACHE: OrderedDict[str, Tuple[float, Dict[str, Any]]] = OrderedDict()

_QUERY_CACHE_TTL = 900.0        # ۱۵ دقیقه
_TRACK_META_TTL = 3600.0        # ۱ ساعت
_MAX_QUERY_CACHE = 300
_MAX_TRACK_META = 2000
_PAGE_SIZE = 15

_DEFAULT_THUMB = "https://cdn-icons-png.flaticon.com/512/727/727245.png"
_JUNK_ARTIST_RE = re.compile(
    r"^(?:unknown|various\s*artists?|music|audio|track|song|@?\w*bot)$",
    re.IGNORECASE,
)


def _get_http() -> httpx.AsyncClient:
    global _http, _http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _http is None or _http.is_closed or _http_loop_id != loop_id:
        _http = httpx.AsyncClient(
            http2=False,
            follow_redirects=True,
            timeout=httpx.Timeout(6.0, connect=3.0),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/132.0.0.0"},
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
        _http_loop_id = loop_id
    return _http


async def close_inline_music() -> None:
    global _http, _http_loop_id
    if _http and not _http.is_closed:
        try:
            await _http.aclose()
        except Exception:
            pass
    _http = None
    _http_loop_id = None


def clean_artist_for_button(artist: str) -> str:
    """پاک‌سازی نام خواننده برای ساخت دکمه شیشه‌ای switch_inline_query_current_chat."""
    s = re.sub(r"@\w+", "", artist or "")
    s = re.sub(r"\s*(?:feat\.?|ft\.?|&|,)\s+.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip(" -_|•.,()[]{}")
    if not s or len(s) < 2 or _JUNK_ARTIST_RE.match(s):
        return ""
    return s[:60]


def _fmt_dur(sec: int) -> str:
    s = max(0, int(sec or 0))
    if s <= 0:
        return ""
    return f"{s // 60}:{s % 60:02d}"


def _put_query_cache(q_norm: str, tracks: List[Dict[str, Any]]) -> None:
    _QUERY_CACHE[q_norm] = (time.monotonic(), tracks)
    _QUERY_CACHE.move_to_end(q_norm)
    while len(_QUERY_CACHE) > _MAX_QUERY_CACHE:
        _QUERY_CACHE.popitem(last=False)


def _get_query_cache(q_norm: str) -> Optional[List[Dict[str, Any]]]:
    item = _QUERY_CACHE.get(q_norm)
    if not item:
        return None
    ts, data = item
    if (time.monotonic() - ts) > _QUERY_CACHE_TTL:
        _QUERY_CACHE.pop(q_norm, None)
        return None
    _QUERY_CACHE.move_to_end(q_norm)
    return data


def _save_track_meta(track: Dict[str, Any]) -> None:
    th = str(track.get("track_hash") or "")
    if not th:
        return
    _TRACK_META_CACHE[th] = (time.monotonic(), track)
    _TRACK_META_CACHE.move_to_end(th)
    while len(_TRACK_META_CACHE) > _MAX_TRACK_META:
        _TRACK_META_CACHE.popitem(last=False)


def get_cached_track_meta(track_hash: str) -> Optional[Dict[str, Any]]:
    item = _TRACK_META_CACHE.get((track_hash or "").strip())
    if not item:
        return None
    ts, data = item
    if (time.monotonic() - ts) > _TRACK_META_TTL:
        _TRACK_META_CACHE.pop(track_hash, None)
        return None
    _TRACK_META_CACHE.move_to_end(track_hash)
    return dict(data)


# =========================================================
# استعلام موازی و سریع از Deezer (آهنگ‌های برتر خواننده) + iTunes
# =========================================================

async def _fetch_deezer_artist_top(query: str) -> List[Dict[str, Any]]:
    """پیدا کردن دقیق خواننده در Deezer و دریافت تا ۴۵ آهنگ برتر او به ترتیب محبوبیت."""
    cli = _get_http()
    try:
        r = await cli.get(f"https://api.deezer.com/search/artist?q={quote_plus(query)}&limit=3")
        if r.status_code != 200:
            return []
        artists = (r.json() or {}).get("data") or []
        if not artists:
            return []

        q_norm = normalize_persian_text(query)
        chosen = None
        for art in artists:
            aname = normalize_persian_text(str(art.get("name") or ""))
            if aname == q_norm or q_norm in aname or aname in q_norm:
                chosen = art
                break
        if not chosen:
            return []

        art_id = chosen.get("id")
        if not art_id:
            return []

        r2 = await cli.get(f"https://api.deezer.com/artist/{art_id}/top?limit=45")
        if r2.status_code != 200:
            return []
        tracks: List[Dict[str, Any]] = []
        for item in (r2.json() or {}).get("data") or []:
            title = str(item.get("title") or "").strip()
            artist = str((item.get("artist") or {}).get("name") or chosen.get("name") or "").strip()
            album = item.get("album") or {}
            thumb = str(album.get("cover_medium") or album.get("cover_big") or album.get("cover") or "").strip()
            cover_hq = str(album.get("cover_xl") or album.get("cover_big") or thumb).strip()
            dur = int(item.get("duration") or 0)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "thumb_url": thumb or _DEFAULT_THUMB,
                        "cover_url": cover_hq,
                        "source": "deezer_top",
                    }
                )
        return tracks
    except Exception as exc:
        log.debug("Deezer artist top error: %s", exc)
        return []


async def _fetch_deezer_search(query: str) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        r = await cli.get(f"https://api.deezer.com/search?q={quote_plus(query)}&limit=30")
        if r.status_code != 200:
            return []
        tracks: List[Dict[str, Any]] = []
        for item in (r.json() or {}).get("data") or []:
            title = str(item.get("title") or "").strip()
            artist = str((item.get("artist") or {}).get("name") or "").strip()
            album = item.get("album") or {}
            thumb = str(album.get("cover_medium") or album.get("cover_big") or album.get("cover") or "").strip()
            cover_hq = str(album.get("cover_xl") or album.get("cover_big") or thumb).strip()
            dur = int(item.get("duration") or 0)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "thumb_url": thumb or _DEFAULT_THUMB,
                        "cover_url": cover_hq,
                        "source": "deezer_search",
                    }
                )
        return tracks
    except Exception as exc:
        log.debug("Deezer search error: %s", exc)
        return []


async def _fetch_itunes_search(query: str) -> List[Dict[str, Any]]:
    """پوشش عالی برای خواننده‌های فارسی و خارجی."""
    cli = _get_http()
    try:
        url = f"https://itunes.apple.com/search?term={quote_plus(query)}&media=music&entity=song&limit=35"
        r = await cli.get(url)
        if r.status_code != 200:
            return []
        tracks: List[Dict[str, Any]] = []
        for item in (r.json() or {}).get("results") or []:
            title = str(item.get("trackName") or "").strip()
            artist = str(item.get("artistName") or "").strip()
            art100 = str(item.get("artworkUrl100") or "").strip()
            thumb = art100.replace("100x100bb", "250x250bb") if art100 else _DEFAULT_THUMB
            cover_hq = art100.replace("100x100bb", "600x600bb") if art100 else ""
            dur = int((item.get("trackTimeMillis") or 0) / 1000)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "thumb_url": thumb,
                        "cover_url": cover_hq,
                        "source": "itunes",
                    }
                )
        return tracks
    except Exception as exc:
        log.debug("iTunes inline search error: %s", exc)
        return []


async def search_artist_or_tracks(query: str) -> List[Dict[str, Any]]:
    q_clean = (query or "").strip()
    if len(q_clean) < 2:
        return []

    q_norm = normalize_persian_text(q_clean)
    cached = _get_query_cache(q_norm)
    if cached is not None:
        return cached

    dz_top, dz_gen, it_res = await asyncio.gather(
        _fetch_deezer_artist_top(q_clean),
        _fetch_deezer_search(q_clean),
        _fetch_itunes_search(q_clean),
        return_exceptions=True,
    )

    merged_raw: List[Dict[str, Any]] = []
    for batch in (dz_top, it_res, dz_gen):
        if isinstance(batch, list):
            merged_raw.extend(batch)

    seen_hashes = set()
    unique: List[Dict[str, Any]] = []
    for tr in merged_raw:
        th = compute_track_hash(tr["artist"], tr["title"])
        if th in seen_hashes:
            continue
        seen_hashes.add(th)
        entry = {**tr, "track_hash": th}
        _save_track_meta(entry)
        unique.append(entry)
        if len(unique) >= 50:
            break

    if unique:
        _put_query_cache(q_norm, unique)
    return unique


# =========================================================
# ساخت خروجی استاندارد InlineQuery برای Telegram Bot API
# =========================================================

async def build_inline_query_results(
    query: str,
    offset_str: str,
    chat_type: str,
    bot_username: str,
    bot_tag: str = "dl",
) -> Tuple[List[Dict[str, Any]], str]:
    q_clean = (query or "").strip()
    uname_clean = bot_username.lstrip("@")

    if len(q_clean) < 2:
        return [
            {
                "type": "article",
                "id": "hint_empty",
                "title": "🔎 نام خواننده یا آهنگ را بنویسید...",
                "description": "مثلاً: Evgeny Grinko یا محسن چاوشی",
                "thumbnail_url": _DEFAULT_THUMB,
                "input_message_content": {
                    "message_text": f"🎧 برای جستجوی آهنگ‌ها، بنویسید:\n@{uname_clean} نام خواننده"
                },
            }
        ], ""

    try:
        offset = max(0, int(offset_str or "0"))
    except ValueError:
        offset = 0

    all_tracks = await search_artist_or_tracks(q_clean)
    if not all_tracks:
        return [
            {
                "type": "article",
                "id": "no_res",
                "title": "❌ نتیجه‌ای پیدا نشد",
                "description": f"آهنگی برای «{q_clean[:40]}» یافت نشد؛ املای نام را بررسی کنید.",
                "thumbnail_url": _DEFAULT_THUMB,
                "input_message_content": {
                    "message_text": f"❌ نتیجه‌ای برای «{q_clean[:60]}» پیدا نشد."
                },
            }
        ], ""

    page = all_tracks[offset : offset + _PAGE_SIZE]
    next_offset = str(offset + _PAGE_SIZE) if (offset + _PAGE_SIZE) < len(all_tracks) else ""
    in_bot_chat = (chat_type == "sender")

    # در چت‌های دیگر (گروه یا پی‌وی دیگران)، اگر فایل در کش file_id ربات باشد مستقیم صوت ارسال می‌شود
    cached_fids: Dict[str, str] = {}
    if not in_bot_chat and page:
        checks = await asyncio.gather(
            *(redis_pool.get_music_file_cache(tr["track_hash"], bot_tag=bot_tag) for tr in page),
            return_exceptions=True,
        )
        for tr, chk in zip(page, checks):
            if isinstance(chk, dict) and chk.get("file_id"):
                cached_fids[tr["track_hash"]] = str(chk["file_id"])

    results: List[Dict[str, Any]] = []
    for idx, tr in enumerate(page):
        th = tr["track_hash"]
        artist = tr["artist"]
        title = tr["title"]
        dur_txt = _fmt_dur(tr.get("duration", 0))
        desc = f"{artist} • {dur_txt}" if dur_txt else artist
        btn_artist = clean_artist_for_button(artist)

        # حالت ۱: کاربر در گروه/چت دیگری است و آهنگ از قبل file_id کش‌شده دارد -> ارسال مستقیم موزیک
        if (not in_bot_chat) and (th in cached_fids):
            item_audio: Dict[str, Any] = {
                "type": "audio",
                "id": f"ca_{th}_{offset + idx}",
                "audio_file_id": cached_fids[th],
                "caption": f"📥 دانلود شده توسط @{uname_clean}",
            }
            if btn_artist:
                item_audio["reply_markup"] = {
                    "inline_keyboard": [
                        [
                            {
                                "text": f"🔎 آهنگ‌های {btn_artist[:26]}",
                                "switch_inline_query_current_chat": btn_artist,
                            }
                        ]
                    ]
                }
            results.append(item_audio)
            continue

        # حالت ۲: داخل چت خود ربات (دقیقاً مثل ویدیو با کاور مربعی) یا آهنگ جدید در سایر چت‌ها
        if in_bot_chat:
            article: Dict[str, Any] = {
                "type": "article",
                "id": f"tr_{th}_{offset + idx}",
                "title": title[:80],
                "description": desc[:100],
                "thumbnail_url": tr.get("thumb_url") or _DEFAULT_THUMB,
                "input_message_content": {
                    "message_text": f"🎵 {artist} — {title}"
                },
            }
        else:
            article = {
                "type": "article",
                "id": f"dl_{th}_{offset + idx}",
                "title": title[:80],
                "description": desc[:100],
                "thumbnail_url": tr.get("thumb_url") or _DEFAULT_THUMB,
                "input_message_content": {
                    "message_text": f"🎵 {artist} — {title}\n🤖 @{uname_clean}"
                },
                "reply_markup": {
                    "inline_keyboard": [
                        [
                            {
                                "text": "📥 دریافت فایل MP3 در ربات",
                                "url": f"https://t.me/{uname_clean}?start=tr_{th}",
                            }
                        ]
                    ]
                },
            }
        results.append(article)

    return results, next_offset


def parse_inline_track_message(text: str) -> Optional[Tuple[str, str]]:
    """استخراج نام خواننده و آهنگ از پیام ارسال‌شده توسط لیست Inline (فرمت: 🎵 Artist — Title)."""
    raw = (text or "").strip()
    if not raw.startswith("🎵"):
        return None
    body = raw[1:].strip().splitlines()[0].strip()
    if " — " in body:
        artist, title = body.split(" — ", 1)
    elif " - " in body:
        artist, title = body.split(" - ", 1)
    else:
        return None
    artist = artist.strip()
    title = title.strip()
    if not title:
        return None
    return artist, title
