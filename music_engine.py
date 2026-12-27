"""
موتور پرسرعت جستجو، دانلود چندلایه، اعتبارسنجی دقیق عنوان/مدت‌زمان و اتصال به آرشیو دائمی دوکلیدی موزیک:
- لایه ۰: بررسی فوری آرشیو دائمی دوکلیدی (Shazam Key + Artist|Title) و بازبررسی خودکار پس از تکمیل متادیتا (حذف کپی تکراری)
- اعتبارسنجی سخت‌گیرانه کلمه‌به‌کلمه (فارسی ↔ فینگلیش) با پشتیبانی کامل از «و» هم‌خوان میانی (پرواز، هوای، دیوار، باور، کویر...)
- کنترل دقیق مدت‌زمان (expected_duration) بر اساس متادیتای رسمی Deezer/iTunes پیش و پس از دانلود
- چرخش هوشمند پروفایل‌های یوتیوب با Fallback بدون کوکی (android_vr و ios) جهت مصونیت در برابر انقضای YT_COOKIES_B64
- تشخیص خودکار آهنگ‌های ایرانی (حتی با نام فینگلیش) + اسکرپ موازی و غیرمسدودکننده (aiofiles) سایت‌های فارسی با فیلتر ضد سایدبار
- پشتیبانی کامل از تلاش مجدد ۳ مرحله‌ای «موزیک اشتباه بود؟» با لیست سیاه (excluded_urls) و دور زدن کش اشتباه
- تگ‌گذاری تمیز ID3 + درج کاور رسمی بدون تبلیغات سایت‌های منبع
"""

from __future__ import annotations

import asyncio
import difflib
import html
import logging
import re
import shutil
import tempfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, unquote

import aiofiles
import httpx
import yt_dlp

from config import (
    DOWNLOADER_BOT_USERNAME,
    EXTRACTOR_PROXY,
    HTTP_TIMEOUT_SECONDS,
    MAX_MUSIC_BYTES,
    SERPER_API_KEYS,
    YT_COOKIES_B64,
)
from downloader import (
    DEFAULT_BROWSER_UA,
    RecognizedTrack,
    _heavy_semaphore,
    _write_cookie_file,
    temp_store,
)
from redis_pool import compute_track_hash, normalize_persian_text, redis_pool

try:
    from mutagen.mp3 import MP3 as _MutagenMP3
except ImportError:
    _MutagenMP3 = None

log = logging.getLogger("octa.music_engine")

MIN_MUSIC_BYTES = 280 * 1024       # رد کردن صفحات خطا یا فایل‌های ناقص زیر ۲۸۰ کیلوبایت
MIN_DURATION_SEC = 45              # رد کردن پیش‌نمایش‌های ۳۰ ثانیه‌ای
MAX_DURATION_SEC = 780             # رد کردن پادکست‌ها و میکس‌های بالای ۱۳ دقیقه
SERPER_COOLDOWN_SEC = 3600.0

_PERSIAN_CHAR_RE = re.compile(r"[\u0600-\u06FF]")
_MP3_URL_RE = re.compile(r"https?://[^\s\"'<>\\]+?\.mp3(?:\?[^\s\"'<>\\]*)?", re.IGNORECASE)
_JUNK_TITLE_RE = re.compile(
    r"\s*[\(\[](?:official\s*(?:music\s*)?(?:video|audio|lyric\s*video)|lyric\s*video|"
    r"audio|hd|hq|320|128|mp3|full\s*version|original\s*mix)[\)\]]",
    re.IGNORECASE,
)

# واژه‌های نشان‌دهنده نسخه غیراصلی (فقط وقتی خود کاربر درخواست نداده باشد رد می‌شوند)
_UNWANTED_TAG_GROUPS: Tuple[Tuple[str, ...], ...] = (
    ("remix", "ریمیکس", "dj mix", "club mix"),
    ("slowed", "reverb", "sped up", "nightcore", "8d audio", "8d"),
    ("karaoke", "instrumental", "بیکلام", "بی کلام", "کارائوکه"),
    ("acoustic", "unplugged", "آکوستیک", "اکوستیک", "آنپلاگد"),
    ("guitar", "piano", "violin", "گیتار", "پیانو", "ویولن"),
    ("cover", "کاور", "tribute", "type beat"),
    ("live", "concert", "اجرای زنده", "کنسرت"),
    ("mashup", "medley", "پادکست", "میکس", "megamix"),
    ("demo", "teaser", "preview", "ringtone", "sample", "pishvaz", "دمو", "تیزر", "پیشواز"),
)

# کلمات بسیار کوتاه یا عمومی که نباید معیار تطبیق عنوان باشند
_STOP_WORDS: Set[str] = {
    "the", "a", "an", "of", "in", "on", "to", "for", "and", "or", "by", "ft", "feat",
    "official", "audio", "video", "music", "song", "track", "mp3", "hq", "hd", "320", "128",
    "دانلود", "آهنگ", "اهنگ", "موزیک", "جدید", "کامل", "اصلی", "با", "از", "در", "به", "و", "که",
}

# مجموعه نشانه‌های خوانندگان مطرح ایرانی به لاتین/فینگلیش (برای فعال شدن سایت‌های فارسی)
_IRANIAN_ARTIST_HINTS: Set[str] = {
    "yeganeh", "chavoshi", "ebrahimzadeh", "ebrahimi", "lorestani", "shadmehr", "aghili",
    "ghomayshi", "siavash", "dariush", "moein", "hayedeh", "mahasti", "homeyra", "googoosh",
    "viguen", "sattar", "martik", "shamaeizadeh", "mortazavi", "mehrad", "foroughi", "aslani",
    "shajarian", "ghorbani", "homay", "nazeri", "ashrafzadeh", "khosravi", "sirvan", "xaniar",
    "pashaei", "khajeh", "sadeghi", "farzin", "jahanbakhsh", "yarrahi", "ahmadvand", "jahani",
    "talischi", "bahram", "afshar", "garsha", "bani", "macan", "hoorosh", "masih", "haamim",
    "ragheb", "zeynali", "razavi", "sarlak", "shabankhani", "derakhshande", "sadeghloo",
    "benyamin", "bahadori", "fallahi", "etemadi", "ashvan", "yasini", "shervin", "hajipour",
    "chaartaar", "pallett", "afagh", "beigi", "sasy", "tohi", "tataloo", "hichkas", "shayea",
    "pishro", "sorena", "ho3ein", "putak", "sijal", "zedbazi", "wantons", "koorosh", "poobon",
    "khalse", "leito", "sogand", "gdaal", "hiphopologist", "chvrsi", "dorcci", "fadaei",
    "najafi", "hiraad", "safavi", "asraei", "yazdani", "golab", "askari", "abdolmaleki",
    "mozaffari", "farokh", "farrokh", "rostami", "jalili", "zamani", "bayati", "roozegar",
    "kharatha", "ehaam", "azimi", "rastak", "sefat", "zarei", "namjoo", "vakili", "hajili",
    "pakzad", "parsian", "mohsen", "meisam", "meysam", "alireza", "behnam", "farzad", "morteza",
    "ehsan", "babak", "masoud", "majid", "naser", "homayoun", "shahab", "saman", "yousef",
    "reza", "hamid", "mehdi", "amirabbas", "khashayar", "fereydoun", "faramarz", "bijan",
}

_PREFERRED_FA_DOMAINS: Tuple[str, ...] = (
    "music-fa.com",
    "musics-fa.com",
    "upmusics.com",
    "rozmusic.com",
    "musicdel.ir",
    "nex1music.ir",
    "golsarmusic.ir",
    "behmusic.com",
    "pop-music.ir",
    "tabanmusic.com",
    "sakhamusic.ir",
    "myahang.com",
    "fazmusic.com",
    "sevilmusics.com",
    "ahanghaa.com",
    "birmusic.ir",
    "irmp3.ir",
)

_BLOCKED_SCRAPE_DOMAINS: Tuple[str, ...] = (
    "youtube.com",
    "youtu.be",
    "instagram.com",
    "spotify.com",
    "music.apple.com",
    "soundcloud.com",
    "aparat.com",
    "wikipedia.org",
    "t.me",
    "telegram.me",
    "genius.com",
    "musixmatch.com",
    "namasha.com",
    "tamasha.com",
)

_FA_SKEL_MAP: Dict[str, str] = {
    "ب": "b", "پ": "p", "ت": "t", "ط": "t",
    "ث": "s", "س": "s", "ص": "s", "ج": "j",
    "چ": "C", "ح": "h", "خ": "X", "د": "d",
    "ذ": "z", "ز": "z", "ض": "z", "ظ": "z",
    "ر": "r", "ژ": "Z", "ش": "S", "غ": "G",
    "ق": "G", "ف": "f", "ک": "k", "گ": "g",
    "ل": "l", "م": "m", "ن": "n",
}

_music_http: Optional[httpx.AsyncClient] = None
_music_http_loop_id: Optional[int] = None
_serper_rr_index: int = 0
_serper_cooldowns: Dict[str, float] = {}


# =========================================================
# ۱. مدل داده خروجی موزیک و کلاینت HTTP اشتراکی
# =========================================================

@dataclass
class MusicResult:
    ok: bool
    artist: str = ""
    title: str = ""
    shazam_key: str = ""
    track_hash: str = ""
    duration: int = 0
    cover_url: str = ""
    source: str = ""
    source_url: str = ""
    cached_file_id: str = ""
    archive_channel_id: int = 0
    archive_message_id: int = 0
    temp_file_id: str = ""
    temp_url: str = ""
    local_path: str = ""
    filename: str = ""
    size_bytes: int = 0
    error: str = ""

    def display_name(self) -> str:
        if self.artist and self.title:
            return f"{self.artist} - {self.title}"
        return self.title or self.artist or "Music"

    def track_signature(self) -> str:
        if self.shazam_key:
            return f"shz:{self.shazam_key}"
        th = self.track_hash or compute_track_hash(self.artist, self.title)
        return f"txt:{th}"

    def to_public_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d.pop("local_path", None)
        return d


def _get_http() -> httpx.AsyncClient:
    global _music_http, _music_http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _music_http is None or _music_http.is_closed or _music_http_loop_id != loop_id:
        kwargs: Dict[str, Any] = {
            "http2": True,
            "timeout": httpx.Timeout(HTTP_TIMEOUT_SECONDS, connect=8.0),
            "limits": httpx.Limits(max_connections=30, max_keepalive_connections=12),
            "follow_redirects": True,
            "headers": {
                "User-Agent": DEFAULT_BROWSER_UA,
                "Accept-Language": "fa-IR,fa;q=0.9,en-US;q=0.8,en;q=0.7",
            },
        }
        if EXTRACTOR_PROXY:
            kwargs["proxy"] = EXTRACTOR_PROXY
        _music_http = httpx.AsyncClient(**kwargs)
        _music_http_loop_id = loop_id
    return _music_http


async def close_music_engine() -> None:
    global _music_http, _music_http_loop_id
    if _music_http and not _music_http.is_closed:
        try:
            await _music_http.aclose()
        except Exception:
            pass
    _music_http = None
    _music_http_loop_id = None


def _clean_text(s: str) -> str:
    val = _JUNK_TITLE_RE.sub("", (s or "").strip())
    val = re.sub(r"\s+", " ", val).strip(" -_|•")
    return val[:120]


def _normalize_url_key(url: str) -> str:
    return (url or "").strip().lower().rstrip("/")


def _is_excluded(url: str, excluded_urls: Set[str]) -> bool:
    if not url or not excluded_urls:
        return False
    return _normalize_url_key(url) in excluded_urls


# =========================================================
# ۲. موتور تطبیق آوایی فارسی ↔ فینگلیش (چندحالته برای «و» هم‌خوان) و اعتبارسنجی کاندیداها
# =========================================================

def _is_v_consonant(w: str, idx: int) -> bool:
    """تشخیص اینکه حرف «و» در جایگاه idx هم‌خوان v است (مثل پرواز، هوای، دیوار، باور، آواز، جوان)."""
    if idx < 0 or idx >= len(w) or w[idx] != "و":
        return False
    if idx == 0:
        return True
    prev = w[idx - 1]
    nxt = w[idx + 1] if idx + 1 < len(w) else ""
    if prev == "خ" and nxt == "ا":
        return False  # واو معدوله مثل خواب / خواستن
    if nxt in ("ا", "آ") or prev in ("ا", "آ"):
        return True
    return False


def _word_skeleton_variants(word: str) -> List[str]:
    """
    تبدیل یک واژه فارسی یا لاتین/فینگلیش به اسکلت(های) هم‌خوان مشترک:
    - برای واژه‌های با «و» هم‌خوان قطعی (پرواز، هوای، دیوار، باور) حرف v را حفظ می‌کند.
    - برای «و» میانی دوپهلو (کویر، تولد، هوس، نوید) هر دو حالت مصوت و هم‌خوان v را تولید می‌کند.
    """
    w = normalize_persian_text(word or "")
    if not w:
        return []

    if _PERSIAN_CHAR_RE.search(w):
        buf1: List[str] = []
        buf2: List[str] = []
        has_ambig_v = False
        n = len(w)
        i = 0
        while i < n:
            ch = w[i]
            nxt = w[i + 1] if i + 1 < n else ""
            nxt2 = w[i + 2] if i + 2 < n else ""
            if ch == "خ" and nxt == "و" and nxt2 == "ا":
                buf1.append("X")
                buf2.append("X")
                i += 3
                continue
            if ch == "و" and nxt == "و":
                buf1.append("v")
                buf2.append("v")
                i += 2
                continue
            if ch in ("ا", "آ", "ع", "ء"):
                i += 1
                continue
            if ch == "و":
                if _is_v_consonant(w, i):
                    buf1.append("v")
                    buf2.append("v")
                elif 0 < i < n - 1:
                    buf2.append("v")
                    has_ambig_v = True
                i += 1
                continue
            if ch == "ی":
                if i == 0:
                    buf1.append("y")
                    buf2.append("y")
                i += 1
                continue
            if ch == "ه":
                if i < n - 1:
                    buf1.append("h")
                    buf2.append("h")
                i += 1
                continue
            mapped = _FA_SKEL_MAP.get(ch)
            if mapped:
                buf1.append(mapped)
                buf2.append(mapped)
            i += 1

        s1 = re.sub(r"(.)\1+", r"\1", "".join(buf1))
        s2 = re.sub(r"(.)\1+", r"\1", "".join(buf2))
        out = [s1] if s1 else []
        if has_ambig_v and s2 and s2 != s1:
            out.append(s2)
        return out

    lw = re.sub(r"[^a-z0-9]", "", w.lower())
    if not lw:
        return []
    lw = lw.replace("kh", "X").replace("gh", "G").replace("sh", "S")
    lw = lw.replace("ch", "C").replace("zh", "Z").replace("ph", "f")
    lw = lw.replace("q", "G").replace("w", "v").replace("x", "ks")
    lw = re.sub(r"c(?=[eiy])", "s", lw).replace("c", "k")
    lw = re.sub(r"(?<=[aeiou])h$", "", lw)
    if lw.startswith("y"):
        lw = "y" + lw[1:].replace("y", "")
    else:
        lw = lw.replace("y", "")
    lw = re.sub(r"[aeiou]", "", lw)
    sk = re.sub(r"(.)\1+", r"\1", lw)
    return [sk] if sk else []


def _word_skeleton(word: str) -> str:
    vs = _word_skeleton_variants(word)
    return vs[0] if vs else ""


def _build_skeleton_set(tokens: List[str]) -> Set[str]:
    skels: Set[str] = set()
    for t in tokens:
        for sk in _word_skeleton_variants(t):
            if sk:
                skels.add(sk)
    return skels


def _extract_tokens(text: str, drop_stopwords: bool = True) -> List[str]:
    cleaned = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", text or "")
    norm = normalize_persian_text(cleaned)
    raw_toks = re.findall(r"[a-z0-9\u0600-\u06ff]+", norm)
    out: List[str] = []
    seen: Set[str] = set()
    for t in raw_toks:
        if len(t) < 2:
            continue
        if drop_stopwords and t in _STOP_WORDS:
            continue
        if t not in seen:
            seen.add(t)
            out.append(t)
    return out


def _tokens_match_ratio(
    target_tokens: List[str],
    cand_tokens: List[str],
    cand_skeletons: Set[str],
    cand_full_norm: str,
) -> float:
    """محاسبه نسبت تطبیق کلمات هدف (۰.۰ تا ۱.۰) با پشتیبانی از املای فینگلیش، فارسی و «و» هم‌خوان."""
    if not target_tokens:
        return 1.0
    if not cand_tokens and not cand_full_norm:
        return 0.0

    cand_set = set(cand_tokens)
    matched = 0.0
    for tok in target_tokens:
        if tok in cand_set:
            matched += 1.0
            continue
        tok_skels = [s for s in _word_skeleton_variants(tok) if len(s) >= 2]
        if any(sk in cand_skeletons for sk in tok_skels):
            matched += 0.95
            continue
        if len(tok) >= 4 and tok in cand_full_norm:
            matched += 0.85
            continue
        best_sim = 0.0
        for ct in cand_tokens:
            if abs(len(ct) - len(tok)) <= 2:
                sim = difflib.SequenceMatcher(None, tok, ct).ratio()
                if sim > best_sim:
                    best_sim = sim
        if best_sim >= 0.82:
            matched += 0.85
    return min(1.0, matched / len(target_tokens))


def _has_unwanted_version_tag(candidate_text: str, target_query: str) -> bool:
    """بررسی وجود برچسب‌های نسخه غیراصلی (آکوستیک، گیتار، ریمیکس، کاور...) وقتی کاربر نخواسته است."""
    c_low = (candidate_text or "").lower()
    q_low = (target_query or "").lower()
    for group in _UNWANTED_TAG_GROUPS:
        if any(tag in q_low for tag in group):
            continue
        for tag in group:
            if _PERSIAN_CHAR_RE.search(tag):
                if tag in c_low:
                    return True
            else:
                if re.search(rf"(?<![a-z0-9]){re.escape(tag)}(?![a-z0-9])", c_low):
                    return True
    return False


def _is_duration_acceptable(actual_dur: int, expected_dur: int) -> bool:
    if actual_dur <= 0:
        return True
    if actual_dur < MIN_DURATION_SEC or actual_dur > MAX_DURATION_SEC:
        return False
    if expected_dur > 0:
        tol = max(25, int(expected_dur * 0.22))
        if abs(actual_dur - expected_dur) > tol:
            return False
    return True


def _looks_iranian_track(artist: str, title: str, query_text: str) -> bool:
    """تشخیص اینکه آهنگ ایرانی است (چه با خط فارسی و چه با نام خواننده فینگلیش)."""
    if _PERSIAN_CHAR_RE.search(query_text):
        return True
    a_toks = _extract_tokens(artist, drop_stopwords=False)
    for tok in a_toks:
        if tok in _IRANIAN_ARTIST_HINTS:
            return True
    return False


def _score_candidate_match(
    cand_title: str,
    cand_uploader: str,
    cand_dur: int,
    artist_tokens: List[str],
    title_tokens: List[str],
    target_query: str,
    expected_duration: int,
) -> Tuple[bool, float]:
    """
    ارزیابی سخت‌گیرانه یک نتیجه دانلودی (YouTube / SoundCloud):
    - در صورت عدم تطبیق عنوان آهنگ یا اختلاف غیرعادی مدت‌زمان یا نسخه تقلبی/آکوستیک -> (False, -999)
    """
    if not _is_duration_acceptable(cand_dur, expected_duration):
        return False, -999.0

    combined_raw = f"{cand_title} {cand_uploader}"
    if _has_unwanted_version_tag(combined_raw, target_query):
        return False, -999.0

    title_cand_toks = _extract_tokens(cand_title, drop_stopwords=True)
    title_cand_skels = _build_skeleton_set(title_cand_toks)
    title_cand_norm = normalize_persian_text(cand_title)

    comb_toks = _extract_tokens(combined_raw, drop_stopwords=True)
    comb_skels = _build_skeleton_set(comb_toks)
    comb_norm = normalize_persian_text(combined_raw)

    # شرط اجباری ۱: تطبیق عنوان آهنگ
    t_ratio = _tokens_match_ratio(title_tokens, title_cand_toks, title_cand_skels, title_cand_norm)
    if t_ratio < 0.50:
        t_ratio_comb = _tokens_match_ratio(title_tokens, comb_toks, comb_skels, comb_norm)
        if t_ratio_comb < 0.65:
            return False, -999.0
        t_ratio = t_ratio_comb * 0.85

    # شرط اجباری ۲: تطبیق خواننده (اگر نام خواننده مشخص است)
    a_ratio = 1.0
    if artist_tokens:
        a_ratio = _tokens_match_ratio(artist_tokens, comb_toks, comb_skels, comb_norm)
        if a_ratio < 0.40:
            exact_dur = (expected_duration > 0 and cand_dur > 0 and abs(cand_dur - expected_duration) <= 8)
            if not (t_ratio >= 0.90 and exact_dur):
                return False, -999.0

    score = (t_ratio * 65.0) + (a_ratio * 35.0)

    if expected_duration > 0 and cand_dur > 0:
        diff = abs(cand_dur - expected_duration)
        if diff <= 6:
            score += 22.0
        elif diff <= 14:
            score += 12.0
        elif diff <= 22:
            score += 4.0
    elif 110 <= cand_dur <= 380:
        score += 5.0

    t_low = cand_title.lower()
    u_low = cand_uploader.lower()
    if "topic" in u_low or "official audio" in t_low or "official music" in t_low:
        score += 12.0
    elif "official" in t_low:
        score += 6.0

    return True, score


# =========================================================
# ۳. تکمیل سریع متادیتا، کاور رسمی و مدت‌زمان دقیق (iTunes + Deezer موازی)
# =========================================================

async def _fetch_itunes_meta(term: str, title_tokens: List[str]) -> Optional[Dict[str, Any]]:
    if not term.strip():
        return None
    try:
        url = f"https://itunes.apple.com/search?term={quote_plus(term)}&media=music&entity=song&limit=5"
        resp = await _get_http().get(url, timeout=4.0)
        if resp.status_code != 200:
            return None
        items = resp.json().get("results") or []
        for top in items:
            t_name = _clean_text(str(top.get("trackName") or ""))
            a_name = _clean_text(str(top.get("artistName") or ""))
            if title_tokens:
                ct = _extract_tokens(t_name, drop_stopwords=True)
                cs = _build_skeleton_set(ct)
                if _tokens_match_ratio(title_tokens, ct, cs, normalize_persian_text(t_name)) < 0.50:
                    continue
            art = str(top.get("artworkUrl100") or "").replace("100x100bb", "600x600bb")
            return {
                "artist": a_name,
                "title": t_name,
                "cover_url": art,
                "duration": int((top.get("trackTimeMillis") or 0) / 1000),
            }
        return None
    except Exception:
        return None


async def _fetch_deezer_meta(term: str, title_tokens: List[str]) -> Optional[Dict[str, Any]]:
    if not term.strip():
        return None
    try:
        url = f"https://api.deezer.com/search?q={quote_plus(term)}&limit=5"
        resp = await _get_http().get(url, timeout=4.0)
        if resp.status_code != 200:
            return None
        items = resp.json().get("data") or []
        for top in items:
            t_name = _clean_text(str(top.get("title") or ""))
            a_name = _clean_text(str((top.get("artist") or {}).get("name") or ""))
            if title_tokens:
                ct = _extract_tokens(t_name, drop_stopwords=True)
                cs = _build_skeleton_set(ct)
                if _tokens_match_ratio(title_tokens, ct, cs, normalize_persian_text(t_name)) < 0.50:
                    continue
            album = top.get("album") or {}
            art = str(album.get("cover_xl") or album.get("cover_big") or album.get("cover_medium") or "")
            return {
                "artist": a_name,
                "title": t_name,
                "cover_url": art,
                "duration": int(top.get("duration") or 0),
            }
        return None
    except Exception:
        return None


async def _enrich_cover_and_meta(
    artist: str, title: str, cover_url: str, expected_duration: int = 0
) -> Tuple[str, str, str, int]:
    """دریافت سریع کاور و مدت‌زمان دقیق در صورت نبود هر یک (موازی با تایم‌اوت ۴ ثانیه)."""
    if cover_url and artist and title and expected_duration > 0:
        return artist, title, cover_url, expected_duration

    term = f"{artist} {title}".strip()
    if not term:
        return artist, title, cover_url, expected_duration

    t_tokens = _extract_tokens(title, drop_stopwords=True)
    res_dz, res_it = await asyncio.gather(
        _fetch_deezer_meta(term, t_tokens),
        _fetch_itunes_meta(term, t_tokens),
        return_exceptions=True,
    )
    picked_cover = cover_url
    picked_dur = expected_duration
    picked_artist = artist
    picked_title = title

    for cand in (res_dz, res_it):
        if not isinstance(cand, dict):
            continue
        if not picked_artist and cand.get("artist"):
            picked_artist = str(cand["artist"])
        if not picked_title and cand.get("title"):
            picked_title = str(cand["title"])
        if not picked_cover and cand.get("cover_url"):
            picked_cover = str(cand["cover_url"])
        if picked_dur <= 0 and int(cand.get("duration") or 0) >= MIN_DURATION_SEC:
            picked_dur = int(cand["duration"])

    return picked_artist, picked_title, picked_cover, picked_dur


# =========================================================
# ۴. لایه ۱: جستجوی Serper با چرخش کلید + اسکرپ موازی غیرمسدودکننده با فیلتر ضد سایدبار
# =========================================================

def _ordered_serper_keys() -> List[str]:
    global _serper_rr_index
    if not SERPER_API_KEYS:
        return []
    now = time.monotonic()
    n = len(SERPER_API_KEYS)
    start = _serper_rr_index % n
    _serper_rr_index = (_serper_rr_index + 1) % n
    return [
        SERPER_API_KEYS[(start + i) % n]
        for i in range(n)
        if _serper_cooldowns.get(SERPER_API_KEYS[(start + i) % n], 0.0) <= now
    ]


async def _serper_search(query: str, is_persian_site: bool) -> List[Dict[str, Any]]:
    keys = _ordered_serper_keys()
    if not keys:
        return []
    payload = {
        "q": query,
        "num": 8,
        "gl": "ir" if is_persian_site else "us",
        "hl": "fa" if is_persian_site else "en",
    }
    client = _get_http()
    for key in keys:
        try:
            resp = await client.post(
                "https://google.serper.dev/search",
                headers={"X-API-KEY": key, "Content-Type": "application/json"},
                json=payload,
                timeout=8.0,
            )
            if resp.status_code == 200:
                return resp.json().get("organic") or []
            if resp.status_code in (400, 401, 402, 403, 429):
                _serper_cooldowns[key] = time.monotonic() + SERPER_COOLDOWN_SEC
                log.warning("Serper key HTTP %d; paused 1h", resp.status_code)
                continue
        except Exception as exc:
            log.debug("Serper search error: %s", exc)
    return []


def _score_serper_organic_item(
    item: Dict[str, Any],
    artist_tokens: List[str],
    title_tokens: List[str],
    target_query: str,
) -> int:
    url = str(item.get("link") or "")
    low = url.lower()
    if not low.startswith("http"):
        return -100
    if any(b in low for b in _BLOCKED_SCRAPE_DOMAINS):
        return -100

    page_title = str(item.get("title") or "")
    combined = f"{page_title} {unquote(url)}"
    if _has_unwanted_version_tag(combined, target_query):
        return -100

    p_toks = _extract_tokens(combined, drop_stopwords=True)
    p_skels = _build_skeleton_set(p_toks)
    p_norm = normalize_persian_text(combined)

    t_ratio = _tokens_match_ratio(title_tokens, p_toks, p_skels, p_norm)
    if t_ratio < 0.50:
        return -100

    a_ratio = (
        _tokens_match_ratio(artist_tokens, p_toks, p_skels, p_norm)
        if artist_tokens
        else 1.0
    )
    if artist_tokens and a_ratio < 0.40:
        return -100

    dom_score = 10
    for idx, dom in enumerate(_PREFERRED_FA_DOMAINS):
        if dom in low:
            dom_score = 60 - idx
            break
    return int(dom_score + t_ratio * 40 + a_ratio * 20)


def _score_mp3_url(
    url: str,
    artist_tokens: List[str],
    title_tokens: List[str],
    target_query: str,
) -> int:
    decoded = unquote(url)
    low = decoded.lower()
    if _has_unwanted_version_tag(low, target_query):
        return -100

    # استخراج نام فایل MP3 از انتهای آدرس برای جلوگیری از دانلود آهنگ‌های سایدبار صفحه
    fname = decoded.rsplit("/", 1)[-1].split("?", 1)[0]
    fname_clean = re.sub(r"\.mp3$", "", fname, flags=re.IGNORECASE)
    f_toks = _extract_tokens(fname_clean, drop_stopwords=True)
    f_skels = _build_skeleton_set(f_toks)
    f_norm = normalize_persian_text(fname_clean)

    alpha_words = [t for t in f_toks if re.search(r"[a-z\u0600-\u06ff]", t)]
    t_ratio = _tokens_match_ratio(title_tokens, f_toks, f_skels, f_norm) if alpha_words else 0.0
    a_ratio = (
        _tokens_match_ratio(artist_tokens, f_toks, f_skels, f_norm)
        if (artist_tokens and alpha_words)
        else 0.0
    )

    if len(alpha_words) >= 2 and t_ratio < 0.45:
        return -100

    score = 10
    if t_ratio >= 0.50:
        score += int(t_ratio * 45)
    if a_ratio >= 0.45:
        score += int(a_ratio * 15)
    if "320" in low:
        score += 18
    elif "128" in low:
        score += 12
    return score


async def _scrape_mp3_links_from_page(
    page_url: str,
    artist_tokens: List[str],
    title_tokens: List[str],
    target_query: str,
) -> List[Tuple[int, str, str]]:
    """استخراج و امتیازدهی لینک‌های MP3 یک صفحه وب با فیلتر ضد لینک‌های نامرتبط سایدبار."""
    try:
        resp = await _get_http().get(page_url, timeout=6.5)
        if resp.status_code != 200 or not resp.text:
            return []
        found = _MP3_URL_RE.findall(resp.text)
        if not found:
            return []
        seen = set()
        scored: List[Tuple[int, str, str]] = []
        for raw_u in found:
            clean_u = html.unescape(raw_u).strip()
            if clean_u in seen:
                continue
            seen.add(clean_u)
            sc = _score_mp3_url(clean_u, artist_tokens, title_tokens, target_query)
            if sc >= 0:
                scored.append((sc, clean_u, page_url))
        scored.sort(key=lambda x: x[0], reverse=True)
        return scored[:3]
    except Exception:
        return []


async def _download_via_serper_parallel(
    query: str,
    artist_tokens: List[str],
    title_tokens: List[str],
    is_persian_site: bool,
    expected_duration: int,
    out_path: Path,
    excluded_urls: Set[str],
) -> Optional[Tuple[Path, str, str]]:
    """
    جستجوی Serper + اسکرپ موازی صفحات منطبق و دانلود غیرمسدودکننده (aiofiles) اولین MP3 سالم با مدت‌زمان معتبر.
    خروجی: (path, source_label, mp3_url)
    """
    if not SERPER_API_KEYS or not query.strip():
        return None

    search_q = f"دانلود آهنگ {query} mp3" if is_persian_site else f"download {query} mp3"
    organic = await _serper_search(search_q, is_persian_site=is_persian_site)
    if not organic:
        return None

    pages = sorted(
        [
            (
                _score_serper_organic_item(item, artist_tokens, title_tokens, query),
                str(item.get("link") or ""),
            )
            for item in organic
        ],
        key=lambda x: x[0],
        reverse=True,
    )
    top_pages = [u for sc, u in pages if sc > 0][:4]
    if not top_pages:
        return None

    scraped_batches = await asyncio.gather(
        *(
            _scrape_mp3_links_from_page(u, artist_tokens, title_tokens, query)
            for u in top_pages
        ),
        return_exceptions=True,
    )

    candidates: List[Tuple[int, str, str]] = []
    seen_mp3 = set()
    for batch in scraped_batches:
        if not isinstance(batch, list):
            continue
        for sc, mp3_u, ref_page in batch:
            norm_u = _normalize_url_key(mp3_u)
            if norm_u in seen_mp3 or _is_excluded(mp3_u, excluded_urls):
                continue
            seen_mp3.add(norm_u)
            candidates.append((sc, mp3_u, ref_page))

    candidates.sort(key=lambda x: x[0], reverse=True)
    client = _get_http()

    for _, mp3_url, ref_page in candidates[:4]:
        try:
            async with client.stream(
                "GET",
                mp3_url,
                headers={"User-Agent": DEFAULT_BROWSER_UA, "Referer": ref_page},
                timeout=httpx.Timeout(22.0, connect=7.0),
            ) as resp:
                if resp.status_code != 200:
                    continue
                ct = (resp.headers.get("content-type") or "").lower()
                if "text/html" in ct:
                    continue
                cl = resp.headers.get("content-length")
                if cl and cl.isdigit() and int(cl) > MAX_MUSIC_BYTES:
                    continue

                written = 0
                head_bytes = b""
                too_big = False
                async with aiofiles.open(out_path, "wb") as f:
                    async for chunk in resp.aiter_bytes(chunk_size=131072):
                        if not head_bytes:
                            head_bytes = chunk[:8]
                        written += len(chunk)
                        if written > MAX_MUSIC_BYTES:
                            too_big = True
                            break
                        await f.write(chunk)

                if too_big or written < MIN_MUSIC_BYTES:
                    out_path.unlink(missing_ok=True)
                    continue

                if len(head_bytes) < 3 or not (
                    head_bytes[:3] == b"ID3"
                    or (head_bytes[0] == 0xFF and (head_bytes[1] & 0xE0) == 0xE0)
                ):
                    out_path.unlink(missing_ok=True)
                    continue

                dur = await _probe_duration(out_path)
                if not _is_duration_acceptable(dur, expected_duration):
                    log.debug(
                        "Rejected Serper MP3 due to duration mismatch (actual=%ds, expected=%ds): %s",
                        dur, expected_duration, mp3_url[:65],
                    )
                    out_path.unlink(missing_ok=True)
                    continue

                return out_path, "serper_mp3", mp3_url
        except asyncio.CancelledError:
            out_path.unlink(missing_ok=True)
            raise
        except Exception as exc:
            out_path.unlink(missing_ok=True)
            log.debug("Serper MP3 download failed (%s): %s", mp3_url[:70], exc)

    return None


# =========================================================
# ۵. لایه ۲ و ۳: جستجوی فوق‌سریع YouTube (با Fallback بدون کوکی) و SoundCloud
# =========================================================

def _yt_audio_profiles(has_cookies: bool) -> List[Tuple[str, Dict[str, Any], bool]]:
    """پروفایل‌های چرخشی یوتیوب با پشتیبان بدون کوکی برای مصونیت در برابر انقضای YT_COOKIES_B64."""
    if has_cookies:
        return [
            ("yt_cookie_default", {}, True),
            (
                "yt_cookie_web_safari",
                {"extractor_args": {"youtube": {"player_client": ["web_safari"]}}},
                True,
            ),
            (
                "yt_nocookie_android_vr",
                {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
                False,
            ),
            (
                "yt_nocookie_ios",
                {"extractor_args": {"youtube": {"player_client": ["ios"]}}},
                False,
            ),
        ]
    return [
        ("yt_default", {}, False),
        (
            "yt_nocookie_android_vr",
            {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
            False,
        ),
        (
            "yt_nocookie_ios",
            {"extractor_args": {"youtube": {"player_client": ["ios"]}}},
            False,
        ),
    ]


def _ytdlp_flat_search_and_download_sync(
    search_prefix: str,
    query: str,
    artist_tokens: List[str],
    title_tokens: List[str],
    target_query: str,
    expected_duration: int,
    tmp_dir: Path,
    excluded_urls: Set[str],
) -> Optional[Tuple[Path, str, str]]:
    """
    جستجوی سبک با extract_flat، چرخش پروفایل‌های یوتیوب (کوکی‌دار ← بدون کوکی) و فیلتر سخت‌گیرانه عنوان/مدت‌زمان.
    خروجی: (downloaded_path, thumb_url, webpage_url)
    """
    is_yt = search_prefix.startswith("yt")
    cookie_path = _write_cookie_file("yt", YT_COOKIES_B64) if (is_yt and YT_COOKIES_B64) else None

    base_opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "extract_flat": "in_playlist",
        "socket_timeout": 12,
        "retries": 2,
        "ignoreerrors": True,
        "cachedir": str(temp_store.base_dir / "ytdlp_cache"),
        "source_address": "0.0.0.0",
    }
    if EXTRACTOR_PROXY:
        base_opts["proxy"] = EXTRACTOR_PROXY
    if is_yt:
        base_opts["js_runtimes"] = {"deno": {}, "node": {}}
        base_opts["remote_components"] = ["ejs:github"]

    profiles = (
        _yt_audio_profiles(bool(cookie_path))
        if is_yt
        else [("sc_default", {}, False)]
    )

    entries: List[Dict[str, Any]] = []
    winning_profile = ""
    for prof_name, extra_opts, use_cookies in profiles:
        search_opts = {**base_opts, **extra_opts}
        if use_cookies and cookie_path:
            search_opts["cookiefile"] = cookie_path
        try:
            with yt_dlp.YoutubeDL(search_opts) as ydl:
                info = ydl.extract_info(f"{search_prefix}:{query}", download=False)
            raw_entries = (
                [e for e in (info.get("entries") or []) if isinstance(e, dict)]
                if isinstance(info, dict)
                else []
            )
            if raw_entries:
                entries = raw_entries
                winning_profile = prof_name
                break
        except Exception as exc:
            log.debug("yt-dlp flat search (%s/%s) failed: %s", search_prefix, prof_name, exc)
            continue

    if not entries:
        return None

    scored_entries: List[Tuple[float, Dict[str, Any], str]] = []
    for entry in entries:
        url = str(entry.get("webpage_url") or entry.get("url") or "").strip()
        if not url:
            vid_id = str(entry.get("id") or "").strip()
            if is_yt and vid_id:
                url = f"https://www.youtube.com/watch?v={vid_id}"
            else:
                continue
        if is_yt and not url.startswith("http"):
            url = f"https://www.youtube.com/watch?v={url}"

        if _is_excluded(url, excluded_urls):
            continue

        dur = int(float(entry.get("duration") or 0))
        entry_title = str(entry.get("title") or "").strip()
        entry_uploader = str(entry.get("uploader") or entry.get("channel") or "").strip()

        ok_match, sc = _score_candidate_match(
            cand_title=entry_title,
            cand_uploader=entry_uploader,
            cand_dur=dur,
            artist_tokens=artist_tokens,
            title_tokens=title_tokens,
            target_query=target_query,
            expected_duration=expected_duration,
        )
        if not ok_match:
            continue

        scored_entries.append((sc, entry, url))

    scored_entries.sort(key=lambda x: x[0], reverse=True)
    if not scored_entries:
        return None

    dl_profiles = sorted(
        profiles, key=lambda item: 0 if item[0] == winning_profile else 1
    )

    for _, chosen, target_url in scored_entries[:2]:
        out_tmpl = str(tmp_dir / "track.%(ext)s")
        for prof_name, extra_opts, use_cookies in dl_profiles:
            dl_opts = {
                **base_opts,
                **extra_opts,
                "extract_flat": False,
                "format": "bestaudio[ext=mp3][filesize<19M]/bestaudio[ext=m4a][filesize<19M]/bestaudio[filesize<19M]/bestaudio/best",
                "max_filesize": MAX_MUSIC_BYTES,
                "outtmpl": out_tmpl,
            }
            if use_cookies and cookie_path:
                dl_opts["cookiefile"] = cookie_path
            else:
                dl_opts.pop("cookiefile", None)

            try:
                with yt_dlp.YoutubeDL(dl_opts) as ydl:
                    dl_info = ydl.extract_info(target_url, download=True)

                real_dur = int(float((dl_info or {}).get("duration") or chosen.get("duration") or 0))
                if not _is_duration_acceptable(real_dur, expected_duration):
                    for p in tmp_dir.glob("track.*"):
                        p.unlink(missing_ok=True)
                    break  # خود این کاندیدا مدت‌زمان نامناسب دارد؛ سراغ کاندیدای بعدی برو

                thumb = str((dl_info or {}).get("thumbnail") or chosen.get("thumbnail") or "")
                for p in tmp_dir.iterdir():
                    if p.is_file() and p.name.startswith("track.") and p.stat().st_size >= MIN_MUSIC_BYTES:
                        if p.stat().st_size <= MAX_MUSIC_BYTES:
                            return p, thumb, target_url
                        p.unlink(missing_ok=True)
            except Exception as exc:
                log.debug("yt-dlp download (%s via %s) failed: %s", target_url[:60], prof_name, exc)
                for p in tmp_dir.glob("track.*"):
                    p.unlink(missing_ok=True)
                continue

    return None


# =========================================================
# ۶. سنجش مدت، دانلود کاور و بازنویسی تمیز ID3 با ffmpeg
# =========================================================

async def _probe_duration(path: Path) -> int:
    if _MutagenMP3 and path.suffix.lower() == ".mp3":
        try:
            audio = _MutagenMP3(str(path))
            if audio and audio.info and audio.info.length:
                return int(round(audio.info.length))
        except Exception:
            pass
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        val = out.decode("utf-8", "ignore").strip()
        return int(round(float(val))) if val else 0
    except Exception:
        return 0


async def _download_cover_image(cover_url: str, dest_jpg: Path) -> Optional[Path]:
    if not cover_url or not cover_url.startswith(("http://", "https://")):
        return None
    try:
        resp = await _get_http().get(cover_url, timeout=6.0)
        if resp.status_code == 200 and 2048 <= len(resp.content) <= 4 * 1024 * 1024:
            async with aiofiles.open(dest_jpg, "wb") as f:
                await f.write(resp.content)
            return dest_jpg
    except Exception:
        pass
    return None


async def _tag_and_convert_mp3(
    src_path: Path,
    out_mp3: Path,
    title: str,
    artist: str,
    brand_tag: str,
    cover_path: Optional[Path] = None,
) -> bool:
    """پاک‌سازی کامل تگ‌های تبلیغاتی منبع و ثبت تگ‌های تمیز + کاور در یک مرحله ffmpeg."""
    is_mp3 = src_path.suffix.lower() == ".mp3"
    clean_title = (title or "Music").strip()[:120]
    clean_artist = (artist or brand_tag or DOWNLOADER_BOT_USERNAME).strip()[:120]
    clean_album = (brand_tag or DOWNLOADER_BOT_USERNAME).strip()[:120]

    meta_args = [
        "-map_metadata", "-1",
        "-id3v2_version", "3",
        "-metadata", f"title={clean_title}",
        "-metadata", f"artist={clean_artist}",
        "-metadata", f"album={clean_album}",
        "-metadata", f"comment={clean_album}",
    ]

    attempts: List[Tuple[bool, str]] = []
    if cover_path and cover_path.exists():
        if is_mp3:
            attempts.append((True, "copy"))
        attempts.append((True, "libmp3lame"))
    if is_mp3:
        attempts.append((False, "copy"))
    attempts.append((False, "libmp3lame"))

    for use_cover, codec in attempts:
        audio_args = ["-c:a", "copy"] if codec == "copy" else ["-c:a", "libmp3lame", "-b:a", "192k"]
        if use_cover and cover_path:
            cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-i", str(src_path), "-i", str(cover_path),
                "-map", "0:a:0", "-map", "1:v:0",
                *audio_args,
                "-c:v", "mjpeg",
                "-disposition:v:0", "attached_pic",
                *meta_args,
                str(out_mp3),
            ]
        else:
            cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-i", str(src_path),
                "-map", "0:a:0",
                *audio_args,
                *meta_args,
                str(out_mp3),
            ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            await asyncio.wait_for(proc.communicate(), timeout=45.0)
            if proc.returncode == 0 and out_mp3.exists() and out_mp3.stat().st_size >= MIN_MUSIC_BYTES:
                return True
        except Exception as exc:
            log.debug("ffmpeg tag attempt failed (%s/%s): %s", use_cover, codec, exc)
    return False


# =========================================================
# ۷. نقاط ورود اصلی (پشتیبانی کامل از آرشیو دوکلیدی، بازبررسی پس از غنی‌سازی و تلاش مجدد ۳ مرحله‌ای)
# =========================================================

async def _lookup_cached_music_layers(
    track_hash: str,
    clean_shz: str,
    clean_artist: str,
    clean_title: str,
    query_text: str,
    cover_url: str,
    bot_tag: str,
    exp_dur: int,
    excl: Set[str],
) -> Optional[MusicResult]:
    archive_hit = await redis_pool.lookup_music_archive(
        shazam_key=clean_shz, track_hash=track_hash
    )
    if archive_hit:
        arch_ref = f"archive:{archive_hit['channel_id']}:{archive_hit['message_id']}"
        arch_dur = int(archive_hit.get("duration") or 0)
        if not _is_excluded(arch_ref, excl) and _is_duration_acceptable(arch_dur, exp_dur):
            return MusicResult(
                ok=True,
                artist=str(archive_hit.get("artist") or clean_artist),
                title=str(archive_hit.get("title") or clean_title or query_text),
                shazam_key=str(archive_hit.get("shazam_key") or clean_shz),
                track_hash=track_hash,
                duration=arch_dur,
                cover_url=str(archive_hit.get("cover_url") or cover_url),
                source="music_archive",
                source_url=arch_ref,
                archive_channel_id=int(archive_hit["channel_id"]),
                archive_message_id=int(archive_hit["message_id"]),
            )

    fid_hit = await redis_pool.get_music_file_cache(track_hash, bot_tag=bot_tag)
    if fid_hit and fid_hit.get("file_id"):
        fid_ref = f"fid:{bot_tag}:{track_hash}"
        fid_dur = int(fid_hit.get("duration") or 0)
        if not _is_excluded(fid_ref, excl) and _is_duration_acceptable(fid_dur, exp_dur):
            return MusicResult(
                ok=True,
                artist=str(fid_hit.get("artist") or clean_artist),
                title=str(fid_hit.get("title") or clean_title or query_text),
                shazam_key=clean_shz,
                track_hash=track_hash,
                duration=fid_dur,
                cover_url=str(fid_hit.get("cover_url") or cover_url),
                source="redis_file_cache",
                source_url=fid_ref,
                cached_file_id=str(fid_hit["file_id"]),
            )
    return None


async def resolve_and_download_music(
    artist: str = "",
    title: str = "",
    raw_query: str = "",
    lyrics_query: str = "",
    cover_url: str = "",
    shazam_key: str = "",
    bot_tag: str = "dl",
    brand_tag: str = "",
    retry_step: int = 0,
    excluded_urls: Optional[Set[str]] = None,
    bypass_cache: bool = False,
    expected_duration: int = 0,
) -> MusicResult:
    """
    یافتن و آماده‌سازی فایل MP3 تگ‌گذاری‌شده با اعتبارسنجی دقیق عنوان، خواننده و مدت‌زمان:
    - در حالت عادی ابتدا آرشیو دائمی دوکلیدی و کش file_id را چک می‌کند (<200ms).
    - پس از تکمیل متادیتا از Deezer/iTunes، در صورت تغییر نام رسمی، یک‌بار دیگر آرشیو و کش را بررسی می‌کند تا کپی تکراری ساخته نشود.
    - برای آهنگ‌های ایرانی (حتی با اسم فینگلیش): اولویت با سایت‌های فارسی Serper -> یوتیوب -> SoundCloud.
    - برای آهنگ‌های خارجی: اولویت با یوتیوب -> SoundCloud -> Serper.
    """
    clean_artist = _clean_text(artist)
    clean_title = _clean_text(title)
    clean_shz = str(shazam_key or "").strip()
    query_text = f"{clean_artist} {clean_title}".strip() or _clean_text(raw_query) or _clean_text(lyrics_query)
    excl = {_normalize_url_key(u) for u in (excluded_urls or set()) if u}
    exp_dur = max(0, int(expected_duration or 0))

    if not query_text:
        return MusicResult(ok=False, error="عنوان یا کلیدواژه معتبری برای جستجوی موزیک مشخص نیست.")

    track_hash = compute_track_hash(clean_artist, clean_title or query_text)
    final_brand = (brand_tag or DOWNLOADER_BOT_USERNAME).strip()

    # لایه ۰-الف: بررسی فوری آرشیو دائمی دوکلیدی + کش file_id روی نام ورودی
    if not bypass_cache:
        hit = await _lookup_cached_music_layers(
            track_hash=track_hash,
            clean_shz=clean_shz,
            clean_artist=clean_artist,
            clean_title=clean_title,
            query_text=query_text,
            cover_url=cover_url,
            bot_tag=bot_tag,
            exp_dur=exp_dur,
            excl=excl,
        )
        if hit:
            return hit

    # تکمیل موازی نام رسمی، کاور و مدت‌زمان دقیق از Deezer/iTunes در صورت نبود هر یک
    clean_artist, clean_title, cover_url, est_dur = await _enrich_cover_and_meta(
        clean_artist, clean_title, cover_url, expected_duration=exp_dur
    )
    if not clean_title:
        clean_title = query_text
    if exp_dur <= 0 and est_dur > 0:
        exp_dur = est_dur

    # لایه ۰-ب: بازبررسی آرشیو دائمی و کش روی نام رسمی غنی‌شده (جلوگیری از دانلود و آپلود تکراری)
    enriched_hash = compute_track_hash(clean_artist, clean_title or query_text)
    if not bypass_cache and enriched_hash and enriched_hash != track_hash:
        hit_enr = await _lookup_cached_music_layers(
            track_hash=enriched_hash,
            clean_shz=clean_shz,
            clean_artist=clean_artist,
            clean_title=clean_title,
            query_text=query_text,
            cover_url=cover_url,
            bot_tag=bot_tag,
            exp_dur=exp_dur,
            excl=excl,
        )
        if hit_enr:
            # برگرداندن track_hash اولیه تا caller (main.py) بتواند هر دو نام را به هم لینک کند
            hit_enr.track_hash = track_hash
            return hit_enr

    effective_query = f"{clean_artist} {clean_title}".strip() or query_text
    artist_tokens = _extract_tokens(clean_artist, drop_stopwords=True)
    title_tokens = _extract_tokens(clean_title, drop_stopwords=True) or _extract_tokens(query_text, drop_stopwords=True)
    is_iranian = _looks_iranian_track(clean_artist, clean_title, f"{effective_query} {raw_query}")

    tmp_dir = Path(tempfile.mkdtemp(prefix="octa_mus_", dir=str(temp_store.base_dir)))
    try:
        async with _heavy_semaphore:
            raw_audio: Optional[Path] = None
            source_used = ""
            source_url = ""
            extra_thumb = ""

            # لایه ۱ (برای آهنگ‌های ایرانی — فارسی یا فینگلیش): اسکرپ موازی سایت‌های معتبر فارسی
            if is_iranian and SERPER_API_KEYS:
                fa_raw = re.sub(
                    r"^(?:دانلود\s*(?:آهنگ|اهنگ|موزیک|ترانه)\s*)",
                    "",
                    (raw_query or "").strip(),
                    flags=re.IGNORECASE,
                ).strip()
                serper_q = fa_raw if (fa_raw and _PERSIAN_CHAR_RE.search(fa_raw)) else effective_query
                serper_hit = await _download_via_serper_parallel(
                    query=serper_q,
                    artist_tokens=artist_tokens,
                    title_tokens=title_tokens,
                    is_persian_site=True,
                    expected_duration=exp_dur,
                    out_path=tmp_dir / "serper.mp3",
                    excluded_urls=excl,
                )
                if serper_hit:
                    raw_audio, source_used, source_url = serper_hit

            # لایه ۲: YouTube Audio (با Fallback بدون کوکی و اولویت کانال رسمی/Topic + کنترل مدت‌زمان)
            if raw_audio is None:
                yt_q = f"{effective_query} official audio" if retry_step == 0 else f"{effective_query} original song"
                yt_hit = await asyncio.to_thread(
                    _ytdlp_flat_search_and_download_sync,
                    "ytsearch8",
                    yt_q,
                    artist_tokens,
                    title_tokens,
                    effective_query,
                    exp_dur,
                    tmp_dir,
                    excl,
                )
                if yt_hit:
                    raw_audio, extra_thumb, source_url = yt_hit
                    source_used = "youtube_audio"

            # لایه ۳: SoundCloud (با فیلتر سخت‌گیرانه عنوان، خواننده و مدت‌زمان)
            if raw_audio is None:
                sc_hit = await asyncio.to_thread(
                    _ytdlp_flat_search_and_download_sync,
                    "scsearch8",
                    effective_query,
                    artist_tokens,
                    title_tokens,
                    effective_query,
                    exp_dur,
                    tmp_dir,
                    excl,
                )
                if sc_hit:
                    raw_audio, extra_thumb, source_url = sc_hit
                    source_used = "soundcloud"

            # لایه ۴ (برای آهنگ‌های غیرایرانی): پشتیبان Serper
            if raw_audio is None and not is_iranian and SERPER_API_KEYS:
                serper_hit = await _download_via_serper_parallel(
                    query=effective_query,
                    artist_tokens=artist_tokens,
                    title_tokens=title_tokens,
                    is_persian_site=False,
                    expected_duration=exp_dur,
                    out_path=tmp_dir / "serper_en.mp3",
                    excluded_urls=excl,
                )
                if serper_hit:
                    raw_audio, source_used, source_url = serper_hit

            if raw_audio is None or not raw_audio.exists():
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="فایل کامل و معتبر این موزیک در منابع پیدا نشد.",
                )

            final_cover_url = cover_url or extra_thumb
            cover_file = await _download_cover_image(final_cover_url, tmp_dir / "cover.jpg")

            fid, final_mp3_path = temp_store.allocate_path(".mp3")
            ok_tag = await _tag_and_convert_mp3(
                src_path=raw_audio,
                out_mp3=final_mp3_path,
                title=clean_title,
                artist=clean_artist,
                brand_tag=final_brand,
                cover_path=cover_file,
            )
            if not ok_tag or not final_mp3_path.exists():
                final_mp3_path.unlink(missing_ok=True)
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="تبدیل و تگ‌گذاری فایل صوتی ناموفق بود.",
                )

            if final_mp3_path.stat().st_size > MAX_MUSIC_BYTES:
                final_mp3_path.unlink(missing_ok=True)
                return MusicResult(
                    ok=False,
                    artist=clean_artist,
                    title=clean_title,
                    shazam_key=clean_shz,
                    track_hash=track_hash,
                    error="حجم فایل صوتی بیش از سقف مجاز است.",
                )

            dur_final = await _probe_duration(final_mp3_path) or exp_dur
            safe_fn = re.sub(r'[\\/:*?"<>|]+', "_", f"{clean_artist} - {clean_title}".strip(" -"))[:80]
            safe_fn = safe_fn.strip(" ._") or f"music_{fid}"

            rec = temp_store.register_file(
                path=final_mp3_path,
                media_type="audio",
                filename=f"{safe_fn}.mp3",
                mime_type="audio/mpeg",
                file_id=fid,
            )

            return MusicResult(
                ok=True,
                artist=clean_artist,
                title=clean_title,
                shazam_key=clean_shz,
                track_hash=track_hash,
                duration=dur_final,
                cover_url=final_cover_url,
                source=source_used,
                source_url=source_url,
                temp_file_id=rec.file_id,
                temp_url=rec.signed_url,
                local_path=str(rec.path),
                filename=rec.filename,
                size_bytes=rec.size_bytes,
            )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def download_from_recognized_track(
    recognized: RecognizedTrack,
    bot_tag: str = "dl",
    brand_tag: str = "",
    retry_step: int = 0,
    excluded_urls: Optional[Set[str]] = None,
) -> MusicResult:
    """دانلود یا بازیابی فوری آرشیوی برای خروجی موتور تشخیص موزیک."""
    if not recognized or not recognized.ok:
        return MusicResult(ok=False, error=(recognized.error if recognized else "موزیک شناسایی نشد."))

    bypass = bool(retry_step > 0 and recognized.same_as_excluded)
    return await resolve_and_download_music(
        artist=recognized.artist,
        title=recognized.title,
        lyrics_query=recognized.lyrics_query,
        cover_url=recognized.cover_url,
        shazam_key=recognized.shazam_key,
        bot_tag=bot_tag,
        brand_tag=brand_tag,
        retry_step=retry_step,
        excluded_urls=excluded_urls,
        bypass_cache=bypass,
    )


# نام مستعار جهت سازگاری کامل با Worker API
find_and_prepare_music = resolve_and_download_music
