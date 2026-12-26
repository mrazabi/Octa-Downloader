"""
ماژول جستجوی Inline خواننده و آهنگ برای @octadownloaderbot (با پشتیبانی هوشمند فارسی ← فینگلیش):
- تشخیص خودکار الگوهایی مثل «عبور از محسن یگانه» ← نمایش فایل اصلی «Oboor — Mohsen Yeganeh» در صدر نتایج
- دیتابیس داخلی نام رسمی خواننده‌های ایرانی روی پلتفرم‌های جهانی + تبدیل آوایی فارسی به فینگلیش
- الگوریتم اسکلت آوایی مشترک فارسی/لاتین برای رتبه‌بندی دقیق آهنگ‌های اصلی
- جستجوی موازی و سریع روی Deezer + iTunes + Shazam Web با کش RAM و صفحه‌بندی (next_offset)
"""

from __future__ import annotations

import asyncio
import difflib
import logging
import re
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import httpx

from redis_pool import compute_track_hash, redis_pool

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
_MAX_TRACK_META = 2500
_PAGE_SIZE = 15

_DEFAULT_THUMB = "https://cdn-icons-png.flaticon.com/512/727/727245.png"
_HAS_PERSIAN_RE = re.compile(r"[\u0600-\u06FF]")
_JUNK_ARTIST_RE = re.compile(
    r"^(?:unknown|various\s*artists?|music|audio|track|song|@?\w*bot)$",
    re.IGNORECASE,
)

# کلمات اضافی فارسی که کاربران هنگام جستجو می‌نویسند و باید حذف شوند
_FA_FILLER_RE = re.compile(
    r"(?:^|\s)(?:آهنگ|اهنگ|موزیک|موسیقی|ترانه|دانلود|کامل|جدید|با\s*صدای|توسط|خواننده)(?=\s|$)",
    re.IGNORECASE,
)

# =========================================================
# ۱. دیتابیس نام رسمی خواننده‌های مطرح ایرانی در Deezer / iTunes
# =========================================================

_FA_ARTISTS_MAP: Dict[str, str] = {
    "محسن یگانه": "Mohsen Yeganeh",
    "محسن چاوشی": "Mohsen Chavoshi",
    "محسن ابراهیم زاده": "Mohsen Ebrahimzadeh",
    "محسن لرستانی": "Mohsen Lorestani",
    "شادمهر عقیلی": "Shadmehr Aghili",
    "شادمهر": "Shadmehr Aghili",
    "سیاوش قمیشی": "Siavash Ghomayshi",
    "ابی": "Ebi",
    "داریوش اقبالی": "Dariush",
    "داریوش": "Dariush",
    "معین": "Moein",
    "هایده": "Hayedeh",
    "مهستی": "Mahasti",
    "حمیرا": "Homeyra",
    "گوگوش": "Googoosh",
    "ویگن": "Viguen",
    "عارف": "Aref",
    "ستار": "Sattar",
    "مارتیک": "Martik",
    "امید": "Omid",
    "اندی": "Andy",
    "منصور": "Mansour",
    "شهره": "Shohreh",
    "لیلا فروهر": "Leila Forouhar",
    "حسن شماعی زاده": "Hassan Shamaeizadeh",
    "شماعی زاده": "Hassan Shamaeizadeh",
    "بیژن مرتضوی": "Bijan Mortazavi",
    "فرهاد مهراد": "Farhad Mehrad",
    "فرهاد": "Farhad Mehrad",
    "فریدون فروغی": "Fereydoun Foroughi",
    "فرامرز اصلانی": "Faramarz Aslani",
    "حبیب محبیان": "Habib",
    "حبیب": "Habib",
    "محمدرضا شجریان": "Mohammadreza Shajarian",
    "شجریان": "Mohammadreza Shajarian",
    "همایون شجریان": "Homayoun Shajarian",
    "علیرضا قربانی": "Alireza Ghorbani",
    "سالار عقیلی": "Salar Aghili",
    "پرواز همای": "Parvaz Homay",
    "همای": "Parvaz Homay",
    "شهرام ناظری": "Shahram Nazeri",
    "حجت اشرف زاده": "Hojat Ashrafzadeh",
    "سیروان خسروی": "Sirvan Khosravi",
    "سیروان": "Sirvan Khosravi",
    "زانیار خسروی": "Xaniar Khosravi",
    "زانیار": "Xaniar Khosravi",
    "مرتضی پاشایی": "Morteza Pashaei",
    "پاشایی": "Morteza Pashaei",
    "احسان خواجه امیری": "Ehsan Khajeh Amiri",
    "خواجه امیری": "Ehsan Khajeh Amiri",
    "رضا صادقی": "Reza Sadeghi",
    "فرزاد فرزین": "Farzad Farzin",
    "بابک جهانبخش": "Babak Jahanbakhsh",
    "مهدی یراحی": "Mehdi Yarrahi",
    "مهدی احمدوند": "Mehdi Ahmadvand",
    "مهدی جهانی": "Mehdi Jahani",
    "علیرضا طلیسچی": "Alireza Talischi",
    "طلیسچی": "Alireza Talischi",
    "رضا بهرام": "Reza Bahram",
    "آرون افشار": "Aron Afshar",
    "گرشا رضایی": "Garsha Rezaei",
    "بهنام بانی": "Behnam Bani",
    "ماکان بند": "Macan Band",
    "هوروش بند": "Hoorosh Band",
    "ایوان بند": "Evan Band",
    "پازل بند": "Puzzle Band",
    "مسیح و آرش": "Masih & Arash AP",
    "مسیح": "Masih",
    "آرش ای پی": "Arash AP",
    "آرش": "Arash",
    "حامیم": "Haamim",
    "راغب": "Ragheb",
    "ناصر زینعلی": "Naser Zeynali",
    "مجید رضوی": "Majid Razavi",
    "سینا سرلک": "Sina Sarlak",
    "سینا شعبانخانی": "Sina Shabankhani",
    "سینا درخشنده": "Sina Derakhshande",
    "مسعود صادقلو": "Masoud Sadeghloo",
    "بنیامین بهادری": "Benyamin Bahadori",
    "بنیامین": "Benyamin Bahadori",
    "مازیار فلاحی": "Mazyar Fallahi",
    "خشایار اعتمادی": "Khashayar Etemadi",
    "اشوان": "Ashvan",
    "علی یاسینی": "Ali Yasini",
    "شروین حاجی پور": "Shervin Hajipour",
    "شروین": "Shervin Hajipour",
    "چارتار": "Chaartaar",
    "گروه پالت": "Pallett",
    "پالت": "Pallett",
    "کیوسک": "Kiosk",
    "کاوه آفاق": "Kaveh Afagh",
    "سامی بیگی": "Sami Beigi",
    "ساسی مانکن": "Sasy",
    "ساسی": "Sasy",
    "تهی": "Tohi",
    "حسین تهی": "Tohi",
    "تی ام بکس": "TM Bax",
    "امیر تتلو": "Amir Tataloo",
    "تتلو": "Amir Tataloo",
    "یاس": "Yas",
    "هیچکس": "Hichkas",
    "شایع": "Shayea",
    "رضا پیشرو": "Reza Pishro",
    "پیشرو": "Reza Pishro",
    "علی سورنا": "Ali Sorena",
    "سورنا": "Ali Sorena",
    "حصین": "Ho3ein",
    "پوتک": "Putak",
    "پوریا پوتک": "Putak",
    "مهراد هیدن": "Mehrad Hidden",
    "سیجل": "Sijal",
    "زدبازی": "Zedbazi",
    "وانتونز": "Wantons",
    "کوروش": "Koorosh",
    "آرتا": "Arta",
    "پوبون": "Poobon",
    "سهراب ام جی": "Sohrab MJ",
    "سپهر خلسه": "Sepehr Khalse",
    "خلسه": "Sepehr Khalse",
    "بهزاد لیتو": "Behzad Leito",
    "لیتو": "Behzad Leito",
    "سوگند": "Sogand",
    "عرفان پایدار": "Erfan",
    "عرفان": "Erfan",
    "جیدال": "Gdaal",
    "ایسم": "Isam",
    "هیپهاپولوژیست": "Hiphopologist",
    "چرسی": "Chvrsi",
    "دورچی": "Dorcci",
    "شاپور": "Shapur",
    "فدایی": "Fadaei",
    "بهرام نورایی": "Bahram",
    "بهرام": "Bahram",
    "شاهین نجفی": "Shahin Najafi",
    "دایان": "Dayan",
    "حامد همایون": "Hamed Homayoun",
    "حمید هیراد": "Hamid Hiraad",
    "کامران و هومن": "Kamran & Hooman",
    "باران": "Baran",
    "بهنام صفوی": "Behnam Safavi",
    "فریدون آسرایی": "Fereydoun Asraei",
    "رضا یزدانی": "Reza Yazdani",
    "امیرعباس گلاب": "Amirabbas Golab",
    "حمید عسکری": "Hamid Askari",
    "میثم ابراهیمی": "Meisam Ebrahimi",
    "علی عبدالمالکی": "Ali Abdolmaleki",
    "شهاب مظفری": "Shahab Mozaffari",
    "فرزاد فرخ": "Farzad Farokh",
    "امین رستمی": "Amin Rostami",
    "سامان جلیلی": "Saman Jalili",
    "یوسف زمانی": "Yousef Zamani",
    "پویا بیاتی": "Pouya Bayati",
    "علیرضا روزگار": "Alireza Roozegar",
    "مجید خراطها": "Majid Kharatha",
    "خراطها": "Majid Kharatha",
    "ایهام": "Ehaam",
    "زانیار": "Xaniar Khosravi",
    "امیر عظیمی": "Amir Azimi",
    "کاکوبند": "Kako Band",
    "رستاک": "Rastak",
    "حمید صفت": "Hamid Sefat",
    "آرمین زارعی": "Armin Zarei",
    "آرمین": "Armin 2AFM",
}

# مرتب‌سازی از طولانی به کوتاه برای تشخیص دقیق‌ترین نام خواننده در متن
_FA_ARTISTS_SORTED: List[Tuple[str, str]] = sorted(
    _FA_ARTISTS_MAP.items(), key=lambda kv: len(kv[0]), reverse=True
)


# =========================================================
# ۲. نرمال‌سازی فارسی، تبدیل به فینگلیش و اسکلت آوایی مشترک
# =========================================================

def _norm_fa(text: str) -> str:
    if not text:
        return ""
    t = text.strip()
    t = (
        t.replace("ي", "ی")
        .replace("ئ", "ی")
        .replace("ك", "ک")
        .replace("ة", "ه")
        .replace("ۀ", "ه")
        .replace("أ", "ا")
        .replace("إ", "ا")
        .replace("\u200c", " ")
        .replace("\u200f", "")
    )
    t = re.sub(r"[\u064B-\u065F\u0670]", "", t)
    t = re.sub(r"[^\w\s\u0600-\u06FF'-]", " ", t)
    return re.sub(r"\s+", " ", t).strip().lower()


_FA_SINGLE_CHAR: Dict[str, str] = {
    "آ": "a",
    "ا": "a",
    "ب": "b",
    "پ": "p",
    "ت": "t",
    "ط": "t",
    "ث": "s",
    "س": "s",
    "ص": "s",
    "ج": "j",
    "چ": "ch",
    "ح": "h",
    "خ": "kh",
    "د": "d",
    "ذ": "z",
    "ز": "z",
    "ض": "z",
    "ظ": "z",
    "ر": "r",
    "ژ": "zh",
    "ش": "sh",
    "غ": "gh",
    "ق": "gh",
    "ف": "f",
    "ک": "k",
    "گ": "g",
    "ل": "l",
    "م": "m",
    "ن": "n",
}


def _fa_word_to_finglish_variants(word: str) -> List[str]:
    """تبدیل هوشمند یک واژه فارسی به ۱ تا ۲ معادل رایج فینگلیش (مثل عبور ← oboor / obour)."""
    w = _norm_fa(word)
    if not w:
        return []
    if not _HAS_PERSIAN_RE.search(w):
        return [w]

    # واژه‌های کوتاه و رایج که یک حرف صدادار میانی مشخص دارند
    out1: List[str] = []
    out2: List[str] = []
    n = len(w)
    i = 0

    while i < n:
        ch = w[i]
        nxt = w[i + 1] if i + 1 < n else ""
        nxt2 = w[i + 2] if i + 2 < n else ""

        # الگوی «خوا» مثل خواب ← khab / خواستم ← khastam
        if ch == "خ" and nxt == "و" and nxt2 == "ا":
            out1.append("kha")
            out2.append("kha")
            i += 3
            continue

        # الگوی «وو» مثل دیوونه ← divooneh
        if ch == "و" and nxt == "و":
            out1.append("voo")
            out2.append("vo")
            i += 2
            continue

        if ch == "ع":
            if i == 0:
                if nxt2 == "و":
                    # مثل عبور ← oboor
                    out1.append("o")
                    out2.append("o")
                else:
                    out1.append("a")
                    out2.append("e")
            else:
                out1.append("a")
                out2.append("")
            i += 1
            continue

        if ch == "آ":
            out1.append("a")
            out2.append("aa")
            i += 1
            continue

        if ch == "ا":
            if i == 0:
                if nxt2 == "و":
                    out1.append("o")
                    out2.append("a")
                else:
                    out1.append("a")
                    out2.append("e")
            else:
                out1.append("a")
                out2.append("a")
            i += 1
            continue

        if ch == "و":
            if i == 0:
                out1.append("v")
                out2.append("v")
            else:
                out1.append("oo")
                out2.append("o")
            i += 1
            continue

        if ch == "ی":
            if i == 0:
                out1.append("y")
                out2.append("y")
            elif nxt in ("ا", "و"):
                out1.append("y")
                out2.append("i")
            else:
                out1.append("i")
                out2.append("ee")
            i += 1
            continue

        if ch == "ه":
            if i == n - 1 and n > 2:
                out1.append("e")
                out2.append("eh")
            else:
                out1.append("h")
                out2.append("h")
            i += 1
            continue

        mapped = _FA_SINGLE_CHAR.get(ch, ch)
        out1.append(mapped)
        out2.append(mapped)

        # اگر هم‌خوان اول کلمه با «و» پس از هم‌خوان دوم همراه است (مثل سکوت ← sokoot)
        if i == 0 and nxt not in ("ا", "آ", "و", "ی", "ع", "ه", "") and nxt2 == "و":
            out1.append("o")
            out2.append("o")
        # اگر دو هم‌خوان پشت هم آمدند (مثل تقدیر ← taghdir، رگ ← rag)
        elif (
            nxt
            and nxt in _FA_SINGLE_CHAR
            and ch in _FA_SINGLE_CHAR
            and ch not in ("آ", "ا")
            and nxt not in ("آ", "ا")
            and i == 0
        ):
            out1.append("a")
            out2.append("e")

        i += 1

    v1 = "".join(out1)
    v2 = "".join(out2)
    res = [v1] if v1 else []
    if v2 and v2 != v1:
        res.append(v2)
    return res


def _fa_phrase_to_finglish(phrase: str) -> List[str]:
    words = [w for w in _norm_fa(phrase).split() if w]
    if not words:
        return []
    p1: List[str] = []
    p2: List[str] = []
    for w in words:
        vs = _fa_word_to_finglish_variants(w)
        if vs:
            p1.append(vs[0])
            p2.append(vs[-1])
    q1 = " ".join(p1).strip()
    q2 = " ".join(p2).strip()
    out = [q1] if q1 else []
    if q2 and q2 != q1:
        out.append(q2)
    return out


def _unified_consonant_skeleton(text: str) -> str:
    """
    تبدیل یکسان متن فارسی یا انگلیسی/فینگلیش به اسکلت هم‌خوان مشترک:
    - «عبور» و «Oboor» هر دو ← «br»
    - «تقدیر» و «Taghdir» هر دو ← «tGdr»
    - «بهت قول میدم» و «Behet Ghol Midam» هر دو ← «bhtGlmdm»
    - «رگ خواب» و «Rage Khab» هر دو ← «rgXb»
    - «دیوونه» و «Divooneh» هر دو ← «dvn»
    """
    t = _norm_fa(text)
    if not t:
        return ""

    # حذف داخل پرانتز مثل (Remix) یا (Acoustic) برای تطبیق بهتر عنوان اصلی
    t = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", t)
    words = [w for w in re.split(r"[\s\-_.'’]+", t) if w]
    skel_parts: List[str] = []

    for w in words:
        if _HAS_PERSIAN_RE.search(w):
            buf: List[str] = []
            n = len(w)
            i = 0
            while i < n:
                ch = w[i]
                nxt = w[i + 1] if i + 1 < n else ""
                nxt2 = w[i + 2] if i + 2 < n else ""

                if ch == "خ" and nxt == "و" and nxt2 == "ا":
                    buf.append("X")
                    i += 3
                    continue
                if ch == "و" and nxt == "و":
                    buf.append("v")
                    i += 2
                    continue
                if ch in ("ا", "آ", "ع", "ء"):
                    i += 1
                    continue
                if ch == "و":
                    if i == 0:
                        buf.append("v")
                    i += 1
                    continue
                if ch == "ی":
                    if i == 0:
                        buf.append("y")
                    i += 1
                    continue
                if ch == "ه":
                    # «ه» پایانی فارسی معمولاً مصوت e است (خاطره، دیوونه، عاشقانه)
                    if i < n - 1:
                        buf.append("h")
                    i += 1
                    continue

                p_map = {
                    "ب": "b", "پ": "p", "ت": "t", "ط": "t",
                    "ث": "s", "س": "s", "ص": "s", "ج": "j",
                    "چ": "C", "ح": "h", "خ": "X", "د": "d",
                    "ذ": "z", "ز": "z", "ض": "z", "ظ": "z",
                    "ر": "r", "ژ": "Z", "ش": "S", "غ": "G",
                    "ق": "G", "ف": "f", "ک": "k", "گ": "g",
                    "ل": "l", "م": "m", "ن": "n",
                }
                if ch in p_map:
                    buf.append(p_map[ch])
                i += 1
            s_word = re.sub(r"(.)\1+", r"\1", "".join(buf))
            if s_word:
                skel_parts.append(s_word)
        else:
            lw = re.sub(r"[^a-z0-9]", "", w.lower())
            if not lw:
                continue
            # تبدیل دوحرفی‌های لاتین به همان الفبای مشترک
            lw = lw.replace("kh", "X").replace("gh", "G").replace("sh", "S")
            lw = lw.replace("ch", "C").replace("zh", "Z").replace("ph", "f")
            lw = lw.replace("q", "G").replace("w", "v").replace("x", "ks")
            lw = re.sub(r"c(?=[eiy])", "s", lw).replace("c", "k")
            # حذف h پایانی پس از مصوت (Khatereh / Divooneh / Hayedeh)
            lw = re.sub(r"(?<=[aeiou])h$", "", lw)
            # حفظ y فقط در ابتدای واژه (Yeganeh / Yas)
            if lw.startswith("y"):
                lw = "y" + lw[1:].replace("y", "")
            else:
                lw = lw.replace("y", "")
            lw = re.sub(r"[aeiou]", "", lw)
            lw = re.sub(r"(.)\1+", r"\1", lw)
            if lw:
                skel_parts.append(lw)

    return "".join(skel_parts)


def _has_o_u_vowel(text: str) -> bool:
    """تشخیص وجود صدای «او/و» در واژه فارسی یا لاتین (مثلاً عبور ↔ Oboor در برابر Baran)."""
    if _HAS_PERSIAN_RE.search(text):
        # «و» میانی (نه «خوا» و نه ابتدای کلمه)
        t = _norm_fa(text).replace("خوا", "خا")
        return any("و" in w[1:] for w in t.split() if len(w) > 1)
    low = text.lower()
    return any(v in low for v in ("oo", "ou", "u", "o"))


def _phonetic_match_score(query_part: str, candidate_text: str) -> float:
    """امتیاز شباهت آوایی بین ۰ تا ۱۰۰ (پشتیبانی از فارسی با انگلیسی و انگلیسی با انگلیسی)."""
    if not query_part or not candidate_text:
        return 0.0

    q_norm = _norm_fa(query_part)
    c_norm = _norm_fa(candidate_text)
    if not q_norm or not c_norm:
        return 0.0

    if q_norm == c_norm:
        return 100.0
    if q_norm in c_norm:
        return 90.0

    best = 0.0

    # ۱) مقایسه اسکلت هم‌خوان مشترک فارسی/لاتین
    q_sk = _unified_consonant_skeleton(q_norm)
    c_sk = _unified_consonant_skeleton(c_norm)
    if q_sk and c_sk:
        if q_sk == c_sk:
            score_sk = 94.0
            # تمایز دقیق‌تر برای واژه‌های کوتاه مثل عبور (br) در برابر بقیه کلمات دارای b و r
            if _has_o_u_vowel(q_norm) == _has_o_u_vowel(c_norm):
                score_sk = 99.0
            best = max(best, score_sk)
        elif len(q_sk) >= 3 and (q_sk in c_sk or c_sk in q_sk):
            ratio_len = min(len(q_sk), len(c_sk)) / max(len(q_sk), len(c_sk))
            best = max(best, 72.0 + ratio_len * 20.0)
        else:
            sim_sk = difflib.SequenceMatcher(None, q_sk, c_sk).ratio() * 88.0
            best = max(best, sim_sk)

    # ۲) مقایسه مستقیم معادل‌های فینگلیش تولیدشده با عنوان لاتین
    if _HAS_PERSIAN_RE.search(q_norm):
        c_clean = re.sub(r"\([^)]*\)|\[[^\]]*\]", "", c_norm).strip()
        for fg in _fa_phrase_to_finglish(q_norm):
            if not fg:
                continue
            if fg == c_clean:
                best = max(best, 100.0)
            elif fg in c_clean:
                best = max(best, 92.0)
            else:
                sim_fg = difflib.SequenceMatcher(None, fg, c_clean).ratio() * 90.0
                best = max(best, sim_fg)
    else:
        sim_raw = difflib.SequenceMatcher(None, q_norm, c_norm).ratio() * 92.0
        best = max(best, sim_raw)

    return best


def _parse_smart_query(raw_query: str) -> Dict[str, Any]:
    """
    تجزیه هوشمند کوئری کاربر:
    - «عبور از محسن یگانه» -> artist_en='Mohsen Yeganeh', title_fa='عبور', title_fg=['oboor', 'obor']
    - «محسن یگانه عبور» -> artist_en='Mohsen Yeganeh', title_fa='عبور'
    - «محسن چاوشی» -> artist_en='Mohsen Chavoshi', title_fa=''
    - «Evgeny Grinko» -> has_persian=False, artist_en='', title_fa=''
    """
    q_clean = (raw_query or "").strip()
    has_fa = bool(_HAS_PERSIAN_RE.search(q_clean))
    if not has_fa:
        return {
            "raw": q_clean,
            "has_persian": False,
            "artist_en": "",
            "artist_fa": "",
            "title_fa": "",
            "title_fg": [],
            "full_fg": [],
        }

    norm = _norm_fa(q_clean)
    # حذف کلمات اضافی مثل «آهنگ»، «موزیک»، «دانلود»، «با صدای»
    stripped = re.sub(r"\s+", " ", _FA_FILLER_RE.sub(" ", norm)).strip()
    if not stripped:
        stripped = norm

    artist_fa = ""
    artist_en = ""
    title_fa = ""

    # ۱) الگوی «[نام آهنگ] از [نام خواننده]» مثل «عبور از محسن یگانه»
    az_match = re.split(r"\s+از\s+", stripped, maxsplit=1)
    if len(az_match) == 2 and az_match[0].strip() and az_match[1].strip():
        left_part = az_match[0].strip()
        right_part = az_match[1].strip()
        title_fa = left_part
        artist_fa = right_part
        for fa_name, en_name in _FA_ARTISTS_SORTED:
            if right_part == fa_name or re.search(rf"(?:^|\s){re.escape(fa_name)}(?:\s|$)", right_part):
                artist_en = en_name
                artist_fa = fa_name
                break
        if not artist_en:
            fg_art = _fa_phrase_to_finglish(right_part)
            artist_en = fg_art[0] if fg_art else ""
    else:
        # ۲) جستجوی نام خواننده مطرح در هر جای متن (مثلاً «محسن یگانه عبور» یا «عبور محسن یگانه»)
        for fa_name, en_name in _FA_ARTISTS_SORTED:
            pat = rf"(?:^|\s){re.escape(fa_name)}(?:\s|$)"
            if re.search(pat, stripped):
                artist_fa = fa_name
                artist_en = en_name
                rem = re.sub(pat, " ", stripped, count=1).strip()
                rem = re.sub(r"^(?:از|اثری از)\s+", "", rem).strip()
                title_fa = rem
                break
        if not artist_en:
            title_fa = stripped

    title_fg = _fa_phrase_to_finglish(title_fa) if title_fa else []
    full_fg = _fa_phrase_to_finglish(stripped)

    return {
        "raw": q_clean,
        "has_persian": True,
        "artist_en": artist_en,
        "artist_fa": artist_fa,
        "title_fa": title_fa,
        "title_fg": title_fg,
        "full_fg": full_fg,
    }


# =========================================================
# ۳. مدیریت کلاینت HTTP و کش‌های RAM
# =========================================================

def _get_http() -> httpx.AsyncClient:
    global _http, _http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _http is None or _http.is_closed or _http_loop_id != loop_id:
        _http = httpx.AsyncClient(
            http2=False,
            follow_redirects=True,
            timeout=httpx.Timeout(4.5, connect=2.5),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/132.0.0.0"},
            limits=httpx.Limits(max_connections=30, max_keepalive_connections=12),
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
# ۴. استعلام موازی و سریع از Deezer + iTunes + Shazam Web
# =========================================================

async def _fetch_deezer_artist_top(query: str, limit: int = 80) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        r = await cli.get(f"https://api.deezer.com/search/artist?q={quote_plus(query)}&limit=3")
        if r.status_code != 200:
            return []
        artists = (r.json() or {}).get("data") or []
        if not artists:
            return []

        q_norm = _norm_fa(query)
        chosen = None
        for art in artists:
            aname = _norm_fa(str(art.get("name") or ""))
            if aname == q_norm or q_norm in aname or aname in q_norm:
                chosen = art
                break
        if not chosen:
            return []

        art_id = chosen.get("id")
        if not art_id:
            return []

        r2 = await cli.get(f"https://api.deezer.com/artist/{art_id}/top?limit={limit}")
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


async def _fetch_deezer_search(query: str, limit: int = 35) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        r = await cli.get(f"https://api.deezer.com/search?q={quote_plus(query)}&limit={limit}")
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


async def _fetch_itunes_search(query: str, limit: int = 45) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        url = f"https://itunes.apple.com/search?term={quote_plus(query)}&media=music&entity=song&limit={limit}"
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


async def _fetch_shazam_web_search(query: str) -> List[Dict[str, Any]]:
    """جستجوی کمکی Shazam Web (درک عالی از عناوین فارسی و ترجمه‌های آن‌ها روی اپل‌موزیک)."""
    cli = _get_http()
    try:
        url = (
            "https://www.shazam.com/services/search/v4/en-US/US/web/search"
            f"?term={quote_plus(query)}&numResults=10&offset=0&types=songs"
        )
        r = await cli.get(url, timeout=3.5)
        if r.status_code != 200:
            return []
        hits = (((r.json() or {}).get("tracks") or {}).get("hits")) or []
        tracks: List[Dict[str, Any]] = []
        for h in hits:
            tr = h.get("track") or {}
            title = str(tr.get("title") or "").strip()
            artist = str(tr.get("subtitle") or "").strip()
            imgs = tr.get("images") or {}
            cover = str(imgs.get("coverart") or imgs.get("background") or "").strip()
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": 0,
                        "thumb_url": cover or _DEFAULT_THUMB,
                        "cover_url": cover,
                        "source": "shazam_web",
                    }
                )
        return tracks
    except Exception as exc:
        log.debug("Shazam web search error: %s", exc)
        return []


def _rank_persian_results(
    tracks: List[Dict[str, Any]], parsed: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """رتبه‌بندی هوشمند نتایج برای کوئری فارسی: تطبیق دقیق آهنگ اصلی (مثل Oboor) در صدر لیست."""
    artist_en = parsed.get("artist_en") or ""
    title_fa = parsed.get("title_fa") or ""
    raw_q = parsed.get("raw") or ""

    if not title_fa and artist_en:
        # کاربر فقط نام خواننده فارسی را نوشته (مثلاً «محسن یگانه») -> اولویت با آهنگ‌های خود خواننده
        scored_artist: List[Tuple[float, int, Dict[str, Any]]] = []
        for idx, tr in enumerate(tracks):
            a_sc = _phonetic_match_score(artist_en, tr["artist"])
            src_bonus = 6.0 if tr.get("source") == "deezer_top" else 0.0
            scored_artist.append((a_sc + src_bonus, -idx, tr))
        scored_artist.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return [x[2] for x in scored_artist]

    scored: List[Tuple[float, int, Dict[str, Any]]] = []
    for idx, tr in enumerate(tracks):
        t_score = _phonetic_match_score(title_fa or raw_q, tr["title"])
        a_score = _phonetic_match_score(artist_en, tr["artist"]) if artist_en else 0.0

        # اگر هم خواننده و هم نام آهنگ مطابقت دارند، جهش قطعی به رتبه اول
        if artist_en:
            total = (t_score * 1.45) + (a_score * 0.95)
            if a_score >= 80.0 and t_score >= 82.0:
                total += 120.0
        else:
            comb_score = _phonetic_match_score(raw_q, f"{tr['artist']} {tr['title']}")
            total = max(t_score * 1.25, comb_score)

        # امتیاز جزئی برای نسخه اصلی (بدون کلمات remix / slowed / karaoke)
        t_low = tr["title"].lower()
        if any(tag in t_low for tag in ("remix", "slowed", "sped up", "karaoke", "instrumental")):
            total -= 12.0

        scored.append((total, -idx, tr))

    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return [x[2] for x in scored]


async def search_artist_or_tracks(query: str) -> List[Dict[str, Any]]:
    q_clean = (query or "").strip()
    if len(q_clean) < 2:
        return []

    q_norm = _norm_fa(q_clean)
    cached = _get_query_cache(q_norm)
    if cached is not None:
        return cached

    parsed = _parse_smart_query(q_clean)
    tasks: List[Any] = []

    if parsed["has_persian"]:
        artist_en = parsed["artist_en"]
        title_fg = parsed["title_fg"]
        full_fg = parsed["full_fg"]

        if artist_en and title_fg:
            # حالت «عبور از محسن یگانه»: جستجوی مستقیم «Mohsen Yeganeh oboor» + کل کاتالوگ خواننده
            tasks.append(_fetch_deezer_search(f"{artist_en} {title_fg[0]}", limit=20))
            tasks.append(_fetch_itunes_search(f"{artist_en} {title_fg[0]}", limit=25))
            tasks.append(_fetch_deezer_artist_top(artist_en, limit=90))
            tasks.append(_fetch_itunes_search(artist_en, limit=75))
            tasks.append(_fetch_shazam_web_search(f"{artist_en} {title_fg[0]}"))
            tasks.append(_fetch_itunes_search(q_clean, limit=20))
        elif artist_en:
            # حالت «محسن یگانه»: دریافت لیست کامل آهنگ‌های رسمی خواننده
            tasks.append(_fetch_deezer_artist_top(artist_en, limit=80))
            tasks.append(_fetch_itunes_search(artist_en, limit=60))
            tasks.append(_fetch_deezer_search(artist_en, limit=30))
        else:
            # حالت عنوان فارسی بدون نام خواننده (مثلاً «بهت قول میدم» یا «رگ خواب»)
            tasks.append(_fetch_itunes_search(q_clean, limit=30))
            tasks.append(_fetch_shazam_web_search(q_clean))
            for fg in full_fg[:2]:
                tasks.append(_fetch_deezer_search(fg, limit=25))
                tasks.append(_fetch_itunes_search(fg, limit=25))
    else:
        # حالت انگلیسی/فینگلیش مستقیم (حداکثر سرعت)
        tasks.append(_fetch_deezer_artist_top(q_clean, limit=60))
        tasks.append(_fetch_itunes_search(q_clean, limit=40))
        tasks.append(_fetch_deezer_search(q_clean, limit=30))

    try:
        batches = await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True),
            timeout=4.8,
        )
    except asyncio.TimeoutError:
        batches = []

    merged_raw: List[Dict[str, Any]] = []
    for batch in batches:
        if isinstance(batch, list):
            merged_raw.extend(batch)

    # حذف موارد تکراری با حفظ نسخه‌ای که کاور و مدت‌زمان کامل‌تر دارد
    by_hash: Dict[str, Dict[str, Any]] = {}
    ordered_hashes: List[str] = []
    for tr in merged_raw:
        th = compute_track_hash(tr["artist"], tr["title"])
        entry = {**tr, "track_hash": th}
        if th not in by_hash:
            by_hash[th] = entry
            ordered_hashes.append(th)
        else:
            prev = by_hash[th]
            if (not prev.get("duration")) and entry.get("duration"):
                prev["duration"] = entry["duration"]
            if (prev.get("thumb_url") == _DEFAULT_THUMB) and entry.get("thumb_url") != _DEFAULT_THUMB:
                prev["thumb_url"] = entry["thumb_url"]
                prev["cover_url"] = entry["cover_url"]

    unique = [by_hash[h] for h in ordered_hashes]
    if parsed["has_persian"] and unique:
        unique = _rank_persian_results(unique, parsed)

    unique = unique[:50]
    for tr in unique:
        _save_track_meta(tr)

    if unique:
        _put_query_cache(q_norm, unique)
    return unique


# =========================================================
# ۵. ساخت خروجی استاندارد InlineQuery برای Telegram Bot API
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
                "description": "مثلاً: عبور از محسن یگانه یا Evgeny Grinko",
                "thumbnail_url": _DEFAULT_THUMB,
                "input_message_content": {
                    "message_text": f"🎧 برای جستجوی آهنگ‌ها، بنویسید:\n@{uname_clean} نام خواننده یا آهنگ"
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
