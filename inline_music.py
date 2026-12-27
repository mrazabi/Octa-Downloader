"""
ماژول جستجوی Inline خواننده و آهنگ برای @octadownloaderbot (نسخه نهایی):
- پخش پیش‌نمایش واقعی ۳۰ ثانیه‌ای روی تمام نتایج (حتی آهنگ‌های کش‌شده و آرشیوشده) همراه با بررسی اعتبار زمانی (exp) لینک Deezer
- استعلام دسته‌ای یکپارچه (get_many_json) روی کش file_id و آرشیو دائمی مشترک (octa:m_arch:txt:*) در یک رفت‌وبرگشت
- دکمه فعال inlget:{th_short} برای جلوگیری از قفل شدن پیام روی حالت انتظار در پی‌وی‌ها و گروه‌ها
- پشتیبان Redis ۲۴ ساعته برای متادیتای Inline جهت بقا پس از خواب کانتینر Serverless + پاک‌سازی ایمن تسک‌های لغوشده
- موتور هوشمند فارسی ← فینگلیش (واژه‌نامه پرتکرار + تشخیص دقیق «و» هم‌خوان و کسره اضافه + فامیلی‌های خوانندگان مطرح ایرانی)
- رتبه‌بندی دقیق فارسی و لاتین/فینگلیش با یکسان‌سازی املایی (Farrokh == Farokh)، اولویت قطعی به تطابق عنوان+خواننده و جریمه نسخه‌های AI/تقلبی
"""

from __future__ import annotations

import asyncio
import difflib
import logging
import math
import re
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus

import httpx

from redis_pool import compute_track_hash, redis_pool

log = logging.getLogger("octa.inline_music")

_http: Optional[httpx.AsyncClient] = None
_http_loop_id: Optional[int] = None

# کش نتایج جستجوی Inline در RAM (query_norm -> (ts, list_of_tracks))
_QUERY_CACHE: OrderedDict[str, Tuple[float, List[Dict[str, Any]]]] = OrderedDict()
# کش متادیتای آهنگ‌های نمایش‌داده‌شده (track_hash و track_hash[:16] -> track_dict)
_TRACK_META_CACHE: OrderedDict[str, Tuple[float, Dict[str, Any]]] = OrderedDict()

_QUERY_CACHE_TTL = 300.0        # ۵ دقیقه (حفظ تازگی لینک‌های امضاشده پیش‌نمایش Deezer)
_TRACK_META_TTL = 7200.0        # ۲ ساعت در RAM
_TRACK_META_REDIS_TTL = 86400   # ۲۴ ساعت در Redis (بقا پس از خواب Serverless)
_MAX_QUERY_CACHE = 300
_MAX_TRACK_META = 5000
_PAGE_SIZE = 15
_PERSISTED_META_TS: OrderedDict[str, float] = OrderedDict()
_INLINE_BG_TASKS: Set[asyncio.Task] = set()

_HAS_PERSIAN_RE = re.compile(r"[\u0600-\u06FF]")
_PREVIEW_EXP_RE = re.compile(r"(?:[?&~;=]|^)exp=(\d{9,12})(?:\D|$)", re.IGNORECASE)
_JUNK_ARTIST_RE = re.compile(
    r"^(?:unknown|various\s*artists?|music|audio|track|song|@?\w*bot)$",
    re.IGNORECASE,
)
_KNOCKOFF_RE = re.compile(
    r"(?:\bai\b|persia\s*ai|karaoke|instrumental|lullaby|relax(?:ing)?|sleep\s*music|"
    r"tribute|type\s*beat|slowed|sped\s*up|nightcore|8d\s*audio|cover\s*version|piano\s*version|"
    r"اهنگ\s*احساسی|آهنگ\s*احساسی|اهنگ\s*ارام|آهنگ\s*آرام|بی\s*کلام|بیکلام)",
    re.IGNORECASE,
)

# کلمات اضافی فارسی که کاربران هنگام جستجو می‌نویسند و باید حذف شوند
_FA_FILLER_RE = re.compile(
    r"(?:^|\s)(?:آهنگ|اهنگ|موزیک|موسیقی|ترانه|دانلود|کامل|جدید|اصلی|با\s*صدای|توسط|خواننده)(?=\s|$)",
    re.IGNORECASE,
)


# =========================================================
# ۱. دیتابیس نام رسمی و فامیلی‌های خواننده‌های مطرح ایرانی
# =========================================================

_FA_ARTISTS_MAP: Dict[str, str] = {
    "محسن یگانه": "Mohsen Yeganeh",
    "یگانه": "Mohsen Yeganeh",
    "محسن چاوشی": "Mohsen Chavoshi",
    "محسن چاووشی": "Mohsen Chavoshi",
    "چاوشی": "Mohsen Chavoshi",
    "چاووشی": "Mohsen Chavoshi",
    "محسن ابراهیم زاده": "Mohsen Ebrahimzadeh",
    "ابراهیم زاده": "Mohsen Ebrahimzadeh",
    "محسن لرستانی": "Mohsen Lorestani",
    "لرستانی": "Mohsen Lorestani",
    "شادمهر عقیلی": "Shadmehr Aghili",
    "شادمهر": "Shadmehr Aghili",
    "سیاوش قمیشی": "Siavash Ghomayshi",
    "قمیشی": "Siavash Ghomayshi",
    "سیاوش": "Siavash Ghomayshi",
    "ابی": "Ebi",
    "داریوش اقبالی": "Dariush",
    "داریوش": "Dariush",
    "اقبالی": "Dariush",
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
    "فروهر": "Leila Forouhar",
    "حسن شماعی زاده": "Hassan Shamaeizadeh",
    "شماعی زاده": "Hassan Shamaeizadeh",
    "بیژن مرتضوی": "Bijan Mortazavi",
    "مرتضوی": "Bijan Mortazavi",
    "فرهاد مهراد": "Farhad Mehrad",
    "فرهاد": "Farhad Mehrad",
    "فریدون فروغی": "Fereydoun Foroughi",
    "فروغی": "Fereydoun Foroughi",
    "فرامرز اصلانی": "Faramarz Aslani",
    "اصلانی": "Faramarz Aslani",
    "حبیب محبیان": "Habib",
    "حبیب": "Habib",
    "محمدرضا شجریان": "Mohammadreza Shajarian",
    "شجریان": "Mohammadreza Shajarian",
    "همایون شجریان": "Homayoun Shajarian",
    "همایون": "Homayoun Shajarian",
    "علیرضا قربانی": "Alireza Ghorbani",
    "قربانی": "Alireza Ghorbani",
    "سالار عقیلی": "Salar Aghili",
    "پرواز همای": "Parvaz Homay",
    "همای": "Parvaz Homay",
    "شهرام ناظری": "Shahram Nazeri",
    "ناظری": "Shahram Nazeri",
    "حجت اشرف زاده": "Hojat Ashrafzadeh",
    "اشرف زاده": "Hojat Ashrafzadeh",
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
    "فرزین": "Farzad Farzin",
    "بابک جهانبخش": "Babak Jahanbakhsh",
    "جهانبخش": "Babak Jahanbakhsh",
    "مهدی یراحی": "Mehdi Yarrahi",
    "یراحی": "Mehdi Yarrahi",
    "مهدی احمدوند": "Mehdi Ahmadvand",
    "احمدوند": "Mehdi Ahmadvand",
    "مهدی جهانی": "Mehdi Jahani",
    "علیرضا طلیسچی": "Alireza Talischi",
    "طلیسچی": "Alireza Talischi",
    "رضا بهرام": "Reza Bahram",
    "آرون افشار": "Aron Afshar",
    "افشار": "Aron Afshar",
    "گرشا رضایی": "Garsha Rezaei",
    "گرشا": "Garsha Rezaei",
    "بهنام بانی": "Behnam Bani",
    "بانی": "Behnam Bani",
    "ماکان بند": "Macan Band",
    "ماکان": "Macan Band",
    "هوروش بند": "Hoorosh Band",
    "هوروش": "Hoorosh Band",
    "ایوان بند": "Evan Band",
    "ایوان": "Evan Band",
    "پازل بند": "Puzzle Band",
    "مسیح و آرش": "Masih & Arash AP",
    "مسیح و ارش": "Masih & Arash AP",
    "آرش و مسیح": "Masih & Arash AP",
    "مسیح": "Masih",
    "آرش ای پی": "Arash AP",
    "آرش": "Arash",
    "حامیم": "Haamim",
    "راغب": "Ragheb",
    "ناصر زینعلی": "Naser Zeynali",
    "زینعلی": "Naser Zeynali",
    "مجید رضوی": "Majid Razavi",
    "رضوی": "Majid Razavi",
    "سینا سرلک": "Sina Sarlak",
    "سرلک": "Sina Sarlak",
    "سینا شعبانخانی": "Sina Shabankhani",
    "شعبانخانی": "Sina Shabankhani",
    "سینا درخشنده": "Sina Derakhshande",
    "سینا پارسیان": "Sina Parsian",
    "مسعود صادقلو": "Masoud Sadeghloo",
    "صادقلو": "Masoud Sadeghloo",
    "بنیامین بهادری": "Benyamin Bahadori",
    "بنیامین": "Benyamin Bahadori",
    "مازیار فلاحی": "Mazyar Fallahi",
    "فلاحی": "Mazyar Fallahi",
    "خشایار اعتمادی": "Khashayar Etemadi",
    "اشوان": "Ashvan",
    "علی یاسینی": "Ali Yasini",
    "یاسینی": "Ali Yasini",
    "شروین حاجی پور": "Shervin Hajipour",
    "شروین": "Shervin Hajipour",
    "چارتار": "Chaartaar",
    "گروه پالت": "Pallett",
    "پالت": "Pallett",
    "کیوسک": "Kiosk",
    "کاوه آفاق": "Kaveh Afagh",
    "آفاق": "Kaveh Afagh",
    "سامی بیگی": "Sami Beigi",
    "بیگی": "Sami Beigi",
    "ساسی مانکن": "Sasy",
    "ساسی": "Sasy",
    "حسین تهی": "Tohi",
    "تهی": "Tohi",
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
    "پوریا پوتک": "Putak",
    "پوتک": "Putak",
    "مهراد هیدن": "Mehrad Hidden",
    "هیدن": "Mehrad Hidden",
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
    "نجفی": "Shahin Najafi",
    "دایان": "Dayan",
    "حامد همایون": "Hamed Homayoun",
    "حمید هیراد": "Hamid Hiraad",
    "هیراد": "Hamid Hiraad",
    "کامران و هومن": "Kamran & Hooman",
    "باران": "Baran",
    "بهنام صفوی": "Behnam Safavi",
    "صفوی": "Behnam Safavi",
    "فریدون آسرایی": "Fereydoun Asraei",
    "رضا یزدانی": "Reza Yazdani",
    "یزدانی": "Reza Yazdani",
    "امیرعباس گلاب": "Amirabbas Golab",
    "گلاب": "Amirabbas Golab",
    "حمید عسکری": "Hamid Askari",
    "عسکری": "Hamid Askari",
    "میثم ابراهیمی": "Meisam Ebrahimi",
    "میثم": "Meisam Ebrahimi",
    "علی عبدالمالکی": "Ali Abdolmaleki",
    "عبدالمالکی": "Ali Abdolmaleki",
    "شهاب مظفری": "Shahab Mozaffari",
    "مظفری": "Shahab Mozaffari",
    "فرزاد فرخ": "Farzad Farokh",
    "امین رستمی": "Amin Rostami",
    "رستمی": "Amin Rostami",
    "سامان جلیلی": "Saman Jalili",
    "جلیلی": "Saman Jalili",
    "یوسف زمانی": "Yousef Zamani",
    "پویا بیاتی": "Pouya Bayati",
    "علیرضا روزگار": "Alireza Roozegar",
    "مجید خراطها": "Majid Kharatha",
    "خراطها": "Majid Kharatha",
    "ایهام": "Ehaam",
    "امیر عظیمی": "Amir Azimi",
    "کاکوبند": "Kako Band",
    "رستاک": "Rastak",
    "حمید صفت": "Hamid Sefat",
    "آرمین زارعی": "Armin Zarei",
    "آرمین": "Armin 2AFM",
    "تامین": "Tiem",
    "امیر خلوت": "Amir Khalvat",
    "خلوت": "Amir Khalvat",
    "سهراب پاکزاد": "Sohrab Pakzad",
    "امید حاجیلی": "Omid Hajili",
    "حاجیلی": "Omid Hajili",
    "حجت": "Hojat Ashrafzadeh",
    "محسن نامجو": "Mohsen Namjoo",
    "نامجو": "Mohsen Namjoo",
    "علی زندوکیلی": "Ali Zand Vakili",
    "زندوکیلی": "Ali Zand Vakili",
}

_FA_ARTISTS_SORTED: List[Tuple[str, str]] = sorted(
    _FA_ARTISTS_MAP.items(), key=lambda kv: len(kv[0]), reverse=True
)


def _dedup_latin(text: str) -> str:
    """یکسان‌سازی حروف تکراری در نام‌های انگلیسی/فینگلیش (مثل Farrokh == Farokh، Hiraad == Hirad)."""
    s = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", (text or "").lower())
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    s = re.sub(r"([a-z])\1+", r"\1", s)
    return re.sub(r"\s+", " ", s).strip()


# مجموعه نام‌های نرمال‌شده (با حذف تکرار حروف) خوانندگان مطرح ایرانی برای امتیازدهی محبوبیت
_KNOWN_IR_ARTISTS_NORM: Set[str] = set()
for _en_val in _FA_ARTISTS_MAP.values():
    _low = _dedup_latin(_en_val)
    if _low:
        _KNOWN_IR_ARTISTS_NORM.add(_low)
        for _tok in _low.split():
            if len(_tok) >= 5 and _tok not in (
                "mohsen", "mehdi", "alireza", "amir", "hamid", "farzad", "behnam", "arash"
            ):
                _KNOWN_IR_ARTISTS_NORM.add(_tok)
_KNOWN_IR_ARTISTS_NORM.update(
    {
        "shadmehr", "chavoshi", "yeganeh", "ghomayshi", "hayedeh", "mahasti",
        "moein", "ebi", "dariush", "gogosh", "shajarian", "ghorbani", "pashaei",
        "khajeh amiri", "tatalo", "ho3ein", "shayea", "pishro", "sorena", "hichkas",
        "zedbazi", "talischi", "namjo", "zand vakili", "shervin", "chartar", "farokh",
    }
)

# واژه‌نامه پرتکرارترین کلمات عناوین آهنگ‌های فارسی برای تبدیل فینگلیش دقیق
_FA_COMMON_WORDS_MAP: Dict[str, Tuple[str, str]] = {
    "بهت": ("behet", "behet"),
    "قول": ("ghol", "ghoul"),
    "میدم": ("midam", "midam"),
    "عبور": ("oboor", "obor"),
    "نباشی": ("nabashi", "nabashi"),
    "دیوونه": ("divooneh", "divoone"),
    "دیوانه": ("divaneh", "divane"),
    "تقدیر": ("taghdir", "taghdir"),
    "بارون": ("baroon", "baran"),
    "باران": ("baran", "baroon"),
    "عشق": ("eshgh", "eshgh"),
    "عاشق": ("ashegh", "ashegh"),
    "عاشقانه": ("asheghaneh", "asheghane"),
    "دلم": ("delam", "delam"),
    "دل": ("del", "del"),
    "قلب": ("ghalb", "ghalb"),
    "قلبم": ("ghalbam", "ghalbam"),
    "تنها": ("tanha", "tanha"),
    "تنهایی": ("tanhaei", "tanhayi"),
    "خاطره": ("khatereh", "khatere"),
    "خاطرات": ("khaterat", "khaterat"),
    "سکوت": ("sokoot", "sokot"),
    "سقوط": ("soghoot", "soghot"),
    "نفس": ("nafas", "nafas"),
    "گریه": ("geryeh", "gerye"),
    "لبخند": ("labkhand", "labkhand"),
    "پاییز": ("paeez", "payiz"),
    "زمستون": ("zemestoon", "zemestan"),
    "بهار": ("bahar", "bahar"),
    "دریا": ("darya", "darya"),
    "ستاره": ("setareh", "setare"),
    "ماه": ("mah", "mah"),
    "شب": ("shab", "shab"),
    "رویا": ("roya", "roya"),
    "خواب": ("khab", "khab"),
    "رگ": ("rage", "rag"),
    "چشم": ("cheshm", "cheshm"),
    "چشمات": ("cheshmat", "cheshmat"),
    "دنیا": ("donya", "donya"),
    "زندگی": ("zendegi", "zendegi"),
    "مرگ": ("marg", "marg"),
    "درد": ("dard", "dard"),
    "غم": ("gham", "gham"),
    "اشک": ("ashk", "ashk"),
    "پرواز": ("parvaz", "parvaz"),
    "آسمون": ("asemoon", "aseman"),
    "آسمان": ("aseman", "asemoon"),
    "دوباره": ("dobareh", "dobare"),
    "فراموش": ("faramoosh", "faramosh"),
    "ببخش": ("bebakhsh", "bebakhsh"),
    "برگرد": ("bargard", "bargard"),
    "کجایی": ("kojaei", "kojayi"),
    "فاصله": ("faseleh", "fasele"),
    "جدایی": ("jodaei", "jodayi"),
    "خیال": ("khiyal", "khial"),
    "انتظار": ("entezar", "entezar"),
    "پشیمون": ("pashimoon", "pashiman"),
    "خسته": ("khasteh", "khaste"),
    "ساده": ("sadeh", "sade"),
    "بگو": ("begoo", "bego"),
    "نگو": ("nagoo", "nago"),
    "نرو": ("naro", "naro"),
    "بمون": ("bemoon", "bemon"),
    "بیا": ("bia", "biya"),
    "صدا": ("seda", "seda"),
    "هوا": ("hava", "hava"),
    "هوای": ("havaye", "havay"),
    "برای": ("baraye", "baray"),
    "بوی": ("booye", "booy"),
    "توی": ("tooye", "tooy"),
    "روی": ("rooye", "rooy"),
    "موی": ("mooye", "mooy"),
    "جای": ("jaye", "jay"),
    "پای": ("paye", "pay"),
    "آوا": ("ava", "ava"),
    "نوا": ("nava", "nava"),
    "آواز": ("avaz", "avaz"),
    "دیوار": ("divar", "divar"),
    "باور": ("bavar", "bavar"),
    "جوان": ("javan", "javan"),
    "کویر": ("kavir", "kavir"),
    "تولد": ("tavalod", "tavalod"),
    "اول": ("aval", "aval"),
    "هوس": ("havas", "havas"),
    "سوار": ("savar", "savar"),
    "تویی": ("toei", "toyi"),
    "تو": ("to", "to"),
    "من": ("man", "man"),
    "بی": ("bi", "bee"),
    "با": ("ba", "ba"),
    "خدا": ("khoda", "khoda"),
    "حس": ("hes", "hesse"),
    "سفر": ("safar", "safar"),
    "مجنون": ("majnoon", "majnon"),
    "آروم": ("aroom", "aram"),
    "همیشه": ("hamisheh", "hamishe"),
    "هرگز": ("hargez", "hargez"),
    "چرا": ("chera", "chera"),
    "وقتی": ("vaghti", "vaghti"),
    "مثل": ("mesle", "mesl"),
    "دیگه": ("digeh", "dige"),
    "هنوز": ("hanooz", "hanoz"),
    "فقط": ("faghat", "faghat"),
    "ولی": ("vali", "vali"),
    "اگه": ("ageh", "age"),
    "شاید": ("shayad", "shayad"),
    "کاش": ("kash", "kash"),
    "حیف": ("heyf", "heif"),
    "قشنگ": ("ghashang", "ghashang"),
    "زیبا": ("ziba", "ziba"),
    "امشب": ("emshab", "emshab"),
    "فردا": ("farda", "farda"),
    "امروز": ("emrooz", "emroz"),
    "گذشته": ("gozashteh", "gozashte"),
    "آینده": ("ayandeh", "ayande"),
    "خنده": ("khandeh", "khande"),
    "دوست": ("doost", "dost"),
    "دارم": ("daram", "daram"),
    "ندارم": ("nadaram", "nadaram"),
    "میخوام": ("mikham", "mikham"),
    "نمیشه": ("nemisheh", "nemishe"),
    "میشه": ("misheh", "mishe"),
    "بود": ("bood", "bod"),
    "نبود": ("nabood", "nabod"),
    "شد": ("shod", "shod"),
    "نشو": ("nasho", "nasho"),
    "نکن": ("nakon", "nakon"),
    "ببین": ("bebin", "bebin"),
    "بذار": ("bezar", "bezar"),
    "برو": ("boro", "boro"),
    "خداحافظ": ("khodahafez", "khodahafez"),
    "خداحافظی": ("khodahafezi", "khodahafezi"),
    "تلخ": ("talkh", "talkh"),
    "شیرین": ("shirin", "shirin"),
    "سنگ": ("sang", "sange"),
    "صبور": ("saboor", "sabor"),
    "پرنده": ("parandeh", "parande"),
    "آینه": ("ayeneh", "ayene"),
    "کوچه": ("koocheh", "kooche"),
    "خیابون": ("khiyaboon", "khiaban"),
    "تهران": ("tehran", "tehran"),
    "ایران": ("iran", "iran"),
}


# =========================================================
# ۲. نرمال‌سازی فارسی، تبدیل دقیق به فینگلیش و اسکلت آوایی مشترک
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


def _dedup_key_part(text: str) -> str:
    """کلید یکتاسازی نتایج تکراری با حفظ پسوندهای مهم (مثل remix/live) و یکسان‌سازی حروف تکراری."""
    s = re.sub(r"[^a-z0-9\u0600-\u06FF\s]", " ", _norm_fa(text))
    s = re.sub(r"([a-z])\1+", r"\1", s)
    return re.sub(r"\s+", " ", s).strip()


_FA_SINGLE_CHAR: Dict[str, str] = {
    "آ": "a", "ا": "a", "ب": "b", "پ": "p", "ت": "t", "ط": "t",
    "ث": "s", "س": "s", "ص": "s", "ج": "j", "چ": "ch", "ح": "h",
    "خ": "kh", "د": "d", "ذ": "z", "ز": "z", "ض": "z", "ظ": "z",
    "ر": "r", "ژ": "zh", "ش": "sh", "غ": "gh", "ق": "gh", "ف": "f",
    "ک": "k", "گ": "g", "ل": "l", "م": "m", "ن": "n",
}

_FA_CONSONANTS = set(_FA_SINGLE_CHAR.keys()) - {"آ", "ا"} | {"ه"}
_END_CLUSTERS = {
    "ست", "شت", "فت", "خت", "ند", "رد", "نگ", "شک", "مر", "بر",
    "تر", "در", "صبر", "عشق", "قلب", "درد", "مرگ", "سنگ", "تلخ",
}


def _is_v_consonant(w: str, idx: int) -> bool:
    """تشخیص اینکه حرف «و» در جایگاه idx از واژه فارسی، هم‌خوان v است (مثل هوا، دیوار، باور، پرواز) نه مصوت o/oo."""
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


def _fa_word_to_finglish_variants(word: str) -> List[str]:
    """تبدیل هوشمند واژه فارسی به معادل‌های رایج فینگلیش (واژه‌نامه + کسره اضافه + قواعد مصوت‌گذاری و «و» هم‌خوان)."""
    w = _norm_fa(word)
    if not w:
        return []
    if not _HAS_PERSIAN_RE.search(w):
        return [w]
    if w in _FA_COMMON_WORDS_MAP:
        v1, v2 = _FA_COMMON_WORDS_MAP[w]
        return [v1] if v1 == v2 else [v1, v2]

    # واژه‌های مختوم به کسره اضافه «ای» که ریشه‌شان در واژه‌نامه موجود است (مثل دنیای ← donyaye، صدای ← sedaye)
    if w.endswith("ای") and not w.endswith("ایی") and len(w) >= 3:
        base = w[:-1]
        if base in _FA_COMMON_WORDS_MAP:
            b1, b2 = _FA_COMMON_WORDS_MAP[base]
            return [f"{b1}ye", f"{b2}y"]

    out1: List[str] = []
    out2: List[str] = []
    n = len(w)
    i = 0

    while i < n:
        ch = w[i]
        nxt = w[i + 1] if i + 1 < n else ""
        nxt2 = w[i + 2] if i + 2 < n else ""

        if ch == "خ" and nxt == "و" and nxt2 == "ا":
            out1.append("kha")
            out2.append("kha")
            i += 3
            continue

        if ch == "و" and nxt == "و":
            out1.append("voo")
            out2.append("vo")
            i += 2
            continue

        # پایان کسره اضافه «...ای» در عناوین فارسی (مثل هوای ← havaye/havay، آوای ← avaye/avay)
        if ch == "ا" and i == n - 2 and nxt == "ی" and n >= 3:
            out1.append("aye")
            out2.append("ay")
            i += 2
            continue

        if ch == "ع":
            if i == 0:
                out1.append("o" if (nxt2 == "و" and not _is_v_consonant(w, i + 2)) else "a")
                out2.append("o" if (nxt2 == "و" and not _is_v_consonant(w, i + 2)) else "e")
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
                out1.append("o" if (nxt2 == "و" and not _is_v_consonant(w, i + 2)) else "a")
                out2.append("a" if (nxt2 == "و" and not _is_v_consonant(w, i + 2)) else "e")
            else:
                out1.append("a")
                out2.append("a")
            i += 1
            continue

        if ch == "و":
            if _is_v_consonant(w, i):
                out1.append("v")
                out2.append("v")
                if nxt in _FA_CONSONANTS and not (i + 1 == n - 1 and nxt == "ه"):
                    out1.append("a")
                    out2.append("e")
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
                out1.append("eh")
                out2.append("e")
                i += 1
                continue
            out1.append("h")
            out2.append("h")
            nxt_is_cons = (nxt in _FA_CONSONANTS) or _is_v_consonant(w, i + 1)
            if nxt_is_cons and not (i + 1 == n - 1 and nxt == "ه"):
                out1.append("a")
                out2.append("e")
            i += 1
            continue

        mapped = _FA_SINGLE_CHAR.get(ch, ch)
        out1.append(mapped)
        out2.append(mapped)

        nxt_is_cons = (nxt in _FA_CONSONANTS) or _is_v_consonant(w, i + 1)
        if ch in _FA_CONSONANTS and nxt_is_cons:
            is_final_cluster = (i == n - 2) and (w[i : i + 2] in _END_CLUSTERS)
            is_final_eh = (i == n - 2) and (nxt == "ه")
            if not is_final_cluster and not is_final_eh:
                if i == 0 and nxt2 == "و" and not _is_v_consonant(w, i + 2):
                    out1.append("o")
                    out2.append("o")
                else:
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


_FA_SKEL_MAP: Dict[str, str] = {
    "ب": "b", "پ": "p", "ت": "t", "ط": "t",
    "ث": "s", "س": "s", "ص": "s", "ج": "j",
    "چ": "C", "ح": "h", "خ": "X", "د": "d",
    "ذ": "z", "ز": "z", "ض": "z", "ظ": "z",
    "ر": "r", "ژ": "Z", "ش": "S", "غ": "G",
    "ق": "G", "ف": "f", "ک": "k", "گ": "g",
    "ل": "l", "م": "m", "ن": "n",
}


def _unified_consonant_skeleton_variants(text: str) -> List[str]:
    """
    تبدیل یکسان متن فارسی یا انگلیسی/فینگلیش به اسکلت هم‌خوان مشترک.
    برای واژه‌های فارسی با «و» هم‌خوان قطعی (هوا، دیوار، باور) حرف v را حفظ می‌کند و
    برای «و» میانیِ دوپهلو (مثل هوس، تولد، کویر، نوید) هر دو حالت را برمی‌گرداند.
    """
    t = _norm_fa(text)
    if not t:
        return []

    t = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", t)
    words = [w for w in re.split(r"[\s\-_.'’]+", t) if w]
    parts_primary: List[str] = []
    parts_alt_v: List[str] = []
    has_ambig_v = False

    for w in words:
        if _HAS_PERSIAN_RE.search(w):
            buf1: List[str] = []
            buf2: List[str] = []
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
                        # «و» میانی دوپهلو: در حالت اصلی مصوت، در حالت دوم هم‌خوان v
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
            if s1:
                parts_primary.append(s1)
            if s2:
                parts_alt_v.append(s2)
        else:
            lw = re.sub(r"[^a-z0-9]", "", w.lower())
            if not lw:
                continue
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
            lw = re.sub(r"(.)\1+", r"\1", lw)
            if lw:
                parts_primary.append(lw)
                parts_alt_v.append(lw)

    sk1 = "".join(parts_primary)
    sk2 = "".join(parts_alt_v)
    out = [sk1] if sk1 else []
    if has_ambig_v and sk2 and sk2 != sk1:
        out.append(sk2)
    return out


def _unified_consonant_skeleton(text: str) -> str:
    vs = _unified_consonant_skeleton_variants(text)
    return vs[0] if vs else ""


def _has_o_u_vowel(text: str) -> bool:
    if _HAS_PERSIAN_RE.search(text):
        t = _norm_fa(text).replace("خوا", "خا")
        for w in t.split():
            for i in range(1, len(w)):
                if w[i] == "و" and not _is_v_consonant(w, i):
                    return True
        return False
    low = text.lower()
    return any(v in low for v in ("oo", "ou", "u", "o"))


def _is_known_iranian_artist(artist_name: str) -> bool:
    a_dedup = _dedup_latin(artist_name)
    if not a_dedup:
        return False
    if a_dedup in _KNOWN_IR_ARTISTS_NORM:
        return True
    for known in _KNOWN_IR_ARTISTS_NORM:
        if len(known) >= 5 and known in a_dedup:
            return True
    return False


def _phonetic_match_score(query_part: str, candidate_text: str) -> float:
    """امتیاز شباهت آوایی بین ۰ تا ۱۰۰ (مقاوم در برابر تفاوت املایی مانند Farokh/Farrokh و فارسی/فینگلیش)."""
    if not query_part or not candidate_text:
        return 0.0

    q_norm = _norm_fa(query_part)
    c_norm = _norm_fa(candidate_text)
    if not q_norm or not c_norm:
        return 0.0

    if q_norm == c_norm:
        return 100.0

    q_is_fa = bool(_HAS_PERSIAN_RE.search(q_norm))
    if not q_is_fa:
        qd = _dedup_latin(q_norm)
        cd = _dedup_latin(c_norm)
        if qd and cd:
            if qd == cd:
                return 100.0
            if qd in cd:
                return 92.0

    if q_norm in c_norm:
        return 90.0

    best = 0.0

    q_sks = _unified_consonant_skeleton_variants(q_norm)
    c_sks = _unified_consonant_skeleton_variants(c_norm)
    q_has_ou = _has_o_u_vowel(q_norm)
    c_has_ou = _has_o_u_vowel(c_norm)

    for q_sk in q_sks:
        for c_sk in c_sks:
            if not q_sk or not c_sk:
                continue
            if q_sk == c_sk:
                score_sk = 95.0
                if q_has_ou == c_has_ou:
                    score_sk = 99.0
                best = max(best, score_sk)
            elif len(q_sk) >= 3 and (q_sk in c_sk or c_sk in q_sk):
                ratio_len = min(len(q_sk), len(c_sk)) / max(len(q_sk), len(c_sk))
                best = max(best, 74.0 + ratio_len * 20.0)
            else:
                sim_sk = difflib.SequenceMatcher(None, q_sk, c_sk).ratio() * 88.0
                best = max(best, sim_sk)

    if q_is_fa:
        c_clean = _dedup_latin(c_norm)
        for fg in _fa_phrase_to_finglish(q_norm):
            fg_d = _dedup_latin(fg)
            if not fg_d or not c_clean:
                continue
            if fg_d == c_clean:
                best = max(best, 100.0)
            elif fg_d in c_clean:
                best = max(best, 92.0)
            else:
                sim_fg = difflib.SequenceMatcher(None, fg_d, c_clean).ratio() * 90.0
                best = max(best, sim_fg)
    else:
        qd = _dedup_latin(q_norm)
        cd = _dedup_latin(c_norm)
        if qd and cd:
            sim_raw = difflib.SequenceMatcher(None, qd, cd).ratio() * 94.0
            best = max(best, sim_raw)

    return best


def _parse_smart_query(raw_query: str) -> Dict[str, Any]:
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
        # ۲) جستجوی نام یا فامیلی خواننده مطرح در هر جای متن (مثلاً «هوای تو فرزاد فرخ» یا «محسن یگانه عبور»)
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
# ۳. مدیریت کلاینت HTTP و کش‌های RAM + Redis (مقاوم در برابر خواب Serverless)
# =========================================================

def _get_http() -> httpx.AsyncClient:
    global _http, _http_loop_id
    loop_id = id(asyncio.get_running_loop())
    if _http is None or _http.is_closed or _http_loop_id != loop_id:
        _http = httpx.AsyncClient(
            http2=False,
            follow_redirects=True,
            timeout=httpx.Timeout(3.2, connect=2.0),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/132.0.0.0"},
            limits=httpx.Limits(max_connections=30, max_keepalive_connections=12),
        )
        _http_loop_id = loop_id
    return _http


async def close_inline_music() -> None:
    global _http, _http_loop_id
    pending = [t for t in list(_INLINE_BG_TASKS) if not t.done()]
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    _INLINE_BG_TASKS.clear()
    if _http and not _http.is_closed:
        try:
            await _http.aclose()
        except Exception:
            pass
    _http = None
    _http_loop_id = None


def clean_artist_for_button(artist: str) -> str:
    s = re.sub(r"@\w+", "", artist or "")
    s = re.sub(r"\s*(?:feat\.?|ft\.?|&|,)\s+.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip(" -_|•.,()[]{}")
    if not s or len(s) < 2 or _JUNK_ARTIST_RE.match(s):
        return ""
    return s[:60]


def _valid_http_url(url: str) -> str:
    u = (url or "").strip()
    return u if u.startswith(("https://", "http://")) else ""


def _is_preview_url_fresh(url: str, margin_sec: float = 60.0) -> bool:
    """بررسی اعتبار زمانی لینک‌های امضاشده پیش‌نمایش (مانند پارامتر exp در توکن hdnea دیزر)."""
    u = _valid_http_url(url)
    if not u:
        return False
    m = _PREVIEW_EXP_RE.search(u)
    if not m:
        return True
    try:
        exp_ts = int(m.group(1))
        return exp_ts > (time.time() + margin_sec)
    except (TypeError, ValueError):
        return True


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
    # اگر لینک پیش‌نمایش امضاشده Deezer در نتایج کش‌شده منقضی شده باشد، کش را ابطال کن تا لینک تازه بگیرد
    for tr in data[:5]:
        pmp3 = str(tr.get("preview_mp3") or "")
        if pmp3 and not _is_preview_url_fresh(pmp3, margin_sec=60.0):
            _QUERY_CACHE.pop(q_norm, None)
            return None
    _QUERY_CACHE.move_to_end(q_norm)
    return data


def _save_track_meta(track: Dict[str, Any]) -> None:
    th = str(track.get("track_hash") or "").strip()
    if not th:
        return
    now = time.monotonic()
    for key in (th, th[:16]):
        if not key:
            continue
        _TRACK_META_CACHE[key] = (now, track)
        _TRACK_META_CACHE.move_to_end(key)
    while len(_TRACK_META_CACHE) > _MAX_TRACK_META:
        _TRACK_META_CACHE.popitem(last=False)


def get_cached_track_meta(track_hash: str) -> Optional[Dict[str, Any]]:
    key = (track_hash or "").strip()
    if not key:
        return None
    actual_key = key if key in _TRACK_META_CACHE else key[:16]
    item = _TRACK_META_CACHE.get(actual_key)
    if not item:
        return None
    ts, data = item
    if (time.monotonic() - ts) > _TRACK_META_TTL:
        _TRACK_META_CACHE.pop(actual_key, None)
        return None
    _TRACK_META_CACHE.move_to_end(actual_key)
    return dict(data)


async def _persist_page_track_metas(tracks: List[Dict[str, Any]]) -> None:
    """ذخیره غیرمسدودکننده متادیتای صفحه نمایش‌داده‌شده در Redis برای بقا پس از خواب Serverless."""
    if not tracks or not redis_pool.is_configured:
        return
    now = time.monotonic()
    to_write: List[Tuple[str, Dict[str, Any]]] = []
    for tr in tracks:
        th = str(tr.get("track_hash") or "").strip()
        th_short = th[:16]
        if not th_short:
            continue
        prev_ts = _PERSISTED_META_TS.get(th_short, 0.0)
        if prev_ts and (now - prev_ts) < 3600.0:
            continue
        _PERSISTED_META_TS[th_short] = now
        _PERSISTED_META_TS.move_to_end(th_short)
        while len(_PERSISTED_META_TS) > _MAX_TRACK_META:
            _PERSISTED_META_TS.popitem(last=False)
        compact = {
            "track_hash": th,
            "artist": str(tr.get("artist") or "").strip(),
            "title": str(tr.get("title") or "").strip(),
            "duration": int(tr.get("duration") or 0),
            "thumb_url": str(tr.get("thumb_url") or ""),
            "cover_url": str(tr.get("cover_url") or ""),
            "preview_mp3": str(tr.get("preview_mp3") or ""),
            "preview_m4a": str(tr.get("preview_m4a") or ""),
        }
        to_write.append((f"octa:inl_meta:{th_short}", compact))

    if not to_write:
        return
    await asyncio.gather(
        *(
            redis_pool.set_json(
                k, payload, ttl=_TRACK_META_REDIS_TTL, use_core=False, ram_ttl=3600.0
            )
            for k, payload in to_write
        ),
        return_exceptions=True,
    )


def _on_bg_task_done(task: asyncio.Task) -> None:
    _INLINE_BG_TASKS.discard(task)
    if not task.cancelled():
        task.exception()


def _schedule_persist_page_metas(tracks: List[Dict[str, Any]]) -> None:
    if not tracks or not redis_pool.is_configured:
        return
    try:
        task = asyncio.create_task(_persist_page_track_metas(list(tracks)))
        _INLINE_BG_TASKS.add(task)
        task.add_done_callback(_on_bg_task_done)
    except RuntimeError:
        pass


async def get_cached_track_meta_async(track_hash: str) -> Optional[Dict[str, Any]]:
    """خواندن متادیتای ترک از RAM و در صورت خوابیدن کانتینر Serverless، بازیابی خودکار از Redis."""
    hit = get_cached_track_meta(track_hash)
    if hit is not None:
        return hit
    key = (track_hash or "").strip()[:16]
    if not key or not redis_pool.is_configured:
        return None
    try:
        data = await redis_pool.get_json(f"octa:inl_meta:{key}", use_core=False, ram_ttl=3600.0)
        if isinstance(data, dict) and data.get("title"):
            if not data.get("track_hash"):
                data["track_hash"] = track_hash.strip()
            _save_track_meta(data)
            return dict(data)
    except Exception as exc:
        log.debug("Inline meta Redis fallback failed for %s: %s", key, exc)
    return None


# =========================================================
# ۴. استعلام موازی و سریع از Deezer + iTunes + Shazam Web (همراه با پیش‌نمایش و rank)
# =========================================================

async def _fetch_deezer_artist_top(query: str, limit: int = 80) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        r = await cli.get(f"https://api.deezer.com/search/artist?q={quote_plus(query)}&limit=5")
        if r.status_code != 200:
            return []
        artists = (r.json() or {}).get("data") or []
        if not artists:
            return []

        q_dedup = _dedup_latin(query) or _norm_fa(query)
        chosen = None
        for art in artists:
            raw_name = str(art.get("name") or "")
            a_dedup = _dedup_latin(raw_name) or _norm_fa(raw_name)
            if (
                a_dedup == q_dedup
                or q_dedup in a_dedup
                or a_dedup in q_dedup
                or _phonetic_match_score(query, raw_name) >= 88.0
            ):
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
            thumb = _valid_http_url(
                str(album.get("cover_medium") or album.get("cover_big") or album.get("cover") or "")
            )
            cover_hq = _valid_http_url(str(album.get("cover_big") or album.get("cover_medium") or thumb))
            dur = int(item.get("duration") or 0)
            pop = int(item.get("rank") or 0)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "popularity": pop,
                        "thumb_url": thumb,
                        "cover_url": cover_hq,
                        "preview_mp3": _valid_http_url(str(item.get("preview") or "")),
                        "preview_m4a": "",
                        "source": "deezer_top",
                    }
                )
        return tracks
    except asyncio.CancelledError:
        raise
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
            thumb = _valid_http_url(
                str(album.get("cover_medium") or album.get("cover_big") or album.get("cover") or "")
            )
            cover_hq = _valid_http_url(str(album.get("cover_big") or album.get("cover_medium") or thumb))
            dur = int(item.get("duration") or 0)
            pop = int(item.get("rank") or 0)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "popularity": pop,
                        "thumb_url": thumb,
                        "cover_url": cover_hq,
                        "preview_mp3": _valid_http_url(str(item.get("preview") or "")),
                        "preview_m4a": "",
                        "source": "deezer_search",
                    }
                )
        return tracks
    except asyncio.CancelledError:
        raise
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
            thumb = _valid_http_url(art100.replace("100x100bb", "250x250bb") if art100 else "")
            cover_hq = _valid_http_url(art100.replace("100x100bb", "300x300bb") if art100 else "")
            dur = int((item.get("trackTimeMillis") or 0) / 1000)
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": dur,
                        "popularity": 0,
                        "thumb_url": thumb,
                        "cover_url": cover_hq,
                        "preview_mp3": "",
                        "preview_m4a": _valid_http_url(str(item.get("previewUrl") or "")),
                        "source": "itunes",
                    }
                )
        return tracks
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.debug("iTunes inline search error: %s", exc)
        return []


async def _fetch_shazam_web_search(query: str) -> List[Dict[str, Any]]:
    cli = _get_http()
    try:
        url = (
            "https://www.shazam.com/services/search/v4/en-US/US/web/search"
            f"?term={quote_plus(query)}&numResults=10&offset=0&types=songs"
        )
        r = await cli.get(url, timeout=2.8)
        if r.status_code != 200:
            return []
        hits = (((r.json() or {}).get("tracks") or {}).get("hits")) or []
        tracks: List[Dict[str, Any]] = []
        for h in hits:
            tr = h.get("track") or {}
            title = str(tr.get("title") or "").strip()
            artist = str(tr.get("subtitle") or "").strip()
            imgs = tr.get("images") or {}
            cover = _valid_http_url(str(imgs.get("coverart") or imgs.get("background") or ""))
            shz_prev = ""
            for act in ((tr.get("hub") or {}).get("actions") or []):
                if act.get("type") == "uri" and str(act.get("uri") or "").startswith("http"):
                    shz_prev = _valid_http_url(str(act.get("uri")))
                    break
            if title and artist:
                tracks.append(
                    {
                        "artist": artist,
                        "title": title,
                        "duration": 0,
                        "popularity": 0,
                        "thumb_url": cover,
                        "cover_url": cover,
                        "preview_mp3": "",
                        "preview_m4a": shz_prev,
                        "source": "shazam_web",
                    }
                )
        return tracks
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.debug("Shazam web search error: %s", exc)
        return []


def _apply_common_penalties(tr: Dict[str, Any]) -> float:
    penalty = 0.0
    title_low = tr["title"].lower()
    meta_str = f"{tr['title']} {tr['artist']}"
    if _KNOCKOFF_RE.search(meta_str):
        penalty -= 55.0
    if "remix" in title_low:
        penalty -= 20.0
    if "(live" in title_low or "[live" in title_low or "acoustic" in title_low:
        penalty -= 8.0
    dur = int(tr.get("duration") or 0)
    if dur > 540 or (0 < dur < 45):
        penalty -= 45.0
    return penalty


def _rank_persian_results(
    tracks: List[Dict[str, Any]], parsed: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """
    رتبه‌بندی دقیق برای جستجوی فارسی:
    - در جستجوی ترکیبی (خواننده + عنوان): اولویت قطعی با تطابق هم‌زمان عنوان و خواننده؛ محبوبیت فقط نقش Tie-Breaker ملایم دارد.
    - در جستجوی فقط خواننده: محبوب‌ترین آثار رسمی خواننده در صدر قرار می‌گیرند.
    - در جستجوی فقط عنوان: اولویت با تطابق دقیق عنوان و خوانندگان مطرح ایرانی است.
    """
    artist_en = parsed.get("artist_en") or ""
    title_fa = parsed.get("title_fa") or ""
    raw_q = parsed.get("raw") or ""

    if not title_fa and artist_en:
        scored_artist: List[Tuple[float, int, Dict[str, Any]]] = []
        for idx, tr in enumerate(tracks):
            a_sc = _phonetic_match_score(artist_en, tr["artist"])
            pop = int(tr.get("popularity") or 0)
            pop_bonus = math.log10(max(1, pop)) * 6.5 if pop > 0 else 0.0
            src_bonus = 10.0 if tr.get("source") == "deezer_top" else 0.0
            ir_bonus = 25.0 if _is_known_iranian_artist(tr["artist"]) else 0.0
            total = a_sc + pop_bonus + src_bonus + ir_bonus + _apply_common_penalties(tr)
            scored_artist.append((total, -idx, tr))
        scored_artist.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return [x[2] for x in scored_artist]

    scored: List[Tuple[float, int, Dict[str, Any]]] = []
    for idx, tr in enumerate(tracks):
        t_score = _phonetic_match_score(title_fa or raw_q, tr["title"])
        a_score = _phonetic_match_score(artist_en, tr["artist"]) if artist_en else 0.0
        is_famous_ir = _is_known_iranian_artist(tr["artist"])
        pop = int(tr.get("popularity") or 0)

        if artist_en:
            # محبوبیت فقط برای شکستن تساوی بین نسخه‌های مشابه؛ هرگز نباید از تطابق عنوان جلو بزند
            pop_bonus = math.log10(max(1, pop)) * 2.2 if pop > 0 else 0.0
            total = (t_score * 2.2) + (a_score * 1.0) + pop_bonus
            if a_score >= 75.0 and t_score >= 85.0:
                total += 180.0
            elif a_score >= 75.0 and t_score >= 68.0:
                total += 85.0
            if is_famous_ir:
                total += 30.0
        else:
            pop_bonus = math.log10(max(1, pop)) * 5.0 if pop > 0 else 0.0
            comb_score = _phonetic_match_score(raw_q, f"{tr['artist']} {tr['title']}")
            total = max(t_score * 1.65, comb_score * 1.15) + pop_bonus
            if is_famous_ir:
                total += 85.0 if t_score >= 72.0 else 40.0
            if tr.get("source") == "shazam_web":
                total += 10.0

        total += _apply_common_penalties(tr)
        scored.append((total, -idx, tr))

    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return [x[2] for x in scored]


def _rank_latin_results(tracks: List[Dict[str, Any]], raw_query: str) -> List[Dict[str, Any]]:
    """رتبه‌بندی هوشمند برای جستجوهای انگلیسی و فینگلیش (مثل havaye to farzad farokh)."""
    q_dedup = _dedup_latin(raw_query)
    if not q_dedup:
        return tracks
    q_tokens = [tok for tok in q_dedup.split() if len(tok) >= 2]

    scored: List[Tuple[float, int, Dict[str, Any]]] = []
    for idx, tr in enumerate(tracks):
        a_dedup = _dedup_latin(tr["artist"])
        t_dedup = _dedup_latin(tr["title"])
        t_score = _phonetic_match_score(q_dedup, t_dedup)
        a_score = _phonetic_match_score(q_dedup, a_dedup)
        comb_score = _phonetic_match_score(q_dedup, f"{a_dedup} {t_dedup}")
        rev_comb_score = _phonetic_match_score(q_dedup, f"{t_dedup} {a_dedup}")

        # محاسبه پوشش توکن‌های کوئری در عنوان و خواننده
        t_hits = sum(1 for tok in q_tokens if tok in t_dedup)
        a_hits = sum(1 for tok in q_tokens if tok in a_dedup)
        both_hits = sum(1 for tok in q_tokens if (tok in t_dedup or tok in a_dedup))
        cov_ratio = (both_hits / len(q_tokens)) if q_tokens else 0.0

        pop = int(tr.get("popularity") or 0)
        is_artist_only = a_score >= 90.0 and t_hits == 0
        pop_bonus = (
            (math.log10(max(1, pop)) * 7.0 if is_artist_only else math.log10(max(1, pop)) * 2.5)
            if pop > 0
            else 0.0
        )

        total = max(t_score * 1.4, a_score * 1.2, comb_score * 1.35, rev_comb_score * 1.35)
        total += cov_ratio * 110.0 + pop_bonus

        if t_hits > 0 and a_hits > 0:
            total += 120.0
        if is_artist_only and tr.get("source") == "deezer_top":
            total += 12.0

        total += _apply_common_penalties(tr)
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
            tasks.append(_fetch_deezer_search(f"{artist_en} {title_fg[0]}", limit=25))
            tasks.append(_fetch_deezer_search(title_fg[0], limit=25))
            tasks.append(_fetch_itunes_search(f"{artist_en} {title_fg[0]}", limit=25))
            tasks.append(_fetch_deezer_artist_top(artist_en, limit=90))
            tasks.append(_fetch_itunes_search(artist_en, limit=75))
            tasks.append(_fetch_shazam_web_search(f"{artist_en} {title_fg[0]}"))
            tasks.append(_fetch_itunes_search(q_clean, limit=20))
            if len(title_fg) > 1 and title_fg[1] != title_fg[0]:
                tasks.append(_fetch_deezer_search(f"{artist_en} {title_fg[1]}", limit=15))
        elif artist_en:
            tasks.append(_fetch_deezer_artist_top(artist_en, limit=80))
            tasks.append(_fetch_itunes_search(artist_en, limit=60))
            tasks.append(_fetch_deezer_search(artist_en, limit=30))
        else:
            tasks.append(_fetch_itunes_search(q_clean, limit=25))
            tasks.append(_fetch_shazam_web_search(q_clean))
            for fg in full_fg[:2]:
                tasks.append(_fetch_deezer_search(fg, limit=30))
                tasks.append(_fetch_itunes_search(fg, limit=30))
                tasks.append(_fetch_shazam_web_search(fg))
    else:
        tasks.append(_fetch_deezer_artist_top(q_clean, limit=60))
        tasks.append(_fetch_itunes_search(q_clean, limit=40))
        tasks.append(_fetch_deezer_search(q_clean, limit=35))

    task_objs = [asyncio.create_task(coro) for coro in tasks]
    done, pending = await asyncio.wait(task_objs, timeout=3.5)
    for p in pending:
        p.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    batches: List[Any] = []
    for d in done:
        try:
            batches.append(d.result())
        except Exception:
            pass

    merged_raw: List[Dict[str, Any]] = []
    for batch in batches:
        if isinstance(batch, list):
            merged_raw.extend(batch)

    # ادغام هوشمند نتایج تکراری (حتی با اختلاف املای Farokh/Farrokh) و حفظ بهترین متادیتا
    by_dedup: Dict[str, Dict[str, Any]] = {}
    ordered_keys: List[str] = []
    for tr in merged_raw:
        th = compute_track_hash(tr["artist"], tr["title"])
        entry = {**tr, "track_hash": th}
        d_art = _dedup_key_part(tr["artist"])
        d_tit = _dedup_key_part(tr["title"])
        d_key = f"{d_art}||{d_tit}" if (d_art and d_tit) else th

        if d_key not in by_dedup:
            by_dedup[d_key] = entry
            ordered_keys.append(d_key)
        else:
            prev = by_dedup[d_key]
            # اگر نسخه جدید لینک پیش‌نمایش مستقیم MP3 دارد و قبلی ندارد، یا محبوبیتش بالاتر است، اطلاعات تکمیلی را ادغام کن
            if (not prev.get("preview_mp3")) and entry.get("preview_mp3"):
                prev["preview_mp3"] = entry["preview_mp3"]
                if prev.get("source") == "itunes":
                    prev["source"] = entry["source"]
            if (not prev.get("preview_m4a")) and entry.get("preview_m4a"):
                prev["preview_m4a"] = entry["preview_m4a"]
            if (not prev.get("duration")) and entry.get("duration"):
                prev["duration"] = entry["duration"]
            if int(entry.get("popularity") or 0) > int(prev.get("popularity") or 0):
                prev["popularity"] = entry["popularity"]
            if (not prev.get("thumb_url")) and entry.get("thumb_url"):
                prev["thumb_url"] = entry["thumb_url"]
                prev["cover_url"] = entry["cover_url"]

    unique = [by_dedup[k] for k in ordered_keys]
    if unique:
        if parsed["has_persian"]:
            unique = _rank_persian_results(unique, parsed)
        else:
            unique = _rank_latin_results(unique, q_clean)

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
    public_base_url: str = "",
) -> Tuple[List[Dict[str, Any]], str]:
    q_clean = (query or "").strip()
    uname_clean = bot_username.lstrip("@")
    base_url = (public_base_url or "").strip().rstrip("/")

    if len(q_clean) < 2:
        return [
            {
                "type": "article",
                "id": "hint_empty",
                "title": "🔎 نام خواننده یا آهنگ را بنویسید...",
                "description": "مثلاً: عبور از محسن یگانه، بهت قول میدم یا Evgeny Grinko",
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
                "input_message_content": {
                    "message_text": f"❌ نتیجه‌ای برای «{q_clean[:60]}» پیدا نشد."
                },
            }
        ], ""

    page = all_tracks[offset : offset + _PAGE_SIZE]
    next_offset = str(offset + _PAGE_SIZE) if (offset + _PAGE_SIZE) < len(all_tracks) else ""
    in_bot_chat = (chat_type == "sender")
    _schedule_persist_page_metas(page)

    # استعلام دسته‌ای یکپارچه (Pipeline روی نودها) برای هر دو لایه کش file_id و آرشیو دائمی مشترک
    cached_fids: Dict[str, str] = {}
    archived_hashes: Set[str] = set()
    if not in_bot_chat and page:
        keys_to_fetch: List[str] = []
        for tr in page:
            th_i = str(tr["track_hash"])
            keys_to_fetch.append(f"octa:music_fid:{bot_tag}:{th_i}")
            keys_to_fetch.append(f"octa:m_arch:txt:{th_i}")
        fetched = await redis_pool.get_many_json(keys_to_fetch, ram_ttl=600.0)
        for tr in page:
            th_i = str(tr["track_hash"])
            fid_entry = fetched.get(f"octa:music_fid:{bot_tag}:{th_i}")
            if isinstance(fid_entry, dict) and fid_entry.get("file_id"):
                cached_fids[th_i] = str(fid_entry["file_id"])
            arch_entry = fetched.get(f"octa:m_arch:txt:{th_i}")
            if (
                isinstance(arch_entry, dict)
                and arch_entry.get("channel_id")
                and arch_entry.get("message_id")
            ):
                archived_hashes.add(th_i)

    results: List[Dict[str, Any]] = []
    for idx, tr in enumerate(page):
        th = str(tr["track_hash"])
        th_short = th[:16]
        artist = str(tr["artist"]).strip()
        title = str(tr["title"]).strip() or "Music"
        dur_sec = int(tr.get("duration") or 0)
        dur_txt = _fmt_dur(dur_sec)
        desc = f"{artist} • {dur_txt}" if dur_txt else artist
        btn_artist = clean_artist_for_button(artist)
        thumb = _valid_http_url(str(tr.get("thumb_url") or ""))

        # حالت ۱: داخل چت خود ربات -> article با کاور مربعی
        if in_bot_chat:
            article: Dict[str, Any] = {
                "type": "article",
                "id": f"tr_{th_short}_{offset + idx}",
                "title": title[:80],
                "description": desc[:100],
                "input_message_content": {
                    "message_text": f"🎵 {artist} — {title}"
                },
            }
            if thumb:
                article["thumbnail_url"] = thumb
            results.append(article)
            continue

        # حالت ۲: در پی‌وی دیگران یا گروه -> اولویت با پیش‌نمایش واقعی ۳۰ ثانیه‌ای (با بررسی تازگی لینک امضاشده)
        has_fid_cache = th in cached_fids
        is_instant_ready = has_fid_cache or (th in archived_hashes)
        raw_prev_mp3 = str(tr.get("preview_mp3") or "")
        prev_mp3 = _valid_http_url(raw_prev_mp3) if _is_preview_url_fresh(raw_prev_mp3) else ""
        prev_m4a = _valid_http_url(str(tr.get("preview_m4a") or ""))

        if prev_mp3:
            audio_src = prev_mp3
            prev_dur = 30
        elif prev_m4a and base_url:
            audio_src = f"{base_url}/inline/preview.mp3?t={th_short}"
            prev_dur = 30
        else:
            audio_src = ""
            prev_dur = 0

        if audio_src:
            cap_wait = (
                f"⚡ در حال ارسال نسخه کامل «{title[:60]}»..."
                if is_instant_ready
                else f"⏳ در حال آماده‌سازی نسخه کامل «{title[:60]}»..."
            )
            btn_wait = "⚡ در حال ارسال نسخه کامل..." if is_instant_ready else "⏳ در حال دریافت نسخه کامل..."
            item_preview: Dict[str, Any] = {
                "type": "audio",
                "id": f"au_{th_short}_{offset + idx}",
                "audio_url": audio_src,
                "title": title[:80],
                "performer": artist[:80],
                "caption": cap_wait,
                "reply_markup": {
                    "inline_keyboard": [
                        [{"text": btn_wait, "callback_data": f"inlget:{th_short}"}]
                    ]
                },
            }
            if prev_dur > 0:
                item_preview["audio_duration"] = prev_dur
            results.append(item_preview)
            continue

        # حالت ۳: نبود لینک پیش‌نمایش ولی فایل در کش file_id موجود است -> ارسال آنی MP3 واقعی
        if has_fid_cache:
            item_audio: Dict[str, Any] = {
                "type": "audio",
                "id": f"ca_{th_short}_{offset + idx}",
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

        # حالت ۴: نبود لینک پیش‌نمایش و نبود کش file_id -> صوت موقت loading.mp3 و تبدیل آنی به نسخه کامل
        if base_url:
            cap_load = (
                f"⚡ در حال ارسال نسخه کامل «{title[:60]}»..."
                if is_instant_ready
                else f"⏳ در حال آماده‌سازی نسخه کامل «{title[:60]}»..."
            )
            btn_load = "⚡ در حال ارسال نسخه کامل..." if is_instant_ready else "⏳ در حال دریافت نسخه کامل..."
            item_pending: Dict[str, Any] = {
                "type": "audio",
                "id": f"au_{th_short}_{offset + idx}",
                "audio_url": f"{base_url}/inline/loading.mp3",
                "title": title[:80],
                "performer": artist[:80],
                "caption": cap_load,
                "reply_markup": {
                    "inline_keyboard": [
                        [{"text": btn_load, "callback_data": f"inlget:{th_short}"}]
                    ]
                },
            }
            if dur_sec > 0:
                item_pending["audio_duration"] = dur_sec
            results.append(item_pending)
            continue

        # حالت پشتیبان فقط اگر PUBLIC_BASE_URL و لینک پیش‌نمایش هر دو خالی باشند
        fallback_art: Dict[str, Any] = {
            "type": "article",
            "id": f"dl_{th_short}_{offset + idx}",
            "title": title[:80],
            "description": desc[:100],
            "input_message_content": {
                "message_text": f"🎵 {artist} — {title}\n🤖 @{uname_clean}"
            },
            "reply_markup": {
                "inline_keyboard": [
                    [
                        {
                            "text": "📥 دریافت فایل MP3 در ربات",
                            "url": f"https://t.me/{uname_clean}?start=tr_{th_short}",
                        }
                    ]
                ]
            },
        }
        if thumb:
            fallback_art["thumbnail_url"] = thumb
        results.append(fallback_art)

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
