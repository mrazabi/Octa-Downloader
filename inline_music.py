"""
ماژول جستجوی Inline خواننده و آهنگ برای @octadownloaderbot (نسخه نهایی با پیش‌نمایش واقعی ۳۰ ثانیه‌ای):
- پخش پیش‌نمایش واقعی ۳۰ ثانیه‌ای (مستقیم MP3 از Deezer با ۰ بایت ترافیک + تبدیل آنی M4A از iTunes/Shazam)
- حذف کامل آیکون زشت پیش‌فرض روی پیام‌های راهنما، خطا و آهنگ‌های بدون کاور
- موتور هوشمند فارسی ← فینگلیش (واژه‌نامه پرتکرار + تبدیل آوایی دقیق + فامیلی‌های خوانندگان مطرح ایرانی)
- رتبه‌بندی هوشمند با امتیاز ویژه خوانندگان محبوب ایرانی + شاخص محبوبیت Deezer (rank) + جریمه نسخه‌های AI/تقلبی
- ارسال مستقیم فایل صوتی در تمام پی‌وی‌ها و گروه‌ها (آهنگ‌های کش‌شده آنی با CachedAudio + جدیدها با editMessageMedia)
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

_QUERY_CACHE_TTL = 600.0        # ۱۰ دقیقه (برای جلوگیری از انقضای لینک پیش‌نمایش Deezer)
_TRACK_META_TTL = 7200.0        # ۲ ساعت
_MAX_QUERY_CACHE = 300
_MAX_TRACK_META = 5000
_PAGE_SIZE = 15

_HAS_PERSIAN_RE = re.compile(r"[\u0600-\u06FF]")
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

# مجموعه نام‌های نرمال‌شده خوانندگان مطرح ایرانی برای امتیازدهی محبوبیت در جستجوی فارسی
_KNOWN_IR_ARTISTS_NORM: Set[str] = set()
for _en_val in _FA_ARTISTS_MAP.values():
    _low = _en_val.lower().strip()
    _KNOWN_IR_ARTISTS_NORM.add(_low)
    for _tok in _low.split():
        if len(_tok) >= 5 and _tok not in (
            "mohsen", "mehdi", "alireza", "amir", "hamid", "farzad", "behnam", "arash"
        ):
            _KNOWN_IR_ARTISTS_NORM.add(_tok)
_KNOWN_IR_ARTISTS_NORM.update(
    {
        "shadmehr", "chavoshi", "yeganeh", "ghomayshi", "hayedeh", "mahasti",
        "moein", "ebi", "dariush", "googoosh", "shajarian", "ghorbani", "pashaei",
        "khajeh amiri", "tataloo", "ho3ein", "shayea", "pishro", "sorena", "hichkas",
        "zedbazi", "talischi", "namjoo", "zand vakili", "shervin", "chaartaar",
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


def _fa_word_to_finglish_variants(word: str) -> List[str]:
    """تبدیل هوشمند واژه فارسی به معادل‌های رایج فینگلیش (واژه‌نامه + قواعد مصوت‌گذاری)."""
    w = _norm_fa(word)
    if not w:
        return []
    if not _HAS_PERSIAN_RE.search(w):
        return [w]
    if w in _FA_COMMON_WORDS_MAP:
        v1, v2 = _FA_COMMON_WORDS_MAP[w]
        return [v1] if v1 == v2 else [v1, v2]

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

        if ch == "ع":
            if i == 0:
                out1.append("o" if nxt2 == "و" else "a")
                out2.append("o" if nxt2 == "و" else "e")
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
                out1.append("o" if nxt2 == "و" else "a")
                out2.append("a" if nxt2 == "و" else "e")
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
                out1.append("eh")
                out2.append("e")
                i += 1
                continue
            out1.append("h")
            out2.append("h")
            if nxt in _FA_CONSONANTS and not (i + 1 == n - 1 and nxt == "ه"):
                out1.append("a")
                out2.append("e")
            i += 1
            continue

        mapped = _FA_SINGLE_CHAR.get(ch, ch)
        out1.append(mapped)
        out2.append(mapped)

        if ch in _FA_CONSONANTS and nxt in _FA_CONSONANTS:
            is_final_cluster = (i == n - 2) and (w[i : i + 2] in _END_CLUSTERS)
            is_final_eh = (i == n - 2) and (nxt == "ه")
            if not is_final_cluster and not is_final_eh:
                if i == 0 and nxt2 == "و":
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


def _unified_consonant_skeleton(text: str) -> str:
    """تبدیل یکسان متن فارسی یا انگلیسی/فینگلیش به اسکلت هم‌خوان مشترک."""
    t = _norm_fa(text)
    if not t:
        return ""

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
                skel_parts.append(lw)

    return "".join(skel_parts)


def _has_o_u_vowel(text: str) -> bool:
    if _HAS_PERSIAN_RE.search(text):
        t = _norm_fa(text).replace("خوا", "خا")
        return any("و" in w[1:] for w in t.split() if len(w) > 1)
    low = text.lower()
    return any(v in low for v in ("oo", "ou", "u", "o"))


def _is_known_iranian_artist(artist_name: str) -> bool:
    a_low = _norm_fa(artist_name)
    if not a_low:
        return False
    if a_low in _KNOWN_IR_ARTISTS_NORM:
        return True
    for known in _KNOWN_IR_ARTISTS_NORM:
        if len(known) >= 5 and known in a_low:
            return True
    return False


def _phonetic_match_score(query_part: str, candidate_text: str) -> float:
    """امتیاز شباهت آوایی بین ۰ تا ۱۰۰."""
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

    q_sk = _unified_consonant_skeleton(q_norm)
    c_sk = _unified_consonant_skeleton(c_norm)
    if q_sk and c_sk:
        if q_sk == c_sk:
            score_sk = 94.0
            if _has_o_u_vowel(q_norm) == _has_o_u_vowel(c_norm):
                score_sk = 99.0
            best = max(best, score_sk)
        elif len(q_sk) >= 3 and (q_sk in c_sk or c_sk in q_sk):
            ratio_len = min(len(q_sk), len(c_sk)) / max(len(q_sk), len(c_sk))
            best = max(best, 72.0 + ratio_len * 20.0)
        else:
            sim_sk = difflib.SequenceMatcher(None, q_sk, c_sk).ratio() * 88.0
            best = max(best, sim_sk)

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
        # ۲) جستجوی نام یا فامیلی خواننده مطرح در هر جای متن (مثلاً «بهت قول میدم یگانه» یا «محسن یگانه عبور»)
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
            timeout=httpx.Timeout(3.2, connect=2.0),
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
    s = re.sub(r"@\w+", "", artist or "")
    s = re.sub(r"\s*(?:feat\.?|ft\.?|&|,)\s+.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip(" -_|•.,()[]{}")
    if not s or len(s) < 2 or _JUNK_ARTIST_RE.match(s):
        return ""
    return s[:60]


def _valid_http_url(url: str) -> str:
    u = (url or "").strip()
    return u if u.startswith(("https://", "http://")) else ""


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
    item = _TRACK_META_CACHE.get(key) or _TRACK_META_CACHE.get(key[:16])
    if not item:
        return None
    ts, data = item
    if (time.monotonic() - ts) > _TRACK_META_TTL:
        _TRACK_META_CACHE.pop(key, None)
        return None
    _TRACK_META_CACHE.move_to_end(key if key in _TRACK_META_CACHE else key[:16])
    return dict(data)


# =========================================================
# ۴. استعلام موازی و سریع از Deezer + iTunes + Shazam Web (همراه با پیش‌نمایش و rank)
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


def _rank_persian_results(
    tracks: List[Dict[str, Any]], parsed: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """
    رتبه‌بندی دقیق برای جستجوی فارسی:
    - اولویت بالا برای خوانندگان محبوب و مطرح ایرانی (_KNOWN_IR_ARTISTS_NORM)
    - اعمال شاخص محبوبیت واقعی Deezer (rank)
    - جریمه سنگین نسخه‌های AI، کارائوکه، کاور تقلبی و فایل‌های غیرعادی (زیر ۴۵ ثانیه یا بالای ۹ دقیقه)
    """
    artist_en = parsed.get("artist_en") or ""
    title_fa = parsed.get("title_fa") or ""
    raw_q = parsed.get("raw") or ""

    if not title_fa and artist_en:
        scored_artist: List[Tuple[float, int, Dict[str, Any]]] = []
        for idx, tr in enumerate(tracks):
            a_sc = _phonetic_match_score(artist_en, tr["artist"])
            pop = int(tr.get("popularity") or 0)
            pop_bonus = math.log10(max(1, pop)) * 6.0 if pop > 0 else 0.0
            src_bonus = 10.0 if tr.get("source") == "deezer_top" else 0.0
            ir_bonus = 25.0 if _is_known_iranian_artist(tr["artist"]) else 0.0
            scored_artist.append((a_sc + pop_bonus + src_bonus + ir_bonus, -idx, tr))
        scored_artist.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return [x[2] for x in scored_artist]

    scored: List[Tuple[float, int, Dict[str, Any]]] = []
    for idx, tr in enumerate(tracks):
        t_score = _phonetic_match_score(title_fa or raw_q, tr["title"])
        a_score = _phonetic_match_score(artist_en, tr["artist"]) if artist_en else 0.0
        is_famous_ir = _is_known_iranian_artist(tr["artist"])
        pop = int(tr.get("popularity") or 0)
        pop_bonus = math.log10(max(1, pop)) * 8.0 if pop > 0 else 0.0

        if artist_en:
            total = (t_score * 1.45) + (a_score * 1.05) + pop_bonus
            if a_score >= 80.0 and t_score >= 80.0:
                total += 140.0
            if is_famous_ir:
                total += 40.0
        else:
            comb_score = _phonetic_match_score(raw_q, f"{tr['artist']} {tr['title']}")
            total = max(t_score * 1.35, comb_score) + pop_bonus
            if is_famous_ir:
                total += 85.0 if t_score >= 70.0 else 45.0
            if tr.get("source") == "shazam_web":
                total += 12.0

        meta_str = f"{tr['title']} {tr['artist']}"
        if _KNOCKOFF_RE.search(meta_str):
            total -= 55.0
        if "remix" in tr["title"].lower():
            total -= 18.0
        dur = int(tr.get("duration") or 0)
        if dur > 540 or (0 < dur < 45):
            total -= 45.0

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
            tasks.append(_fetch_itunes_search(f"{artist_en} {title_fg[0]}", limit=25))
            tasks.append(_fetch_deezer_artist_top(artist_en, limit=90))
            tasks.append(_fetch_itunes_search(artist_en, limit=75))
            tasks.append(_fetch_shazam_web_search(f"{artist_en} {title_fg[0]}"))
            tasks.append(_fetch_itunes_search(q_clean, limit=20))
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
        tasks.append(_fetch_deezer_search(q_clean, limit=30))

    task_objs = [asyncio.create_task(coro) for coro in tasks]
    done, pending = await asyncio.wait(task_objs, timeout=3.5)
    for p in pending:
        p.cancel()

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
            if int(entry.get("popularity") or 0) > int(prev.get("popularity") or 0):
                prev["popularity"] = entry["popularity"]
            if (not prev.get("thumb_url")) and entry.get("thumb_url"):
                prev["thumb_url"] = entry["thumb_url"]
                prev["cover_url"] = entry["cover_url"]
            if (not prev.get("preview_mp3")) and entry.get("preview_mp3"):
                prev["preview_mp3"] = entry["preview_mp3"]
            if (not prev.get("preview_m4a")) and entry.get("preview_m4a"):
                prev["preview_m4a"] = entry["preview_m4a"]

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

    # در پی‌وی‌های دیگر و گروه‌ها، همه نتایج به‌صورت یکدست از نوع audio برمی‌گردند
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

        # حالت ۲: در پی‌وی دیگران یا گروه -> اولویت با پیش‌نمایش واقعی ۳۰ ثانیه‌ای (حتی برای فایل‌های کش‌شده)
        # تا دکمه پخش پیش‌نمایش روی همه نتایج یکدست نمایش داده شود و پس از ارسال، کش‌شده‌ها زیر ۰.۳ ثانیه به فایل کامل تبدیل شوند
        is_cached = th in cached_fids
        prev_mp3 = _valid_http_url(str(tr.get("preview_mp3") or ""))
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
                if is_cached
                else f"⏳ در حال آماده‌سازی نسخه کامل «{title[:60]}»..."
            )
            btn_wait = "⚡ در حال ارسال نسخه کامل..." if is_cached else "⏳ در حال دریافت نسخه کامل..."
            item_preview: Dict[str, Any] = {
                "type": "audio",
                "id": f"au_{th_short}_{offset + idx}",
                "audio_url": audio_src,
                "title": title[:80],
                "performer": artist[:80],
                "caption": cap_wait,
                "reply_markup": {
                    "inline_keyboard": [
                        [{"text": btn_wait, "callback_data": "noop"}]
                    ]
                },
            }
            if prev_dur > 0:
                item_preview["audio_duration"] = prev_dur
            results.append(item_preview)
            continue

        # حالت ۳: نبود لینک پیش‌نمایش ولی فایل در کش file_id موجود است -> ارسال آنی MP3 واقعی
        if is_cached:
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

        # حالت ۴: نبود لینک پیش‌نمایش و نبود کش -> صوت موقت loading.mp3 و تبدیل آنی به نسخه کامل
        if base_url:
            item_pending: Dict[str, Any] = {
                "type": "audio",
                "id": f"au_{th_short}_{offset + idx}",
                "audio_url": f"{base_url}/inline/loading.mp3",
                "title": title[:80],
                "performer": artist[:80],
                "caption": f"⏳ در حال آماده‌سازی نسخه کامل «{title[:60]}»...",
                "reply_markup": {
                    "inline_keyboard": [
                        [{"text": "⏳ در حال دریافت نسخه کامل...", "callback_data": "noop"}]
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
