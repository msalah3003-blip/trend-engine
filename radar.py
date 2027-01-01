#!/usr/bin/env python3
"""radar.py - the trend radar: what is rising, where, in what language, right now.

Why this exists next to trends.py: trends.py answers "which story is worth writing" and
takes four to five minutes and a wide crawl. A trend has a life of hours. This pass is the
clock: it is cheap, it runs every few minutes, and it measures movement by comparing this
snapshot with the previous one instead of guessing.

What it measures, per story:
  first_seen   the first pass that saw it (UTC), so age is a measurement, not a claim
  spread       how many countries and which ones carry it in the same snapshot
  velocity     change in rank position and in the traffic bucket since the previous pass
  status       new / rising / holding / fading / gone, computed from those two numbers
  language     from the source edition, not from the title

What it refuses to do:
  - invent a number. A source that does not answer is listed in failures and the pass is
    shorter; a pass that produces no stories at all exits non-zero and says why.
  - call a story "rising" without two snapshots. The first pass after a cold start says
    status "new" and velocity null, because one point is not a direction.

Usage:
  radar.py --out data/radar [--geos US,GB,EG] [--no-wikidata]

Writes: latest.json (this snapshot), state.json (what the next pass diffs against),
        ledger.jsonl (one line per pass, appended), stories.json (the registry).
Exit:   0 ok, 2 zero stories, 3 every source failed.
"""
import argparse
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/131.0.0.0 Safari/537.36")

# 2027-01-01 (main): a site that answers a bare UA with 403 answers a full browser header set with 200.
# Measured on the 15 URLs the 08:28:41Z pass could not read: 2 of 15 answered 200 with the old pair
# (UA + Accept: */*) and 7 of 15 with this set. The filter was never the UA - it was the missing group.
BROWSER_HEADERS = {
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "ar,ar-EG;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://www.google.com/",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "cross-site",
    "Sec-Fetch-User": "?1",
    "Cache-Control": "no-cache",
}


def _encoded(url):
    """A URL with Arabic in its path is a valid URL; urllib refuses it. Encode before asking."""
    try:
        if all(ord(c) < 128 for c in (url or "")):
            return url
        import urllib.parse as _up
        parts = _up.urlsplit(url)
        return _up.urlunsplit((parts.scheme, parts.netloc,
                               _up.quote(parts.path, safe="/%:@&=+$,;~()"),
                               _up.quote(parts.query, safe="=&%+"), parts.fragment))
    except Exception:
        return url

# Countries read from Google Trends. The language of the edition is the language of the trend.
GEOS = [
    ("US", "en"), ("GB", "en"), ("CA", "en"), ("AU", "en"), ("IN", "en"), ("NG", "en"), ("ZA", "en"),
    ("EG", "ar"), ("SA", "ar"), ("AE", "ar"), ("MA", "ar"), ("DZ", "ar"), ("JO", "ar"), ("KW", "ar"),
    ("TR", "tr"), ("DE", "de"), ("FR", "fr"), ("ES", "es"), ("IT", "it"), ("BR", "pt"), ("MX", "es"),
    ("JP", "ja"), ("KR", "ko"), ("ID", "id"), ("PK", "en"), ("PH", "en"),
]

# Google News top stories per edition: the same countries, so a story can be seen in a
# search trend and in the press in the same pass.
NEWS_EDITIONS = [
    ("en", "US", "US:en"), ("en", "GB", "GB:en"), ("en", "IN", "IN:en"), ("en", "NG", "NG:en"),
    ("ar", "EG", "EG:ar"), ("ar", "SA", "SA:ar"), ("ar", "AE", "AE:ar"), ("ar", "MA", "MA:ar"),
    ("tr", "TR", "TR:tr"), ("de", "DE", "DE:de"), ("fr", "FR", "FR:fr"), ("es", "ES", "ES:es"),
    ("it", "IT", "IT:it"), ("pt", "BR", "BR:pt"), ("ja", "JP", "JP:ja"), ("ko", "KR", "KR:ko"),
    ("id", "ID", "ID:id"),
]

# Channels whose new uploads are a trend signal in themselves. Channel ids, not handles:
# a handle can be renamed and the feed then answers 404 without saying so.
YT_CHANNELS = [
    ("UC_x5XG1OV2P6uZZ5FSM9Ttw", "Google Developers", "en"),
    ("UCbCmjCuTUZos6Inko4u57UQ", "Cocomelon", "en"),
    ("UCq-Fj5jknLsUf-MWSy4_brA", "T-Series", "hi"),
    ("UCJ5v_MCY6GNUBTO8-D3XoAg", "WWE", "en"),
    ("UC16niRr50-MSBwiO3YDb3RA", "BBC News", "en"),
    ("UCEAZeUIeJs0IjQiqTCdVSIg", "Yahoo Finance", "en"),
    ("UC-lHJZR3Gqxm24_Vd_AJ5Yw", "PewDiePie", "en"),
    ("UCddiUEpeqJcYeBxX1IVBKvQ", "The Verge", "en"),
]

# Sites that publish fast. Their newest item is a signal even when it is not a search trend.
SITE_FEEDS = [
    ("bbc", "https://feeds.bbci.co.uk/news/world/rss.xml", "en"),
    ("aljazeera-ar", "https://www.aljazeera.net/aljazeerarss/a7c186be-1baa-4bd4-9d80-a84db769f779/73d0e1b4-532f-45ef-b135-bfdff8b8cab9", "ar"),
    ("skynews-ar", "https://www.skynewsarabia.com/rss", "ar"),
    ("hn", "https://hnrss.org/frontpage", "en"),
    ("verge", "https://www.theverge.com/rss/index.xml", "en"),
    ("variety", "https://variety.com/feed/", "en"),
    # Added 2026-12-18, each tested for a real XML body with dated items before it was added:
    # 23, 48, 24, 60, 76 and 50 items respectively. These exist because a Google News link does
    # not resolve to a publisher without JS, so a brief built on one names no primary source and
    # is refused. A direct feed gives a URL the verifier can read.
    ("bbc-ar", "https://feeds.bbci.co.uk/arabic/rss.xml", "ar"),
    ("dw-ar", "https://rss.dw.com/rdf/rss-ar-all", "ar"),
    ("france24-ar", "https://www.france24.com/ar/rss", "ar"),
    ("sciencedaily", "https://www.sciencedaily.com/rss/top/science.xml", "en"),
    # 2026-12-24: four of the six fields Mohamed named had no scoped source at all, which is the real
    # reason they looked empty: the pass read world news, Google Trends, Google News and a handful of
    # scoped sites, and nothing in history, animals, religion or architecture. Keyword work cannot
    # invent a story that was never fetched. Each feed below was fetched first and counted: 10, 60,
    # 10, 60 and 50 dated items on 2026-12-24. religionnews.com answers this runner with 403 (it
    # answered curl with 200), so religion still has no working scoped source and that is written
    # down rather than left as a feed that fails every pass.
    # 2026-12-30 18:54 (main): مصدرين عرب مباشرين (RSS مش أجريجيتور) عشان لو news.google وقع
    # تاني الدورة ما تموتش. السجل الكامل (الناشر · التمويل ومصدره · تاريخ التحقق) في
    # SOURCE_PROVENANCE تحت — الحقل الناقص بيطبع تحذير في الباس، مش بيعدّي صامت.
    # اللي رجّع 403 بعد محاولة UA واحدة (قاعدة main: محاولة واحدة وبعدها يترمي): العربي الجديد ·
    # إضاءات · المدن · عرب 48 · العربية · مصراوي · عربيك بوست · الألوكة · أهرام. وyoum7/al-ain 404.
    ("aawsat", "https://aawsat.com/feed", "ar"),
    ("noonpost", "https://www.noonpost.com/feed", "ar"),
    ("archaeology", "https://www.archaeology.org/rss", "en"),
    ("sciencedaily-animals", "https://www.sciencedaily.com/rss/plants_animals.xml", "en"),
    ("dezeen", "https://www.dezeen.com/feed/", "en"),
    # Religion, tried against this runner's own User-Agent on 2026-12-24: religionnews.com,
    # religiondispatches.org and english.alarabiya.net all answer 403 to it, vaticannews.va answers
    # 200 with 50 dated items, so that is the one that goes in. Al Jazeera English is added as a
    # general source, not a religion one: it carries religion coverage, but filing everything from it
    # under religion would be the "every news feed is politics" mistake in a new coat.
    ("aljazeera-en", "https://www.aljazeera.com/xml/rss/all.xml", "en"),
    # 24 Dec, after Mohamed's correction: the religion channels are Islamic (aqeedah with evidence),
    # so a Catholic news feed under religion is worse than an empty field: it fills the line with
    # cardinals and Christmas. vaticannews was removed for that reason. These two were tried against
    # this runner's User-Agent first: aboutislam.net/category/shariah/feed answers 200 with 10 dated
    # items of fiqh and aqeedah; islamonline.net/feed answers 200 with 1 Arabic item. islamonline is
    # thin but it is Arabic, and arabic Islamic coverage is the gap.
    ("nature", "https://www.nature.com/nature.rss", "en"),
    # 2026-12-31 (A-132): arabnews.com answers 403 on every path (rss.xml, ar/rss.xml, rss/ar.xml,
    # arabic.arabnews.com) with both the engine UA and a Chrome UA, so the entry cost a failed fetch
    # every cycle. Replaced by Al-Modon, which answers 200 with 106 items (measured 11:08 Cairo), and
    # whose own subject is Lebanese politics - the field the arabnews entry was carrying.
    ("almodon", "https://www.almodon.com/rss", "ar"),
    # The only Arabic science feed that answered with real items on 2026-12-18 (15 items).
    # Without it every Arabic brief in the queue is a news brief, because every other Arabic
    # direct feed in this list is a newsroom.
    ("dw-ar-sci", "https://rss.dw.com/rdf/rss-ar-sci", "ar"),
    # 2026-12-31 (main): the harvest needed more Arabic sources - 46 topics from 148 sources
    # is 0.317 topics per source, and 35 rows a cycle needs about 50. Each feed below was
    # fetched by this runner before it was added: dated item count, then one article from it
    # read end to end for a real body. The numbers are (items, dated, body chars). A feed
    # whose article would not load is not in the list, whatever its feed said.
    ("ahdath", "https://ahdath.info/rss", "ar"),  # 10 items · 10 dated · body 3874
    ("aitnews", "https://aitnews.com/feed/", "ar"),  # 10 items · 10 dated · body 2861
    ("ajel", "https://www.ajel.sa/rss", "ar"),  # 50 items · 50 dated · body 2763
    ("alakhbar-mr", "https://alakhbar.info/rss", "ar"),  # 15 items · 15 dated · body 2470
    ("albiladdaily", "https://www.albiladdaily.com/rss", "ar"),  # 10 items · 10 dated · body 3743
    ("alborsanews", "https://www.alborsanews.com/rss", "ar"),  # 20 items · 20 dated · body 4200
    ("alhurra", "https://www.alhurra.com/rss", "ar"),  # 10 items · 10 dated · body 10238
    ("alkhabarkw", "https://www.alkhabarkw.com/feed", "ar"),  # 30 items · 30 dated · body 2892
    ("almasalah", "https://almasalah.com/rss", "ar"),  # 10 items · 10 dated · body 3128
    ("almasdaronline", "https://www.almasdaronline.com/rss", "ar"),  # 10 items · 10 dated · body 1573
    ("almashhad", "https://www.almashhad.news/feed", "ar"),  # 25 items · 25 dated · body 1435
    ("almontasaf", "https://almontasaf.net/rss.xml", "ar"),  # 50 items · 50 dated · body 2934
    ("alquds-com", "https://alquds.com/rss", "ar"),  # 30 items · 30 dated · body 4970
    ("alsahil", "https://alsahil.net/rss.xml", "ar"),  # 50 items · 50 dated · body 4403
    ("altaghyeer", "https://altaghyeer.info/ar/feed", "ar"),  # 24 items · 24 dated · body 5173
    ("alwatan-sa", "https://alwatan.com.sa/rss", "ar"),  # 30 items · 30 dated · body 6282
    ("alweeam", "https://www.alweeam.com.sa/feed", "ar"),  # 11 items · 11 dated · body 4197
    ("amwalalghad", "https://amwalalghad.com/feed/", "ar"),  # 10 items · 10 dated · body 4302
    ("annahar", "https://www.annahar.com/rss", "ar"),  # 31 items · 31 dated · body 2557
    ("arabhardware", "https://arabhardware.net/feed/", "ar"),  # 15 items · 15 dated · body 5304
    ("arabi21", "https://arabi21.com/feed", "ar"),  # 15 items · 15 dated · body 4804
    ("arabiccnn", "https://arabic.cnn.com/api/v1/rss/rss.xml", "ar"),  # 20 items · 20 dated · body 75339
    ("arageek", "https://arageek.com/feed", "ar"),  # 50 items · 50 dated · body 4527
    ("asharq", "https://www.asharq.com/rss.xml", "ar"),  # 30 items · 30 dated · body 7198
    ("assabahnews", "https://assabahnews.tn/rss", "ar"),  # 10 items · 10 dated · body 2311
    ("cairo24", "https://www.cairo24.com/rss.aspx", "ar"),  # 30 items · 30 dated · body 2757
    ("ennaharonline", "https://www.ennaharonline.com/rss", "ar"),  # 10 items · 10 dated · body 2948
    ("essirage", "https://essirage.net/rss.xml", "ar"),  # 6 items · 6 dated · body 3318
    ("hathalyoum", "https://hathalyoum.net/feed", "ar"),  # 30 items · 30 dated · body 879
    ("hespress", "https://hespress.com/rss", "ar"),  # 12 items · 12 dated · body 6016
    ("hiamag", "https://www.hiamag.com/rss.xml", "ar"),  # 10 items · 10 dated · body 5372
    ("ina-iq", "https://ina.iq/rss.xml", "ar"),  # 13 items · 13 dated · body 1270
    ("independentarabia", "https://www.independentarabia.com/rss.xml", "ar"),  # 100 items · 100 dated · body 6778
    ("khlaasa", "https://khlaasa.net/rss.xml", "ar"),  # 50 items · 50 dated · body 3687
    ("madamasr", "https://madamasr.com/rss", "ar"),  # 10 items · 10 dated · body 10285
    ("mwlana", "https://mwlana.com/rss", "ar"),  # 10 items · 10 dated · body 3738
    ("sadaelarab", "https://www.sada-elarab.com/rss.aspx", "ar"),  # 30 items · 30 dated · body 5863
    ("sayidaty", "https://sayidaty.net/rss.xml", "ar"),  # 50 items · 50 dated · body 7193
    ("tunisien", "https://tunisien.tn/rss", "ar"),  # 16 items · 16 dated · body 3881
    ("vetogate", "https://www.vetogate.com/rss", "ar"),  # 30 items · 30 dated · body 2508
]

# Field for each site feed, so a row's topic does not have to be guessed from its title alone.
SITE_FIELD = {"bbc": "politics", "bbc-ar": "politics", "dw-ar": "politics", "france24-ar": "politics",
              "aljazeera-ar": "politics", "skynews-ar": "politics", "almodon": "politics",
              "sciencedaily": "science", "nature": "science", "dw-ar-sci": "science",
              "verge": "tech", "variety": "entertainment",
              "archaeology": "history", "sciencedaily-animals": "nature",
              "dezeen": "home",
              "ahdath": "politics",
              "aitnews": "tech",
              "ajel": "politics",
              "alakhbar-mr": "politics",
              "albiladdaily": "politics",
              "alborsanews": "money",
              "alhurra": "politics",
              "alkhabarkw": "politics",
              "almasalah": "politics",
              "almasdaronline": "politics",
              "almashhad": "politics",
              "almodon": "politics",
              "almontasaf": "politics",
              "alquds-com": "politics",
              "alsahil": "politics",
              "altaghyeer": "politics",
              "alwatan-sa": "politics",
              "alweeam": "politics",
              "amwalalghad": "money",
              "annahar": "politics",
              "arabhardware": "tech",
              "arabi21": "politics",
              "arabiccnn": "politics",
              "arageek": "science",
              "asharq": "politics",
              "assabahnews": "politics",
              "cairo24": "politics",
              "ennaharonline": "politics",
              "essirage": "politics",
              "hathalyoum": "politics",
              "hespress": "politics",
              "hiamag": "entertainment",
              "ina-iq": "politics",
              "independentarabia": "politics",
              "khlaasa": "politics",
              "madamasr": "politics",
              "mwlana": "politics",
              "sadaelarab": "entertainment",
              "sayidaty": "entertainment",
              "tunisien": "politics",
              "vetogate": "politics",
              "hn": "tech"}

STOP = set("""a an the and or of in on at to for from with by is are was were be been this that these those
it its as vs v new news live update updates after before over under how what why who when where
في من على عن الى إلى مع بعد قبل هذا هذه ذلك التي الذي هو هي ان أن او أو ثم قد كان كانت كما بين
ضد مباشر اليوم الان الآن الان عاجل""".split())


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# Google answers a burst with 429 rather than a payload. A semaphore per host plus one pause is
# the fix; retrying a 429 immediately is the same burst again.
import threading
_HOST_SEM = {}
_HOST_LOCK = threading.Lock()
_HOST_LIMIT = {"news.google.com": 4, "trends.google.com": 4, "www.wikidata.org": 3,
               "www.youtube.com": 4}


def _sem(url):
    host = urllib.parse.urlparse(url).netloc
    for k, v in _HOST_LIMIT.items():
        if host.endswith(k):
            with _HOST_LOCK:
                if k not in _HOST_SEM:
                    _HOST_SEM[k] = threading.BoundedSemaphore(v)
                return _HOST_SEM[k]
    return None


def fetch(url, timeout=20):
    sem = _sem(url)
    for attempt in (1, 2, 3):
        if sem:
            sem.acquire()
        try:
            req = urllib.request.Request(_encoded(url), headers=BROWSER_HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as exc:
            if exc.code != 429 or attempt == 3:
                raise
            time.sleep(2.0 * attempt)
        finally:
            if sem:
                sem.release()
    raise RuntimeError("unreachable")


def parse_rss(raw):
    """Items from RSS 2.0 or Atom, without a namespace fight. Returns dicts, never raises."""
    out = []
    try:
        root = ET.fromstring(raw)
    except Exception:
        return out
    for el in root.iter():
        tag = el.tag.split("}")[-1]
        if tag not in ("item", "entry"):
            continue
        row = {}
        for ch in el:
            name = ch.tag.split("}")[-1]
            if name == "title":
                row["title"] = (ch.text or "").strip()
            elif name in ("link",):
                row["link"] = (ch.text or "").strip() or ch.attrib.get("href", "")
            elif name in ("pubDate", "published", "updated"):
                row.setdefault("published", (ch.text or "").strip())
            elif name == "approx_traffic":
                row["traffic"] = (ch.text or "").strip()
            elif name == "news_item":
                ni = {}
                for sub in ch:
                    ni[sub.tag.split("}")[-1]] = (sub.text or "").strip()
                row.setdefault("news", []).append(ni)
        if row.get("title"):
            out.append(row)
    return out


def traffic_number(s):
    """'2000+' -> 2000, '1M+' -> 1000000, else None. A bucket is a floor, not a measurement."""
    if not s:
        return None
    s = str(s).strip().upper().replace(",", "")
    m = re.match(r"^([0-9.]+)\s*([KMB]?)\+?$", s)
    if not m:
        return None
    v = float(m.group(1))
    return int(v * {"": 1, "K": 1e3, "M": 1e6, "B": 1e9}[m.group(2)])


def norm_title(t):
    t = (t or "").lower()
    t = re.sub(r"[\u064B-\u0652]", "", t)          # Arabic diacritics
    t = re.sub(r"[^\w\u0600-\u06FF]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def tokens(t):
    return frozenset(w for w in norm_title(t).split() if len(w) > 1 and w not in STOP)


def jaccard(a, b):
    if not a or not b:
        return 0.0
    return len(a & b) / float(len(a | b))


def story_key(title):
    tk = sorted(tokens(title))
    return hashlib.sha1(" ".join(tk).encode("utf-8")).hexdigest()[:12]


# ---------------------------------------------------------------- sources

def google_trends(geo, lang):
    url = "https://trends.google.com/trending/rss?geo=%s" % geo
    rows = []
    for pos, it in enumerate(parse_rss(fetch(url)), 1):
        rows.append({
            "source": "google_trends", "geo": geo, "lang": lang,
            "title": it["title"], "rank": pos,
            "traffic": traffic_number(it.get("traffic")),
            "traffic_text": it.get("traffic"),
            "url": (it.get("news") or [{}])[0].get("news_item_url"),
            "endpoint": url,
        })
    return rows


# 2026-12-30 18:47 (main): news.google رجع الدورة، بس بكاش ٤ ساعات. الشيل خلّى sources_ok
# ينزل ٦٨ → ٥١ والصفوف ١٤٨٨ → ٩٦٠ والمرشحين في الستة ٤ → ٠. التغطية العربية أهم من صفر ٤٢٩،
# والكاش بيقلل الطلبات ٦ مرات (الافتراضي في arabic_run.py ٦ ساعات أصلاً).
NEWS_ENABLED = os.environ.get('RADAR_NEWS', '1').strip().lower() not in ('0', '', 'off', 'false', 'no')
NEWS_CACHE_TTL = int(os.environ.get('RADAR_NEWS_TTL', str(4 * 3600)))
_NEWS_CACHE_LOCK = threading.Lock()


def _news_cache_path():
    root = os.environ.get('RADAR_REPO_ROOT') or os.getcwd()
    return os.path.join(root, 'data', 'news-cache.json')


def _news_cache_load():
    try:
        return json.load(open(_news_cache_path(), encoding='utf-8'))
    except Exception:
        return {}


def _news_cache_store(ceid, rows):
    with _NEWS_CACHE_LOCK:
        cache = _news_cache_load()
        cache[ceid] = {'at': time.time(), 'rows': rows}
        try:
            p = _news_cache_path()
            os.makedirs(os.path.dirname(p), exist_ok=True)
            json.dump(cache, open(p, 'w', encoding='utf-8'), ensure_ascii=False)
        except Exception:
            pass


# 2026-12-30 18:59 (main): كل مصدر ليه ٣ حقول — الناشر · التمويل ومصدره · تاريخ التحقق.
# المصدر اللي تمويله مكتوب بلا دليل هو نفس المشكلة اللي بنحلها في الفيديوهات: رقم بلا مصدر.
# الحقل الناقص بيطبع تحذير في كل باس. المصادر القديمة اللي لسه مالهاش صف بتتحذّر كلها مرة واحدة
# بس في الباس، مش سطر لكل واحد، عشان اللوج يفضل يتقري.
SOURCE_PROVENANCE = {
    "aawsat": {
        "publisher": "الشرق الأوسط (Asharq Al-Awsat)",
        "funding": "سعودي — مجموعة SRMG للأبحاث والإعلام (شركة مساهمة مدرجة، تداول 4210)",
        "funding_source": "https://en.wikipedia.org/wiki/Saudi_Research_and_Media_Group"
                          " + https://www.saudiexchange.sa/Resources/fsPdf/456_0_2026-05-13_09-44-34_En.pdf",
        "verified": "2026-12-30T18:58Z — 300 عنصر بتاريخ",
    },
    "noonpost": {
        "publisher": "نون بوست (Noon Post)",
        "funding": "مستقل — التمويل مش متحقق",
        "funding_source": "",
        "verified": "2026-12-30T18:54Z — 10 عناصر بتاريخ",
    },
}
_PROVENANCE_FIELDS = ("publisher", "funding", "funding_source", "verified")


def check_source_provenance():
    """بيتطبع تحذير لكل مصدر ناقص حقل — السجل بلا دليل مش سجل."""
    missing = []
    for name, _url, _lang in SITE_FEEDS:
        row = SOURCE_PROVENANCE.get(name) or {}
        gaps = [f for f in _PROVENANCE_FIELDS if not (row.get(f) or "").strip()]
        if gaps:
            missing.append("%s (%s)" % (name, ",".join(gaps)))
    if missing:
        print("::warning title=source-provenance::%d مصدر بلا سجل كامل: %s"
              % (len(missing), " · ".join(missing[:12])))
    return missing


# 2026-12-31 06:52 (main): يوتيوب بيرفض مسار القنوات. المقيس من نفس الـrunner: robots.txt ٢٠٠،
# الصفحة العادية ٢٠٠، و`/feeds/videos.xml` ٥٠٣ لكل قناة حتى بطلب واحد متباعد وبأي UA. يعني مش
# المنصة واقعة ومش الـrunner محجوب — المسار ده بيرفض. الحل توزيع مش زيادة محاولات: ٣ قنوات كل باس
# (الـ8 على ٣ شرائح بالترتيب)، فكل قناة بتتزار مرة كل ٣ باسات بدل ٨ طلبات في نفس اللحظة.
YT_SLICE = os.environ.get('RADAR_YT_SLICE', '').strip()


def yt_channels_for_this_pass():
    """الشريحة بتتحدد من بره (الساعة % ٣) عشان مفيش حالة محفوظة تتعارض بين التشغيلات."""
    if not YT_SLICE.isdigit():
        return list(YT_CHANNELS)
    k = int(YT_SLICE) % 3
    return [c for i, c in enumerate(YT_CHANNELS) if i % 3 == k]


def google_news(lang, geo, ceid):
    url = "https://news.google.com/rss?hl=%s&gl=%s&ceid=%s" % (lang, geo, ceid)
    # 2026-12-30 18:47 (main): الكاش قبل الطلب. الإصدار اللي عمره أقل من TTL بيتقرا من الملف
    # بدل ما يتطلب تاني، فالـ429 بينزل ٦ مرات على ٦ ساعات.
    _c = _news_cache_load().get(ceid)
    if isinstance(_c, dict) and _c.get('rows'):
        _age = time.time() - float(_c.get('at') or 0)
        if _age < NEWS_CACHE_TTL:
            print('news cache: %s age %.1f h (ttl %d h)' % (ceid, _age / 3600, NEWS_CACHE_TTL // 3600))
            return _c['rows']
    rows = []
    for pos, it in enumerate(parse_rss(fetch(url)), 1):
        rows.append({
            "source": "google_news", "geo": geo, "lang": lang,
            "title": it["title"], "rank": pos, "traffic": None, "traffic_text": None,
            "url": it.get("link"), "published": it.get("published"), "endpoint": url,
        })
    if rows:
        _news_cache_store(ceid, rows)
    return rows


# 2026-12-31 06:58 (main): سقف طلبات في الباس. الحمل الكلي هو اللي بيجيب الحجب، مش المحاولة
# الواحدة: ٨ قنوات + ١٦ محاولة = ٢٤. لو السقف خلص، المحاولات بتقف والباس بيكمّل بالقنوات اللي
# نجحت. ومعدل الفشل بيتسجل لكل قناة كل باس — القرار بعد أسبوع من الرقم مش من الانطباع.
YT_REQUEST_BUDGET = int(os.environ.get('RADAR_YT_BUDGET', '24'))
_YT_REQ = {'n': 0}
_YT_STATS_LOCK = threading.Lock()


def _yt_stats_path():
    root = os.environ.get('RADAR_REPO_ROOT') or os.getcwd()
    return os.path.join(root, 'data', 'yt-channel-stats.json')


def _yt_record(label, ok):
    with _YT_STATS_LOCK:
        try:
            p = _yt_stats_path()
            d = json.load(open(p, encoding='utf-8')) if os.path.exists(p) else {}
        except Exception:
            d = {}
        row = d.get(label) or {'passes': 0, 'failures': 0}
        row['passes'] = int(row.get('passes') or 0) + 1
        if not ok:
            row['failures'] = int(row.get('failures') or 0) + 1
        row['last'] = 'ok' if ok else 'fail'
        d[label] = row
        try:
            p = _yt_stats_path()
            os.makedirs(os.path.dirname(p), exist_ok=True)
            json.dump(d, open(p, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
        except Exception:
            pass


def youtube_channel(channel_id, label, lang):
    """2026-12-31 06:56 (main): الـ503 على مسار الفيدات **متقطّع**، مش لكل قناة.

    المقيس: نفس القناة رجّعت 200 · 503 · 200 · 200 على ٤ طلبات متباعدة ثانيتين، وBBC News
    (اللي كانت نجحت مرتين) طلبت محاولة تانية في مرة تالتة. وفي نفس الوقت ٥ قنوات فشلت ٣/٣.
    يعني في قنوات بتفشل فعلًا وفي قنوات بتفشل عشوائي — والعلاج الوحيد اللي بيغطي الاتنين:
    إعادة محاولة على 503 **بفاصل**، مش طلب متكرر فورًا.
    """
    url = "https://www.youtube.com/feeds/videos.xml?channel_id=%s" % channel_id
    rows = []
    body = None
    for attempt in (1, 2, 3):
        if _YT_REQ['n'] >= YT_REQUEST_BUDGET:
            print('yt budget: %d requests used, skipping the rest of %s' % (_YT_REQ['n'], label))
            _yt_record(label, False)
            return []
        _YT_REQ['n'] += 1
        try:
            body = fetch(url)
            _yt_record(label, True)
            break
        except Exception as exc:
            if '503' not in str(exc):
                _yt_record(label, False)
                raise
            if attempt == 3:
                _yt_record(label, False)
                raise
            print('yt retry: %s attempt %d got 503, waiting 2s (budget %d/%d)'
                  % (label, attempt, _YT_REQ['n'], YT_REQUEST_BUDGET))
            time.sleep(2)
    for pos, it in enumerate(parse_rss(body), 1):
        rows.append({
            "source": "youtube_channel", "geo": None, "lang": lang,
            "title": it["title"], "rank": pos, "traffic": None, "traffic_text": None,
            "url": it.get("link"), "published": it.get("published"),
            "channel": label, "endpoint": url,
        })
    return rows


# 2026-12-31 10:59 (main): المصادر اللي كانت بتغذي القناة قبل النهاردة وماشية من أيام — سجلها ناقص
# لكنها مش هي اللي اتضافت في الليل. القاعدة بتمنع الجديد (الـ41 اللي اتضافوا 31/12) لحد ما يبقى
# لكل واحد سجل، والقديم بيفضل شغال لحد ما سجله يتكمّل. المقيس: منع الكل نزّل sources_ok من 104 لـ47
# (تحت حد الصحة 55)، ومنع الجديد بس بيسيب القناة شغالة.
PROVENANCE_GRANDFATHERED = {
    'bbc', 'aljazeera-ar', 'skynews-ar', 'hn', 'verge', 'variety', 'bbc-ar', 'dw-ar',
    'france24-ar', 'sciencedaily', 'aawsat', 'noonpost', 'archaeology', 'sciencedaily-animals',
    'dezeen', 'aljazeera-en', 'nature', 'dw-ar-sci',
}


def site_feed(name, url, lang):
    # 2026-12-31 10:58 (main): مصدر بلا سجل كامل (الناشر · التمويل · مصدر التمويل · تاريخ التحقق)
    # مش بيدخل النشر. القياس ده بيوري أثر القاعدة قبل ما تتثبت.
    _rec = SOURCE_PROVENANCE.get(name) or {}
    if name not in PROVENANCE_GRANDFATHERED and any(
            not (_rec.get(f) or '').strip() for f in _PROVENANCE_FIELDS):
        print('provenance-block: %s has no complete record, not fetched' % name)
        return []
    rows = []
    for pos, it in enumerate(parse_rss(fetch(url)), 1):
        rows.append({
            "source": "site:" + name, "geo": None, "lang": lang,
            "title": it["title"], "rank": pos, "traffic": None, "traffic_text": None,
            "url": it.get("link"), "published": it.get("published"), "endpoint": url,
        })
    return rows


def wikidata_qid(title, lang):
    """Best-effort entity id, so the same story in two languages can be one row."""
    url = ("https://www.wikidata.org/w/api.php?action=wbsearchentities&format=json&limit=1&language=%s&search=%s"
           % (lang, urllib.parse.quote(title)))
    try:
        d = json.loads(fetch(url, timeout=12).decode("utf-8", "replace"))
        hits = d.get("search") or []
        return hits[0].get("id") if hits else None
    except Exception:
        return None


# ---------------------------------------------------------------- merge

def merge(rows):
    """Group rows into stories. Same script only: a title in Arabic and a title in English are
    merged later by Wikidata id when one resolves, never by guessing a translation."""
    groups = []
    for r in rows:
        tk = tokens(r["title"])
        if not tk:
            continue
        placed = False
        for g in groups:
            if jaccard(tk, g["_tokens"]) >= 0.6 or tk <= g["_tokens"] or g["_tokens"] <= tk:
                g["rows"].append(r)
                g["_tokens"] = g["_tokens"] | tk
                placed = True
                break
        if not placed:
            groups.append({"_tokens": tk, "rows": [r]})
    return groups


# ---------------------------------------------------------------- verification
# A headline is a claim, not a fact. On 2026-12-18 the radar's brief carried "الذهب يرتفع وعقوده
# الآجلة تقفز أكثر من 2%" while the source itself said futures were down 0.3% and spot up 0.3%.
# A financial video built on that would have shipped a number that was the wrong way round, which is
# worse than shipping nothing. So a number or a direction in the title has to be found in the source
# body, and the sentence it was found in travels with the brief.

DIRECTION_UP = ("ارتفع", "يرتفع", "صعد", "يصعد", "قفز", "يقفز", "صعود", "ربح", "مكسب", "rise", "rises",
                "rising", "jump", "jumps", "gain", "gains", "up ")
DIRECTION_DOWN = ("انخفض", "ينخفض", "هبط", "يهبط", "تراجع", "يتراجع", "هبوط", "خسر", "خسارة",
                  "fall", "falls", "falling", "drop", "drops", "slide", "slips", "down ")


def _strip_html(raw):
    raw = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", raw)
    txt = re.sub(r"(?s)<[^>]+>", " ", raw)
    txt = (txt.replace("&nbsp;", " ").replace("&amp;", "&").replace("&quot;", '"')
              .replace("&#39;", "'").replace("&lt;", "<").replace("&gt;", ">"))
    return re.sub(r"\s+", " ", txt).strip()


BOT_MARKERS = ("made us think that you are a bot", "Just a moment", "cf-browser-verification",
               "Enable JavaScript and cookies to continue", "captcha")

# Why a fetch failed, kept per address so a dropped brief can say what happened instead of "unreadable".
_FETCH_ERRORS = {}


def _fetch(url, timeout=25):
    """One GET, with the address percent-encoded first.

    The encoding is the whole point. www.dw.com/ar/<arabic-slug>/a-80258833 is a valid address and
    urllib raises UnicodeEncodeError on the raw form, so every brief from a publisher with a
    non-ASCII path came back empty and was dropped as if the publisher had blocked us. Measured
    2026-12-18 on the two science briefs that had been refused all morning: the same DW address
    returned 0 characters raw and 8,677 characters quoted, and DW had never blocked anything.
    """
    safe = urllib.parse.quote(url, safe=":/?#[]@!$&'()*+,;=%~")
    req = urllib.request.Request(_encoded(safe), headers=BROWSER_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace"), r.geturl()


def _article_text(url):
    """The article text and the address it actually landed on. The address matters: a Google News
    link is a redirect, and a brief that names a redirect as its source has not named a source."""
    if not url:
        return "", None
    try:
        raw, final = _fetch(url)
        return _strip_html(raw), final
    except Exception as exc:
        _FETCH_ERRORS[url] = "%s: %s" % (type(exc).__name__, exc)
        return "", None


def _read_source(url):
    """(body, final_url, why) for one address. A bot wall is not a source and its text is not a fact.

    Radware prints "your activity and behavior on this site made us think that you are a bot" and
    Cloudflare prints "Just a moment"; both were being read as article text and quoted as facts.
    Radware/Perfdrive also wraps the real address in an `ssc=` parameter, so the wrapper is unwound
    and the publisher behind it is read instead.
    """
    body, final_url = _article_text(url)
    if body and any(m.lower() in body.lower() for m in BOT_MARKERS):
        body = ""
    if final_url and any(w in final_url for w in ("perfdrive.com", "validate.", "captcha", "cloudflare")):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(final_url).query)
        real = (q.get("ssc") or [None])[0]
        if real:
            body, final_url = _article_text(real)
        if not body:
            return "", real, "bot_wall"
    if not body:
        return "", final_url, "unreadable"
    return body, final_url, None


def _percent_tokens(s):
    out = set()
    for m in re.finditer(r"([0-9]+(?:[.,][0-9]+)?)\s*[%٪]", s):
        out.add(m.group(1).replace(",", "."))
    return out


def _direction(s):
    low = s.lower()
    up = any(w in low for w in DIRECTION_UP)
    dn = any(w in low for w in DIRECTION_DOWN)
    if up and not dn:
        return "up"
    if dn and not up:
        return "down"
    return None


def _alt_list(url, alt_urls):
    """The other addresses the same story was carried on, in order, without duplicates.

    A story that one publisher will not serve is still the same story on the next one, and a brief
    that dies because the first address was a bot wall is the radar failing at its own job. Only
    addresses that can be read directly are kept: a Google News redirect names no publisher.
    """
    out, seen = [], {url}
    for a in (alt_urls or []):
        au = a.get("url") if isinstance(a, dict) else a
        if not au or au in seen or "news.google.com" in au:
            continue
        seen.add(au)
        out.append((au, (a.get("source") if isinstance(a, dict) else None)))
    return out


def verify_brief(title, url, alt_urls=None):
    """Return (ok, verification). ok is False when the title's numbers or direction are not in the
    source body, and the brief must not reach the slot.

    alt_urls are the other addresses the same story was seen on in this snapshot. They are tried in
    order only when the named source cannot be read, and the verification then says which address
    the facts came from: a captcha page is never counted as a verification, but a readable second
    publisher of the same story is.
    """
    alts = _alt_list(url, alt_urls)
    if url and "news.google.com" in url:
        if not alts:
            v = {"url": url, "status": "aggregator_only", "checked_at": now_utc(),
                 "note": ("the link is a Google News redirect, which does not resolve to a publisher "
                          "without JS, so the brief names no primary source. Discovery only.")}
            return False, v
    body, final_url, why = ("", None, "aggregator_only") if (url and "news.google.com" in url) \
        else _read_source(url)
    primary = {"url": url, "status": why or "read"}
    if not body:
        for au, asrc in alts[:4]:
            b2, f2, w2 = _read_source(au)
            if b2:
                body, final_url = b2, f2
                primary["status"] = why or "unreadable"
                primary["read_via"] = au
                primary["read_via_source"] = asrc
                break
    if not body and url and "news.google.com" in url:
        v = {"url": url, "status": "aggregator_only", "checked_at": now_utc(),
             "note": ("the link is a Google News redirect and the other addresses for this story "
                      "could not be read either, so the brief names no primary source."),
             "tried": [a for a, _ in alts[:4]]}
        return False, v
    if not body and why == "bot_wall":
        v = {"url": url, "resolved_url": final_url, "status": "bot_wall", "checked_at": now_utc(),
             "note": "the publisher answered with a bot check and no other address for this story could be read",
             "tried": [a for a, _ in alts[:4]]}
        return False, v
    v = {"url": url, "resolved_url": final_url, "checked_at": now_utc(), "body_chars": len(body),
         "primary": primary}
    if _FETCH_ERRORS.get(url):
        v["fetch_error"] = _FETCH_ERRORS[url]
    if not body:
        # A title with no number and no direction makes no claim that can be contradicted. It still
        # has to name a real publisher, but refusing it for an unreadable body would throw away
        # every story from a site that blocks scrapers while protecting nothing.
        if not _percent_tokens(title) and not _direction(title):
            v["facts"] = []
            v["status"] = "no_numeric_claim"
            v["note"] = ("the title carries no percentage and no direction, so there is nothing to "
                         "contradict; the publisher URL is named and the body was not needed")
            return True, v
        v["status"] = "unreadable"
        v["note"] = "the title makes a number or direction claim and the body could not be read to confirm it"
        return False, v
    missing = [n for n in _percent_tokens(title) if n not in _percent_tokens(body)]
    if missing:
        v["status"] = "number_not_in_source"
        v["missing"] = sorted(missing)
        v["note"] = ("the title carries a percentage the source body does not: %s" % ", ".join(sorted(missing)))
        idx = body.find(missing[0])
        v["quote"] = body[max(0, idx - 120):idx + 160] if idx >= 0 else body[:280]
        return False, v
    tdir = _direction(title)
    bdir = _direction(body)
    if tdir and bdir and tdir != bdir:
        v["status"] = "direction_contradicted"
        v["note"] = "the title says %s and the source body says %s" % (tdir, bdir)
        v["quote"] = body[:280]
        return False, v
    if not final_url or "news.google.com" in (final_url or ""):
        v["status"] = "no_primary_source"
        v["note"] = ("the link never resolved past the aggregator, so the brief names no primary "
                     "source; money, health and legal briefs are not published without one")
        return False, v
    num = next(iter(_percent_tokens(title)), None)
    idx = body.find(num) if num else 0
    v["facts"] = extract_facts(body, final_url)
    v["status"] = "verified" if primary.get("read_via") is None else "verified_second_source"
    v["quote"] = body[max(0, idx - 160):idx + 200] if num and idx >= 0 else body[:280]
    return True, v


# The target has to still be what it was when the map was written. A channel or a blog can be renamed
# overnight: @Mostaqbal3alam was "مستقبل العالم" and became "الإيمان والغيب" on 2026-12-18, and a gold
# trend went out on it before anyone looked. So a brief's target is read from its own feed in the pass
# that is about to use it, and a target whose name no longer matches the recorded one, or whose name
# says it is now about religion while the brief is not, does not get the brief.
RELIGIOUS_WORDS = ("القرآن", "قرآن", "إسلام", "اسلام", "الإيمان", "الايمان", "الغيب", "خُلقنا", "خلقنا",
                   "تأملات", "ديني", "دينية", "خرائط إسلامية", "قصص الحيوان في القرآن")
_TARGET_CACHE = {}
_BLOG_URLS = {}


def _words(s):
    s = re.sub(r"[|·–—-]+", " ", s or "")
    s = re.sub(r"\([^)]*\)", " ", s)
    return {w for w in re.split(r"\s+", s.strip()) if len(w) >= 3}


def target_identity(blog, recorded_name=None):
    """(ok, why) for a blog as it is right now, read from its own public feed.

    ok is False when the feed answers with a name that shares no word with the name the index
    recorded: that is a different blog or a renamed one, and either way the brief was routed on a
    stale fact. An unreadable feed is not a mismatch (the publisher can be down); it is recorded as
    unverified and the brief is allowed, because blocking on a failed read would stop the line on a
    network hiccup.
    """
    if not blog:
        return True, None
    if blog in _TARGET_CACHE:
        return _TARGET_CACHE[blog]
    live, why = None, None
    cands = []
    if _BLOG_URLS.get(blog):
        cands.append(_BLOG_URLS[blog].rstrip("/"))
    cands.append("https://%s.blogspot.com" % blog)
    cands.append("https://%s.blogspot.com" % blog.replace("-", ""))
    for base in cands:
        try:
            body, final = _fetch(base + "/feeds/posts/default?alt=json&max-results=1")
            live = ((json.loads(body).get("feed") or {}).get("title") or {}).get("$t")
            if live:
                break
        except Exception as exc:
            why = "target feed unreadable (%s at %s), so the target was not verified" % (
                type(exc).__name__, base)
    if not live:
        _TARGET_CACHE[blog] = (True, why)
        return True, why
    if any(w in live for w in RELIGIOUS_WORDS):
        res = (False, "the target %r is now a religious channel, and this brief is not religion" % live)
    elif recorded_name:
        shared = _words(live) & _words(recorded_name)
        res = (True, None) if shared else (
            False, "the target now reads %r, which shares nothing with the recorded name %r"
            % (live, recorded_name))
    else:
        res = (True, None)
    _TARGET_CACHE[blog] = res
    return res


# A blog that already has a subject is not a dumping ground. cairoontheline is a Cairo street and
# infrastructure blog that now also carries news, so a news brief may enter it only when it touches
# the city, the country or how people move through it. Everything else stays standing.
# The owner's narrowing on 2026-12-18: "مصر" alone is too wide. An Egyptian doctor treating tumours
# is not about the city or about getting around it, and a street blog is not the place for it. A
# strong term is required; "مصر" or "egypt" on its own never qualifies.
BLOG_RELEVANCE = {
    "cairoontheline": {
        "strong": ("القاهرة", "الجيزة", "الإسكندرية", "المحافظات", "المترو", "مترو", "القطار",
                   "الأتوبيس", "الشارع", "شارع", "الطريق", "الطرق", "المرور", "النقل",
                   "المواصلات", "الإسكان", "الأحياء", "أحياء", "الإيجار", "العقارات",
                   "cairo", "metro", "transport", "housing", "street", "traffic"),
        "weak": ("مصر", "egypt"),
        # The blog is a city blog, so a place has to be named. "حكم على وزير النقل الألماني" matched
        # النقل and is not about Cairo at all; a transport word without a place is not this blog.
        "place": ("القاهرة", "الجيزة", "الإسكندرية", "المحافظات", "cairo", "giza", "alexandria"),
    },
}


def _blog_fits(blog, title):
    rule = BLOG_RELEVANCE.get(blog)
    if not rule:
        return True, None
    low = (title or "").lower()
    place = [k for k in rule.get("place", ()) if k.lower() in low]
    strong = [k for k in rule["strong"] if k.lower() in low]
    if strong and place:
        return True, "%s + %s" % (place[0], strong[0])
    if strong and not place:
        return False, ("%r is a transport word but no place is named, and this is a city blog"
                       % strong[0])
    weak = [k for k in rule["weak"] if k.lower() in low]
    if weak:
        return False, ("only %r matched, and the country name alone is not the blog's subject"
                       % weak[0])
    return False, "not about the city or how people move through it"


def _topic_blogs():
    """Topic -> the blog that can actually carry it. A channel without a blog is a brief with
    nowhere to go: the 07:11 brief routed to القاهرة على الخط, whose topic has no blog in the
    estate, and nothing could be published from it.

    Two layers, in order. First the fields a property publishes, which is what the index derives.
    Then `field_fallbacks`, a declared mapping for a field no property publishes under: nature is the
    engine's top priority at weight 1.00 and had no blog at all, so every nature story stood on a
    channel that does not exist. The fallback is declared in the index and not in `fields`, because
    fields are derived from what a property publishes and a declared field would be rewritten by the
    next derivation.
    """
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "properties.json")
    out = {}
    try:
        doc = json.load(open(path, encoding="utf-8"))
    except Exception:
        return out
    props = doc.get("properties") or []
    for x in (props.values() if isinstance(props, dict) else props):
        if x.get("kind") != "blog":
            continue
        for f in (x.get("fields") or []):
            out.setdefault(f, x.get("slug"))
    for f, rule in (doc.get("field_fallbacks") or {}).items():
        if not isinstance(rule, dict):
            rule = {"blog": rule}
        blog = rule.get("blog")
        if rule.get("override"):
            # A declared override replaces the derived target, because the derived one is what broke:
            # money was derived to mostaqbal-alalam, whose YouTube channel was renamed to a religious
            # channel on 2026-12-18, and a gold-price trend published there.
            if blog:
                out[f] = blog
            else:
                out.pop(f, None)
        elif blog and f not in out:
            out[f] = blog
    return out


def _blog_names():
    """slug -> the name the index recorded for that blog, used to notice a rename."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "properties.json")
    out = {}
    try:
        props = json.load(open(path, encoding="utf-8"))["properties"]
    except Exception:
        return out
    for x in (props.values() if isinstance(props, dict) else props):
        if x.get("kind") == "blog" and x.get("slug"):
            out[x["slug"]] = x.get("name")
    return out


def _blog_urls():
    """slug -> the address the index records for that blog. The blogspot subdomain is not always the
    slug with its hyphens: three blogs dropped them, so the slug alone answers 404."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "properties.json")
    out = {}
    try:
        props = json.load(open(path, encoding="utf-8"))["properties"]
    except Exception:
        return out
    for x in (props.values() if isinstance(props, dict) else props):
        if x.get("kind") == "blog" and x.get("slug") and x.get("url"):
            out[x["slug"]] = x["url"]
    return out


def _blog_ids():
    """Blog id per slug, from data/blog-ids.json. Each id in that file was checked against the blog's
    own public feed, which carries tag:blogger.com,1999:blog-<id>; an id that does not match is not
    used, because publishing a brief to the wrong blog is worse than not publishing it."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "blog-ids.json")
    try:
        d = json.load(open(path, encoding="utf-8"))["blogs"]
    except Exception:
        return {}
    # An id that two slugs claim cannot belong to both, so it belongs to neither: publishing through
    # it would post one property's brief into the other property's blog.
    claims = {}
    for k, v in d.items():
        if v.get("verified") and v.get("id"):
            claims.setdefault(str(v["id"]), []).append(k)
    out = {}
    for k, v in d.items():
        if not v.get("verified"):
            continue
        if len(claims.get(str(v.get("id")), [])) > 1:
            continue
        out[k] = v["id"]
        # properties.json writes some slugs with hyphens (die-welt-erklaert, il-mondo-spiegato,
        # dunya-aciklandi) while the blog's own subdomain has none. Without this, those three blogs
        # resolved to no id and every brief routed to them was skipped as "no verified blog id",
        # which is a silent zero: the row had a channel and nothing said the id was the reason.
        out.setdefault(k.replace("-", ""), v["id"])
    return out
PUBITEMS_REL = "data/briefs-pubitems.json"
BODIES_REL = "data/brief-bodies.json"


def _clean_lead(sent):
    """Drop a byline, a date and a picture credit from the front of a sentence.

    A publisher's page starts its text with "<byline> 2026/12/18 ١٨ ديسمبر ٢٠٢٦ <lede>", and the
    sentence splitter cannot see a boundary there because there is no full stop. Left alone, that
    whole prefix travels in the quote the production line writes from, so a writer quoting it quotes
    a photographer's name as if it were the news.
    """
    sent = re.sub(r"^.{0,60}?\d{4}/\d{1,2}/\d{1,2}\s+(?:\d{1,2}\s+\S+\s+\d{4}\s+)?", "", sent)
    sent = re.sub(r"^(?:صورة من|الصورة من|Image|Photo)\s*:?\s*[^\u0600-\u06FF]{0,80}?(?=[\u0600-\u06FF])", "", sent)
    return sent.strip()


def extract_facts(body, url, limit=5):
    """The sentences a writer can build from, each with the original text it came from.

    The verification gate answers "is this true"; this answers "what does the source actually say",
    so the production line writes from the source's own sentences and not from a headline. Every
    fact carries the quote and the link, and a fact with no quote is not emitted.
    """
    if not body:
        return []
    text = re.sub(r"\s+", " ", body)
    parts = re.split(r"(?<=[.!؟?])\s+", text)
    out = []
    for sent in parts:
        sent = _clean_lead(sent.strip())
        if len(sent) < 80 or len(sent) > 400:
            continue
        if sent.count("|") > 2 or "http" in sent:
            continue
        if re.search(r"(picture alliance|Getty Images|/dpa/|/أ\.ف\.ب|/رويترز|image:)\s*$", sent[:120]):
            continue
        # A page's own scaffolding is not the article. DW prints "You need to enable JavaScript to
        # run this app." at the top of the body, and with the URL fix that line started travelling
        # as a fact: a sentence that exists on every page of the site says nothing about this story.
        if re.search(r"(enable JavaScript|تفعيل جافا|JavaScript to run)", sent, re.I):
            continue
        out.append({"claim": sent[:140], "quote": sent, "source": url})
        if len(out) >= limit:
            break
    return out


def _real_url(u):
    """The publisher's address, even when a bot wall wrapped it. A source list that names a captcha
    page names nothing."""
    if not u:
        return u
    if any(w in u for w in ("perfdrive.com", "validate.", "captcha")):
        import urllib.parse as _up
        q = _up.parse_qs(_up.urlparse(u).query)
        return (q.get("ssc") or [u])[0]
    return u


def _slugify(title, limit=60):
    t = re.sub(r"[^\w\u0600-\u06FF]+", "-", (title or "").lower()).strip("-")
    return t[:limit].rstrip("-") or "brief"


def emit_pubitems(briefs, taken_at, out_dir, extra=None):
    """Write the briefs in the shape the production line actually reads.

    Not production.briefs: that file is for reading. The line consumes pub-items, one object per
    brief with a fixed shape - labels as a comma string, sources as objects with a url, a body file
    beside it, and a numeric blog id as text. Two of those broke publishing twice today.
    """
    bodies = {}
    try:
        bodies = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), BODIES_REL),
                                encoding="utf-8"))
    except Exception:
        bodies = {}
    root = os.environ.get("RADAR_REPO_ROOT") or os.getcwd()
    items, skipped = [], []
    for b in briefs:
        blog = b.get("paired_blog")
        # The slug in properties.json and the blogspot subdomain disagree about hyphens on three
        # blogs (die-welt-erklaert, il-mondo-spiegato, dunya-aciklandi), so the hyphen-free form
        # is a key in _blog_ids() as well. Without this the brief was skipped as "no verified
        # blog id" and the skip looked like a missing id rather than a spelling difference.
        bid = _blog_ids().get(blog or "") or _blog_ids().get((blog or "").replace("-", ""))
        slug = _slugify(b.get("topic"))
        if not bid:
            skipped.append({"topic": b.get("topic"),
                            "reason": "no verified blog id for %r" % blog})
            continue
        _entry = bodies.get(b.get("topic")) or bodies.get(slug)
        _hand_facts = []
        if isinstance(_entry, dict):
            slug = _entry.get("slug") or slug
            body = _entry.get("body")
            _hand_facts = _entry.get("facts") or []
        else:
            body = _entry
        src_url = _real_url((b.get("verification") or {}).get("resolved_url") or b.get("source_url") or "")
        # A verification whose resolved_url is a bot wall is worse than no verification: it says
        # "checked" about a page nobody read. The item is dropped unless the publisher's own address
        # is known - from the hand-read facts, which name the article they came from.
        if any(w in (src_url or "") for w in ("perfdrive.com", "validate.", "captcha")):
            if _hand_facts and (_hand_facts[0].get("source") or "").startswith("http"):
                src_url = _hand_facts[0]["source"]
            else:
                skipped.append({"topic": b.get("topic"),
                                "reason": "the source resolved to a bot wall, so nothing was read"})
                continue
        facts = _hand_facts or (b.get("facts") or [])
        if not facts:
            # No facts, no item. The production line writes the article; the radar supplies the
            # sentences it may write from, and a brief without them is a headline pretending to be
            # a source.
            skipped.append({"topic": b.get("topic"),
                            "reason": "no verified facts with quotes; the body could not be read"})
            continue
        body_rel = "briefs/%s.md" % slug
        item = {
            "title": b.get("topic"),
            "blog_id": bid,
            "facts": facts,
            "verification": {"status": ("read_by_agent" if _hand_facts
                                        else (b.get("verification") or {}).get("status")),
                             "note": (b.get("verification") or {}).get("note"),
                             "resolved_url": src_url,
                             "checked_at": (b.get("verification") or {}).get("checked_at")},
            "labels": "أخبار, القاهرة" if blog == "cairoontheline" else "أخبار",
            "sources": [{"url": _real_url((b.get("verification") or {}).get("resolved_url")
                                          or b.get("source_url") or "")}],  # publisher URL first
            "state": "queued",
            "priority": int(round(10 - (b.get("rank") or 1))),
            "slug": slug,
        }
        if body:
            item["body_file"] = body_rel
        items.append(item)
        if body:
            p = os.path.join(root, body_rel)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)
    _pi = os.path.join(root, PUBITEMS_REL)
    os.makedirs(os.path.dirname(_pi), exist_ok=True)
    doc = {"generated_at": taken_at, "count": len(items), "items": items,
           "skipped": skipped,
           "note": ("pub-items shape: labels is a comma string, sources is a list of objects "
                    "with a url, blog_id is a numeric string, body_file is relative to the "
                    "repo root")}
    if extra:
        doc.update(extra)
    with open(_pi, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
    return items, skipped


def _feed_stats(rows):
    """Per feed: language, field and how many items it produced in this pass, with the newest item's
    age. A feed that is technically alive but a week stale is not a source, and the count says so."""
    out = {}
    for r in rows:
        name = r["source"]
        f = out.setdefault(name, {"source": name, "lang": r.get("lang"), "items": 0,
                                  "field": SITE_FIELD.get(name.split(":", 1)[1]) if name.startswith("site:") else None,
                                  "newest": None})
        f["items"] += 1
        p = r.get("published")
        if p and (f["newest"] is None or p > f["newest"]):
            f["newest"] = p
    return sorted(out.values(), key=lambda x: -x["items"])


def _youtube_name(handle):
    """The channel's name as its own page shows it right now."""
    req = urllib.request.Request("https://www.youtube.com/%s" % handle,
                                 headers=BROWSER_HEADERS)
    with urllib.request.urlopen(req, timeout=20) as r:
        html = r.read().decode("utf-8", "replace")
    m = re.search(r'<meta property="og:title" content="([^"]*)"', html)
    return m.group(1) if m else None


_AR = "\u0621-\u064A\u0671-\u06D3\u0640"
_KW_CACHE = {}


def _kw_in(keyword, low):
    """Is this keyword in this title, as a word?

    Arabic is written without spaces inside a word, so a plain substring test is not a match:
    "دين" is inside "مدينة", "شيخ" inside "شيخوخة" (ageing) and "المعتدين". A first version of this
    fix filed 21 stories under religion that way, including one about ageing brains and a bank
    raising its stake in another bank. Latin keywords keep the substring test, because "series" in
    "tv series" is a real hit and English word boundaries would drop the compounds that matter.
    """
    if not any("\u0621" <= ch <= "\u064A" for ch in keyword):
        return keyword in low
    rx = _KW_CACHE.get(keyword)
    if rx is None:
        rx = re.compile("(?<![" + _AR + "])" + re.escape(keyword) + "(?![" + _AR + "])")
        _KW_CACHE[keyword] = rx
    return rx.search(low) is not None


def channel_state(out_dir, ttl_minutes=30):
    """Which fields still have a channel that carries them, read from the channels themselves.

    The registry (data/channels.json) records a name per handle, and on 2026-12-18 eight of those
    names changed in one afternoon: @Mostaqbal3alam became a religious channel while still listing
    money, and a gold-price trend went out on it. So the pass reads every handle's live name and a
    channel whose name no longer matches its recorded one carries no field, whatever the registry
    says. The answer is cached for half an hour, because a name does not change every eight minutes
    and seventeen page reads per pass is a cost with no return.

    Returns (effective field -> handle, drift list, checked_at).
    """
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "channels.json")
    try:
        doc = json.load(open(path, encoding="utf-8"))
    except Exception:
        return {}, [], None
    cache_p = os.path.join(out_dir, "channels-live.json")
    cached = {}
    try:
        cached = json.load(open(cache_p, encoding="utf-8"))
    except Exception:
        cached = {}
    stamp = cached.get("checked_at")
    fresh = False
    if stamp:
        try:
            age = (datetime.datetime.now(datetime.timezone.utc)
                   - datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))).total_seconds() / 60.0
            fresh = age < ttl_minutes
        except Exception:
            fresh = False
    seen = cached.get("channels") or {}
    if not fresh:
        for c in doc.get("channels") or []:
            h = (c.get("handle") or "").strip()
            if not h.startswith("@"):
                continue
            rec = c.get("name")
            try:
                live = _youtube_name(h)
            except Exception:
                live = None
            # A rename is sticky. The read is served from whichever edge answers, and on
            # 2026-12-18 two vantage points read the same handle as two different names within
            # fifteen minutes: the channel had become 'الإيمان والغيب' and one runner still saw
            # 'مستقبل العالم'. A single read that disagrees with what has already been seen cannot
            # clear a drift; only a person editing the registry can.
            prior = seen.get(h) or {}
            names = list(prior.get("names_seen") or [])
            if live and live not in names:
                names.append(live)
            names = names[-6:]
            registry_identity = c.get("identity")
            identity = "unknown" if not live else (
                "unchanged" if live.strip() == (rec or "").strip() else
                ("religious" if any(w in live for w in RELIGIOUS_WORDS) else "changed"))
            drifted_names = [n for n in names if n.strip() != (rec or "").strip()]
            if registry_identity in ("religious", "changed"):
                identity = registry_identity
            elif drifted_names and identity == "unchanged":
                identity = ("religious" if any(any(w in n for w in RELIGIOUS_WORDS) for n in drifted_names)
                            else "changed")
            seen[h] = {"recorded": rec, "live": live, "names_seen": names,
                       "fields": c.get("fields") or [], "identity": identity,
                       "registry_identity": registry_identity}
        stamp = now_utc()
        try:
            with open(cache_p, "w", encoding="utf-8") as f:
                json.dump({"checked_at": stamp, "channels": seen}, f, ensure_ascii=False, indent=1)
        except Exception:
            pass
    effective, drift = {}, []
    for h, row in seen.items():
        if row.get("identity") != "unchanged":
            drift.append({"handle": h, "recorded": row.get("recorded"), "live": row.get("live"),
                          "identity": row.get("identity"), "fields_withheld": row.get("fields") or []})
            continue
        for f in row.get("fields") or []:
            effective.setdefault(f, h)
    return effective, drift, stamp


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/radar")
    ap.add_argument("--geos", default="")
    ap.add_argument("--no-wikidata", action="store_true")
    ap.add_argument("--min-interval", type=int, default=8,
                    help="skip the pass if the previous snapshot is younger than this many minutes")
    ap.add_argument("--prev-state", default=None,
                    help="read the previous snapshot state from this file instead of <out>/state.json")
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    latest_p = os.path.join(a.out, "latest.json")
    state_p = a.prev_state or os.path.join(a.out, "state.json")
    ledger_p = os.path.join(a.out, "ledger.jsonl")
    stories_p = os.path.join(a.out, "stories.json")

    prev = {}
    if os.path.exists(state_p):
        try:
            prev = json.load(open(state_p, encoding="utf-8"))
        except Exception:
            prev = {}
    prev_at = prev.get("taken_at")
    if prev_at and a.min_interval:
        age_min = (datetime.now(timezone.utc)
                   - datetime.fromisoformat(prev_at.replace("Z", "+00:00"))).total_seconds() / 60.0
        if age_min < a.min_interval:
            print("radar: previous snapshot is %.1f min old, younger than the %d min floor; skipping"
                  % (age_min, a.min_interval))
            print("::notice title=Radar held::previous snapshot %.1f min old, floor %d min" % (age_min, a.min_interval))
            return 0
    prev_by_geo = {}
    for s in prev.get("stories", []):
        for g, rank in (s.get("ranks") or {}).items():
            prev_by_geo[(g, story_key(s["title"]))] = rank

    geos = [g.strip() for g in a.geos.split(",") if g.strip()] or [g for g, _ in GEOS]
    lang_of = dict(GEOS)

    check_source_provenance()
    jobs = []
    for g in geos:
        jobs.append(("trends:" + g, lambda g=g: google_trends(g, lang_of.get(g, "en"))))
    # 2026-12-30 18:20 (main): news.google.com مصدر محجوب — ٤٢٩ على كل دفعة، وإعادة المحاولة هي
    # نفس الدفعة تاني. القرار: يتشال من الدورة، والبديل هو المصادر التانية (trends · youtube · site).
    # المفتاح مش حذف: RADAR_NEWS=1 بيرجّعه من غير كود جديد لو الحجب اترفع.
    if NEWS_ENABLED:
        for lang, geo, ceid in NEWS_EDITIONS:
            if geo in geos:
                jobs.append(("news:%s" % ceid, lambda l=lang, g=geo, c=ceid: google_news(l, g, c)))
    for cid, label, lang in yt_channels_for_this_pass():
        jobs.append(("yt:" + label, lambda c=cid, l=label, g=lang: youtube_channel(c, l, g)))
    for name, url, lang in SITE_FEEDS:
        jobs.append(("site:" + name, lambda n=name, u=url, l=lang: site_feed(n, u, l)))

    rows, failures = [], []
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(fn): name for name, fn in jobs}
        for f in as_completed(futs):
            name = futs[f]
            try:
                got = f.result()
                if not got:
                    failures.append({"source": name, "error": "returned zero items"})
                rows.extend(got)
            except Exception as exc:
                failures.append({"source": name, "error": "%s: %s" % (type(exc).__name__, exc)})

    if not rows:
        print(json.dumps({"error": "every source failed or returned zero items",
                          "failures": failures,
        "feeds": _feed_stats(rows), "taken_at": now_utc()}, ensure_ascii=False))
        print("::error::radar produced zero rows from %d sources; refusing to write a snapshot" % len(jobs))
        return 3

    groups = merge(rows)
    taken_at = now_utc()

    stories = []
    # Every address the story was seen on, kept in memory for this pass only. The verifier needs a
    # second readable publisher when the first one will not serve the page; the snapshots do not,
    # and a snapshot that carried four urls per story would add a megabyte to every commit.
    _story_urls = {}
    for g in groups:
        rs = g["rows"]
        gset = sorted({r["geo"] for r in rs if r.get("geo")})
        lset = sorted({r["lang"] for r in rs if r.get("lang")})
        ranks = {}
        for r in rs:
            if r.get("geo"):
                k = r["geo"]
                ranks[k] = min(ranks.get(k, 99), r["rank"])
        title = max(rs, key=lambda r: (r.get("traffic") or 0))["title"]
        key = story_key(title)
        _seen_u = set()
        _urls = []
        for r in rs:
            u = r.get("url")
            if not u or u in _seen_u or "news.google.com" in u:
                continue
            _seen_u.add(u)
            _urls.append({"source": r.get("source"), "url": u})
        _story_urls[key] = _urls[:4]
        prev_ranks = {g2: prev_by_geo.get((g2, key)) for g2 in ranks}
        moved = [(g2, prev_ranks[g2] - ranks[g2]) for g2 in ranks if prev_ranks.get(g2)]
        vel = round(sum(m for _, m in moved) / float(len(moved)), 2) if moved else None
        if vel is None:
            status = "new"
        elif vel > 0.5:
            status = "rising"
        elif vel < -0.5:
            status = "fading"
        else:
            status = "holding"
        stories.append({
            "key": key,
            "title": title,
            "titles": sorted({r["title"] for r in rs})[:6],
            "langs": lset,
            "geos": gset,
            "spread": len(gset),
            "ranks": ranks,
            "rank_moved": {g2: round(m, 1) for g2, m in moved},
            "velocity": vel,
            "status": status,
            "traffic": max([r.get("traffic") or 0 for r in rs]),
            "sources": sorted({r["source"] for r in rs}),
            "first_url": next((r.get("url") for r in rs if r.get("url")), None),
            "seen_in_prev": key in {story_key(s["title"]) for s in prev.get("stories", [])},
        })

    # A story that was in the previous snapshot and is not in this one is gone: say so with
    # its last numbers rather than dropping it silently.
    cur_keys = {s["key"] for s in stories}
    gone = []
    for s in prev.get("stories", []):
        if story_key(s["title"]) not in cur_keys:
            gone.append({"key": story_key(s["title"]), "title": s["title"],
                         "geos": s.get("geos", []), "last_status": s.get("status"),
                         "traffic": s.get("traffic")})

    # Wikidata: only for stories carried by two or more countries. It is the honest way to join
    # an Arabic title to an English one; a translation guess is not.
    if not a.no_wikidata:
        multi = [s for s in stories if s["spread"] >= 2][:40]
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {}
            for s in multi:
                lang = (s["langs"] or ["en"])[0]
                futs[ex.submit(wikidata_qid, s["title"], lang)] = s
            for f in as_completed(futs):
                s = futs[f]
                try:
                    s["qid"] = f.result()
                except Exception:
                    s["qid"] = None
        # The id is kept as evidence and is NOT used to merge rows: two stories about the same
        # city are not the same story, and a wrong merge puts one story's numbers on another.
        # Joining an Arabic headline to its English twin is a translation problem, and it is
        # named as open work in README rather than guessed here.

    # Topic classification and the standing rule. A trend whose topic has no channel is not
    # published: it is recorded as standing on a channel, because "we have nowhere to put it" is a
    # fact about the estate and not a reason to skip the row.
    tax = {}
    tp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "taxonomy.json")
    if os.path.exists(tp):
        try:
            for t in json.load(open(tp, encoding="utf-8"))["topics"]:
                tax[t["topic"]] = t
        except Exception:
            tax = {}
    for s in stories:
        # 2026-12-24: a story carries every language's title in s["titles"], but this classified on
        # s["title"] alone. An Arabic headline was therefore tested against an English keyword list
        # and fell into null while its English twin was classified: "رحيل عملاق هوليوود كلينت
        # إيستوود" sat at null with spread 3 next to an entertainment row for the same death, and 58%
        # of a pass came out null. Score every title the story carries and keep the strongest hit.
        lows = [t.lower() for t in (s.get("titles") or []) if isinstance(t, str) and t]
        if s["title"] and s["title"].lower() not in lows:
            lows.append(s["title"].lower())
        hits = []
        for tid, t in tax.items():
            n = max((sum(1 for k in t["keywords"] if _kw_in(k, low)) for low in lows), default=0)
            if n:
                hits.append((n, tid))
        tid = max(hits)[1] if hits else None
        # A title keyword alone is a weak classifier: "stray kids" is a band, not children's
        # content. The count is kept as confidence and a single hit is not enough to route.
        conf = max(hits)[0] if hits else 0
        # A scoped feed states its own subject: a Nature or ScienceDaily item is science, a Verge
        # item is tech. That is evidence, not a guess, and it is worth more than one keyword in a
        # headline. General news feeds are deliberately not mapped: a BBC world item is not politics
        # by virtue of the feed it arrived in, and filing it there would route it to the wrong channel.
        _sf = [SITE_FIELD.get(sr.split(":", 1)[1]) for sr in s["sources"] if sr.startswith("site:")]
        _sf = [f for f in _sf if f]
        if not tid and _sf:
            # A scoped section wins over a general newsroom when a story appears in both: DW's
            # science section is evidence about the story, DW's front page is not.
            _scoped = [f for f in _sf if f != "politics"]
            tid, conf = (_scoped[0] if _scoped else _sf[0]), 2
        s["topic_guess"] = tid
        s["topic_ar"] = tax[tid]["ar"] if tid else None
        s["topic_confidence"] = conf
        if tid and conf < 2:
            s["route"] = "needs_review"
            s["blocked_on"] = None
        elif tid and not tax[tid].get("has_channel"):
            s["blocked_on"] = "قناة"
            s["route"] = "standing"
        elif not tid:
            s["blocked_on"] = "تصنيف"
            s["route"] = "unclassified"
        else:
            s["blocked_on"] = None
            s["route"] = "act"
    # A feed's own subject, measured rather than assumed. If 60% of a feed's classified items are
    # one topic, an unclassified item from that feed most likely belongs there too; below that share
    # the feed is mixed and the item stays unclassified instead of being filed under the loudest topic.
    # This replaces "every news feed is politics", which sent a story about a molecule smaller than a
    # hair to the Cairo news channel.
    _cnt = {}
    for st in stories:
        if not st.get("topic_guess"):
            continue
        for src in st["sources"]:
            if src.startswith("site:"):
                _cnt.setdefault(src, {})
                _cnt[src][st["topic_guess"]] = _cnt[src].get(st["topic_guess"], 0) + 1
    feed_dominant = {}
    for src, c in _cnt.items():
        top = max(c.items(), key=lambda kv: kv[1])
        total = sum(c.values())
        if total >= 5 and top[1] / float(total) >= 0.6:
            feed_dominant[src] = (top[0], top[1] / float(total), total)
    for st in stories:
        if st.get("topic_guess"):
            continue
        srcs = [x for x in st["sources"] if x.startswith("site:")]
        if len(srcs) == 1 and srcs[0] in feed_dominant:
            top, share, total = feed_dominant[srcs[0]]
            st["topic_guess"] = top
            st["topic_confidence"] = 2
            st["topic_basis"] = "feed dominant: %.0f%% of %d classified items in %s" % (
                share * 100, total, srcs[0])
            st["topic_ar"] = tax[top]["ar"] if top in tax else None
            if not tax.get(top, {}).get("has_channel"):
                st["route"], st["blocked_on"] = "standing", "قناة"
            else:
                st["route"], st["blocked_on"] = "act", None
    reg = {}
    if os.path.exists(stories_p):
        try:
            reg = json.load(open(stories_p, encoding="utf-8")).get("stories", {})
        except Exception:
            reg = {}
    for s in stories:
        r = reg.get(s["key"]) or {}
        r.setdefault("first_seen", taken_at)
        r["last_seen"] = taken_at
        r["passes"] = int(r.get("passes", 0)) + 1
        r["title"] = s["title"]
        r["geos"] = sorted(set(r.get("geos", [])) | set(s["geos"]))
        r["status"] = s["status"]
        r["peak_spread"] = max(int(r.get("peak_spread", 0)), s["spread"])
        reg[s["key"]] = r
        first = datetime.fromisoformat(r["first_seen"].replace("Z", "+00:00"))
        s["first_seen"] = r["first_seen"]
        s["age_minutes"] = round((datetime.now(timezone.utc) - first).total_seconds() / 60.0, 1)
        s["passes_seen"] = r["passes"]

    payload = {
        "schema": "trend-radar/1",
        "taken_at": taken_at,
        "duration_seconds": round(time.time() - t0, 1),
        "sources_ok": len(jobs) - len(failures),
        "sources_failed": len(failures),
        "rows": len(rows),
        "stories": len(stories),
        "geos": geos,
        "langs": sorted({l for _, l in GEOS}),
        "failures": failures,
        "feeds": _feed_stats(rows),
        "top": stories[:25],
        "all": stories,
        "gone_since_last": gone[:25],
        "note": ("velocity compares rank position per country with the previous snapshot; "
                 "status new means one snapshot exists and no direction can be claimed yet; "
                 "spread counts countries carrying the story in this snapshot."),
    }
    tmp = latest_p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    os.replace(tmp, latest_p)
    with open(state_p, "w", encoding="utf-8") as f:
        json.dump({"taken_at": taken_at, "stories": [
            {"title": s["title"], "ranks": s["ranks"], "status": s["status"], "geos": s["geos"],
             "traffic": s["traffic"]} for s in stories]}, f, ensure_ascii=False)
    with open(stories_p, "w", encoding="utf-8") as f:
        json.dump({"schema": "trend-radar-registry/1", "updated_at": taken_at, "stories": reg},
                  f, ensure_ascii=False)
    for s in stories:
        if s["spread"] >= 3:
            s["signal"] = "cross_country"
        elif s["spread"] == 2:
            s["signal"] = "two_countries"
        elif any(src.startswith("youtube_channel") for src in s["sources"]):
            s["signal"] = "channel_upload"
        elif (s["traffic"] or 0) >= 5000:
            s["signal"] = "big_volume"
        else:
            s["signal"] = "press_only"
    weight = {"cross_country": 4, "two_countries": 3, "channel_upload": 2, "big_volume": 2,
              "press_only": 0}
    # The owner's order on 2026-12-17: what our own channels actually watch first, the global
    # trend second. The ten best videos in the estate are animals, nature and engineering, and
    # there is nothing in religion, sport or AI near them, so a global trend in a topic nobody
    # watches is not the top of the queue however wide its spread is.
    TOPIC_PRIORITY = {"nature": 1.00, "home": 0.95, "history": 0.70}
    for s in stories:
        # An unclassified story has no evidence that anyone watches that topic here, so it does
        # not outrank a classified one just because it is wide. Sports headlines in Latin script
        # land here: "west indies vs pakistan" has no Arabic keyword and no topic.
        # A single keyword hit is not a topic. The film "Avengers: Doomsday" matched an animal
        # word and would have outranked real nature stories, so priority only honours a topic the
        # classifier found at least twice in the title.
        _tp = s.get("topic_guess") if (s.get("topic_confidence") or 0) >= 2 else None
        s["priority_basis"] = TOPIC_PRIORITY.get(_tp or "", 0.20)
        s["priority"] = round(s["priority_basis"] * (1 + 0.1 * s["spread"])
                              * (1.2 if s["status"] == "rising" else 1.0), 3)
    stories.sort(key=lambda s: (s["priority"], weight[s["signal"]], s["traffic"] or 0), reverse=True)
    for i, s in enumerate(stories, 1):
        s["radar_rank"] = i

    # The registry keeps first_seen across passes. That is the only way "how old is this
    # trend" is a measurement rather than the age of the newest headline about it.
    # The handoff is the only part of this file another line reads. It carries the signals worth
    # acting on now, not the whole snapshot: a publisher that has to filter 1000 rows will filter
    # by something dumber than spread and velocity.
    handoff = {
        "schema": "trend-radar-handoff/1",
        "taken_at": taken_at,
        "rule": ("cross-country and two-country stories first, then new uploads on watched channels, "
                 "then volume; a fading story is dropped because the window has closed"),
        "rows": [{"title": s["title"], "signal": s["signal"], "status": s["status"],
                  "spread": s["spread"], "geos": s["geos"], "langs": s["langs"],
                  "velocity": s["velocity"], "traffic": s["traffic"],
                  "first_seen": s["first_seen"], "age_minutes": s["age_minutes"],
                  "topic": s.get("topic_guess"), "topic_ar": s.get("topic_ar"),
                  "topic_confidence": s.get("topic_confidence"),
                  "priority": s.get("priority"), "priority_basis": s.get("priority_basis"),
                  "route": s.get("route"), "blocked_on": s.get("blocked_on"),
                  "direct": bool(s["first_url"]) and "news.google.com" not in (s["first_url"] or ""),
                  "url": s["first_url"]}
                 for s in stories if s["status"] != "fading"][:20],
    }
    # A wide sports trend can fill all twenty rows and push every routable row out of the handoff,
    # which is how a queue with a channel became empty. The best routable row is always kept.
    _act = [r for r in handoff["rows"] if r.get("route") == "act"]
    if not _act:
        _extra = [{"title": s["title"], "signal": s["signal"], "status": s["status"],
                   "spread": s["spread"], "geos": s["geos"], "langs": s["langs"],
                   "velocity": s["velocity"], "traffic": s["traffic"],
                   "first_seen": s["first_seen"], "age_minutes": s["age_minutes"],
                   "topic": s.get("topic_guess"), "topic_ar": s.get("topic_ar"),
                   "topic_confidence": s.get("topic_confidence"),
                   "priority": s.get("priority"), "priority_basis": s.get("priority_basis"),
                   "route": s.get("route"), "blocked_on": s.get("blocked_on"),
                   "url": s["first_url"]}
                  for s in stories if s.get("route") == "act"][:3]
        handoff["rows"] = handoff["rows"] + _extra
    handoff["rows"] = handoff["rows"][:23]
    with open(os.path.join(a.out, "handoff.json"), "w", encoding="utf-8") as f:
        json.dump(handoff, f, ensure_ascii=False, indent=1)

    # One brief per pass, in the shape production.briefs already uses, so the top row enters the
    # production line as a video instead of waiting on a page. A row whose topic has no channel is
    # recorded as standing and NOT routed to the nearest channel: that mistake was made twice today.
    # The brief the production line gets is the highest row it can actually route. A row that is
    # standing on a channel is reported, never promoted into the queue in place of a routable one.
    rows_h = handoff["rows"]
    rejected = []
    top, _ver = None, None
    # Walk the routable rows in priority order and take the first one whose numbers survive the
    # source. The first row is not automatically the brief: on 2026-12-18 the top row carried a
    # percentage its own source contradicted, and taking it would have shipped a financial video
    # with the number the wrong way round.
    # The candidate list comes from every story, not from the twenty handoff rows: a wide sports
    # trend can fill the handoff and hide the only routable rows, which is how a queue with 298
    # routable stories came out empty.
    _blogs = _topic_blogs()
    _BLOG_NAMES = _blog_names()
    global _BLOG_URLS
    _BLOG_URLS = _blog_urls()
    _cands = [{"title": st["title"], "titles": st.get("titles"), "url": st.get("first_url"),
               "urls": _story_urls.get(st.get("key") or "") or [],
               "signal": st["signal"], "status": st["status"], "spread": st["spread"],
               "priority": st.get("priority"), "priority_basis": st.get("priority_basis"),
               "topic": st.get("topic_guess"), "route": st.get("route"),
               "blocked_on": st.get("blocked_on"), "first_seen": st.get("first_seen"),
               "langs": st.get("langs"), "sources": st.get("sources") or [],
               "direct": bool(st.get("first_url")) and "news.google.com" not in (st.get("first_url") or "")}
              for st in stories if st.get("route") == "act"
              and _blogs.get(st.get("topic_guess") or "")
              and _blog_fits(_blogs.get(st.get("topic_guess") or ""), st["title"])[0]]
    # A direct source first: it is the only kind the verifier can read. An aggregator-only row is
    # still tried, and rejected in milliseconds without a fetch.
    # Direct source first, then a title we can publish without translating: an English headline on
    # an Arabic channel is not a brief, it is homework.
    _cands.sort(key=lambda r: (not r.get("direct"),
                               not bool(re.search(r"[\u0600-\u06FF]", r["title"])),
                               -(r.get("priority") or 0)))
    # A bare trend word ("فائدة", "لبنان") is a search term, not a story a person can make a video
    # from. A brief needs a headline with at least three words; if nothing qualifies, the wider list
    # is used rather than handing production an empty hour.
    _words = [c for c in _cands if len(re.findall(r"[^\s]+", c["title"])) >= 3]
    if len(_words) >= 3:
        _cands = _words
    # One feed with eighty items fills the candidate window and every brief comes from the same
    # newsroom. Cap each feed at three candidates so the queue sees the estate, not the loudest feed.
    _per, _capped = {}, []
    for c in _cands:
        src = (c.get("sources") or ["?"])[0] if isinstance(c, dict) and c.get("sources") else "?"
        if _per.get(src, 0) >= 3:
            continue
        _per[src] = _per.get(src, 0) + 1
        _capped.append(c)
    _cands = _capped
    for cand in _cands[:8]:
        ok, v = verify_brief(cand["title"], cand.get("url"), cand.get("urls"))
        if ok:
            top, _ver = cand, v
            break
        rejected.append({"topic": cand["title"], "reason": v.get("status"),
                         "note": v.get("note"), "url": cand.get("url")})
    standing = [r for r in rows_h if r.get("route") != "act"][:10]
    briefs = []
    _used_channels = set()
    _diverse = True
    for cand in _cands[:25]:
        if len(briefs) >= 3:
            break
        if len(briefs) >= 3:
            break
        ok2, v2 = verify_brief(cand["title"], cand.get("url"), cand.get("urls"))
        if not ok2:
            rejected.append({"topic": cand["title"], "reason": v2.get("status"),
                             "note": v2.get("note"), "url": cand.get("url")})
            continue
        ar_titles = [t for t in (cand.get("titles") or []) if re.search(r"[\u0600-\u06FF]", t)]
        is_ar = bool(re.search(r"[\u0600-\u06FF]", cand["title"]))
        topic_ar = (cand["title"] if is_ar else (ar_titles[0] if ar_titles else None))
        tax_row = tax.get(cand.get("topic") or "") or {}
        chans = [c for c in (tax_row.get("channels") or []) if isinstance(c, str)]
        # One brief per channel while the queue fills: three briefs for the same channel is one
        # brief and two copies, and production can only run one of them.
        if chans and chans[0] in _used_channels and _diverse:
            continue
        _b = _blogs.get(cand.get("topic") or "")
        _ok_t, _twhy = target_identity(_b, _BLOG_NAMES.get(_b))
        if not _ok_t:
            rejected.append({"topic": cand["title"], "reason": "target_mismatch",
                             "note": _twhy, "url": cand.get("url")})
            continue
        briefs.append({
            "topic": cand["title"], "topic_ar": topic_ar,
            "needs_translation": (not is_ar and not ar_titles),
            "field": cand.get("topic"), "score": round((cand.get("priority") or 0) * 100, 1),
            "rank": len(briefs) + 1, "format": "short + long",
            "duration": "45-60 s short, 8-10 min long",
            "language": "ar", "angle": cand["signal"],
            "angle_ar": "زاوية الرادار: %s في %d دولة، الحركة %s" % (
                cand["signal"], cand["spread"], cand["status"]),
            "source_languages": cand.get("langs") or [],
            "paired_blog": _blogs.get(cand.get("topic") or ""),
            # The queue said paired_blog and the production line read blog, which cost a brief on
            # 2026-12-18. Both keys now carry the same slug, so whichever name a consumer reads
            # finds the answer and nothing has to guess.
            "blog": _blogs.get(cand.get("topic") or ""),
            "basis": "radar priority %.2f = topic weight %.2f x spread %d x status %s" % (
                cand.get("priority") or 0, cand.get("priority_basis") or 0, cand["spread"], cand["status"]),
            "channel": ({"status": "existing", "name": chans[0], "id": None}
                        if chans else {"status": "none", "name": None, "id": None}),
            "route": cand.get("route"), "blocked_on": cand.get("blocked_on"),
            "first_seen": cand.get("first_seen"), "source_url": cand.get("url"),
            "radar_taken_at": taken_at,
            "verification": v2, "needs_review": False,
            "facts": v2.get("facts") or [],
            "primary_source": (v2 or {}).get("resolved_url"),
        })
        if chans:
            _used_channels.add(chans[0])
    if len(briefs) < 3:
        # A second pass that drops the one-per-channel preference, so a mixed estate does not leave
        # production with one brief just because everything trending is news.
        _diverse = False
        for cand in _cands[:25]:
            if len(briefs) >= 3:
                break
            if any(b["topic"] == cand["title"] for b in briefs):
                continue
            ok3, v3 = verify_brief(cand["title"], cand.get("url"), cand.get("urls"))
            if not ok3:
                continue
            ar3 = [t for t in (cand.get("titles") or []) if re.search(r"[\u0600-\u06FF]", t)]
            is_ar3 = bool(re.search(r"[\u0600-\u06FF]", cand["title"]))
            tax3 = tax.get(cand.get("topic") or "") or {}
            ch3 = [c for c in (tax3.get("channels") or []) if isinstance(c, str)]
            _b3 = _blogs.get(cand.get("topic") or "")
            _ok_t3, _twhy3 = target_identity(_b3, _BLOG_NAMES.get(_b3))
            if not _ok_t3:
                rejected.append({"topic": cand["title"], "reason": "target_mismatch",
                                 "note": _twhy3, "url": cand.get("url")})
                continue
            briefs.append({
                "topic": cand["title"], "topic_ar": (cand["title"] if is_ar3 else (ar3[0] if ar3 else None)),
                "needs_translation": (not is_ar3 and not ar3),
                "field": cand.get("topic"), "score": round((cand.get("priority") or 0) * 100, 1),
                "rank": len(briefs) + 1, "format": "short + long",
                "duration": "45-60 s short, 8-10 min long", "language": "ar",
                "angle": cand["signal"],
                "angle_ar": "زاوية الرادار: %s في %d دولة، الحركة %s" % (
                    cand["signal"], cand["spread"], cand["status"]),
                "source_languages": cand.get("langs") or [],
            "paired_blog": _blogs.get(cand.get("topic") or ""),
                "basis": "radar priority %.2f (second pass, one per channel relaxed)" % (cand.get("priority") or 0),
                "channel": ({"status": "existing", "name": ch3[0], "id": None}
                            if ch3 else {"status": "none", "name": None, "id": None}),
                "route": cand.get("route"), "blocked_on": cand.get("blocked_on"),
                "first_seen": cand.get("first_seen"), "source_url": cand.get("url"),
                "radar_taken_at": taken_at, "verification": v3, "needs_review": False,
                # The second pass dropped the facts and kept the verification, so every brief it
                # produced said "verified" with an empty facts list and the production line refused
                # it as "no verified facts". A brief with no facts is not a brief; carry them.
                "facts": (v3 or {}).get("facts") or [],
                "primary_source": (v3 or {}).get("resolved_url"),
            })
    # The fields with no channel are a work list, not a gap. The owner's order of 2026-12-18 is a
    # wave of new channels (technology, culture, history, breaking, live, sport, engineering,
    # education, devices and cars and planes, war, energy, trends), so a field with no channel is
    # what that wave is for. Every pass hands the list over with the stories waiting in it, and a
    # field that does have a blog keeps publishing there in the meantime so the trend is not lost.
    _eff_ch, _drift, _ch_at = channel_state(a.out)
    _by_field = {}
    for st in stories:
        _by_field.setdefault(st.get("topic_guess") or "", []).append(st)
    channel_demand = []
    for f, rows_f in _by_field.items():
        if not f or f in _eff_ch:
            continue
        blog = _blogs.get(f)
        channel_demand.append({
            "field": f,
            "stories_waiting": len(rows_f),
            "channel": None,
            "blog": blog,
            "keeps_publishing_via_blog": bool(blog),
            "top": [{"title": r["title"], "priority": r.get("priority")}
                    for r in sorted(rows_f, key=lambda x: -(x.get("priority") or 0))[:3]],
            "why": "no channel carries this field whose live name still matches the name recorded for it",
        })
    channel_demand.sort(key=lambda d: -d["stories_waiting"])
    # A story whose field has neither a channel nor a blog is still a story somebody saw. It is
    # written down with its numbers instead of vanishing between the snapshot and the queue: "we had
    # nowhere to put it" is a fact about the estate, and the estate can be fixed.
    no_target = [{"title": st["title"], "field": st.get("topic_guess") or None,
                  "priority": st.get("priority"), "spread": st.get("spread"),
                  "first_seen": st.get("first_seen"), "url": st.get("first_url"),
                  "why": ("the story was not classified into any field, so no target could be chosen"
                          if not st.get("topic_guess") else "no channel and no blog for this field")}
                 for st in sorted(stories, key=lambda x: -(x.get("priority") or 0))
                 if not _eff_ch.get(st.get("topic_guess") or "")
                 and not _blogs.get(st.get("topic_guess") or "")][:25]
    _items, _skipped = emit_pubitems(briefs, taken_at, a.out)
    # The delivery file's shape is a contract with a consumer I do not control, and a shape change is
    # the kind of break that reads as "no candidates" on the other side. So the capacity numbers
    # travel in their own file, and the delivery file keeps the five keys it always had.
    # How long a brief has been waiting, measured rather than remembered. A brief that sits in the
    # delivery file while its blog publishes something else is the quiet failure: nobody is refusing
    # it, it is just not being picked up. The owner's rule on 2026-12-18: a brief waiting on one blog
    # for more than three hours is named out loud.
    state_p = os.path.join(a.out, "delivery-state.json")
    prev_state = {}
    try:
        prev_state = json.load(open(state_p, encoding="utf-8")).get("briefs") or {}
    except Exception:
        prev_state = {}
    now_state, waiting = {}, []
    for it in _items:
        slug = it.get("slug") or ""
        rec = prev_state.get(slug) or {"queued_since": taken_at}
        now_state[slug] = {"queued_since": rec.get("queued_since"), "blog_id": it.get("blog_id"),
                           "title": it.get("title")}
        try:
            since = datetime.datetime.fromisoformat(str(rec["queued_since"]).replace("Z", "+00:00"))
            mins = round((datetime.datetime.now(timezone.utc) - since).total_seconds() / 60.0)
        except Exception:
            mins = 0
        waiting.append({"slug": slug, "blog_id": it.get("blog_id"), "title": it.get("title"),
                        "queued_since": rec.get("queued_since"), "minutes_waiting": mins})
    with open(state_p, "w", encoding="utf-8") as f:
        json.dump({"updated_at": taken_at, "briefs": now_state}, f, ensure_ascii=False, indent=1)
    waiting.sort(key=lambda w: -(w["minutes_waiting"] or 0))
    for w in waiting:
        if (w.get("minutes_waiting") or 0) > 180:
            print("::warning title=Brief waiting more than three hours::%s (%s) has been queued since "
                  "%s, %d minutes, and has not been published"
                  % (w["slug"], w["blog_id"], w["queued_since"], w["minutes_waiting"]))
    capacity = {"schema": "radar-capacity/1", "generated_at": taken_at,
                "briefs_waiting": waiting,
                "channel_demand": channel_demand, "channel_drift": _drift,
                "channels_checked_at": _ch_at, "no_target": no_target,
                "note": ("what the estate can carry this pass: fields with no channel (a work list), "
                         "channels whose live name no longer matches the recorded one, and the stories "
                         "that have neither a channel nor a blog")}
    with open(os.path.join(a.out, "capacity.json"), "w", encoding="utf-8") as f:
        json.dump(capacity, f, ensure_ascii=False, indent=1)
    print("pub-items: %d emitted, %d skipped" % (len(_items), len(_skipped)))
    with open(os.path.join(a.out, "production-queue.json"), "w", encoding="utf-8") as f:
        json.dump({"schema": "radar-production-queue/1", "taken_at": taken_at,
                   "rule": ("the highest row this pass that has a channel, in the brief shape the "
                            "production line takes. Empty when no row is routable: a standing row is "
                            "never sent to production and never rerouted to the nearest channel."),
                   "briefs": briefs, "standing": standing, "rejected": rejected,
                   "no_routable_row": (not briefs)}, f, ensure_ascii=False, indent=1)
    with open(ledger_p, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "taken_at": taken_at, "rows": len(rows), "stories": len(stories),
            "sources_ok": payload["sources_ok"], "sources_failed": payload["sources_failed"],
            "rising": len([s for s in stories if s["status"] == "rising"]),
            "new": len([s for s in stories if s["status"] == "new"]),
            "fading": len([s for s in stories if s["status"] == "fading"]),
            "top5": [{"title": s["title"], "spread": s["spread"], "status": s["status"],
                      "velocity": s["velocity"], "traffic": s["traffic"]} for s in stories[:5]],
        }, ensure_ascii=False) + "\n")

    print("radar: %s | %d rows -> %d stories | sources %d ok / %d failed | rising %d new %d fading %d"
          % (taken_at, len(rows), len(stories), payload["sources_ok"], payload["sources_failed"],
             len([s for s in stories if s["status"] == "rising"]),
             len([s for s in stories if s["status"] == "new"]),
             len([s for s in stories if s["status"] == "fading"])))
    for s in stories[:8]:
        print("  %-2d spread=%-2d %-8s vel=%-6s %s" % (s["radar_rank"], s["spread"], s["status"],
                                                       s["velocity"], s["title"][:80]))
    if len(stories) == 0:
        print("::error::radar merged %d rows into zero stories" % len(rows))
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
