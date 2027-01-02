#!/usr/bin/env python3
"""Trend Engine - one file, standard library only, free sources only.

Finds what is rising across 20 Google Trends geographies, 14 Google News editions, Apple charts,
Hacker News, GitHub, CoinGecko, arXiv, PubMed and 12 Wikipedia language editions. Measures each
topic on Wikipedia pageviews and Google News coverage, then ranks it on reach, sustained direction,
velocity, volume, competition, unused angle, property fit and Arabic language demand. Every number
keeps the endpoint it came from and the time it was read.

Run: python3 trends.py          (writes data/latest.json, data/topics.json, docs/index.html)
"""
import json
import math
import os
import re
import hashlib
import statistics
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeout

# The two paths every other path in this module is built from. They lived at line 4041, and the
# dashboard rebuild moved the block that held them: the module then raised NameError at import, and
# every scheduled run failed inside "Run the engine" for hours while the gate job reported green.
# Defined next to the imports, where no later edit can move them out from under a use.
ROOT = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(ROOT, "data")
# DOCS was defined beside ROOT and DATA and went missing with them. The pass ran for twenty
# minutes, reached its last write, and died there: "NameError: name 'DOCS' is not defined" at
# trends.py line 9109. One missing path at the end of a run costs the whole run.
DOCS = os.path.join(ROOT, "docs")
from datetime import datetime, timedelta, timezone


# ==================== core.py ====================
import gzip, hashlib, html, io, json, os, re, threading, time, unicodedata, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone

UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0 Safari/537.36 trend-engine/1.0 "
      "(+https://github.com/msalah3003-blip/trend-engine)")

_throttle_lock = threading.Lock()
_host_next = {}
# The longest a caller may be told to wait in the per-host queue. Six slots at the widest gap.
MAX_THROTTLE_WAIT = 6.0

# A wait ceiling alone would let sixteen workers fire at wikipedia.org together once the queue is
# long, which trades a slow pass for a 429 and a block. The ceiling is paired with a concurrency limit
# per host: at most this many requests in flight, the rest wait for a slot (owner, 2026-12-11).
HOST_CONCURRENCY = {"wikimedia.org": 3, "wikipedia.org": 3, "news.google.com": 6,
                    "trends.google.com": 6, "api.gdeltproject.org": 2,
                    "suggestqueries.google.com": 4, "blogspot.com": 2}
_host_sems = {}
_host_sems_lock = threading.Lock()
HTTP_429 = {"count": 0, "by_host": {}}


def _host_semaphore(host):
    limit = None
    for k, v in HOST_CONCURRENCY.items():
        if host.endswith(k):
            limit = v
            break
    if not limit:
        return None
    with _host_sems_lock:
        sem = _host_sems.get(host)
        if sem is None:
            sem = threading.BoundedSemaphore(limit)
            _host_sems[host] = sem
        return sem
# 2026-12-29 22:40: the 429s on the 20:18Z pass named their own hosts - wikidata 6, news.google.com 4,
# wikimedia 1, eutils 1 - and two of those hosts had no gap at all, so a pool fired them as fast as
# the workers could ask. main's rule (29 Dec 20:34) is a gap per host, not one global limit and not a
# slower feed. news.google.com doubles its gap because it is the one host here whose refusal costs a
# whole path; eutils asks for one call a second without a key, which is the rate it publishes.
MIN_GAP = {"wikimedia.org": 0.35, "wikipedia.org": 0.9, "news.google.com": 0.5,
           "trends.google.com": 0.15, "api.gdeltproject.org": 2.0,
           "suggestqueries.google.com": 0.2, "wikidata.org": 0.4,
           "ncbi.nlm.nih.gov": 1.0,
           # 2026-12-30 04:35: www.nasa.gov answered 429 four times on the 01:43Z pass with no gap,
           # the same shape as wikidata and eutils the night before. One second, the rate it serves.
           "nasa.gov": 1.0,
           # 2026-12-30 00:34: the refusals moved to the estate's own blogs - sharh-bebasata 3,
           # simple-science 2, ghumood 2, ulum-basita 1, arabic-animal 1, little-hearts 1 - twenty-seven
           # blogspot sources asked in a burst from one address. Blogger throttles the address, not the
           # blog, so the gap belongs on the family and the concurrency belongs at two.
           "blogspot.com": 0.4}


def _throttle(url):
    host = urllib.parse.urlparse(url).netloc
    gap = 0.0
    for k, v in MIN_GAP.items():
        if host.endswith(k):
            gap = v
            break
    if not gap:
        return
    # A reservation queue that grows without a ceiling. Each caller reserved the slot after the last
    # one, so with sixteen workers and a 0.9s gap the last caller was told to wait minutes: on
    # 2026-12-11 every worker was asleep inside this function and the pass was killed at 900s with
    # nothing written. Past a short queue the caller now goes ahead instead of joining it: the rate
    # stays roughly polite, and a pass can no longer be stalled by its own politeness.
    with _throttle_lock:
        now = time.time()
        nxt = _host_next.get(host, 0.0)
        if nxt - now > MAX_THROTTLE_WAIT:
            slot = now
        else:
            slot = max(now, nxt)
            _host_next[host] = slot + gap
    if slot > now:
        time.sleep(slot - now)


# One publishing cycle is twenty-five minutes: measured against the hub's trends.yml, which ran at
# 02:10, 02:37, 03:02, 03:27, 03:52 and 04:22 on 2026-12-27 - 25 to 27 minutes apart, never 20. The
# declaration said 20 and the file that lied was this one, not the cron (main, 2026-12-27 06:36: fix
# the number that lies, not the one that works). A single missed cycle is a quiet minute; two in a row
# is a stopped clock, so late_after stays 45.
# 2026-12-30 09:38: the declared cadence was 25 minutes and the publishing gate is
# trends-loop.yml MIN_AGE_MINUTES 45, so a normal pass is 50 to 55 minutes and late_after 50 was
# crossed by almost every healthy cycle. Measured on the runs: 01:36, 02:32, 03:27, 04:22 - 55, 55,
# 55 minutes. A number that says "late" when nothing is late teaches its reader to ignore it, and
# the first true one goes unanswered. 50 is the gate plus a pass; 75 is one full cycle of slack, so
# late now means a cycle was actually missed and not that we are inside the normal one.
FEED_CADENCE_MINUTES = 50
FEED_LATE_AFTER_MINUTES = 75


def feed_health(generated_at, sources_ok, sources_failed, topics):
    """The feed's own deadline and whether this pass was whole, for whoever reads it."""
    try:
        t = datetime.fromisoformat(str(generated_at).replace("Z", "+00:00"))
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        nxt = (t + timedelta(minutes=FEED_LATE_AFTER_MINUTES)).isoformat().replace("+00:00", "Z")
    except Exception:  # noqa: BLE001
        nxt = None
    # 26 Dec, #290 on the board: a gate that reports success after reading nothing is not clean, it
    # is unmeasured. page_exists read a field its producer never wrote and said zero for two days. So
    # every pass states what it expected, what it read, and what it verified, and a pass that was
    # handed nothing at all says so in a field a reader cannot miss.
    expected = int(sources_ok or 0) + int(sources_failed or 0)
    zero_input = expected == 0
    read = int(sources_ok or 0)
    n_topics = int(topics or 0)
    # 2026-12-29 22:35: "verified" here has been the count of TOPICS, and "expected" the count of
    # SOURCES, so verified/expected divided a topic by a source. On the 20:18Z pass that read 43 of
    # 150 = 29% and was taken as a share of inputs that failed verification, when 147 of 150 sources
    # had answered. A ratio of two different things is not a low number, it is not a number. The keys
    # stay (consumers read them) and each one now says what it counts, with the share that is real.
    inputs = {"expected": expected, "read": read, "verified": n_topics,
              "topics": n_topics,
              "verified_counts": "topics",
              "read_ratio": (round(float(read) / expected, 3) if expected else None),
              "topics_per_source": (round(float(n_topics) / read, 3) if read else None),
              "zero_input": zero_input,
              "note": ("verified counts topics, expected counts sources: verified/expected is not a "
                       "share of anything. read_ratio is the share of sources that answered this "
                       "pass; topics_per_source is how many topics each answered source produced.")}
    warning = None
    if zero_input:
        warning = ("no source was attempted this pass: the feed was not measured, and a payload with "
                   "no sources read is a failure to measure rather than a clean pass")
    return {"generated_at": generated_at,
            "cadence_minutes": FEED_CADENCE_MINUTES,
            "late_after_minutes": FEED_LATE_AFTER_MINUTES,
            "next_expected_by": nxt,
            "sources_ok": sources_ok, "sources_failed": sources_failed,
            "complete": bool(sources_ok) and not sources_failed,
            "inputs": inputs,
            "warning": warning,
            "topics": topics,
            "note": ("generated_at is when this payload was produced. cadence_minutes is the "
                     "publishing gate's own interval, not a hoped-for one; next_expected_by adds one "
                     "full cycle of slack to it, so past that moment a cycle was missed and a "
                     "consumer should treat the feed as late and say so. complete is false when any "
                     "source failed this pass, whatever the stamp says.")}


def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def today_utc():
    return datetime.now(timezone.utc)


def failure_kind(http_status=None, error=""):
    """What kind of failure this was, in a word.

    2026-12-31 (A-132): a failed source carried a free-text error and nothing else, so the reader of
    the payload could not tell a 403 from a dead host without reading every string. The site builder
    reads this file and classifies the gate's refusals; with no kind here it invented one. Five kinds,
    in the order they are checked: the status the server sent, then the shape of the error.
    """
    try:
        st = int(http_status) if http_status is not None else None
    except Exception:  # noqa: BLE001
        st = None
    if st in (401, 403):
        return "403"
    if st == 429:
        return "429"
    if st is not None and 500 <= st < 600:
        return "5xx"
    if st == 404:
        return "404"
    e = (error or "").lower()
    if "deadline" in e or "timeout" in e or "timed out" in e:
        return "timeout"
    if "name or service" in e or "nodename" in e or "getaddrinfo" in e or "dns" in e:
        return "dns"
    if "empty" in e or "no items" in e or "nothing" in e:
        return "empty"
    if "ssl" in e or "certificate" in e:
        return "tls"
    if st is not None:
        return str(st)
    return "other"


def _xml_root(text):
    """Parse an RSS/Atom document, tolerating a bare entity.

    2026-12-31 (A-132): almasryalyoum's feed carries a bare &nbsp; and ElementTree rejects the whole
    document with "undefined entity: line 137", so a working feed of 50 items was recorded as a parse
    failure every cycle and counted in the failures total. Only the five XML entities and numeric
    references are legal in XML; anything else is escaped rather than dropped, so the text survives
    and the document parses. Measured on the live feed: 0 items before, 50 after.
    """
    return ET.fromstring(re.sub(r"&(?!(amp|lt|gt|quot|apos|#\d+|#x[0-9a-fA-F]+);)", "&amp;",
                                text or "").encode("utf-8"))


class Log:
    """Every fetch is recorded here so the JSON can show what answered and what did not."""

    def __init__(self):
        self.sources = {}
        self.failures = []

    def ok(self, sid, name, endpoint, items, ms, http_status=200, note=None):
        rec = self.sources.setdefault(sid, {
            "id": sid, "name": name, "endpoint": endpoint, "status": "ok",
            "http_status": http_status, "items": 0, "fetched_at": now_iso(),
            "latency_ms": ms, "calls": 0, "notes": [],
        })
        rec["items"] = max(rec["items"], items)
        rec["calls"] += 1
        rec["latency_ms"] = ms
        rec["http_status"] = http_status
        rec["fetched_at"] = now_iso()
        if note:
            rec["notes"].append(note)
        return rec

    def fail(self, sid, name, endpoint, error, http_status=None, ms=0):
        rec = self.sources.setdefault(sid, {
            "id": sid, "name": name, "endpoint": endpoint, "status": "failed",
            "http_status": http_status, "items": 0, "fetched_at": now_iso(),
            "latency_ms": ms, "calls": 0, "notes": [],
        })
        rec["calls"] += 1
        rec["error"] = str(error)[:300]
        if http_status:
            rec["http_status"] = http_status
        if rec["items"] == 0:
            rec["status"] = "failed"
        kind = failure_kind(http_status, error)
        rec["failure_kind"] = kind
        # One line per failure, in the log, with the kind and the address: the run's own record of
        # what refused it, instead of a count that has to be reconstructed from the payload later.
        print("FAIL %s http=%s %s (%s)" % (kind, http_status if http_status is not None else "-",
                                           endpoint, str(error)[:120]))
        self.failures.append({"source": sid, "name": name, "endpoint": endpoint,
                              "error": str(error)[:300], "http_status": http_status,
                              "failure_kind": kind, "attempted_at": now_iso()})
        return rec


CACHE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".cache")
CACHE_TTL = int(os.environ.get("TREND_ENGINE_CACHE_TTL", "1800"))


PROCESS_START = time.time()
CACHE_HITS = []  # the age, in seconds, of every cache file this process served a request from
# Probe-cache reads this process served and had to go and fetch. Counted separately from CACHE_HITS,
# which counts HTTP responses: a pass that reuses the twenty-hour probe cache makes far fewer live
# calls, and the number in the published file is the evidence of that.
PROBE_CACHE = {"hits": 0, "misses": 0}


def _cache_path(url):
    return os.path.join(CACHE_DIR, hashlib.sha1(url.encode("utf-8")).hexdigest() + ".gz")


def _cache_get(url):
    if CACHE_TTL <= 0:
        return None
    p = _cache_path(url)
    try:
        age = time.time() - os.path.getmtime(p)
        if age > CACHE_TTL:
            return None
        CACHE_HITS.append(age)
        with gzip.open(p, "rb") as f:
            return json.loads(f.read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None


def _cache_put(url, status, raw):
    if CACHE_TTL <= 0:
        return
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        with gzip.open(_cache_path(url), "wb") as f:
            f.write(json.dumps({"status": status, "raw": raw.decode("utf-8", "replace")}).encode("utf-8"))
    except Exception:  # noqa: BLE001
        pass


# 2026-12-28 21:55: a host that stops answering costs the retry ladder on every call, and one stage
# makes enough calls to spend any ceiling inside a single row: the pass of 52368331294 died at 900
# wall seconds with 88 of CPU, blocked in suggest_probe, where 28 probes a row meet 3 attempts of a
# 25s timeout. A per-request timeout bounds one call; it says nothing about a thousand calls to a
# host that is not answering. Five consecutive network failures from one host now stop the calls to
# it for the rest of the pass. A host that answers once is reset - this counts a black hole, not a
# bad minute, and an HTTP status is an answer.
_HOST_STREAK = {}
HOST_BREAK_AFTER = 5


def _host_note(url, err):
    """Count a network failure; any HTTP status, even a 500, is the host answering."""
    host = urllib.parse.urlparse(url).netloc
    if err and not str(err).startswith("HTTP "):
        _HOST_STREAK[host] = _HOST_STREAK.get(host, 0) + 1
    else:
        _HOST_STREAK.pop(host, None)


def _host_open(url):
    """(is_open, consecutive_failures) for the host this url belongs to."""
    host = urllib.parse.urlparse(url).netloc
    n = _HOST_STREAK.get(host, 0)
    return (n >= HOST_BREAK_AFTER), n


def _get(url, timeout=25, retries=2, extra_headers=None):
    headers = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip",
               "Api-User-Agent": UA}
    if extra_headers:
        headers.update(extra_headers)
    hit = _cache_get(url)
    if hit is not None:
        return hit["status"], hit["raw"].encode("utf-8"), None
    is_open, streak = _host_open(url)
    if is_open:
        return None, b"", ("circuit open: %d consecutive network failures from %s"
                           % (streak, urllib.parse.urlparse(url).netloc))
    _throttle(url)
    _sem = _host_semaphore(urllib.parse.urlparse(url).netloc)
    if _sem is not None:
        _sem.acquire()
    try:
        status, raw, err = _fetch(url, timeout, retries, headers)
    finally:
        if _sem is not None:
            _sem.release()
    _host_note(url, err)
    return status, raw, err


def _fetch(url, timeout, retries, headers):
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                _cache_put(url, r.status, raw)
                return r.status, raw, None
        except urllib.error.HTTPError as e:
            body = b""
            try:
                body = e.read()[:400]
            except Exception:
                pass
            last = (e.code, body)
            if e.code == 429:
                HTTP_429["count"] = HTTP_429.get("count", 0) + 1
                _h = urllib.parse.urlparse(url).netloc
                HTTP_429.setdefault("by_host", {})[_h] = HTTP_429["by_host"].get(_h, 0) + 1
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                # A 429 from Wikipedia states how long to wait; obeying it beats a fixed backoff,
                # which either retries too early or waits longer than the server asked.
                wait = 1.5 * (attempt + 1)
                try:
                    ra = e.headers.get("Retry-After") if e.headers else None
                    if ra:
                        wait = min(max(float(str(ra).strip()), 0.5), 15.0)
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(wait)
                continue
            return e.code, body, "HTTP %s" % e.code
        except Exception as e:  # noqa: BLE001 - network errors are all reported the same way
            last = (None, str(e).encode())
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            return None, b"", "%s: %s" % (type(e).__name__, str(e)[:200])
    return (last[0] if last else None), (last[1] if last else b""), "exhausted retries"


def fetch_text(url, timeout=25, retries=2, extra_headers=None):
    status, raw, err = _get(url, timeout, retries, extra_headers)
    if raw and not err:
        for enc in ("utf-8", "cp1256", "latin-1"):
            try:
                return status, raw.decode(enc), None
            except UnicodeDecodeError:
                continue
        return status, raw.decode("utf-8", "replace"), None
    return status, (raw.decode("utf-8", "replace") if raw else ""), err or ("HTTP %s" % status)


def fetch_json(url, timeout=25, retries=2, extra_headers=None):
    status, text, err = fetch_text(url, timeout, retries, extra_headers)
    if err:
        return status, None, err
    try:
        return status, json.loads(text), None
    except Exception as e:  # noqa: BLE001
        return status, None, "bad json: %s" % str(e)[:120]


def strip_tags(s):
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = re.sub(r"&nbsp;", " ", s)
    s = re.sub(r"&amp;", "&", s)
    s = re.sub(r"&#39;|&apos;", "'", s)
    s = re.sub(r"&quot;", '"', s)
    s = re.sub(r"&lt;", "<", s)
    s = re.sub(r"&gt;", ">", s)
    return re.sub(r"\s+", " ", s).strip()


ARABIC = re.compile(r"[\u0600-\u06FF]")


def is_arabic(s):
    return bool(ARABIC.search(s or ""))


def norm_title(s):
    s = unicodedata.normalize("NFKC", (s or "")).lower().strip()
    s = re.sub(r"[\u064B-\u0652\u0640]", "", s)  # arabic diacritics + tatweel
    s = re.sub(r"[^\w\u0600-\u06FF ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def slug(s, n=60):
    s = norm_title(s).replace(" ", "-")
    s = re.sub(r"[^a-z0-9\u0600-\u06FF-]", "", s)
    return (s[:n].strip("-") or "item")


def log10_score(value, lo, hi):
    """Map a positive value on a log scale into 0..100, clamped. Transparent and monotonic."""
    import math
    if value is None or value <= 0:
        return 0.0
    v = math.log10(value)
    a, b = math.log10(max(lo, 1e-9)), math.log10(max(hi, 1e-9))
    return round(max(0.0, min(100.0, (v - a) / (b - a) * 100.0)), 1)


def linear_score(value, lo, hi):
    if value is None:
        return 0.0
    if hi == lo:
        return 0.0
    return round(max(0.0, min(100.0, (value - lo) / (hi - lo) * 100.0)), 1)

# ==================== markets.py ====================

MARKETS = {
    "US": {"name": "United States", "weight": 1.00, "rpm_index": 1.00},
    "GB": {"name": "United Kingdom", "weight": 0.55, "rpm_index": 0.85},
    "CA": {"name": "Canada", "weight": 0.35, "rpm_index": 0.75},
    "AU": {"name": "Australia", "weight": 0.30, "rpm_index": 0.80},
    "DE": {"name": "Germany", "weight": 0.60, "rpm_index": 0.80},
    "FR": {"name": "France", "weight": 0.45, "rpm_index": 0.60},
    "ES": {"name": "Spain", "weight": 0.30, "rpm_index": 0.35},
    "IT": {"name": "Italy", "weight": 0.30, "rpm_index": 0.40},
    "BR": {"name": "Brazil", "weight": 0.50, "rpm_index": 0.12},
    "MX": {"name": "Mexico", "weight": 0.35, "rpm_index": 0.12},
    "IN": {"name": "India", "weight": 0.90, "rpm_index": 0.10},
    "PK": {"name": "Pakistan", "weight": 0.35, "rpm_index": 0.05},
    "ID": {"name": "Indonesia", "weight": 0.60, "rpm_index": 0.05},
    "NG": {"name": "Nigeria", "weight": 0.40, "rpm_index": 0.05},
    "TR": {"name": "Turkey", "weight": 0.40, "rpm_index": 0.10},
    "EG": {"name": "Egypt", "weight": 0.35, "rpm_index": 0.12},
    "SA": {"name": "Saudi Arabia", "weight": 0.25, "rpm_index": 0.50},
    "AE": {"name": "UAE", "weight": 0.20, "rpm_index": 0.90},
    "JP": {"name": "Japan", "weight": 0.40, "rpm_index": 0.50},
    "KR": {"name": "South Korea", "weight": 0.25, "rpm_index": 0.35},
}

MARKET_BASIS = ("market weight and rpm index are assumptions from public display-ad averages (US = 1.00), "
                "not measured for this topic; a topic with no measured audience scores null on reach")

# ==================== taxonomy.py ====================

# field -> keywords (en + ar), owned property (repo/blog), the angle we do not have yet
FIELDS = {
    "ai": {
        "en": ["ai ", " ai", "artificial intelligence", "chatgpt", "openai", "gemini", "llm", "claude",
               # Companies, not words. An entity name is matched as a name: it is not a word to be
               # widened later, and «xai» is here because "ai" can no longer match inside it.
               "xai", "anthropic", "deepmind", "mistral", "cohere", "perplexity", "hugging face",
               "grok", "deepseek", "copilot", "machine learning", "robot", "agent", "nvidia", "gpu",
               "model", "midjourney", "sora", "anthropic", "deepmind", "chatbot", "prompt"],
        "ar": ["ذكاء اصطناعي", "ذكاء الاصطناعي", "شات جي بي تي", "تشات", "روبوت", "نموذج لغوي",
               "جيميناي", "كوبايلوت", "ديب سيك", "ميدجورني"],
        "owned": "thikaa", "angle_gap": "hands-on: what it does in Arabic, with a worked example",
    },
    "animals": {
        # main's decision, 27 Dec 21:00: the animal blog had a property, a keyword list and a feed,
        # and still received nothing, because no field in this table was "animals" - every animal
        # story was classified science and competed for science's three quota seats against all of
        # science news. A field the estate publishes needs to exist here or the quota cannot reserve
        # a seat for it. Words chosen for one meaning: "فيل" is not here because it sits inside
        # "فيلم", and "دب" because it sits inside "دبابة" and "أدب".
        "en": ["animal", "animals", "wildlife", "species", "whale", "shark", "bird", "insect",
               "reptile", "mammal", "predator", "extinction", "conservation", "habitat", "migration",
               "coral", "ecosystem", "primate", "elephant", "giraffe", "lion", "tiger", "panda",
               "penguin", "octopus", "frog", "snake", "spider", "biodiversity", "wild",
               "gorilla", "chimpanzee", "baboon", "monkey", "eagle", "hawk", "owl", "parrot",
               "fish", "salmon", "turtle", "lizard", "crocodile", "bee", "ant", "butterfly",
               "bat", "wolf", "fox", "bear", "deer", "horse", "camel", "goat", "sheep", "cow"],
        "ar": ["حيوان", "حيوانات", "كائنات", "أسماك", "الحيتان", "قرش", "طيور", "زواحف", "حشرات",
               "ثدييات", "برمائيات", "مفترس", "انقراض", "محمية", "هجرة", "مرجان", "شعاب مرجانية",
               "نظام بيئي", "غابة", "محيط", "أنواع مهددة", "توازن بيئي",
               "غوريلا", "شمبانزي", "قرد", "نسر", "بومة", "ببغاء", "سمكة", "سلمون", "سلحفاة",
               "سحلية", "تمساح", "نحلة", "نمل", "فراشة", "خفاش", "ذئب", "ثعلب", "غزال", "جمل",
               "ماعز", "خروف", "بقرة"],
        "owned": "arabic-animal-world-ar",
        "angle_gap": "one animal, one behaviour, and the fact that shows it",
    },
    "science": {
        "en": ["study", "research", "scientist", "nasa", "space", "planet", "mars", "moon", "physics",
               "chemistry", "biology", "dna", "gene", "quantum", "telescope", "asteroid", "climate",
               "astronomy", "medicine", "experiment", "researchers", "space agency", "vaccine",
               "cell", "energy",
               "species", "fossil", "discovery", "experiment", "nobel"],
        "ar": ["دراسة", "بحث علمي", "علماء", "ناسا", "الفضاء", "المريخ", "القمر", "فيزياء", "كيمياء",
               "أحياء", "جين", "كم", "تلسكوب", "مناخ", "حفرية", "اكتشاف",
               # the words a science story is told with, named by the owner on 2026-12-11 after the
               # science channel went 27 hours without a suggestion
               "فلك", "طب", "تجارب", "باحثين", "وكالة الفضاء", "لقاح", "خلية", "طاقة"],
        "owned": "ulum-basita-science", "angle_gap": "the mechanism explained step by step with a diagram",
    },
    "space": {
        "en": ["spacex", "rocket", "satellite", "astronaut", "galaxy", "black hole", "orbit", "iss",
               "milky way", "supernova", "comet", "exoplanet"],
        "ar": ["سبيس إكس", "صاروخ", "قمر صناعي", "رائد فضاء", "مجرة", "ثقب أسود", "مدار", "مذنب"],
        "owned": "star-stories", "angle_gap": "the story of the object, told as narrative",
    },
    "health": {
        "en": ["health", "doctor", "hospital", "disease", "virus", "vaccine", "cancer", "diabetes",
               "obesity", "glp-1", "ozempic", "diet", "sleep", "mental health", "anxiety", "depression",
               "flu", "measles", "outbreak", "who ", "fda", "medicine", "drug", "surgery", "pregnancy",
               "baby", "autism", "adhd", "blood", "heart"],
        "ar": ["صحة", "طبيب", "أطباء", "مستشفى", "مستشفيات", "عيادة", "عيادات", "مرض", "أمراض",
               "فيروس", "لقاح", "لقاحات", "عدوى", "جراحة", "كوليرا", "سرطان", "سكري", "سمنة", "حمية",
               "نوم", "صحة نفسية", "قلق", "اكتئاب", "إنفلونزا", "وباء", "دواء", "عملية جراحية", "الحمل",
               "قلب", "ضغط الدم"],
        "owned": "sharh-bebasata", "angle_gap": "the numbers that decide it, and when to see a doctor",
    },
    "money": {
        "en": ["stock", "market", "bitcoin", "crypto", "ethereum", "price", "inflation", "gold", "dollar",
               "euro", "interest rate", "fed ", "bank", "loan", "salary", "tax", "invest", "earnings",
               "ipo", "recession", "tariff", "oil price", "economy", "gdp", "budget"],
        "ar": ["سهم", "بورصة", "بيتكوين", "عملة رقمية", "ذهب", "دولار", "يورو", "فائدة", "بنك", "قرض",
               "راتب", "ضرائب", "استثمار", "تضخم", "اقتصاد", "نفط", "ميزانية", "البيانات المالية", "الإفصاح", "أرباح", "إيرادات", "المالية"],
        "owned": None, "new_site": "money-ar", "angle_gap": "a calculator or table that answers one money question",
    },
    "business": {
        "en": ["company", "startup", "ceo", "merger", "acquisition", "layoff", "hiring", "revenue",
               "profit", "brand", "launch", "funding", "valuation", "supply chain", "factory", "trade",
               "retail", "amazon", "tesla", "apple inc", "google"],
        "ar": ["شركة", "شركات", "ستارت أب", "رئيس تنفيذي", "اندماج", "استحواذ", "تسريح", "أرباح",
               "إيرادات", "تمويل", "علامة تجارية", "مصنع", "تجارة", "تجزئة"],
        "owned": "brands", "angle_gap": "what the business move means for a reader in the Gulf or Egypt",
    },
    "sport": {
        "en": ["match", "vs", "league", "cup", "goal", "football", "soccer", "barcelona", "real madrid",
               "liverpool", "arsenal", "chelsea", "messi", "ronaldo", "salah", "nba", "nfl", "f1",
               "olympic", "world cup", "afcon", "tennis", "boxing", "ufc", "coach", "transfer"],
        "ar": ["مباراة", "الدوري", "كأس", "هدف", "كرة القدم", "برشلونة", "ريال مدريد", "ناد", "لاعب", "لاعبين", "فريق", "منتخب", "مدرب", "ملعب", "مهاجم", "حارس", "انتقال اللاعب", "ليفربول",
               "الأهلي", "الزمالك", "منتخب", "صلاح", "ميسي", "رونالدو", "أولمبياد", "مدرب", "انتقال",
               # 2026-12-23: the clubs and competitions a headline names without ever saying "match".
               # «صراع الأرقام.. إنتر يطارد عرش يوفنتوس» was filed history because "تاريخ" was the only
               # word in it that any field knew.
               "إنتر", "يوفنتوس", "مانشستر", "لاوتارو", "السوبر الإيطالي", "دوري أبطال", "بايرن",
               "باريس سان جيرمان", "تشيلسي", "توتنهام", "أرسنال", "دورتموند", "ميлан", "روما", "نابولي",
               "الدوري الإنجليزي", "الدوري الإسباني", "الدوري المصري", "هاتريك", "ركلات الترجيح",
               "الملاعب", "الانتقالات"],
        # ٢/١ ٠٩:٣٧ (main): الرياضة تروح `akhbar`. القرار مش «نفتح موقع رياضي»، القرار إن موقع
        # الأخبار عنده ٢.٥٪ غير-أخبار والمنافس عنده ٢٣٪ — والرياضة على `akhbar` بتصلّح الرقم ده
        # مباشرة. `new_site` بيفضل مكتوب: هو بيقول إيه اللي ممكن يحصل بعدين لو الرياضة أثبتت طلب.
        "owned": "akhbar", "new_site": "sport-ar", "angle_gap": "the tactical or number-based read, not the recap",
    },
    "entertainment": {
        "en": ["movie", "film", "series", "netflix", "trailer", "actor", "actress", "album", "song",
               "singer", "concert", "grammy", "oscar", "box office", "season", "episode", "celebrity",
               "tiktok", "youtube", "spotify", "podcast", "anime", "drama", "game", "playstation", "xbox"],
        "ar": ["فيلم", "مسلسل", "نتفليكس", "أغنية", "ألبوم", "مطرب", "مغني", "حفل", "جائزة", "موسم",
               "حلقة", "مشاهير", "تيك توك", "يوتيوب", "بودكاست", "أنمي", "لعبة", "مسرح"],
        "owned": "oneworld-explained", "angle_gap": "why it works, scene by scene, not a review score",
    },
    "kids": {
        "en": ["kids", "children", "toddler", "baby", "parenting", "school", "toy", "cartoon", "puzzle",
               "story for kids", "nursery", "breastfeeding", "diaper", "kindergarten", "teen"],
        "ar": ["أطفال", "طفل", "رضيع", "تربية", "مدرسة", "مدارس", "طلاب", "تلاميذ", "لعبة أطفال",
               "ألعاب", "كرتون", "حكاية", "حكايات", "قصص", "حضانة", "روضة", "مراهق", "مراهقين",
               "تربوي", "طفولة", "رضّع", "أمهات", "آباء"],
        "owned": "little-hearts-world", "angle_gap": "a five-minute activity a parent can do today",
    },
    "home": {
        "en": ["home", "house", "kitchen", "cleaning", "laundry", "mold", "radon", "pest", "cockroach",
               "furniture", "renovation", "garden", "plant", "air conditioner", "heater", "electricity bill",
               "water bill", "dishwasher", "washing machine", "fridge"],
        "ar": ["المنزل", "البيت", "المطبخ", "تنظيف", "غسيل", "عفن", "رادون", "حشرات", "صراصير", "أثاث",
               "تجديد", "حديقة", "نبات", "تكييف", "سخان", "فاتورة", "كهرباء", "مياه", "غسالة", "تلاجة"],
        "owned": "sharh-bebasata", "angle_gap": "the step list with the number that proves it worked",
    },
    "cars": {
        "en": ["car", "vehicle", "ev ", "electric car", "tesla", "toyota", "bmw", "mercedes", "hyundai",
               "engine", "fuel", "petrol", "diesel", "tire", "traffic", "licence", "recall", "autonomous"],
        "ar": ["سيارة", "سيارات", "كهربائية", "تيسلا", "تويوتا", "محرك", "بنزين", "سولار", "إطارات",
               "مرور", "رخصة", "استدعاء"],
        "owned": None, "new_site": "cars-ar", "angle_gap": "running cost per year, in local currency",
    },
    "travel": {
        "en": ["travel", "flight", "airline", "airport", "hotel", "visa", "passport", "tourism", "tourist",
               "resort", "beach", "trip", "booking", "umrah", "hajj", "holiday", "destination"],
        "ar": ["سفر", "طيران", "مطار", "فندق", "تأشيرة", "جواز", "سياحة", "سائح", "منتجع", "شاطئ",
               "رحلة", "حجز", "عمرة", "حج", "إجازة"],
        "owned": None, "new_site": "travel-ar", "angle_gap": "what it costs now, with the dates and the visa rule",
    },
    "food": {
        "en": ["recipe", "food", "restaurant", "cook", "bake", "coffee", "tea", "sugar", "salt", "meat",
               "chicken", "bread", "chocolate", "ramadan", "iftar", "suhoor"],
        "ar": ["وصفة", "طعام", "مطعم", "طبخ", "خبز", "قهوة", "شاي", "سكر", "ملح", "لحمة", "فراخ",
               "عيش", "شوكولاتة", "رمضان", "إفطار", "سحور"],
        "owned": "sharh-bebasata", "angle_gap": "the recipe with the reason each step matters",
    },
    # Three fields the map needed and the vocabulary did not have, added on the owner's decision of
    # 2026-12-11. The alternative was to file each new channel under a field that is not its subject
    # (load-logic under home+science, the deep-sea channel under science), and a field that is not the
    # subject is how a row gets routed to a property that cannot carry it. The vocabulary widens.
    "engineering": {
        "en": ["engineering", "structural", "structure", "load", "load path", "beam", "concrete",
               "foundation", "bridge", "truss", "column", "span", "soil", "retaining wall",
               "tension", "compression"],
        "ar": ["هندسة", "إنشائي", "أحمال", "كمرة", "خرسانة", "أساسات", "كوبري", "أعمدة", "شد",
               "ضغط", "جسر", "تربة"],
        "owned": "architecture-engineer",
        "angle_gap": "how the structure carries the load, worked through one case",
    },
    "geography": {
        "en": ["geography", "map", "border", "boundary", "territory", "coordinates", "atlas",
               "cartograph", "strait", "delta", "watershed"],
        "ar": ["جغرافيا", "خريطة", "خرايط", "حدود", "إحداثيات", "أطلس", "مضيق", "دلتا", "مجرى"],
        "owned": "map-evidence-files",
        "angle_gap": "what the map itself shows, read as evidence",
    },
    "nature": {
        "en": ["nature", "wildlife", "ocean", "deep sea", "coral", "marine", "habitat", "species",
               "ecosystem", "river", "water", "rain", "forest"],
        "ar": ["طبيعة", "أعماق", "محيط", "بحر", "شعاب", "مياه", "موائل", "نظام بيئي", "غابة",
               "أنهار", "مطر"],
        "owned": "arabic-animal-world-ar",
        "angle_gap": "one creature or one place, with what was actually observed",
    },
    "history": {
        # 2026-12-23: "war"/"حرب" came out of history. A war story is politics, and with the word here
        # every conflict story was filed as history: on the 20:54Z feed history held a war, a football
        # match, a religious authority and a governor's event, and sport read zero.
        "en": ["history", "ancient", "empire", "civilization", "pharaoh", "roman", "ottoman",
               "archaeolog", "museum", "artifact", "tomb", "excavat", "century", "medieval"],
        "ar": ["تاريخ", "قديم", "إمبراطورية", "حضارة", "فرعون", "رومان", "عثماني", "آثار",
               "متحف", "مقبرة", "تنقيب", "قرن", "العصور الوسطى",
               # the words a history piece is told with: «مسلة حمورابي تباع في مزاد» was filed general
               # and left the history channel with no row at all
               "مسلة", "مسلات", "مخطوطة", "نقش", "رقيم", "أثري", "آشور", "بابل", "سومر", "حمورابي"],
        "owned": "history-civilizations", "angle_gap": "the artefact's own story, with the date chain",
    },
    "mystery": {
        "en": ["mystery", "unexplained", "conspiracy", "haunted", "alien", "ufo", "disappear", "riddle",
               "puzzle", "enigma", "cipher", "lost"],
        "ar": ["لغز", "غامض", "مؤامرة", "أشباح", "فضائي", "اختفاء", "أحجية", "شفرة", "مفقود"],
        "owned": "mystery-puzzles", "angle_gap": "the evidence list, and the explanation that survives it",
    },
    "education": {
        "en": ["school", "university", "exam", "student", "teacher", "curriculum", "thanaweya",
               "scholarship", "admission", "tuition", "course", "learn english"],
        "ar": ["مدرسة", "جامعة", "امتحان", "طالب", "معلم", "منهج", "ثانوية", "منحة", "قبول", "مصروفات",
               "كورس", "تعلم الإنجليزية"],
        "owned": "english-bel-arabiyy", "angle_gap": "the study plan with the hours it needs",
    },
    "politics": {
        "en": ["election", "president", "minister", "parliament", "government", "war", "ceasefire",
               "sanction", "protest", "treaty", "summit", "vote", "policy", "law"],
    "ar": ["انتخابات", "رئيس", "وزير", "برلمان", "حكومة", "حرب", "هدنة", "عقوبات", "احتجاج",
               "معاهدة", "قمة", "تصويت", "قانون", "سياسة", "سياسي", "النواب", "اليونيسف", "يونيسف",
               "الأمم المتحدة", "حقوق الإنسان", "المجلس القومي", "الحكومة", "مجلس الوزراء",
               "غزة", "قطاع غزة", "الضفة", "السودان", "لبنان", "سوريا", "اليمن",
               # 2026-12-23: local government. A governor opening a kindergarten is not history and not
               # a home-repair story; it is the same local-governance family the political rule excludes.
               "محافظ", "المحافظة", "مديرية", "الوحدة المحلية", "مجلس المدينة"],
        "owned": None, "angle_gap": "what changes for a household, not the statement",
        "excluded_from_channels": True,
    },
    "tech": {
        "en": ["iphone", "android", "samsung", "google pixel", "app", "software", "update", "hack",
               "chat gpt", "chatgpt", "gitex",
               "cyber", "security breach", "chip", "semiconductor", "5g", "wifi", "browser", "windows",
               "linux", "open source", "github"],
        "ar": ["آيفون", "أندرويد", "سامسونج", "تطبيق", "تحديث", "اختراق", "أمن سيبراني", "شريحة",
               "إنترنت", "متصفح", "ويندوز", "لينكس", "مفتوح المصدر"],
        "owned": "adawatik", "angle_gap": "the setting or the tool that fixes it, with a screenshot",
    },
    "weather": {
        "en": ["storm", "hurricane", "flood", "earthquake", "heatwave", "wildfire", "snow", "rain",
               "cyclone", "tsunami", "volcano", "drought", "weather warning"],
        "ar": ["عاصفة", "إعصار", "فيضان", "زلزال", "موجة حرارة", "حرائق", "ثلوج", "مطر", "تسونامي",
               "بركان", "جفاف", "تحذير جوي"],
        "owned": "oneworld-explained", "angle_gap": "what to do in the next 48 hours, by city",
    },
    "religion": {
        "en": ["ramadan", "eid", "hajj", "umrah", "mosque", "quran", "prayer", "fatwa", "islamic",
               "christmas", "church", "pilgrim"],
        "ar": ["رمضان", "عيد", "حج", "عمرة", "مسجد", "قرآن", "صلاة", "فتوى", "إسلامي", "كنيسة", "ميلاد",
               # 2026-12-23: an institutional religious story carries the body, not the word "religion"
               "الأزهر", "وكيل الأزهر", "شيخ الأزهر", "المشيخة", "دار الإفتاء", "مفتي", "الكنيسة", "البابا"],
        "owned": "ghumood-wa-alghaz", "angle_gap": "the practice explained with its source",
    },
}

# Fields the product line reads an audience for, before any property carries them. Kept out of
# FIELDS on purpose: a field in FIELDS takes part in topic classification and in the channel pick, so
# adding one there would move topics between properties. These are measured, not routed. One seed each:
# Google returns ten completions for a single seed, which is the whole suggestion surface for the word.
# The interest axis is measured on the plain word (هدية, مطبخ, بشرة...) because that is the article the
# hand-built map recorded: its seed labels named the product word while the pageview it stored was the
# plain one, so the label and the number disagreed. Here they agree.
PRODUCT_FIELDS = {
    "gifts": {"field_ar": "هدايا", "ar": ["هدايا"], "owned": None, "interest_seed": "هدية",
             "added_at": "2026-12-09T21:24:37Z"},
    "prayer": {"field_ar": "صلاة", "ar": ["سجادة صلاة"], "owned": None, "interest_seed": "صلاة",
             "interest_article": "صلاة",
             "added_at": "2026-12-09T21:24:41Z"},
    "kitchen": {"field_ar": "مطبخ", "ar": ["أدوات مطبخ"], "owned": None, "interest_seed": "مطبخ",
             "added_at": "2026-12-09T21:24:33Z"},
    "clothing": {"field_ar": "ملابس", "ar": ["ملابس"], "owned": None, "interest_seed": "ملابس",
             "added_at": "2026-12-09T21:24:48Z"},
    "stationery": {"field_ar": "ورقيات", "ar": ["قرطاسية"], "owned": None, "interest_seed": "قرطاسية",
             "added_at": "2026-12-09T21:24:52Z"},
    "care": {"field_ar": "عناية", "ar": ["عناية بالبشرة"], "owned": None, "interest_seed": "بشرة",
             "added_at": "2026-12-09T21:24:56Z"},
    "accessories": {"field_ar": "إكسسوار", "ar": ["إكسسوارات"], "owned": None, "interest_seed": "حلي",
             "added_at": "2026-12-09T21:24:45Z"},
}
PRODUCT_FIELD_ADDED_BY = "audience engine (product fields)"
PRODUCT_FIELD_BASIS = ("no property in our estate covers this field yet; it is a product/marketplace "
                       "field, not a blog field")
PRODUCT_FIELD_ADDED_AT = '2026-12-09T21:25:09Z'
PRODUCT_FIELD_ADDED = ['kitchen', 'gifts', 'prayer', 'accessories', 'clothing', 'stationery', 'care']
PRODUCT_FIELD_NOTE_AR = "7 حقول منتجات اتضافت (مطبخ، هدايا، صلاة، إكسسوار، ملابس، ورقيات، عناية) عشان 13 منتج في products.json كانوا من غير حقل. كل رقم فيهم مقروء من نفس نقاط النهاية اللي الحقول الـ12 بتستخدمها، ومفيش حقل منهم ليه property في الاستيت (منتج/سوق مش بلوج)."
# The shape every row of fields[] has, in Arabic, because the product engine reads this file by key.
FIELD_SHAPE_DOC = json.loads(r'''{
 "note_ar": "شكل كل صف في fields[] — نفس الشكل للحقول الـ12 القديمة والـ7 الجديدة، من غير أي فرق.",
 "keys": {
  "field": "معرّف إنجليزي قصير للحقل",
  "field_ar": "اسم الحقل بالعربي (زودته للحقول الجديدة عشان محرك المنتجات يطابقه بالعربي)",
  "seed_ar": "كلمة البذرة اللي قرينا بيها الاقتراحات",
  "platforms[]": "{platform, property, url, language, format, basis} — كل property عندنا بتغطي الحقل؛ [] لو مفيش",
  "best_platform": "أكتر منصة عندنا بتغطي الحقل، أو null",
  "best_platform_basis": "سبب اختيار best_platform (عدد الخصائص في الاستيت، مش تفضيل مقاس)",
  "audiences[]": "{locale, language, language_name, country, who, queries_seen, demand{type,value,locale,endpoint,fetched_at,note}}",
  "audiences_count": "عدد صفوف الجمهور",
  "keywords{locale:[{query,seed,endpoint,fetched_at}]}": "الاقتراحات اللي جوجل رجعها",
  "languages[]": "لغات الجمهور",
  "interest": "{measure, seed, article, views_7d, views_prev_7d, change_pct, endpoint, fetched_at, error} — مشاهدة صفحة الموسوعة العربية 14 يوم مقسومة نصين",
  "direction": "up / down / flat من تغير المشاهدات (عتبة 10%)",
  "competition": "{news_results_for_top_query, news_results_cap, probes[], note} — نتايج الأخبار اللي بتجاوب على أشهر كلمة",
  "opportunity": "null للحقل كله (الحقل واسع أوي لرقم واحد)",
  "opportunity_note": "سبب إن opportunity فاضي",
  "unavailable[]": "{what, reason} — أي قراءة فشلت، عشان يبان الفراغ مش صفر"
 },
 "example_query_path": "fields[] -> keywords['ar-EG'][0].query"
}''')


def _field_def(field):
    """A field definition, whether it is a routed field or a product field measured for the map."""
    return FIELDS.get(field) or PRODUCT_FIELDS.get(field) or {}

# The estate as it exists today: what each property is for, so fit is a real lookup, not a guess.
PROPERTIES = {
    "sharh-bebasata": {"ar": "شرح ببساطة", "url": "https://sharh-bebasata.blogspot.com",
                       "fields": ["home", "health", "food", "money"], "lang": "ar",
                       "identity": "practical Arabic how-to with steps, numbers and a source"},
    "ulum-basita-science": {"ar": "علوم بسيطة", "url": "https://ulum-basita-science.blogspot.com",
                            "fields": ["science", "space"], "lang": "ar", "identity": "science explainers"},
    "simple-science-explained": {"ar": "لماذا؟", "url": "https://simple-science-explained.blogspot.com/",
                                 "fields": ["science"], "lang": "ar",
                                 "identity": "one everyday question answered with a why"},
    "star-stories": {"ar": "حكايات النجوم", "url": "https://hekayat-alnojoom.blogspot.com",
                     "fields": ["space", "kids"], "lang": "ar", "identity": "space told as story"},
    "history-civilizations": {"ar": "تاريخ وحضارات", "url": "https://tarikh-hadarat.blogspot.com",
                              "fields": ["history"], "lang": "ar", "identity": "history with dates and sources"},
    "arabic-animal-world": {"ar": "عالم الحيوان", "url": "https://arabic-animal-world-ar.blogspot.com",
                            "fields": ["kids", "science"], "lang": "ar", "identity": "animal behaviour"},
    "little-hearts-world": {"ar": "عالم القلوب الصغيرة", "url": "https://little-hearts-world-tv.blogspot.com",
                            "fields": ["kids"], "lang": "ar", "identity": "kids stories and activities"},
    "english-bel-arabiyy": {"ar": "إنجليزي بالعربي", "url": "https://english-bel-arabiyy.blogspot.com",
                            "fields": ["education"], "lang": "ar", "identity": "English for Arabic speakers"},
    "architecture-engineer": {"ar": "معماري ومهندس", "url": "https://architecture-engineer.blogspot.com",
                              "fields": ["home", "business"], "lang": "ar", "identity": "architecture and build"},
    "mystery-puzzles": {"ar": "ألغاز وغموض", "url": "https://ghumood-wa-alghaz.blogspot.com",
                        "fields": ["mystery"], "lang": "ar", "identity": "mysteries and puzzles"},
    "mostaqbal-alalam": {"ar": "مستقبل العالم", "url": "https://mostaqbal-alalam.blogspot.com",
                         "fields": ["politics", "business"], "lang": "ar", "identity": "the world ahead"},
    "oneworld-explained": {"ar": "عالم واحد", "url": "https://oneworldbyai.wordpress.com",
                           "fields": ["entertainment", "weather", "science"], "lang": "ar",
                           "identity": "one world explained"},
    "thikaa": {"ar": "ذكاء", "url": "https://github.com/msalah3003-blip/thikaa",
               "fields": ["ai"], "lang": "ar", "identity": "Arabic AI tools guide"},
    "adawatik": {"ar": "أدواتك", "url": "https://github.com/msalah3003-blip/adawatik",
                 "fields": ["tech"], "lang": "ar", "identity": "Arabic calculators and converters"},
    "brands": {"ar": "براندات", "url": "https://github.com/msalah3003-blip/brands",
               "fields": ["business"], "lang": "ar", "identity": "brand stories"},
}

# Fields with no property today. These are the new-site candidates.
def new_site_candidates():
    out = {}
    for f, d in FIELDS.items():
        if not d.get("owned"):
            out[f] = d.get("new_site", f + "-ar")
    return out

# ==================== matcher.py ====================
import json
import os
import re
import unicodedata

_AR_MAP = {"\u0623": "\u0627", "\u0625": "\u0627", "\u0622": "\u0627", "\u0671": "\u0627",
           "\u0649": "\u064a", "\u0629": "\u0647"}
_DIACRITICS = re.compile(r"[\u064b-\u0652\u0670\u0640]")


def norm(text):
    """Arabic alef/ya/ta-marbuta unified, diacritics and tatweel stripped, Latin lowercased."""
    s = unicodedata.normalize("NFKC", text or "").lower()
    s = _DIACRITICS.sub("", s)
    s = "".join(_AR_MAP.get(ch, ch) for ch in s)
    s = re.sub(r"[^\w\u0600-\u06ff ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_index(path="data/properties.json"):
    try:
        with open(path) as f:
            data = json.load(f)
    except Exception:  # noqa: BLE001
        return None, None
    rows = data.get("properties") if isinstance(data, dict) else data
    rule = data.get("matching_rule") if isinstance(data, dict) else None
    no_fit = data.get("no_fit") if isinstance(data, dict) else None
    return rows or [], {"matching_rule": rule, "no_fit": no_fit,
                        "generated": (data or {}).get("generated") if isinstance(data, dict) else None}


def _term_score(term):
    words = [w for w in norm(term).split() if w]
    if not words:
        return 0.0
    return len(words) + min(len(words) / 2.0, 2.0)


def _has(q, words):
    """Whole-word or whole-phrase hit on already-normalised text."""
    return any(w and (" " + norm(w) + " ") in q for w in words)


SPORT_CLUB = ("الأهلي", "الزمالك", "بيراميدز", "الإسماعيلي", "المصري البورسعيدي", "إنبي",
              "سموحة", "طلائع الجيش", "فيوتشر", "الجونة", "حرس الحدود", "الاتحاد السكندري",
              "ريال مدريد", "برشلونة", "ليفربول", "مانشستر", "تشيلسي", "يوفنتوس", "بايرن")
SPORT_WORD = ("مباراة", "المباراة", "مباريات", "الدوري", "كأس", "المنتخب", "الفيفا", "فيفا",
              "كرة القدم", "لاعب", "لاعبين", "اللاعبين", "تشكيل", "المدير الفني", "المدير الرياضي",
              "هداف", "تعادل", "الانتقالات", "ملعب", "التحكيم", "الاهداف", "هدف في الدقيقة",
              "ديربي", "الاهلي والزمالك")
SPORT_EN = ("match", "matches", "fixture", "fixtures", "league", "cup", "squad", "coach",
            "striker", "kick off", "premier league", "world cup", "transfer window", "vs",
            "versus", "derby", "goalkeeper")

# Religious institutions. An institution word plus a study or enrolment word means the story is
# about who is enrolled where, not about anything this estate publishes.
RELIGION = ("الازهر", "ازهريه", "أزهرية", "شيخ الازهر", "العلوم الشرعيه", "العلوم الشرعية", "كليه الشريعه",
            "كلية الشريعة", "دار الافتاء", "دار الإفتاء", "الشريعه الاسلاميه", "معهد الازهر",
            "الاوقاف", "الاوقاف المصريه", "الجامع الازهر")
STUDY = ("يدرس", "يدرسون", "تدرس", "يدرسن", "طالب", "طلاب", "طالبه", "التحق", "التحقوا",
         "درس", "دروس", "دراسه", "دراسة", "تخرج", "جامعه", "جامعة", "كليه", "كلية", "مفتي",
         "مفتى", "ابتدائي", "ابتدائى", "الابتدائي", "الابتدائى", "اعدادي", "إعدادي",
         "الاعدادي", "الإعدادي", "ثانوي", "ثانوى", "الثانوي", "الثانوى", "مساجد", "المساجد",
         "منهج", "المنهج", "الازهر الشريف", "معهد", "المعهد", "شرعي", "شرعيه", "الشرعيه")


def veto(topic, title_ar=None, field=None):
    """Reason this topic belongs to no property on the estate, or None."""
    q = " " + norm(" ".join([topic or "", title_ar or ""])) + " "
    if not q.strip():
        return None
    # ٢/١ ٠٩:٣٨ (main): صف متصنّف رياضة **بيعدّي**. الفلتر ده مكانه في تصنيف المجال، مش في بوابة
    # الرياضة: صف اتقال إنه رياضة وبعدين اتقفل لأنه رياضي — ده تناقض، وبيمنع بالظبط المحتوى اللي
    # الديسك اتعمل عشانه («الأهلي يهزم الزمالك في مباراة الدوري» كان بيتقفل). الفروع التلاتة
    # اللي تحت بتفضل شغالة للصفوف اللي **مش** متصنّفة رياضة: كلمة رياضية في خبر غير رياضي ماتشيلوش
    # على موقع مالوش علاقة.
    if norm(field or "") == "sport":
        return None
    if re.search(r"\b(vs|v|versus)\b", q) or _has(q, SPORT_EN):
        return "excluded: sport fixture or club news, no property covers it"
    if _has(q, SPORT_CLUB) and (_has(q, SPORT_WORD) or _has(q, ("المدرب", "مدرب"))):
        return "excluded: sport club news, no property covers it"
    if _has(q, SPORT_WORD) and _has(q, ("الدوري", "كاس", "كأس")):
        return "excluded: sport competition news, no property covers it"
    if _has(q, RELIGION) and _has(q, STUDY):
        return "excluded: religious-institution enrolment or staffing notice, no property covers it"
    return None

# ==================== niches.py ====================
import re
from functools import lru_cache




# The engine's own bilingual vocabulary for each blog's subject, built from the subject line the
# sites index gives for that blog. The index's match_terms are few and one-language, and the subject
# lines are written in English even for the Arabic blogs, so seed matching alone cannot tell whether
# an Arabic science story belongs on the science blog. Terms here are the engine's reading of each
# subject, not the sites line's words: a fit from this lexicon is recorded as "engine_lexicon", and a
# fit from the index's own match_terms is recorded as "index_seed_terms".
SCIENCE = ["science", "physics", "space", "nasa", "rocket", "asteroid", "comet", "solar system", "black hole", "chemistry", "gravity", "electricity", "volcano", "earthquake",
           "climate", "ocean", "molecule", "atom", "light", "sound", "heat", "magnet", "vaccine",
           "علم", "فيزياء", "كيمياء", "جاذبية", "كهرباء", "بركان", "زلزال", "مناخ", "محيط",
           "ذرة", "ضوء", "صوت", "حرارة", "مغناطيس", "لقاح", "تجربة علمية", "الحوت الأزرق", "الاحتباس الحراري"]
HISTORY = ["history", "civilization", "empire", "ancient", "artifact", "dynasty", "pharaoh",
           "pyramid", "rome", "ottoman", "medieval", "archaeology", "تاريخ", "حضارة",
           "إمبراطورية", "قديم", "أثر", "سلالة", "فرعون", "أهرامات", "الرومان", "العثماني",
           "عصور وسطى", "آثار", "ملك", "معركة", "الأهرامات", "الحضارة المصرية"]
ANIMALS = ["animal", "animals", "wildlife", "species", "whale", "shark", "bird", "insect", "reptile",
           "migration", "predator", "حيوان", "حيوانات", "طيور", "حوت", "قرش", "حشرات", "زواحف",
           "أسد", "فيل", "هجرة", "مفترس", "غابة", "بحر", "الحوت الأزرق"]
MYSTERY = ["mystery", "unsolved", "disappeared", "bermuda", "ghost", "conspiracy", "cipher",
           "غموض", "لغز", "ألغاز", "اختفاء", "مثلث برمودا", "أشباح", "مؤامرة", "شيفرة", "جريمة غامضة"]
BUILDING = ["architecture", "building", "bridge", "tower", "concrete", "steel", "skyscraper", "dam",
            "structure", "عمارة", "مبنى", "جسر", "برج", "خرسانة", "حديد", "ناطحة", "سد", "إنشاءات"]
HOWITWORKS = ["kitchen", "pasta", "bread", "coffee", "engine", "battery", "fridge", "microwave",
              "how does", "how do", "مطبخ", "مكرونة", "خبز", "قهوة", "محرك", "بطارية", "ثلاجة",
              "ميكروويف", "كيف يعمل", "كيف تعمل"]
STARS = ["star", "stars", "constellation", "moon", "planet", "galaxy", "pleiades", "sky",
         "نجوم", "نجم", "كوكبة", "قمر", "كوكب", "مجرة", "الثريا", "سماء", "فلك"]
KIDS = ["child", "children", "baby", "kids", "toddler", "pregnancy", "parenting", "screen time",
        "طفل", "أطفال", "رضيع", "حمل", "تربية", "نوم الأطفال", "شاشات"]
ENGLISH = ["english", "grammar", "vocabulary", "tense", "verb", "preposition",
           "إنجليزي", "قواعد", "مفردات", "زمن الفعل", "حروف الجر"]
CAIRO = ["cairo", "metro", "traffic", "transport", "bus", "tram", "القاهرة", "مترو", "مواصلات",
         "زحام", "أتوبيس", "ترام"]
AMAZON = ["amazon", "delivery", "return", "refund", "order", "أمازون", "توصيل", "إرجاع", "طلب"]
TECH = ["artificial intelligence", "ai", "robot", "solar", "battery tech", "chip", "algorithm",
        "ذكاء اصطناعي", "روبوت", "طاقة شمسية", "شريحة", "خوارزمية", "تقنية"]
# ذكاء publishes a directory of named tools: what the free tier gives you, one worked example, the
# date it was last checked. A launch of a named tool is its subject; a tool-shaped phrase is the
# only thing that carries a topic there, so this list stays a list of phrases and never a bare word.
TOOLS = ["أداة ذكاء اصطناعي", "أدوات ذكاء اصطناعي", "تطبيق ذكاء اصطناعي", "مساعد ذكاء اصطناعي",
         "منصة ذكاء اصطناعي", "شات جي بي تي", "chatgpt", "copilot", "midjourney", "gemini",
         "ai tool", "ai tools"]

LEXICON = {
    "ulum-basita-science": SCIENCE, "simple-science-explained": SCIENCE,
    "ummundoexplicado": SCIENCE, "unmundoexplicado": SCIENCE, "lemondeexplique": SCIENCE,
    "oneworld-explained": SCIENCE + TECH, "simple-explainers": SCIENCE + TECH,
    "tarikh-hadarat": HISTORY, "arabic-animal-world-ar": ANIMALS, "ghumood-wa-alghaz": MYSTERY,
    "architecture-engineer": BUILDING, "sharh-bebasata": HOWITWORKS + BUILDING,
    "hekayat-alnojoom": STARS + SCIENCE, "little-hearts-world-tv": KIDS,
    "english-bel-arabiyy": ENGLISH, "cairoontheline": CAIRO, "9amazon": AMAZON,
    "mostaqbal-alalam": TECH, "thikaa": TOOLS,
}

# Words that turn up in headlines about anything: they carry no subject by themselves, so a single
# one can never make a fit.
STRONG = frozenset(norm(w) for w in (
    "nasa", "nebula", "telescope", "exoplanet", "asteroid", "comet", "spacecraft", "quantum",
    "vaccine", "pharaoh", "pyramid", "mummy", "dynasty", "archaeology", "volcano", "earthquake",
    "whale", "octopus", "dinosaur", "ناسا", "تلسكوب", "مجرة", "فرعون", "مومياء", "اهرامات",
    "ديناصور", "زلزال", "بركان", "لقاح"))

# Question-shaped words are the shape of a headline, not its subject: "nasıl" or "pourquoi" in a
# title says a question is being asked, not what it is about. They count for a little instead of a
# lot, in every language the estate publishes in, so a news story cannot ride one onto a science
# property. Added 2026-12-09 after a Turkish currency-crisis headline routed to the Turkish science
# blog on "nasıl" alone.
WEAK = frozenset(norm(w) for w in (
    "قديم", "طلب", "علم", "أطفال", "طفل", "عام", "خبر", "أخبار", "ازاي", "ازاى", "كيف", "شرح", "مكونات",
    "chip", "heat", "light", "new", "news", "report", "study", "year", "first", "world", "time", "day",
    "why", "how", "what",
    "nasıl", "neden", "niye", "nasil",
    "wie", "warum",
    "comment", "pourquoi",
    "cómo", "como", "por qué", "por que", "porque", "como funciona",
    "come", "come funziona", "perché", "perche",
    "wie funktioniert", "nasıl çalışır"))

# A seed word that names a field or a metaphor, not a thing. "clima" alone can be a tax story, a
# war story or a quote in a speech; "estrella emergente" is a rising politician, not a star. Those
# need a second word before they route. A seed that names a thing ("Kernreaktor", "étoiles", "بركان")
# carries a topic on its own. This is a property of the word in its language, so it lives here and
# not in the index, and it replaces the earlier rule that counted seed words: the count was wrong
# in both directions, throwing away "Kernreaktor" and letting "clima" through.
BROAD = frozenset(norm(w) for w in (
    "clima", "climat", "klima", "iklim", "climate", "climas", "klimas",
    "energy", "energia", "energie", "enerji", "energía", "energias",
    "science", "ciencia", "ciência", "scienza", "wissenschaft", "bilim", "sciences",
    "health", "salud", "saúde", "salute", "gesundheit", "sağlık", "صحة",
    "economy", "economia", "économie", "wirtschaft", "ekonomi", "اقتصاد",
    "estrella", "estrellas", "star", "stars", "stella", "stelle",
    # The parent's decision, 2026-12-09: "etoile montante" is the same metaphor as
    # "estrella emergente", so the French word is broad too. Consistency beats one control.
    "étoile", "etoile", "étoiles", "etoiles",
    "crisis", "crisi", "crise", "krise", "kriz", "أزمة",
    "guerra", "guerre", "savaş", "حرب",
    "ai", "الذكاء الاصطناعي"))

GENERIC = {"why", "how", "does", "لماذا", "كيف", "ماذا", "هل", "news", "2026", "explained",
           "why does", "how does", "how do", "what is", "لماذا السماء", "ai",
           # "one question at a time" and "everyday science" are the explainer properties'
           # tagline, not their subject. "Time" as a subject word is how a Spanish senator
           # story reached a science blog through the magazine's name.
           "time", "question", "everyday",
           # The owner's decision, 2026-12-09: a word that names the shape of a piece, not a
           # subject, must never fit a property on its own. "خطوات" (steps) is how three
           # passport how-tos and one AI how-to reached a site whose every page is a "why"
           # question, while the paperwork site that owns "جواز سفر" got none of them. A seed
           # list may keep such words, but here they count for nothing: the fit has to come
           # from the subject.
           "خطوات", "خطوة", "شرح", "ازاي", "إزاي بيشتغل", "ما هو", "مراجعة", "اختبار قصير",
           "steps", "step", "guide", "tips", "how to", "tutorial", "checklist"}

# Properties whose demand arrives as a search query rather than as a news topic, so a trend topic is
# not evidence about them: a calculator, a lesson, a paperwork guide, a news digest, a games board.
# ذكاء (thikaa) is no longer in this set: its subject is a named tool a reader can go and open, and
# a tool launch is exactly the topic it publishes. It stays narrow through TOOLS and its not_for
# line, which keeps out hacking stories, weapons, and anything still "in development".
UTILITY = {"adawatik", "mozakra", "awraq", "laab", "akhbar"}

STOP = set("""a an the of and or for to in on with from by as at is are was were be been this that
these those it its into over under about after before more most less than then when where what which
who how why one two three each every other some any all not no you your we our they their his her
""".split())


def _strip_articles(text):
    """Arabic 'ال' is part of the word a headline prints but not part of the subject, so drop it."""
    out = []
    for w in (text or "").split():
        if w.startswith("ال") and len(w) > 3:
            w = w[2:]
        out.append(w)
    return " ".join(out)


@lru_cache(maxsize=4)
def _niches_cached(index_path):
    return tuple(_build_niches(index_path))


def blog_niches(index_path="data/properties.json"):
    return list(_niches_cached(index_path))


def _build_niches(index_path):
    """The blogs in the index, each with the words its own subject line uses."""
    rows, _ = load_index(index_path)
    out = []
    for order, row in enumerate(rows or []):
        # A video channel is a routing target like a blog: before this line the index held only blogs
        # and sites, so 17 YouTube channels could never be sent a row and the engine was routing for
        # half the estate. A video property that mirrors an existing blog (fields_source "mirror") is
        # the same publisher's second surface, and the blog stays the target: only a video channel with
        # no blog twin is a target in its own right.
        _kind = (row.get("kind") or "").lower()
        if _kind not in ("blog", "site", "video"):
            continue
        if _kind == "video" and (row.get("fields_source") or "") == "mirror":
            continue
        if row.get("slug") in UTILITY:
            continue
        subject = row.get("subject") or ""
        words = {w for w in norm(subject).split() if len(w) >= 4 and w not in STOP}
        seeds = row.get("match_terms") or []
        if isinstance(seeds, str):
            seeds = [t.strip() for t in seeds.split(";") if t.strip()]
        out.append({"slug": row.get("slug"), "name": row.get("name"), "url": row.get("url"),
                    "lang": (row.get("lang_code") or "ar").lower()[:2], "subject": subject,
                    "fields": list(row.get("fields") or []),
                    "words": words, "seeds": seeds,
                    "not_for": (row.get("not_for") or ""), "order": order})
    return out


# The languages the estate publishes in, and the words that only one of them uses. Arabic is read
# from the script; the rest from these. This matters more than it looks: a French headline labelled
# English can only ever be offered an English property, which is how oneworld-explained came to be
# offered a French story while lemondeexplique sat unused.
LANG_HINTS = {
    "fr": "le la les des une du dans pour avec sur par est sont qui que pas plus cette ces au aux ce",
    "es": "el los las una del para con por que es son mas pero como esta este sus",
    "pt": "os umas uma do da dos das para com por nao mais como esta este seus",
    "de": "der die das und mit fur von den dem des ist sind nicht auch ein eine",
    "tr": "ve bir bu icin ile da de cok daha gibi olan ne nasil",
    "it": "il gli della delle che con per non sono piu anche questo questa",
    "id": "yang dan untuk dengan dari pada ini itu tidak akan juga sudah bisa lebih tahun baru"
          "bagi dalam kepada secara belum hari orang rilis gambar perdana sampel ilmu",
    "en": "the and for with from that this what when which how why its his her their our your",
}


def topic_lang(title, title_ar=None):
    """The language of the headline, which decides who can read the piece."""
    # the Arabic rendering is a translation the engine makes, so reading it would label every row
    # Arabic. Only the headline as the source wrote it says what language the reader speaks.
    text = title or title_ar or ""
    if is_arabic(text):
        return "ar"
    words = set(norm(text).split())
    best, best_hits = "en", 0
    for code, hints in LANG_HINTS.items():
        hits = len(words & set(hints.split()))
        if hits > best_hits:
            best, best_hits = code, hits
    return best


# A phrase in a seminar notice, a ministry statement or a workshop announcement says nothing about
# demand: the story is an event, not a change in someone's life. Those get half weight.
NOTICE = frozenset(norm(w) for w in (
    "ندوة", "ورشة", "ورشة عمل", "حوار", "اجتماع", "بيان", "مؤتمر", "افتتاح", "جلسة", "لقاء",
    "تحت رعاية", "بحضور", "في اطار", "كلمة", "احتفالية", "تكريم", "بروتوكول", "وزارة", "محافظة",
    "seminar", "workshop", "statement", "press release", "conference", "panel", "ministry",
    "government announced", "hearing", "briefing"))


def is_notice(topic, title_ar=None):
    q = " " + _strip_articles(norm(" ".join([topic or "", title_ar or ""]))) + " "
    return any((" " + w + " ") in q for w in NOTICE)


@lru_cache(maxsize=1)
def _route_exceptions():
    """Stories whose field label is wrong, recorded one at a time with the owner's reason.

    A field is the engine's classification, and it is occasionally wrong in a way no general rule
    can catch: «جاذبية القمر.. عامل خفي يؤثر في نوم البشر» is filed health and is a space story,
    while a fire on a staircase in the town of Borsa is filed health and is not a shares story even
    though the headline carries the word «بورصة». Those are recorded here by hand, with the reason,
    so a route change is a data decision someone can read rather than a rule nobody can audit.
    """
    path = os.path.join("data", "route_exceptions.json")
    try:
        with open(path, encoding="utf-8") as f:
            return tuple(json.load(f).get("exceptions") or ())
    except Exception:
        return ()


def _route_exception(topic, title_ar=None):
    q = " " + _strip_articles(norm(" ".join([topic or "", title_ar or ""]))) + " "
    for e in _route_exceptions():
        needle = _strip_articles(norm(e.get("title_match") or ""))
        if needle and (" " + needle + " ") in q:
            return e
    return None


def fit(topic, title_ar=None, field=None, niches=None, index_path="data/properties.json", lang=None):
    """Best blog for this topic, or a record saying nothing here fits. Never forces a fit.

    A property is only offered a topic in its own language, so a wrong language label is a wrong
    route. The caller passes the language its source declared when it has one; otherwise it is read
    from the headline.
    """
    niches = niches if niches is not None else blog_niches(index_path)
    lang = (lang or topic_lang(topic, title_ar) or "en")[:2]
    # Two families of story route nowhere on this estate whatever words they share: sport fixtures
    # and club news, and religious-institution enrolment notices. Excluded before scoring, so a
    # single common word cannot carry them onto a blog that has nothing to do with them.
    v = veto(topic, title_ar, field)
    if v:
        return {"niche": None, "reason": v, "language": lang, "excluded": True}
    # No blog on the estate covers sport, and a fixture's team names collide with ordinary words
    # ("heat", "lightning", "rangers"), so a fixture is never given a niche.
    if re.search(r"\b(vs|v|versus)\b", norm(topic or "")):
        return {"niche": None, "reason": "sports fixture: no blog on the estate covers sport",
                "language": lang}
    _exc = _route_exception(topic, title_ar)
    if _exc:
        return {"niche": {"slug": _exc["property"], "score": 0.0, "basis": "recorded_exception",
                          "reason": _exc["reason"]},
                "reason": _exc["reason"], "language": lang, "exception": True}
    notice = is_notice(topic, title_ar)
    q = _strip_articles(norm(" ".join([topic or "", title_ar or ""])))
    q = " " + q + " "
    words_q = set(q.split())

    def hit_word(t):
        """One already-normalised word, allowing a tail of at most four letters."""
        if (" " + t + " ") in q:
            return True
        if len(t) < 4:
            return False
        return any(w != t and w.startswith(t) and 0 < len(w) - len(t) <= 4 for w in words_q)

    def hit(term):
        """A whole-word or whole-phrase hit, tolerant of a short inflection tail.

        A seed written "kernreaktor" has to catch "Kernreaktoren", "klima" has to catch "Klimas",
        "etoile" has to catch "etoiles", "planeta" has to catch "planetas": every language here
        inflects its nouns, and a list of every plural is a list nobody keeps current. So a
        headline word matches when it is the term itself, or the term plus a tail of at most four
        letters. The term must be at least five letters long, and only a short tail counts, so
        "ai" can never match "explained" and "stern" cannot match "western".
        """
        t = _strip_articles(norm(term))
        if not t:
            return False
        if (" " + t + " ") in q:
            return True
        if len(t) < 5:
            return False
        for w in words_q:
            if w != t and w.startswith(t) and 0 < len(w) - len(t) <= 4:
                return True
        # A phrase seed is a pair of subject words, so it still counts when the headline puts
        # them in another order: "ciel bleu" has to catch "le ciel est bleu". Every word of the
        # phrase must be there; the order is the headline's business, not the seed's.
        parts = t.split()
        if len(parts) > 1 and all(hit_word(w) for w in parts):
            return True
        return False
    field_w = norm(field or "")
    best = None
    broad_only = False
    for n in niches:
        if n["lang"] != lang:
            continue
        # Two narrow gates, both from the same finding: one shared word is not a subject, and a
        # channel whose subject is one thing must not take a story whose field is another.
        #
        # 1. A health story belongs to a property that declares health. A ministry health statement
        #    reached the kids channel because the headline said «الأطفال»; if no property that
        #    declares health matches the story, the row stays unplaced rather than landing on a
        #    channel that is near it by name.
        # 2. A kids property takes only a story in its own fields. Its audience is the one place a
        #    wrong subject costs the most, and the same rule already holds in the app's channel fit.
        _nfields = [norm(f) for f in (n.get("fields") or []) if f]
        if field_w == "health" and "health" not in _nfields:
            # A health label is the engine's classification, and it is sometimes wrong: a child who
            # loves history, the moon's pull on sleep. The row may leave health for a property that
            # does not declare it only when the property's own subject carries the story, not when a
            # single shared word does: two of its seeds, or a seed beside one of its subject words.
            # No general escape is written here on purpose. One was tried: allow the row out when
            # the title names the candidate's field and the candidate's seed is not a weak audience
            # word. It let the two stories below through, and it also put a fire on a staircase in
            # the town of Borsa back on the shares blog, because «بورصة» is both a place and a
            # market. A rule that cannot tell a place name from a subject is not a rule, so a story
            # that leaves its field is recorded one at a time in data/route_exceptions.json with the
            # owner's reason, the same way a blocked topic is recorded.
            continue
        if "kids" in _nfields and field_w and field_w not in ("kids", "education", "family"):
            continue
        seed_all = [t for t in n["seeds"] if hit(t) and norm(t) not in GENERIC]
        seed_hits = [t for t in seed_all if norm(t) not in WEAK][:3]
        weak_hits = [t for t in seed_all if norm(t) in WEAK]
        lex_all = [t for t in LEXICON.get(n["slug"], []) if hit(t) and norm(t) not in GENERIC]
        lex_hits = [t for t in lex_all if norm(t) not in WEAK][:4]
        weak_hits = weak_hits + [t for t in lex_all if norm(t) in WEAK]
        subj_hits = sorted(w for w in n["words"] if w in words_q and w not in GENERIC)[:3]
        # the field counts when the property's own subject line carries it, or when the fields read
        # off its published posts do: the second is what tells a shares blog from a language blog
        field_hit = bool(field_w) and (field_w in n["words"] or field_w in (n.get("fields") or []))
        # A fit needs the story's own subject, not a coincidence of vocabulary. One seed word is
        # how "estrella emergente" (a rising political star) reached a science blog and how a UN
        # quote mentioning "clima" reached another. Two seeds, or one seed beside a lexicon word,
        # a subject word or the field, is a fit. One bare seed word is not: that is a coincidence.
        # support has to be a second word, not the seed again under another label. The line's own
        # field words count too: a property that covers money is supported by a headline carrying
        # the word for the stock exchange, whatever the row's field label says.
        seed_norm = {norm(t) for t in seed_hits}
        line_field_hit = False
        for pf in (n.get("fields") or []):
            cfg = FIELDS.get(pf) or {}
            if any(hit(w) for w in (cfg.get("ar") or []) + (cfg.get("en") or []) if w):
                line_field_hit = True
                break
        seed_support = bool([t for t in lex_hits if norm(t) not in seed_norm]
                            or [w for w in subj_hits if norm(w) not in seed_norm]
                            or field_hit or line_field_hit)
        seed_words = sum(len(t.split()) for t in seed_hits)
        specific = [t for t in seed_hits if norm(t) not in BROAD and len(t.split()) == 1]
        # One word in a headline is never a fit, however specific it looks. A football story about
        # an English club carries the word "English", and that one word was enough to send it to the
        # English-learning blog. The line has to carry the subject: a phrase seed, a second seed, a
        # lexicon word, a subject word or the field.
        if seed_hits and seed_words < 2 and not seed_support:
            broad_only = True
            continue
        # A phrase carries its subject; a single word often carries none. That is the whole reason
        # for the floor: one ordinary word in a headline must never be enough to fit a blog.
        lex_score = sum(4.0 if (" " in norm(t) or norm(t) in STRONG) else 3.0 for t in lex_hits)
        score = (4.0 * len(seed_hits) + lex_score + 1.0 * len(subj_hits)
                 + (2.0 if field_hit else 0.0) + 0.5 * len(weak_hits))
        if notice:
            score = score * 0.5
        if not (seed_hits or lex_hits or subj_hits or field_hit):
            continue
        not_for_hit = [t for t in re.split(r"[,;]", n["not_for"]) if hit(t.strip())]
        if not_for_hit:
            continue
        if score < 4.0:
            continue
        cand = {"slug": n["slug"], "name": n["name"], "url": n["url"], "language": n["lang"],
                "score": round(score, 1), "seed_hits": seed_hits, "seed_specific": bool(specific),
                "lexicon_hits": lex_hits,
                "subject_hits": subj_hits, "field_hit": field_hit, "order": n["order"],
                "basis": ("index_seed_terms" if seed_hits else "engine_lexicon")}
        if best is None or (cand["score"], -cand["order"]) > (best["score"], -best["order"]):
            best = cand
    if not best:
        if broad_only:
            return {"niche": None, "reason": "a broad seed word on its own (a field or a "
                    "metaphor) without a second word or a subject word: not a topic",
                    "language": lang, "gate": "broad_seed"}
        return {"niche": None, "reason": "no blog in the index covers this topic's words or field",
                "language": lang}
    parts = []
    if best["lexicon_hits"]:
        parts.append("subject words: " + ", ".join(best["lexicon_hits"]))
    if best["seed_hits"]:
        parts.append("seed terms: " + ", ".join(best["seed_hits"]))
    if best["subject_hits"]:
        parts.append("subject words: " + ", ".join(best["subject_hits"]))
    if best["field_hit"]:
        parts.append("field %s is in the blog's subject" % field)
    best["reason"] = "; ".join(parts)
    return {"niche": best, "reason": best["reason"], "language": lang}


def summarise(items, index_path="data/properties.json"):
    """Share of the feed that fits at least one blog, and the count per blog."""
    niches = blog_niches(index_path)
    per = {}
    fitted = 0
    reasons = {}
    for it in items:
        r = fit(it.get("title"), it.get("title_ar"), it.get("field"), niches,
                lang=(it.get("lang") or None))
        if r["niche"]:
            fitted += 1
            per[r["niche"]["slug"]] = per.get(r["niche"]["slug"], 0) + 1
        else:
            why = r.get("gate") or ("sports" if str(r.get("reason", "")).startswith("sports")
                                    else "no_topic")
            reasons[why] = reasons.get(why, 0) + 1
    total = len(items)
    return {"topics": total, "fitted": fitted, "niches": len(niches),
            "share": round(100.0 * fitted / total, 1) if total else 0.0,
            "per_blog": sorted(per.items(), key=lambda kv: -kv[1]),
            "no_fit": sorted(reasons.items(), key=lambda kv: -kv[1])}

# ==================== sources.py ====================
import json
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed


HT = "{https://trends.google.com/trending/rss}"

# The trending geos are the seed geos and nothing else. A geo outside DEMAND_SEED_GEOS is fetched
# and then refused by the seed layer, so its ten queries per pass cannot become a row, and no item
# in the published feed carries a trends discovery at all (0 of 43 on the 02:22 pass): eleven geos
# were 110 queries fetched and thrown away every two hours. Keep this equal to DEMAND_SEED_GEOS.
TREND_GEOS = ["EG", "SA", "AE", "US", "ES", "DE", "TR", "FR", "BR"]

# Google News editions: global wires and international outlets are reached through the
# English and big-language editions, local outlets through the country edition.
GNEWS_EDITIONS = [
    ("ar", "EG", "EG:ar", "Egypt (Arabic)"),
    ("ar", "SA", "SA:ar", "Saudi Arabia (Arabic)"),
    ("ar", "AE", "AE:ar", "UAE (Arabic)"),
    ("en", "US", "US:en", "United States"),
    ("en", "GB", "GB:en", "United Kingdom"),
    ("en", "IN", "IN:en", "India"),
    ("en", "NG", "NG:en", "Nigeria"),
    ("de", "DE", "DE:de", "Germany"),
    ("fr", "FR", "FR:fr", "France"),
    ("es", "ES", "ES:es", "Spain"),
    ("pt-BR", "BR", "BR:pt-419", "Brazil"),
    ("tr", "TR", "TR:tr", "Turkey"),
    ("ja", "JP", "JP:ja", "Japan"),
    ("id", "ID", "ID:id", "Indonesia"),
]

WIKI_TOPS = [("en", "en.wikipedia"), ("ar", "ar.wikipedia"), ("de", "de.wikipedia"),
             ("fr", "fr.wikipedia"), ("es", "es.wikipedia"), ("ja", "ja.wikipedia"),
             ("ru", "ru.wikipedia"), ("tr", "tr.wikipedia"), ("id", "id.wikipedia"),
             ("hi", "hi.wikipedia"), ("fa", "fa.wikipedia"), ("pt", "pt.wikipedia")]

APPLE = [("us", "apps"), ("gb", "apps"), ("eg", "apps"), ("sa", "apps"), ("ae", "apps"), ("in", "apps"),
         ("us", "music"), ("eg", "music"), ("sa", "music"), ("gb", "music"), ("de", "music"), ("br", "music"),
         ("us", "books"), ("eg", "books"), ("sa", "books"),
         ("us", "podcasts"), ("gb", "podcasts"), ("eg", "podcasts")]

PUBMED_TERMS = [("GLP-1 obesity", "health"), ("sleep deprivation", "health"),
                ("gut microbiome", "health"), ("vaccine hesitancy", "health"),
                ("large language model medicine", "ai"), ("climate extreme weather", "weather")]

# How many articles of the top-read table to keep per language. Twenty was a display default, and
# the Arabic table carries 944 articles of which 45 land on a property of the estate: at twenty the
# source contributed a single row. Arabic is where the estate writes, so it reads deeper.
WIKI_TOP_CAP = {"ar": 200}
WIKI_TOP_CAP_DEFAULT = 20

WIKI_SKIP = re.compile(r"^(Main_Page|Special:|Wikipedia:|Portal:|File:|Help:|Category:|Talk:|"
                       r"الصفحة_الرئيسية|الصفحة_الرئيس|خاص:|ويكيبيديا:|ملف:|تصنيف:|نقاش:)", re.I)
NS = re.compile(r"^(wikip[ée]dia|wikipedia|special|sp[ée]cial|spezial|especial|speciale|portal|portail|"
                r"portal|cat[ée]gorie|category|kategorie|categor[íi]a|categoria|file|fichier|datei|arquivo|"
                r"talk|discussion|aide|help|user|utilisateur|usu[áa]rio|template|mod[èe]le|draft|wp|"
                r"ویکی|رده|کاربر|ویژه|विशेष|श्रेणी|ファイル|特別|利用者|プロジェクト|ヘルプ|카테고리|위키백과|"
                r"especial|sahifa|maxsus|portal|vikipedi|kategori|dosya):", re.I)


def _cand(title, lang=None, geo=None, source=None, endpoint=None, signal=None):
    title = strip_tags(title)
    if not title or len(title) < 2:
        return None
    return {
        "title": title, "norm": norm_title(title),
        "lang": lang or ("ar" if is_arabic(title) else "en"), "geo": geo,
        "discovery": [{"source": source, "endpoint": endpoint, "fetched_at": now_iso(),
                       "signal": signal or {}}],
    }


def google_trends(log, geo):
    sid = "gtrends_%s" % geo
    url = "https://trends.google.com/trending/rss?geo=%s" % geo
    t0 = now_iso()
    status, text, err = fetch_text(url)
    if err:
        log.fail(sid, "Google Trends daily RSS %s" % geo, url, err, status)
        return []
    try:
        root = _xml_root(text)
    except Exception as e:  # noqa: BLE001
        log.fail(sid, "Google Trends daily RSS %s" % geo, url, "xml parse: %s" % e, status)
        return []
    out = []
    for rank, item in enumerate(root.iter("item"), 1):
        title = (item.findtext("title") or "").strip()
        traffic = item.findtext(HT + "approx_traffic") or ""
        num = re.sub(r"[^\d]", "", traffic)
        news = []
        for ni in item.findall(HT + "news_item"):
            news.append({"title": strip_tags(ni.findtext(HT + "news_item_title") or ""),
                         "url": (ni.findtext(HT + "news_item_url") or "").strip(),
                         "outlet": strip_tags(ni.findtext(HT + "news_item_source") or "")})
        c = _cand(title, geo=geo, source=sid, endpoint=url,
                  signal={"kind": "google_trends", "geo": geo, "rank": rank,
                          "approx_traffic": int(num) if num else None,
                          "approx_traffic_text": traffic, "pub_date": item.findtext("pubDate"),
                          "news": news[:3]})
        if c:
            out.append(c)
    log.ok(sid, "Google Trends daily RSS %s" % geo, url, len(out), 0, status)
    return out


def google_news(log, hl, gl, ceid, label):
    sid = "gnews_%s" % gl
    url = "https://news.google.com/rss?hl=%s&gl=%s&ceid=%s" % (hl, gl, ceid)
    status, text, err = fetch_text(url)
    if err:
        log.fail(sid, "Google News edition %s" % label, url, err, status)
        return []
    try:
        root = _xml_root(text)
    except Exception as e:  # noqa: BLE001
        log.fail(sid, "Google News edition %s" % label, url, "xml parse: %s" % e, status)
        return []
    out = []
    for rank, item in enumerate(root.iter("item"), 1):
        raw = strip_tags(item.findtext("title") or "")
        outlet = ""
        if " - " in raw:
            raw, outlet = raw.rsplit(" - ", 1)
        c = _cand(raw, lang=hl, geo=gl, source=sid, endpoint=url,
                  signal={"kind": "gnews_edition", "edition": label, "geo": gl, "rank": rank,
                          "outlet": outlet, "pub_date": item.findtext("pubDate"),
                          "link": (item.findtext("link") or "").strip()})
        if c:
            out.append(c)
    log.ok(sid, "Google News edition %s" % label, url, len(out), 0, status)
    return out


# A field whose every property is parked is not a field that needs a news query. weather is declared
# by eleven properties and not one of them is a weather desk: seven are the same science explainer in
# seven languages, three are sites that do not publish news, one is a video channel. The query brought
# 56 items a pass and every one of them entered scoring with no destination, so it is dropped here
# rather than left to look like coverage. The weather that is worth explaining (why lightning happens)
# arrives on the science query that already has a property behind it.
FIELD_NEWS_SKIP = {"weather"}


def field_news(log, field):
    """One Google News query per field, instead of one per property.

    2026-12-23: this replaced property_news as the way Arabic coverage enters the feed. That function
    ran one query per property - 57 of 180 sources, 3414 of 6193 raw items - seeded by each property's
    own match terms. Nothing was looping back from our own sites (the endpoints are news.google.com
    searches), but the effect was the same shape: five AI properties meant five near-identical AI
    queries, and no query at all for health, travel, food or sport. One query per field keeps the
    Arabic input and makes the field mix follow the fields the estate publishes, not how many
    properties it happens to have in each one.
    """
    words = [w for w in (FIELDS.get(field, {}).get("ar") or []) if w][:2]
    if not words:
        return []
    query = " OR ".join('"%s"' % w for w in words)
    sid = "fnews_%s" % field
    url = "https://news.google.com/rss/search?q=%s&hl=ar&gl=EG&ceid=EG:ar" % urllib.parse.quote(query)
    status, text, err = fetch_text(url)
    if err:
        log.fail(sid, "Field news: %s" % field, url, err, status)
        return []
    try:
        root = _xml_root(text)
    except Exception as e:  # noqa: BLE001
        log.fail(sid, "Field news: %s" % field, url, "xml parse: %s" % e, status)
        return []
    out, dropped_old, undated, newest_hours = [], 0, 0, None
    now = datetime.now(timezone.utc)
    items = list(root.iter("item"))
    for rank, item in enumerate(items, 1):
        raw = strip_tags(item.findtext("title") or "")
        outlet = ""
        if " - " in raw:
            raw, outlet = raw.rsplit(" - ", 1)
        when = _item_time(item)
        if when is None:
            undated += 1
        else:
            age = (now - when).total_seconds() / 3600.0
            newest_hours = age if newest_hours is None else min(newest_hours, age)
            if age > PROPERTY_NEWS_MAX_AGE_HOURS:
                dropped_old += 1
                continue
        c = _cand(raw, lang="ar", geo="EG", source=sid, endpoint=url,
                  signal={"kind": "field_news", "field": field, "rank": rank, "outlet": outlet,
                          "pub_date": item.findtext("pubDate"),
                          "published_at": when.isoformat() if when else None,
                          "link": (item.findtext("link") or "").strip()})
        if c:
            out.append(c)
    AGE_DROPS[sid] = {"source": sid, "outlet": "Google News search for %s" % field, "lang": "ar",
                      "endpoint": url, "fetched_at": now.isoformat().replace("+00:00", "Z"),
                      "items_in_feed": len(items), "kept": len(out),
                      "dropped_older_than_limit": dropped_old, "undated": undated,
                      "newest_hours": round(newest_hours, 1) if newest_hours is not None else None}
    log.ok(sid, "Field news: %s" % field, url, len(out), dropped_old, status)
    return out


def property_news(log, prop):
    """Superseded 2026-12-23 by field_news; kept only so an older caller fails loudly, not silently."""

    """Search Google News for one property's own subject, so each site gets a topic list of its own."""
    slug = prop.get("slug")
    seeds = [t for t in (prop.get("match_terms") or []) if t]
    # The index's seeds are few and one-language. Add the engine's own subject words for that blog so
    # a science story in Arabic is found for the science blog, not only stories carrying a seed phrase.
    extra = [t for t in LEXICON.get(slug, []) if t]
    terms = seeds[:2] + [t for t in extra if t not in seeds][:2]
    terms = terms[:3]
    if not terms or not slug:
        return []
    lang = (prop.get("lang_code") or prop.get("language") or "en").lower()[:2]
    if lang == "ar":
        hl, gl, ceid = "ar", "EG", "EG:ar"
    else:
        hl, gl, ceid = "en-US", "US", "US:en"
    query = " OR ".join('"%s"' % t for t in terms)
    sid = "pnews_%s" % slug
    url = "https://news.google.com/rss/search?q=%s&hl=%s&gl=%s&ceid=%s" % (
        urllib.parse.quote(query), hl, gl, ceid)
    status, text, err = fetch_text(url)
    if err:
        log.fail(sid, "Property news: %s" % slug, url, err, status)
        return []
    try:
        root = _xml_root(text)
    except Exception as e:  # noqa: BLE001
        log.fail(sid, "Property news: %s" % slug, url, "xml parse: %s" % e, status)
        return []
    out = []
    dropped_old = undated = 0
    newest_hours = None
    now = datetime.now(timezone.utc)
    items = list(root.iter("item"))
    for rank, item in enumerate(items, 1):
        raw = strip_tags(item.findtext("title") or "")
        outlet = ""
        if " - " in raw:
            raw, outlet = raw.rsplit(" - ", 1)
        # the date that matters is the article's own publication date, not the day the search served
        # it: this search keeps returning posts from months ago, and they were entering the payload as
        # if they were today's news
        when = _item_time(item)
        if when is None:
            undated += 1
        else:
            age = (now - when).total_seconds() / 3600.0
            newest_hours = age if newest_hours is None else min(newest_hours, age)
            if age > PROPERTY_NEWS_MAX_AGE_HOURS:
                dropped_old += 1
                continue
        c = _cand(raw, lang=hl, geo=gl, source=sid, endpoint=url,
                  signal={"kind": "property_news", "property": slug,
                          "subject": prop.get("subject"), "rank": rank, "outlet": outlet,
                          "pub_date": item.findtext("pubDate"),
                          "published_at": when.isoformat() if when else None,
                          "link": (item.findtext("link") or "").strip()})
        if c:
            out.append(c)
    AGE_DROPS[sid] = {"source": sid, "outlet": "Google News search for %s" % slug,
                      "lang": hl, "endpoint": url,
                      "fetched_at": now.isoformat().replace("+00:00", "Z"),
                      "items_in_feed": len(items), "kept": len(out),
                      "dropped_older_than_limit": dropped_old, "undated": undated,
                      "newest_hours": round(newest_hours, 1) if newest_hours is not None else None}
    log.ok(sid, "Property news: %s (%s)" % (slug, prop.get("subject") or ""), url,
           len(out), dropped_old, status)
    return out


# Keyless editorial feeds, one per niche and language, each fetched at most once per run and cached
# across runs. Every one of these answered a plain HTTP read with real items when it was chosen; a
# feed that 404s or serves HTML is not in this list.
NICHE_FEEDS = [
    ("ulum-basita-science", "Nature news", "https://www.nature.com/nature.rss", "en"),
    ("ulum-basita-science", "ScienceDaily", "https://www.sciencedaily.com/rss/top/science.xml", "en"),
    ("ulum-basita-science", "Phys.org", "https://phys.org/rss-feed/", "en"),
    ("simple-science-explained", "Live Science", "https://www.livescience.com/feeds/all", "en"),
    ("simple-science-explained", "Ars Technica science", "https://feeds.arstechnica.com/arstechnica/science", "en"),
    ("oneworld-explained", "Quanta", "https://www.quantamagazine.org/feed/", "en"),
    ("hekayat-alnojoom", "NASA breaking news", "https://www.nasa.gov/rss/dyn/breaking_news.rss", "en"),
    ("hekayat-alnojoom", "Space.com", "https://www.space.com/feeds/all", "en"),
    ("hekayat-alnojoom", "Universe Today", "https://www.universetoday.com/feed/", "en"),
    ("hekayat-alnojoom", "Sky and Telescope", "https://skyandtelescope.org/astronomy-news/feed/", "en"),
    ("tarikh-hadarat", "Smithsonian history", "https://www.smithsonianmag.com/rss/history/", "en"),
    ("tarikh-hadarat", "Archaeology Magazine", "https://www.archaeology.org/feed", "en"),
    ("arabic-animal-world-ar", "Mongabay", "https://news.mongabay.com/feed/", "en"),
    ("arabic-animal-world-ar", "Phys.org earth", "https://phys.org/rss-feed/earth-news/", "en"),
    ("lemondeexplique", "Futura Sciences", "https://www.futura-sciences.com/rss/actualites.xml", "fr"),
    ("lemondeexplique", "Sciences et Avenir", "https://www.sciencesetavenir.fr/rss.xml", "fr"),
    ("ummundoexplicado", "Focus.it", "https://www.focus.it/rss", "it"),
    ("ummundoexplicado", "Le Scienze", "https://www.lescienze.it/rss", "it"),
    ("unmundoexplicado", "Wissenschaft.de", "https://www.wissenschaft.de/feed/", "de"),
    ("unmundoexplicado", "Ciencia Hoje", "https://www.cienciahoje.org.br/feed/", "pt"),
    ("oneworld-explained", "Bilim.org", "https://www.bilim.org/feed", "tr"),
]

# Arabic has no science or history desk with a readable feed. These general Arabic desks carry those
# stories among everything else, so they enter through the niche filter rather than as a firehose.
# 26 Dec, main: two candidates a cycle is not enough, and the fix is more sources rather than a lower
# quality floor. Every URL below was measured on 26 Dec 10:00 EET with a bounded request
# (empire-app/tools/trends-arabic-feeds.py): 200 with items. Three of the seven old entries were pointing
# at addresses that redirect or answer with no items - aljazeera.net/rss and arabic.cnn.com/rss both
# redirect, and Sky News Arabia was missing entirely - so the working address replaces the old one rather
# than sitting beside it. Eleven other Arabic feeds were tried and refused (403/404/HTML); they are
# recorded in empire-app/tools/trends-arabic-feeds.py and deliberately not added.
ARABIC_DESKS = [
    ("DW Arabic", "https://rss.dw.com/rdf/rss-ar-all", "ar"),
    ("BBC Arabic", "https://feeds.bbci.co.uk/arabic/rss.xml", "ar"),
    ("RT Arabic", "https://rtarabic.com/rss/", "ar"),
    ("Arab News Arabic", "https://www.arabnews.com/rss.xml", "ar"),
    ("CNN Arabic", "https://arabic.cnn.com/api/v1/rss/rss.xml", "ar"),
    ("Alhurra", "https://www.alhurra.com/rss", "ar"),
    ("Al Jazeera", "https://www.aljazeera.net/aljazeerarss/a7c186be-1baa-4bd4-9d80-a84db769f779/73d0e1b4-532f-45ef-b135-bfdff8b8cab9", "ar"),
    ("Sky News Arabia", "https://www.skynewsarabia.com/rss", "ar"),
    ("Sputnik Arabic", "https://arabic.sputniknews.com/export/rss2/archive/index.xml", "ar"),
    ("AJnet", "https://www.ajnet.me/aljazeerarss/a7c186be-1baa-4bd4-9d80-a84db769f779/73d0e1b4-532f-45ef-b135-bfdff8b8cab9", "ar"),
    ("Mada Masr", "https://www.madamasr.com/feed/", "ar"),
    ("Al-Quds Al-Arabi", "https://www.alquds.co.uk/feed/", "ar"),
    # 2026-12-31 (A-132): six desks that answer 200 with items and were in no list at all. Measured
    # 09:26 Cairo on their own endpoints: aawsat 300 items / newest 0.3h, almodon 108 / 0.5h,
    # almasryalyoum 50 / 16h, anadolu 30 / 0.1h, aljazeera_en 25 / 0.6h, arabi21 15 / 0.7h - 202 items
    # under twelve hours between them. Run through fit_for, 55 of those 202 route to akhbar (27%).
    # The ten desks that do not answer were left alone: a browser User-Agent changed none of them.
    ("Asharq Al-Awsat", "https://aawsat.com/feed", "ar"),
    ("Al-Masry Al-Youm", "https://www.almasryalyoum.com/rss/rssfeed", "ar"),
    ("Anadolu Arabic", "https://www.aa.com.tr/ar/rss/default?cat=guncel", "ar"),
    ("Al Jazeera English", "https://www.aljazeera.com/xml/rss/all.xml", "en"),
    ("Arabi21", "https://arabi21.com/feed", "ar"),

    # 2027-01-01 04:24-04:27Z (A-132): 201 endpoints tested one by one with the engine's own
    # User-Agent, 12 s timeout, from a plain box. 60 opened with items, 44 were under 24 h old, and
    # only these carry a publisher that was in no list at all. The numbers are that probe, not a
    # declaration: items / newest item age at the moment of the test.
    #   euronews-ar     50 / 0.4 h      annahar-lb      49 / 0.4 h     elbalad (rss.aspx) 20 / 0.1 h
    #   vetogate        30 / 2.0 h      cairo24 (aspx)  30 / 1.7 h     sabq              50 / 6.7 h
    #   alweeam         11 / 0.8 h      alwatan-sa      30 / 4.4 h     assabeel          10 / 4.4 h
    #   sana-sy        150 / 0.2 h      noonpost        10 / 17.5 h    aitnews           10 / 6.7 h
    #   tech-wd         15 / 7.9 h      arabhardware    15 / 2.2 h     dw-ar-sci         13 / 21.2 h
    # Al-Modon is NOT here: 403 under this file's own UA (measured 2027-01-01 04:34Z, the exact
    # User-Agent and headers trends.py sends). It sat in the list as an ok desk and never answered.
    # The four general desks below answer only as sections: the same publisher's domain, a different
    # topic, so they add material for science, history, economy, health and sport without adding a
    # second independent outlet for the two-source gate (the domain is what the gate counts).
    ("Euronews Arabic", "https://arabic.euronews.com/rss", "ar"),
    ("An-Nahar", "https://www.annahar.com/rss", "ar"),
    ("Sada El-Balad", "https://www.elbalad.news/rss.aspx", "ar"),
    ("Vetogate", "https://www.vetogate.com/rss", "ar"),
    ("Cairo 24", "https://www.cairo24.com/rss.aspx", "ar"),
    ("Sabq", "https://sabq.org/rss", "ar"),
    ("Al-Weeam", "https://www.alweeam.com.sa/feed", "ar"),
    ("Al-Watan Saudi", "https://www.alwatan.com.sa/rss", "ar"),
    ("Assabeel", "https://assabeel.net/feed", "ar"),
    ("SANA", "https://sana.sy/feed", "ar"),
    ("Noon Post", "https://www.noonpost.com/feed", "ar"),
    ("Aitnews", "https://aitnews.com/feed", "ar"),
    ("Tech-WD", "https://www.tech-wd.com/wd/feed/", "ar"),
    ("Arabhardware", "https://www.arabhardware.net/feed/", "ar"),
    ("DW Arabic science", "https://rss.dw.com/rdf/rss-ar-sci", "ar"),
    # section feeds of publishers already listed - topical only, never a second independent outlet
    ("BBC Arabic science", "https://feeds.bbci.co.uk/arabic/science/rss.xml", "ar"),
    ("BBC Arabic technology", "https://feeds.bbci.co.uk/arabic/technology/rss.xml", "ar"),
    ("CNN Arabic world", "https://arabic.cnn.com/api/v1/rss/world/rss.xml", "ar"),
    ("CNN Arabic middle east", "https://arabic.cnn.com/api/v1/rss/middle-east/rss.xml", "ar"),
    ("CNN Arabic travel", "https://arabic.cnn.com/api/v1/rss/travel/rss.xml", "ar"),
    ("RT Arabic sport", "https://arabic.rt.com/rss/sport/", "ar"),
    ("DW Arabic culture", "https://rss.dw.com/rdf/rss-ar-cul", "ar"),
    ("Asharq Al-Awsat culture", "https://aawsat.com/feed/culture", "ar"),
    ("Asharq Al-Awsat economy", "https://aawsat.com/feed/economy", "ar"),
]

FEED_CACHE = os.path.join("data", "cache", "feeds.json")
# 26 Dec, main: the binding constraint on a thin shortlist was freshness, not outlet count. Measured on the
# 10:37:31Z feed: 46 items, 18 ready, 11 of them removed by the twelve-hour cutoff, 2 reaching the
# shortlist. A desk feed cached for four hours cannot produce a story that is under twelve hours old when
# the build runs every twenty-five minutes - the cache was longer than the window it had to fit in.
# Lowered to one hour and made an environment variable so the workflow can set it without a code change.
# 27 Dec, main: the pool was aging faster than it was being read - labelled_new_to_stale went 6 -> 16
# in five cycles and eligible fell 17 -> 10, because a desk read once an hour is read after the story has
# already been picked up elsewhere. Half an hour, with one exception: a desk that answers 429 goes back
# to an hour on its own, because a rate limit on a news source is how a feed gets shut off.
FEED_TTL_MIN = int(os.environ.get("FEED_TTL_MIN") or 30)
RATE_LIMITED_TTL_MIN = 60


def _feed_cache():
    try:
        with open(FEED_CACHE) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def _feed_cache_save(cache):
    try:
        os.makedirs(os.path.dirname(FEED_CACHE), exist_ok=True)
        with open(FEED_CACHE, "w") as f:
            json.dump(cache, f)
    except Exception:  # noqa: BLE001
        pass


def niche_feed(log, slug, label, url, lang, cache):
    """One editorial feed, fetched at most once per run and reused from cache inside the TTL."""
    sid = "feed_%s_%s" % (slug, re.sub(r"[^a-z0-9]+", "_", label.lower())[:24])
    now = time.time()
    ent = cache.get(url)
    ttl_min = float((ent or {}).get("ttl") or FEED_TTL_MIN)
    if ent and now - float(ent.get("t") or 0) < ttl_min * 60:
        items, status = ent.get("items") or [], 200
        cached = True
    else:
        status, text, err = fetch_text(url)
        cached = False
        if err:
            # a 429 is the one answer that must slow us down rather than be retried sooner
            if status == 429:
                cache[url] = {"t": float((ent or {}).get("t") or 0),
                              "items": (ent or {}).get("items") or [],
                              "ttl": RATE_LIMITED_TTL_MIN, "rate_limited_at": now}
                _feed_cache_save(cache)
            log.fail(sid, "Feed %s (%s)" % (label, slug), url, err, status)
            return []
        items = []
        try:
            root = _xml_root(text)
            for it in root.iter("item"):
                items.append({"title": strip_tags(it.findtext("title") or ""),
                              "link": (it.findtext("link") or "").strip(),
                              "pub": it.findtext("pubDate")})
        except Exception as e:  # noqa: BLE001
            log.fail(sid, "Feed %s (%s)" % (label, slug), url, "xml parse: %s" % e, status)
            return []
        cache[url] = {"t": now, "items": items[:40]}
    out = []
    for rank, it in enumerate(items, 1):
        c = _cand(it["title"], lang=lang, source=sid, endpoint=url,
                  signal={"kind": "niche_feed", "niche": slug, "feed": label, "rank": rank,
                          "link": it.get("link"), "pub_date": it.get("pub"),
                          "cached": cached})
        if c:
            out.append(c)
    log.ok(sid, "Feed %s for %s%s" % (label, slug, " (cached)" if cached else ""),
           url, len(out), 0, status)
    return out


# A source family that has already failed twice in this run is not tried again. Twelve Apple
# storefronts timing out at 25 seconds each is minutes of a pass spent learning the same thing
# twelve times. The first two failures are recorded in full; the family is then dropped with one
# line saying so, so the payload shows a family outage rather than a dozen coincidences.
FAMILY_FAILS = {}
FAMILY_LIMIT = 2
_FAMILY_LOGGED = set()


def family_down(family):
    return FAMILY_FAILS.get(family, 0) >= FAMILY_LIMIT


def family_failed(family, log, label, url, reason=None):
    """Count one failure for the family, and record the drop once when it goes down."""
    FAMILY_FAILS[family] = FAMILY_FAILS.get(family, 0) + 1
    if FAMILY_FAILS[family] >= FAMILY_LIMIT and family not in _FAMILY_LOGGED:
        _FAMILY_LOGGED.add(family)
        log.fail("%s_family" % family, label, url,
                 "family dropped for the rest of this run after %d failures%s"
                 % (FAMILY_FAILS[family], "; last was %s" % reason if reason else ""), None)
    return FAMILY_FAILS[family]


def apple_charts(log, country, kind):
    sid = "apple_%s_%s" % (kind, country)
    chart, entity = {"apps": ("top-free", "apps"), "books": ("top-free", "books"),
                     "music": ("most-played", "songs"), "podcasts": ("top", "podcasts")}[kind]
    url = "https://rss.applemarketingtools.com/api/v2/%s/%s/%s/25/%s.json" % (country, kind, chart, entity)
    if family_down("apple"):
        return []
    status, data, err = fetch_json(url)
    if err:
        log.fail(sid, "Apple %s chart %s" % (kind, country), url, err, status)
        family_failed("apple", log, "Apple charts", url, err)
        return []
    out = []
    results = ((data or {}).get("feed") or {}).get("results") or []
    for rank, r in enumerate(results, 1):
        name = r.get("name") or ""
        artist = r.get("artistName") or ""
        title = ("%s - %s" % (name, artist)) if (kind in ("music", "podcasts") and artist) else name
        c = _cand(title, lang="en" if country in ("us", "gb", "in") else None, geo=country.upper(),
                  source=sid, endpoint=url,
                  signal={"kind": "apple_chart", "chart": kind, "country": country, "rank": rank,
                          "genres": [g.get("name") for g in (r.get("genres") or [])][:2],
                          "url": r.get("url")})
        if c:
            out.append(c)
    log.ok(sid, "Apple %s chart %s" % (kind, country), url, len(out), 0, status)
    return out


def hacker_news(log, limit=60):
    sid = "hackernews"
    url = "https://hacker-news.firebaseio.com/v0/topstories.json"
    status, ids, err = fetch_json(url)
    if err:
        log.fail(sid, "Hacker News top stories", url, err, status)
        return []
    out = []

    def one(i, rank):
        st, item, e = fetch_json("https://hacker-news.firebaseio.com/v0/item/%s.json" % i)
        if e or not item or not item.get("title"):
            return None
        return _cand(item["title"], lang="en", source=sid,
                     endpoint="https://hacker-news.firebaseio.com/v0/item/%s.json" % i,
                     signal={"kind": "hn", "rank": rank, "points": item.get("score"),
                             "comments": item.get("descendants"), "hn_id": i,
                             "url": item.get("url"), "age_hours": round(
                                 (now_iso_epoch() - (item.get("time") or 0)) / 3600.0, 1)})

    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(one, i, r) for r, i in enumerate(ids[:limit], 1)]
        for f in as_completed(futs):
            c = f.result()
            if c:
                out.append(c)
    log.ok(sid, "Hacker News top stories", url, len(out), 0, status)
    return out


def now_iso_epoch():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).timestamp()


def github_trending(log):
    sid = "github_trending"
    url = "https://github.com/trending?since=daily"
    status, html, err = fetch_text(url)
    if err:
        log.fail(sid, "GitHub trending repositories", url, err, status)
        return []
    out = []
    blocks = re.findall(r'<h2 class="h3 lh-condensed">(.*?)</article>', html, re.S)
    for rank, b in enumerate(blocks[:25], 1):
        m = re.search(r'href="/([^"/]+)/([^"/]+)"', b)
        if not m:
            continue
        repo = "%s/%s" % (m.group(1), m.group(2))
        stars = re.search(r'([\d,]+)\s*stars today', b)
        desc = re.search(r'<p class="col-9[^"]*">\s*(.*?)\s*</p>', b, re.S)
        c = _cand(repo, lang="en", source=sid, endpoint=url,
                  signal={"kind": "github_trending", "rank": rank,
                          "stars_today": int(stars.group(1).replace(",", "")) if stars else None,
                          "description": strip_tags(desc.group(1))[:160] if desc else "",
                          "url": "https://github.com/%s" % repo})
        if c:
            out.append(c)
    log.ok(sid, "GitHub trending repositories", url, len(out), 0, status)
    return out


def coingecko(log):
    sid = "coingecko"
    url = "https://api.coingecko.com/api/v3/search/trending"
    status, data, err = fetch_json(url)
    if err:
        log.fail(sid, "CoinGecko trending coins", url, err, status)
        return []
    out = []
    for rank, row in enumerate((data or {}).get("coins") or [], 1):
        it = row.get("item") or {}
        if not it.get("name"):
            continue
        chg = ((it.get("data") or {}).get("price_change_percentage_24h") or {}).get("usd")
        c = _cand("%s (%s)" % (it["name"], it.get("symbol", "").upper()), lang="en", source=sid,
                  endpoint=url, signal={"kind": "coingecko", "rank": rank,
                                        "market_cap_rank": it.get("market_cap_rank"),
                                        "change_24h_pct": chg})
        if c:
            out.append(c)
    log.ok(sid, "CoinGecko trending coins", url, len(out), 0, status)
    return out


def arxiv(log):
    sid = "arxiv"
    cats = ["cs.AI", "cs.LG", "cs.CL", "econ.GN", "q-bio.NC"]
    out = []
    for cat in cats:
        url = ("https://export.arxiv.org/api/query?search_query=cat:%s&sortBy=submittedDate"
               "&sortOrder=descending&max_results=15" % cat)
        status, text, err = fetch_text(url)
        if err:
            log.fail("%s_%s" % (sid, cat), "arXiv recent %s" % cat, url, err, status)
            continue
        try:
            root = _xml_root(text)
        except Exception as e:  # noqa: BLE001
            log.fail("%s_%s" % (sid, cat), "arXiv recent %s" % cat, url, "xml parse: %s" % e, status)
            continue
        n = 0
        for e in root.findall("{http://www.w3.org/2005/Atom}entry"):
            title = re.sub(r"\s+", " ", e.findtext("{http://www.w3.org/2005/Atom}title") or "").strip()
            c = _cand(title, lang="en", source="%s_%s" % (sid, cat), endpoint=url,
                      signal={"kind": "arxiv", "category": cat,
                              "published": e.findtext("{http://www.w3.org/2005/Atom}published")})
            if c:
                out.append(c)
                n += 1
        log.ok("%s_%s" % (sid, cat), "arXiv recent %s" % cat, url, n, 0, status)
    return out


def wiki_top(log, lang, project):
    """Wikimedia publishes the top-pageviews table with a lag, so yesterday is often still 404.
    Walk back up to four days and take the newest day that answers; record which day was used."""
    sid = "wiki_top_%s" % lang
    from datetime import timedelta
    base = now_iso_dt()
    status, data, err, used = None, None, None, None
    for back in (1, 2, 3, 4):
        day = base - timedelta(days=back)
        url = "https://wikimedia.org/api/rest_v1/metrics/pageviews/top/%s/all-access/%s/%02d/%02d" % (
            project, day.year, day.month, day.day)
        status, data, err = fetch_json(url)
        if not err:
            used = day.strftime("%Y-%m-%d")
            break
        if status != 404:
            break
    if err:
        log.fail(sid, "Wikipedia top articles %s" % lang, url, err, status)
        return []
    out = []
    arts = (((data or {}).get("items") or [{}])[0]).get("articles") or []
    rank = 0

    for a in arts:
        art = a.get("article") or ""
        if WIKI_SKIP.match(art) or NS.match(art):
            continue
        rank += 1
        if rank > WIKI_TOP_CAP.get(lang, WIKI_TOP_CAP_DEFAULT):
            break
        title = art.replace("_", " ")
        c = _cand(title, lang=lang, source=sid, endpoint=url,
                  signal={"kind": "wiki_top", "lang": lang, "project": project, "rank": rank,
                          "views": a.get("views"), "article": art})
        if c:
            out.append(c)
    log.ok(sid, "Wikipedia top articles %s (%s)" % (lang, used or "no day answered"),
           url, len(out), 0, status)
    return out


def now_iso_dt():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc)


def pubmed_counts(log):
    """Recent publication counts per health and science query. A field signal, not a topic."""
    out = []
    for term, field in PUBMED_TERMS:
        sid = "pubmed_%s" % re.sub(r"\W+", "_", term)[:24]
        url = ("https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi?db=pubmed&retmode=json"
               "&datetype=pdat&reldate=30&term=%s" % term.replace(" ", "+"))
        status, data, err = fetch_json(url)
        if err:
            log.fail(sid, "PubMed recent papers: %s" % term, url, err, status)
            continue
        cnt = (((data or {}).get("esearchresult") or {}).get("count"))
        out.append({"query": term, "field": field, "papers_last_30d": int(cnt) if cnt else None,
                    "endpoint": url, "fetched_at": now_iso()})
        log.ok(sid, "PubMed recent papers: %s" % term, url, 1, 0, status)
    return out


def load_world_feeds(path="data/world_feeds.json"):
    """The world-language outlets, read from configuration so the list can be edited, not coded."""
    try:
        with open(path) as f:
            d = json.load(f)
    except Exception:  # noqa: BLE001
        return []
    return [x for x in (d.get("feeds") or []) if x.get("url") and x.get("lang")]


def load_specialist_feeds(path="data/niche_feeds.json"):
    """Per-property beat sources: a topic from one of these belongs to that property by construction."""
    try:
        with open(path) as f:
            d = json.load(f)
    except Exception:  # noqa: BLE001
        return []
    return [x for x in (d.get("feeds") or [])
            if x.get("url") and x.get("lang") and x.get("property")]


AGE_LIMIT_HOURS = 24
PROPERTY_NEWS_MAX_AGE_HOURS = 168  # a week: the same window the demand axis reads, applied before scoring
AGE_DROPS = {}


def _item_time(it):
    """The item's own timestamp, whichever element the feed uses, or None when it gives none."""
    from email.utils import parsedate_to_datetime
    for tag in ("pubDate", "published", "updated", "date"):
        raw = it.findtext(tag) or it.findtext("{http://www.w3.org/2005/Atom}%s" % tag)
        if not raw:
            continue
        raw = raw.strip()
        try:
            dt = parsedate_to_datetime(raw)
        except Exception:  # noqa: BLE001
            try:
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except Exception:  # noqa: BLE001
                continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    return None


def specialist_feed(log, spec, limit=10):
    """A property's own beat source. Same reader as a world feed, but the topic is bound to the
    property instead of being routed by the niche fitter, so an architecture feed cannot land on a
    politics blog and a deals feed cannot land on a science one."""
    label = "Beat feed %s -> %s" % (spec.get("outlet") or spec.get("url"), spec["property"])
    items = world_feed(log, spec, limit, label=label)
    for it in items:
        it["forced_property"] = spec["property"]
    return items


NEWS_EXTRA_BUDGET = 30
# 2026-12-31 (A-132): the news-read budget was the literal 55 in the call, and the same per_field=3
# that reserves seats also capped the read: the fourth row of a field was never searched, and a row
# that was never searched was reported as "no news coverage fetched" - a message that blames the
# provider for a cap. Measured on 05:50:48Z: 18 of 22 watchlist rows were field ai, and Google News
# answered 901 of 902 calls with 200. The budget is a setting now, raised so every field keeps its
# three and the rest is filled by score instead of by taking seats from another field.
NEWS_BUDGET = int(os.environ.get("TREND_NEWS_BUDGET") or 100)
NEWS_PER_FIELD = int(os.environ.get("TREND_NEWS_PER_FIELD") or 3)
# The seat cap is its own number and was a literal in two places. Named here so the payload reports
# what actually runs, instead of a buried 3 that a later edit can leave behind.
SEAT_PER_FIELD = int(os.environ.get("TREND_SEAT_PER_FIELD") or 3)


def specialist_reach(ranked, measure_set, built, items, cut=90, watch=None, capped=None):
    """Where each per-property beat source's candidates ended up.

    A source that is read and never arrives looks exactly like a working source in the counts. Every
    candidate from one of these feeds is reported with its pre_rank position, whether it was measured
    at all, and the score it got, so a feed that is decoration says so in the payload.
    """
    pos = {it["title"]: i + 1 for i, it in enumerate(ranked)}
    measured = {it["title"] for it in measure_set}
    # built is only the topics that passed the gates and the per-blog cap. A candidate that was
    # scored and then held back sits in the watchlist or in the capped list with its score and the
    # reason, so every list is read, and the place it ended up is recorded.
    scored, where = {}, {}
    for label, group in (("feed_pool", built), ("watchlist", watch or []), ("capped_by_blog", capped or [])):
        for b in group:
            t = b.get("title")
            if t not in scored:
                scored[t] = b.get("score")
                where[t] = (label, b.get("not_ranked_because") or b.get("dropped_by"))
    feed = {r.get("title") for r in items}
    rows = []
    by_status = {}
    for it in ranked:
        prop = it.get("forced_property")
        if not prop:
            continue
        rank = pos.get(it["title"])
        was_measured = it["title"] in measured
        sc = scored.get(it["title"])
        if not was_measured:
            status, reason = "not_measured", "outside the top %d by pre_rank and not rescued" % cut
        elif it["title"] not in scored:
            status, reason = "measured_no_score", "build() raised before it produced a result; see the scoring failures in sources"
        elif sc is None:
            status, reason = "measured_no_score", "no scoring component could be computed for it"
        else:
            status, reason = "scored", None
        place, held = where.get(it["title"], (None, None))
        by_status[status] = by_status.get(status, 0) + 1
        rows.append({"property": prop, "title": it.get("title"), "pre_rank": rank,
                     "inside_cut": bool(rank and rank <= cut), "measured": was_measured,
                     "status": status, "reason": reason, "held_in": place,
                     "not_ranked_because": held if place != "feed_pool" else None,
                     "score": sc, "in_feed": it["title"] in feed})
    rows.sort(key=lambda r: r.get("pre_rank") or 10 ** 6)
    by_prop = {}
    for r in rows:
        p = by_prop.setdefault(r["property"], {"candidates": 0, "best_pre_rank": None,
                                               "best_score": None, "in_feed": 0})
        p["candidates"] += 1
        if p["best_pre_rank"] is None or (r["pre_rank"] or 10 ** 6) < p["best_pre_rank"]:
            p["best_pre_rank"] = r["pre_rank"]
        if r["score"] is not None and (p["best_score"] is None or r["score"] > p["best_score"]):
            p["best_score"] = r["score"]
        if r["in_feed"]:
            p["in_feed"] += 1
    return {"cut": cut,
            "note": "the top %d by pre_rank are measured at all, plus the per-property rescue. status is "
                    "one of three: not_measured (never entered scoring; score null), measured_no_score "
                    "(entered scoring, no score came out; reason says why), scored (held_in says where it ended: feed_pool, watchlist or capped_by_blog, with not_ranked_because). rows lists every "
                    "candidate, none cut." % cut,
            "candidates": len(rows), "rows_listed": len(rows),
            "by_status": by_status, "by_property": by_prop, "rows": rows}


def world_feed(log, feed, limit=10, label=None):
    """One world-language outlet, read as candidates in its own language.

    The language is the point: a French headline arrives labelled fr, so it routes to the French
    property without a translation guess. A dead feed is dropped by the family breaker like any other
    source instead of being retried to the end of the pass.

    An item older than AGE_LIMIT_HOURS is dropped before it can become a candidate, and the count is
    recorded per feed: a feed that keeps serving the same week-old list would otherwise hand us the
    same topic every pass. An item with no timestamp is kept and counted as undated, because a
    missing date is not evidence that the item is old.
    """
    lang, url = feed["lang"], feed["url"]
    outlet = feed.get("outlet") or url
    name = label or "World feed %s (%s)" % (outlet, lang)
    fam = "wfeed_%s" % lang
    sid = "wfeed_%s_%s" % (lang, re.sub(r"[^a-z0-9]+", "_", outlet.lower())[:20])
    if family_down(fam):
        return []
    status, text, err = fetch_text(url, timeout=20)
    if err:
        log.fail(sid, name, url, err, status)
        family_failed(fam, log, "World feeds %s" % lang, url, err)
        return []
    heads = []
    try:
        root = _xml_root(text)
        for it in root.iter("item"):
            t = strip_tags(it.findtext("title") or "")
            if t:
                heads.append((t, it.findtext("link") or "", _item_time(it)))
        for it in root.iter("{http://www.w3.org/2005/Atom}entry"):
            t = strip_tags(it.findtext("{http://www.w3.org/2005/Atom}title") or "")
            if t:
                heads.append((t, it.findtext("{http://www.w3.org/2005/Atom}link") or "", _item_time(it)))
    except Exception as e:  # noqa: BLE001
        log.fail(sid, name, url, "unparseable: %s" % str(e)[:80], status)
        family_failed(fam, log, "World feeds %s" % lang, url, "unparseable")
        return []
    out = []
    dropped_old = undated = 0
    newest_hours = None
    now = datetime.now(timezone.utc)
    for t, link, when in heads:
        if when is None:
            undated += 1
        else:
            age = (now - when).total_seconds() / 3600.0
            newest_hours = age if newest_hours is None else min(newest_hours, age)
            if age > AGE_LIMIT_HOURS:
                dropped_old += 1
                continue
        if len(out) >= limit:
            continue
        c = _cand(t, lang=lang, source=sid, endpoint=url,
                  signal={"kind": "world_feed", "outlet": outlet, "lang": lang, "link": link,
                          "published_at": when.isoformat() if when else None})
        if c:
            out.append(c)
    AGE_DROPS[sid] = {"source": sid, "outlet": outlet, "lang": lang, "endpoint": url,
                      "fetched_at": now.isoformat().replace("+00:00", "Z"),
                      "items_in_feed": len(heads), "kept": len(out),
                      "dropped_older_than_limit": dropped_old, "undated": undated,
                      "newest_hours": round(newest_hours, 1) if newest_hours is not None else None}
    log.ok(sid, name, url, len(out), dropped_old, status)
    return out


def discover(log, workers=10):
    AGE_DROPS.clear()
    cands = []
    jobs = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for g in TREND_GEOS:
            jobs.append(ex.submit(google_trends, log, g))
        for hl, gl, ceid, label in GNEWS_EDITIONS:
            jobs.append(ex.submit(google_news, log, hl, gl, ceid, label))
        # 2026-12-23: one query per field, not one per property (see field_news)
        for field in sorted(FIELDS):
            if field in FIELD_NEWS_SKIP:
                continue
            jobs.append(ex.submit(field_news, log, field))
        # A property with no match terms used to disappear in silence: property_news returned an empty
        # list and logged nothing, so four of the estate's blogs sat in the index unqueried and
        # unroutable with no trace anywhere. They are named here every run until they are wired.
        #
        # 2026-12-25: one row, not one per property. The run now reads the estate's own registry of
        # 116 properties instead of the engine's drifted copy of 68, and 41 of the 47 it had never
        # seen carry no seeds. Forty-one failure rows a pass would bury the failures that matter, so
        # the list is one row that names them all: the fact is kept, the flood is not.
        unseeded = [p.get("slug") for p in (load_property_list() or [])
                    if not (p.get("match_terms") or [])]
        if unseeded:
            log.fail("seeds", "%d properties in the registry carry no seeds" % len(unseeded),
                     "data/properties.json", ", ".join(unseeded), None)
        cache = _feed_cache()
        for slug, label, url, lang in NICHE_FEEDS:
            jobs.append(ex.submit(niche_feed, log, slug, label, url, lang, cache))
        for label, url, lang in ARABIC_DESKS:
            jobs.append(ex.submit(niche_feed, log, "ar_desk", label, url, lang, cache))
        for c, k in APPLE:
            jobs.append(ex.submit(apple_charts, log, c, k))
        for lang, proj in WIKI_TOPS:
            jobs.append(ex.submit(wiki_top, log, lang, proj))
        for feed in load_world_feeds():
            jobs.append(ex.submit(world_feed, log, feed))
        for spec in load_specialist_feeds():
            jobs.append(ex.submit(specialist_feed, log, spec))
        jobs.append(ex.submit(hacker_news, log, 60))
        jobs.append(ex.submit(github_trending, log))
        jobs.append(ex.submit(coingecko, log))
        jobs.append(ex.submit(arxiv, log))
        for f in as_completed(jobs):
            try:
                cands.extend(f.result() or [])
            except Exception as e:  # noqa: BLE001
                log.fail("discover", "discovery job", "-", e)
    _feed_cache_save(cache)
    signals = pubmed_counts(log)
    return cands, signals

# ==================== measure.py ====================
import re
import statistics
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone


POS_EN = ["win", "wins", "record", "breakthrough", "boost", "surge", "rise", "gain", "growth", "success",
          "approved", "agreement", "deal", "rescue", "recover", "hope", "best", "top", "launch", "opens",
          "celebrate", "champion", "saves", "saved", "improve", "strong", "profit", "cut", "relief"]
NEG_EN = ["dead", "death", "dies", "killed", "kill", "crash", "crisis", "warn", "warning", "fear", "risk",
          "fall", "falls", "drop", "plunge", "loss", "losses", "attack", "war", "strike", "protest", "ban",
          "lawsuit", "sued", "recall", "outbreak", "storm", "flood", "fire", "inflation", "layoff",
          "layoffs", "fraud", "scam", "arrest", "jailed", "collapse", "shortage", "hike", "slump"]
POS_AR = ["نجاح", "نجح", "ارتفاع", "يرتفع", "قفزة", "أرباح", "تقدم", "اكتشاف", "جائزة", "فوز", "يفوز",
          "بطولة", "تحسن", "اتفاق", "صفقة", "إنقاذ", "أمل", "أفضل", "افتتاح", "إنجاز", "شفاء"]
NEG_AR = ["وفاة", "مات", "قتل", "قتلى", "أزمة", "تحذير", "خطر", "انهيار", "هبوط", "انخفاض", "خسائر",
          "هجوم", "حرب", "إضراب", "احتجاج", "حظر", "قضية", "استدعاء", "وباء", "عاصفة", "فيضان", "حريق",
          "تضخم", "تسريح", "احتيال", "نصب", "اعتقال", "سجن", "نقص", "ارتفاع الأسعار"]

FRAMES = {
    "howto": ["how to", "how do", "steps", "guide", "way to", "tips", "كيف", "إزاي", "طريقة", "خطوات", "دليل"],
    "why": ["why", "what is", "explained", "explainer", "meaning", "لماذا", "ليه", "ما هو", "شرح", "معنى"],
    "numbers": ["price", "cost", "salary", "rate", "percent", "%", "billion", "million", "سعر", "تكلفة",
                "راتب", "نسبة", "مليار", "مليون", "جنيه", "ريال", "دولار"],
    "compare": ["vs", "versus", "best", "top", "review", "compared", "أفضل", "مقارنة", "مراجعة", "ضد"],
    "safety": ["warning", "risk", "danger", "safe", "recall", "outbreak", "تحذير", "خطر", "آمن", "استدعاء"],
    "opinion": ["opinion", "analysis", "why it matters", "column", "editorial", "رأي", "تحليل", "تعليق", "مقال"],
    "reaction": ["react", "backlash", "criticis", "apolog", "ردود", "هجوم", "انتقاد", "اعتذار"],
    "result": ["score", "result", "beat", "defeat", "win over", "نتيجة", "فوز", "خسارة", "هدف"],
}


def _epoch(s):
    for fmt in ("%a, %d %b %Y %H:%M:%S %Z", "%a, %d %b %Y %H:%M:%S %z"):
        try:
            d = datetime.strptime(s, fmt)
            if d.tzinfo is None:
                d = d.replace(tzinfo=timezone.utc)
            return d.timestamp()
        except Exception:  # noqa: BLE001
            continue
    return None


def age_hours(pub_date):
    if not pub_date:
        return None
    e = _epoch(pub_date)
    if not e:
        return None
    return round((datetime.now(timezone.utc).timestamp() - e) / 3600.0, 1)


def sentiment(headlines):
    """Lexicon read over the headlines we actually fetched. Every counted word is returned."""
    pos_words, neg_words = [], []
    for h in headlines:
        low = (h or "").lower()
        for w in (POS_AR if is_arabic(low) else POS_EN):
            if w in low:
                pos_words.append(w)
        for w in (NEG_AR if is_arabic(low) else NEG_EN):
            if w in low:
                neg_words.append(w)
    p, n = len(pos_words), len(neg_words)
    total = p + n
    if total == 0:
        return {"label": "neutral", "score": 0.0, "positive_hits": 0, "negative_hits": 0,
                "positive_words": [], "negative_words": [], "basis": "no sentiment words in %d headlines" % len(headlines),
                "headlines_used": len(headlines)}
    score = round((p - n) / float(total), 3)
    label = "positive" if score > 0.2 else ("negative" if score < -0.2 else "mixed" if p and n else "neutral")
    return {"label": label, "score": score, "positive_hits": p, "negative_hits": n,
            "positive_words": sorted(set(pos_words))[:8], "negative_words": sorted(set(neg_words))[:8],
            "basis": "lexicon over %d fetched headlines" % len(headlines), "headlines_used": len(headlines)}


def frames_in(headlines):
    counts = {}
    for h in headlines:
        low = (h or "").lower()
        for frame, words in FRAMES.items():
            if any(w in low for w in words):
                counts[frame] = counts.get(frame, 0) + 1
    return counts


# ---------------------------------------------------------------- Wikipedia
def wiki_search(lang, query):
    url = ("https://%s.wikipedia.org/w/rest.php/v1/search/page?q=%s&limit=1"
           % (lang, urllib.parse.quote(query)))
    status, data, err = fetch_json(url)
    if err:
        return None, url, err
    pages = (data or {}).get("pages") or []
    if not pages:
        return None, url, None
    return pages[0].get("title"), url, None


def wiki_search_alts(lang, query, limit=5):
    """The encyclopedia's own ranking for a wording, not only its first answer.

    2026-12-29 06:07 (main): one article per story ties nothing to anything - eight rows carried eight
    different subjects and no two of them could ever meet. The same single request returns five
    candidates, so the stories a headline names can travel with it at no extra cost. Only titles that
    carry a word of the story's own subject are kept; a neighbouring article that merely shares a
    descriptive word is not a subject and would link two unrelated stories.
    """
    url = ("https://%s.wikipedia.org/w/rest.php/v1/search/page?q=%s&limit=%d"
           % (lang, urllib.parse.quote(query), max(1, limit)))
    status, data, err = fetch_json(url)
    if err:
        return [], url, err
    pages = (data or {}).get("pages") or []
    return [p.get("title") for p in pages if p.get("title")], url, None


def wiki_series(lang, article, days=10):
    end = datetime.now(timezone.utc).date() - timedelta(days=1)
    start = end - timedelta(days=days)
    art = urllib.parse.quote(article.replace(" ", "_"), safe="")
    url = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/%s.wikipedia/all-access/user/%s"
           "/daily/%s/%s" % (lang, art, start.strftime("%Y%m%d"), end.strftime("%Y%m%d")))
    status, data, err = fetch_json(url)
    if err:
        return None, url, err
    items = (data or {}).get("items") or []
    series = [{"date": i["timestamp"][:8], "views": i["views"]} for i in items]
    if not series:
        return None, url, "empty series"
    views = [s["views"] for s in series]
    last = views[-1]
    prev = views[:-1] or [0]
    med = statistics.median(prev) if prev else 0
    ratio = round(last / med, 2) if med else None
    slope = 0.0
    if len(views) >= 3:
        xs = list(range(len(views)))
        mx = sum(xs) / len(xs)
        mv = sum(views) / len(views)
        den = sum((x - mx) ** 2 for x in xs) or 1
        slope = round(sum((x - mx) * (v - mv) for x, v in zip(xs, views)) / den, 1)
    return {"article": article, "lang": lang, "views_24h": last, "median_prev_days": med,
            "ratio_vs_median": ratio, "slope_views_per_day": slope, "days": len(series),
            "series": series, "peak": max(views), "sum_window": sum(views)}, url, None


def _wiki_lang_attribution(measure_set, wiki_map, built):
    """Which language's search supplied the entity behind each published row. Read-only, never raises.

    A row can publish on an entity only one language found (that search is the one that paid off) or on
    an entity both found (either search would have). used_* names the series the score took. Rows that
    published with no article at all are counted as none, not hidden.
    """
    out = {"rows": 0, "ar_only": 0, "en_only": 0, "both": 0, "none": 0, "used_ar": 0, "used_en": 0,
           "note": "counted over the published rows: which language's search found the article the row "
                   "scored on (ar_only/en_only = one search alone would have found it, both = either "
                   "would), and used_* = the language whose pageview series the score took"}
    try:
        published = {b.get("title") for b in (built or [])}
        for it in (measure_set or []):
            if it.get("title") not in published:
                continue
            out["rows"] += 1
            w = (wiki_map or {}).get(it.get("key")) or {}
            langs = sorted(w.keys())
            if not langs:
                out["none"] += 1
                continue
            if langs == ["ar"]:
                out["ar_only"] += 1
            elif langs == ["en"]:
                out["en_only"] += 1
            else:
                out["both"] += 1
            best = max(w.values(), key=lambda x: x.get("views_24h") or 0)
            if best.get("lang") == "ar":
                out["used_ar"] += 1
            elif best.get("lang") == "en":
                out["used_en"] += 1
    except Exception as e:  # noqa: BLE001
        out["error"] = "%s: %s" % (type(e).__name__, e)
    return out


def measure_wiki(log, item, langs):
    out = {}
    for lang in langs:
        titles, search_url, err = wiki_search_alts(lang, item["title"], 5)
        if err:
            log.fail("wiki_search_%s" % lang, "Wikipedia search %s" % lang, search_url, err)
            continue
        # 2027-01-02: the search half of this pass was invisible in the payload. log.ok was only ever
        # reached after a pageview fetch succeeded, so a cycle showed one failed search per language and
        # no successful one, and the requests that dominate the pass could not be counted at all - a
        # search that found nothing still cost a request and left no record. Counted here, on both
        # branches, so "the calls went down" is a measurement and not a claim.
        log.ok("wiki_search_%s" % lang, "Wikipedia search %s" % lang, search_url, len(titles), 0,
               note=None if titles else "no article")
        if not titles:
            continue
        title = titles[0]
        # A second subject only when the article's own title carries a word of the story's subject:
        # the strong test wiki_resolve already uses. A weak neighbour would link two unrelated stories.
        _subject = set(subject_words(item["title"])) or set(entity_words(item["title"]))
        _alts = [t for t in titles[1:] if _subject & set(_norm_words(t))][:3]
        series, url, err2 = wiki_series(lang, title)
        if err2:
            log.fail("wiki_pv_%s" % lang, "Wikipedia pageviews %s" % lang, url, err2)
            continue
        series["resolved_title"] = title
        if _alts:
            series["alt_titles"] = _alts
        series["endpoint"] = url
        series["search_endpoint"] = search_url
        series["fetched_at"] = now_iso()
        out[lang] = series
        log.ok("wiki_pv_%s" % lang, "Wikipedia pageviews %s" % lang, url, 1, 0)
    return out


# ---------------------------------------------------------------- Google News
def gnews_search(log, query, hl, gl, ceid, label):
    sid = "gnews_search_%s_%s" % (gl, hl)
    url = ("https://news.google.com/rss/search?q=%s&hl=%s&gl=%s&ceid=%s"
           % (urllib.parse.quote(query), hl, gl, ceid))
    status, text, err = fetch_text(url)
    if err:
        log.fail(sid, "Google News search %s/%s" % (label, query[:30]), url, err, status)
        return None
    import xml.etree.ElementTree as ET
    try:
        root = _xml_root(text)
    except Exception as e:  # noqa: BLE001
        log.fail(sid, "Google News search %s/%s" % (label, query[:30]), url, "xml parse: %s" % e, status)
        return None
    heads, outlets, newest = [], [], None
    for item in root.iter("item"):
        t = strip_tags(item.findtext("title") or "")
        outlet = ""
        if " - " in t:
            t, outlet = t.rsplit(" - ", 1)
        heads.append(t)
        if outlet:
            outlets.append(outlet)
        pd = item.findtext("pubDate")
        if pd:
            e = _epoch(pd)
            if e and (newest is None or e > newest):
                newest = e
    log.ok(sid, "Google News search %s" % label, url, len(heads), 0, status)
    return {"query": query, "edition": label, "lang": hl, "geo": gl,
            "articles": len(heads), "outlets": sorted(set(outlets))[:25],
            "outlet_count": len(set(outlets)),
            "newest_hours": round((datetime.now(timezone.utc).timestamp() - newest) / 3600.0, 1) if newest else None,
            "headlines": heads[:15], "endpoint": url, "fetched_at": now_iso()}


GDELT_PAUSES = (2, 6, 15)   # seconds between attempts: a rate limit wants a pause, not a retry


def gdelt_cache_path():
    return os.path.join(DATA, "gdelt_cache.json")


def gdelt_cache_read():
    try:
        with open(gdelt_cache_path()) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def gdelt_cache_write(cache):
    try:
        os.makedirs(DATA, exist_ok=True)
        tmp = gdelt_cache_path() + ".tmp"
        with open(tmp, "w") as f:
            json.dump(cache, f, ensure_ascii=False)
        os.replace(tmp, gdelt_cache_path())
    except Exception:  # noqa: BLE001
        pass


def gdelt(log, query, sourcelang=None):
    """The global read on one topic, waiting out a rate limit and keeping the last good answer.

    GDELT answers a burst with 429 rather than a payload, so immediate retries are just repeated
    rejections. The attempts pause 2, 6 then 15 seconds. When all of them fail, the last good payload
    for this query comes back marked stale with its age in hours, so a rate limit degrades the run to
    older cross-language signal instead of silently dropping a source.
    """
    q = query if not sourcelang else "%s sourcelang:%s" % (query, sourcelang)
    url = ("https://api.gdeltproject.org/api/v2/doc/doc?query=%s&mode=artlist&format=json"
           "&maxrecords=25&timespan=2d&sort=hybridrel" % urllib.parse.quote(q))
    data, err, status, attempts = None, None, None, 0
    for pause in (0,) + GDELT_PAUSES:
        if pause:
            time.sleep(pause)
        status, data, err = fetch_json(url, retries=1)
        attempts += 1
        if not err:
            break
    if err:
        hit = (gdelt_cache_read() or {}).get(q) or {}
        kept = hit.get("payload") or {}
        if kept:
            age = None
            try:
                then = datetime.fromisoformat(hit["fetched_at"].replace("Z", "+00:00"))
                age = round((datetime.now(timezone.utc) - then).total_seconds() / 3600.0, 1)
            except Exception:  # noqa: BLE001
                age = None
            log.fail("gdelt", "GDELT article list", url,
                     "%s after %d attempts; serving the last good payload from %s (%s h old)"
                     % (err, attempts, hit.get("fetched_at"), age), status)
            return dict(kept, query=q, endpoint=url, fetched_at=hit.get("fetched_at"),
                        stale=True, age_hours=age, last_good_at=hit.get("fetched_at"),
                        attempts=attempts, error=str(err)[:160])
        log.fail("gdelt", "GDELT article list", url, "%s after %d attempts, nothing cached" % (err, attempts), status)
        return None
    arts = (data or {}).get("articles") or []
    out = {"query": q, "articles": len(arts),
            "domains": sorted({a.get("domain") for a in arts if a.get("domain")})[:20],
            "countries": sorted({a.get("sourcecountry") for a in arts if a.get("sourcecountry")})[:20],
            "languages": sorted({a.get("language") for a in arts if a.get("language")})[:10],
            "sample": [{"title": a.get("title"), "domain": a.get("domain"), "url": a.get("url")} for a in arts[:8]],
            "endpoint": url, "fetched_at": now_iso(), "stale": False, "age_hours": 0.0,
            "attempts": attempts}
    # keep the good read so a later rate limit can serve it with its age instead of losing the source
    cache = gdelt_cache_read()
    cache[q] = {"fetched_at": out["fetched_at"],
                "payload": {k: v for k, v in out.items()
                            if k not in ("endpoint", "attempts", "stale", "age_hours")}}
    if len(cache) > 40:
        for k in sorted(cache, key=lambda k: cache[k].get("fetched_at") or "")[:-40]:
            cache.pop(k, None)
    gdelt_cache_write(cache)
    return out


def enrich(log, items, workers=8):
    """Phase two: Wikipedia series in up to three languages, plus Google News counts in en and ar."""
    def wiki_job(it):
        langs = [it["lang"]] if it.get("lang") in ("ar", "en") else []
        for l in ("en", "ar"):
            if l not in langs:
                langs.append(l)
        return it["key"], measure_wiki(log, it, langs[:3])

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(wiki_job, it) for it in items]
        for f in as_completed(futs):
            try:
                key, res = f.result()
                wiki_by_key[key] = res
            except Exception as e:  # noqa: BLE001
                log.fail("wiki_enrich", "Wikipedia enrichment", "-", e)
    return wiki_by_key


wiki_by_key = {}


def news_enrich(log, items, workers=4):
    out = {}
    def job(it):
        res = {"en": None, "ar": None}
        res["en"] = gnews_search(log, it["title"], "en-US", "US", "US:en", "US/English")
        q = it.get("title_ar") or it["title"]
        res["ar"] = gnews_search(log, q, "ar", "EG", "EG:ar", "Egypt/Arabic")
        return it["key"], res

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(job, it) for it in items]
        for f in as_completed(futs):
            try:
                k, r = f.result()
                out[k] = r
            except Exception as e:  # noqa: BLE001
                log.fail("gnews_enrich", "Google News enrichment", "-", e)
    return out

# ==================== published.py ====================
import json
import os
import re


_STOP_WORDS = (
    "the and for with from that this what when where which how why who its his her their our your"
    " new news report reports said says after before over under more most about into than then"
    " في من على عن الى إلى مع هذا هذه ذلك التي الذي كشف تكشف تطور تطورت اعلن أعلن تعلن قالت قال"
    " بعد قبل بين حول خلال ضد عند لكن كما وهو وهي يوم عام سنة شهر اليوم الان الآن اول أول"
    " صور صورة بالفيديو فيديو تفاصيل تعرف اعرف كيف لماذا ماذا هل ما هو هي"
)
STOP = frozenset(norm(w) for w in _STOP_WORDS.split())

# Words that say what a story is about, not which story it is. A shared phrase like "الذكاء الاصطناعي"
# appears in half the AI posts on the estate, so it cannot prove that a topic was already covered.
GENERIC_WORDS = frozenset(norm(w) for w in (
    "الذكاء الاصطناعي artificial intelligence ai الذكاء الاصطناعى "
    "الحكومة الحكومه الأمريكية الامريكيه امريكا أمريكا واشنطن "
    "شركات شركة ادوات اداة أداة تطبيق تطبيقات "
    "صور صورة جديدة جديد تقرير تقارير تفاصيل "
    "government companies report photos new tool tools app").split())


def blogmap(path="data/blogmap.json"):
    """Property slug -> the blog host that actually publishes its articles."""
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def _tokens(text):
    return {w for w in norm(text or "").split() if len(w) > 3 and w not in STOP}


def _bigrams(text):
    words = [w for w in norm(text or "").split() if w not in STOP]
    return {" ".join(words[i:i + 2]) for i in range(len(words) - 1)}


def feed_posts(host, limit=40):
    """Recent posts on one blog, straight from the blog's own feed."""
    url = "https://%s/feeds/posts/default?alt=json&max-results=%d" % (host, limit)
    status, data, err = fetch_json(url)
    if err or not isinstance(data, dict):
        return [], url, err or "no feed"
    out = []
    for e in ((data.get("feed") or {}).get("entry") or []):
        title = ((e.get("title") or {}).get("$t") or "").strip()
        link = ""
        for l in (e.get("link") or []):
            if l.get("rel") == "alternate":
                link = l.get("href") or ""
                break
        published = ((e.get("published") or {}).get("$t") or "").strip()
        body = ""
        for k in ("summary", "content"):
            v = (e.get(k) or {}).get("$t") or ""
            if v:
                body = re.sub(r"<[^>]+>", " ", v)
                break
        if title:
            out.append({"title": title, "url": link, "published": published,
                        "body": re.sub(r"\s+", " ", body)[:3000]})
    return out, url, None


def match(topic_title, topic_ar, posts, rare=None, need=2):
    """The published post that covers this topic, if there is one.

    The publishing line rewrites headlines, so the test is not a repeated title. A post covers a
    topic when they share words that are rare in this run's own list: an entity or a specific
    subject, never the words every story in the field uses. One rare word plus one more shared word
    is enough; two rare words always are.
    """
    tt = _tokens(topic_title) | _tokens(topic_ar)
    core = tt - GENERIC_WORDS
    if not core:
        return None
    rare = rare or set()
    tb = _bigrams(topic_title) | _bigrams(topic_ar)
    best = None
    for p in posts:
        pt = _tokens(p["title"]) | _tokens(p.get("body"))
        shared = (tt & pt) - GENERIC_WORDS
        if not shared:
            continue
        distinctive = shared & rare
        phrase = {x for x in (tb & _bigrams(p["title"])) if x not in GENERIC_WORDS}
        coverage = len(shared) / float(len(core))
        ok = (len(distinctive) >= 2) or (len(distinctive) >= 1 and len(shared) >= need) or phrase
        if not ok or coverage < 0.2:
            continue
        score = 3 * len(distinctive) + len(shared) + 2 * len(phrase)
        if best is None or score > best[0]:
            best = (score, p, sorted(shared)[:5], sorted(distinctive)[:3], sorted(phrase)[:2],
                    round(coverage, 2))
    if not best:
        return None
    return {"post": best[1], "shared_words": best[2], "distinctive": best[3],
            "shared_phrases": best[4], "coverage": best[5], "score": best[0]}


def taken(built, log=None, limit=40):
    """Mark every ranked topic a blog has already published, and say how many were checked."""
    bmap = blogmap()
    wanted = sorted({b.get("target_blog") for b in built if b.get("target_blog")})
    posts = {}
    checked = seen = failed = 0
    for slug in wanted:
        host = (bmap.get(slug) or {}).get("blog")
        if not host:
            continue
        items, url, err = feed_posts(host, limit)
        if err:
            failed += 1
            if log is not None:
                log.fail("blog_feed_%s" % slug, "Blog feed %s" % slug, url, err)
            continue
        checked += 1
        seen += len(items)
        posts[slug] = items
    # Words that appear in only a couple of this run's topics are the distinctive ones. A word that
    # runs through many topics says what the field is, not which story it is.
    freq = {}
    for b in built:
        for w in _tokens(b["title"]) | _tokens(b.get("title_ar")):
            freq[w] = freq.get(w, 0) + 1
    rare = {w for w, n in freq.items() if n <= 2}
    matches = []
    # One post covers one topic and one topic is covered by one post: without this, a single AI
    # article marks every AI topic on the blog as taken.
    claimed = set()
    pairs = []
    for idx, b in enumerate(built):
        slug = b.get("target_blog")
        if slug not in posts:
            continue
        m = match(b["title"], b.get("title_ar"), posts[slug], rare)
        if m:
            pairs.append((m["score"], idx, m))
    pairs.sort(key=lambda x: -x[0])
    chosen = {}
    for score, idx, m in pairs:
        url = m["post"]["url"]
        if idx in chosen or url in claimed:
            continue
        chosen[idx] = m
        claimed.add(url)
    for b in built:
        slug = b.get("target_blog")
        if slug not in posts:
            continue
        m = chosen.get(built.index(b))
        if not m:
            continue
        b["taken"] = {"blog": slug, "url": m["post"]["url"],
                      "published": m["post"]["published"], "post_title": m["post"]["title"],
                      "matched_on": m["distinctive"] + [w for w in m["shared_words"]
                                                       if w not in m["distinctive"]][:2],
                      "matched_at": now_iso()}
        matches.append({"topic": b["title"], "score": b["score"], "blog": slug,
                        "post": m["post"]["title"], "url": m["post"]["url"],
                        "published": m["post"]["published"],
                        "matched_on": m["distinctive"] + [w for w in m["shared_words"]
                                                          if w not in m["distinctive"]][:2],
                        "coverage": m["coverage"]})
    return {"checked_at": now_iso(), "blogs_checked": checked, "blogs_failed": failed,
            "posts_seen": seen, "matched": len(matches), "matches": matches}


def ledger_path(data_dir="data"):
    return os.path.join(data_dir, "published.json")


TITLE_HASH_DAYS = 14


def title_hash(text):
    """A story's fingerprint: the title without diacritics, digits or common words.

    Two outlets writing the same event rarely agree on the words, but they agree more than they
    disagree once the decoration is gone, so the hash is built from the remaining words in a fixed
    order. It is a repeat detector, not an identity: a collision means "looks like the same story",
    which is the question being asked.
    """
    words = [w for w in norm(text or "").split() if not w.isdigit() and w not in STOP and len(w) > 2]
    if not words:
        return None
    return hashlib.sha1(" ".join(sorted(set(words))).encode("utf-8")).hexdigest()[:16]


def _row_time(row):
    for k in ("recorded_at", "published", "slot_at", "at", "checked_at", "blocked_at"):
        v = row.get(k)
        if not v:
            continue
        try:
            dt = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        except Exception:  # noqa: BLE001
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    return None


def ledger_title_hashes(ledger, days=TITLE_HASH_DAYS, now=None):
    """The hashes of what the ledger says is taken, skipped or picked inside the window."""
    now = now or datetime.now(timezone.utc)
    out = {}
    undated = 0
    for row in (ledger.get("taken") or []) + (ledger.get("skipped") or []) + (ledger.get("picks") or []):
        topic = row.get("topic") or row.get("title")
        h = title_hash(topic)
        if not h:
            continue
        when = _row_time(row)
        if when is None:
            undated += 1
        elif (now - when).days > days:
            continue
        out.setdefault(h, {"topic": topic, "when": when.isoformat() if when else None})
    return out, undated


def drop_recent_titles(items, ledger, days=TITLE_HASH_DAYS):
    """Keep out a story the ledger already carries inside the window.

    A topic the estate already wrote does not enter again because it arrived from a different feed,
    in a different language, or on a later day. The same event from three feeds in one run is
    already one candidate after merge; this catches the same event across runs.
    """
    known, undated = ledger_title_hashes(ledger, days)
    kept, blocked = [], []
    for it in items:
        hits = [h for h in (title_hash(it.get("title")), title_hash(it.get("title_ar"))) if h]
        hit = next((known[h] for h in hits if h in known), None)
        if hit:
            blocked.append({"title": it.get("title"), "title_ar": it.get("title_ar"),
                            "matched": hit["topic"], "matched_at": hit["when"],
                            "lang": it.get("lang"),
                            "discovery_sources": sorted({d.get("source") for d in it.get("discovery") or []})})
            continue
        kept.append(it)
    return kept, {"window_days": days, "ledger_hashes": len(known), "ledger_rows_without_date": undated,
                  "blocked": len(blocked), "examples": blocked[:12]}


def consumption_recent(consumption, ledger, limit=300):
    """Every taken topic with the field it was taken under, newest first.

    2026-12-22: this window was five entries and carried no field. A blog matching its own back
    catalogue could reach at most five posts and had to guess each one's field from its title, so the
    engine's own judgement about what a story is died at the handoff. The join key downstream is the
    published post's URL, so every entry carries it; the field comes from the routing pass, and an
    older ledger entry that predates this change is classified once here and says so.
    """
    rows, seen = [], set()

    def key(r):
        return (re.sub(r"\s+", " ", (r.get("topic") or "")).strip(), r.get("url") or r.get("story_id") or "")

    for r in (consumption.get("matches") or []) + ((ledger or {}).get("taken") or []):
        k = key(r)
        if k in seen:
            continue
        seen.add(k)
        field = r.get("field")
        source = "engine"
        if not field:
            try:
                field = classify(r.get("topic") or "")["field"]
                source = "classified_at_handoff"
            except Exception:  # noqa: BLE001
                field, source = None, "unknown"
        rows.append({"topic": r.get("topic"), "field": field, "field_source": source,
                     "fields": r.get("fields"), "blog": r.get("blog"), "post": r.get("post"),
                     "url": r.get("url") or r.get("story_id"), "published": r.get("published"),
                     "age_days": r.get("age_days"), "matched_on": r.get("matched_on"),
                     "score": r.get("score"), "lang": r.get("lang")})
    return rows[:limit]


def update_ledger(result, data_dir="data", keep=400):
    """Keep what has been taken across runs, so a topic stays taken after it leaves the feed."""
    path = ledger_path(data_dir)
    try:
        with open(path) as f:
            old = json.load(f)
    except Exception:  # noqa: BLE001
        old = {"taken": []}
    known = {re.sub(r"\s+", " ", (t.get("topic") or "")).strip() for t in old.get("taken", [])}
    fresh = [m for m in result["matches"] if re.sub(r"\s+", " ", m["topic"]).strip() not in known]
    merged = (fresh + old.get("taken", []))[:keep]
    out = {"updated_at": result["checked_at"], "count": len(merged), "taken": merged}
    try:
        with open(path, "w") as f:
            json.dump(out, f, ensure_ascii=False, indent=1)
    except Exception:  # noqa: BLE001
        pass
    return out

# ==================== reach.py ====================


def component_reach(g, wiki, news):
    markets, audiences, ev = [], [], []
    weighted = 0.0
    for d in g["discovery"]:
        sig = d.get("signal") or {}
        if sig.get("kind") == "google_trends" and sig.get("approx_traffic"):
            geo = sig.get("geo")
            m = MARKETS.get(geo, {"weight": 0.15, "rpm_index": 0.10, "name": geo})
            weighted += sig["approx_traffic"] * m["weight"]
            markets.append({"market": geo, "name": m.get("name", geo), "weight": m["weight"],
                            "rpm_index": m["rpm_index"], "searches": sig["approx_traffic"]})
            ev.append({"metric": "google trends searches in %s" % geo, "value": sig["approx_traffic"],
                       "endpoint": d["endpoint"], "fetched_at": d["fetched_at"]})
    wiki_views = sum((w.get("views_24h") or 0) for w in (wiki or {}).values())
    if wiki_views:
        b = max((wiki or {}).values(), key=lambda w: w.get("views_24h") or 0)
        audiences.append({"kind": "wikipedia reading audience", "value": wiki_views,
                          "endpoint": b.get("endpoint"), "fetched_at": b.get("fetched_at")})
    news_articles = sum(((news.get(l) or {}).get("articles") or 0) for l in ("en", "ar")) if news else 0
    if news_articles:
        audiences.append({"kind": "editorial reach proxy: news articles in 24h", "value": news_articles,
                          "endpoint": (news.get("en") or {}).get("endpoint"),
                          "fetched_at": (news.get("en") or {}).get("fetched_at"),
                          "note": "article count is not an audience number"})
    measured = max([weighted, wiki_views * 0.6, news_articles * 800])
    if not measured:
        return {"score": None, "basis": "no measured audience in any market: " + MARKET_BASIS,
                "raw": {"markets": markets, "audiences": audiences}, "evidence": ev}
    rpm = [MARKETS.get(m["market"], {}).get("rpm_index", 0.1) for m in markets] or [0.5]
    rpm_norm = min(1.0, sum(rpm) / len(rpm))
    breadth = sum(m["weight"] for m in markets)
    breadth_factor = 0.45 + 0.55 * min(1.0, breadth / 2.0)
    score = log10_score(measured, 500, 2000000) * (0.6 + 0.4 * rpm_norm) * breadth_factor
    ar_w = sum(m["weight"] for m in markets if m["market"] in ("EG", "SA", "AE", "PK"))
    return {"score": round(score, 1),
            "basis": "measured audience %s in %d markets, weighted by market value and breadth (breadth factor %.2f); "
                     "rpm index %.2f is an assumption, not a measurement, so the component is discounted for it"
                     % (int(measured), len(markets), breadth_factor, rpm_norm),
            "raw": {"audience_estimate": int(measured), "markets": markets, "audiences": audiences,
                    "rpm_index": round(rpm_norm, 2), "market_basis": MARKET_BASIS,
                    "market_breadth": round(breadth, 2), "breadth_factor": round(breadth_factor, 2),
                    "arabic_market_weight": round(ar_w, 2),
                    "global_market_weight": round(sum(m["weight"] for m in markets), 2)},
            "evidence": ev}

# ==================== score.py ====================
import json
import math
import re
import os
from datetime import datetime, timezone


WEIGHTS = {"reach": 0.32, "sustained": 0.18, "velocity": 0.12, "volume": 0.08,
           "competition": 0.10, "angle": 0.08, "fit": 0.07, "language": 0.05}
FORMULA = ("score = 100 * sum(w[c] * component[c]) / sum(w[c] for available c); "
           "components are 0-100; competition is inverted (100 = wide open, 0 = saturated); "
           "sustained needs at least two runs of history and is reported as neutral on a first run")

EXPECTED_FRAMES = {
    "health": ["howto", "numbers", "safety"], "money": ["numbers", "howto", "compare"],
    "business": ["numbers", "opinion"], "sport": ["numbers", "result"], "entertainment": ["why", "reaction"],
    "kids": ["howto"], "home": ["howto", "numbers"], "cars": ["numbers", "compare"],
    "travel": ["numbers", "howto"], "science": ["why", "numbers"], "space": ["why"],
    "ai": ["howto", "compare"], "tech": ["howto", "safety"], "food": ["howto"],
    "history": ["why"], "mystery": ["why"], "education": ["howto"], "politics": ["opinion", "numbers"],
    "weather": ["safety", "howto"], "religion": ["why", "howto"],
}



# Politics, armed conflict and religion are kept out of the topic suggestions by default: the channels
# are science and education, political content closes the ad category and brings an audience that is
# not theirs. A subject is kept out on its field, or on the words a field lexicon misses; it is never
# deleted, it goes to excluded_political with the reason, so nothing disappears without a trace.
POLITICAL_FIELDS = ("politics", "religion")
POLITICAL_TERMS = [
    "اسرائيل", "اسرائيلي", "فلسطين", "غزة", "حماس", "حزب الله", "نتنياهو", "ترامب", "بوتين",
    "انقلاب", "عسكري", "الجيش", "مسلح", "صراع", "تصعيد", "احتلال", "مقاومة", "شهيد", "القتل",
    "ديني", "الدين", "فتوى", "مذهب", "طائفة",
    "israel", "israeli", "palestin", "gaza", "hamas", "hezbollah", "netanyahu", "trump", "putin",
    "coup", "military", "armed", "conflict", "escalation", "occupation", "militant", "airstrike",
    "religio", "fatwa", "sect",
]

def subject_words(title, n=3):
    """The words in the subject position of a headline, in order.

    Arabic headlines open with a frame, so the subject is read after the first colon when there is
    one, and otherwise from the first content words. These are the words an article has to carry to
    count as being about the topic.
    """
    text = title or ""
    if ":" in text:
        text = text.split(":", 1)[1]
    return entity_words(text)[:n]


def _pol_forms(word):
    """The forms an Arabic list word takes: bare, with the definite article, and feminine.

    A filter that only knows the bare form misses «العسكرية» when its list carries «عسكري», which is
    how an armed-forces story reached the suggestions. The forms are built from the word itself, not
    from a list of exceptions: the article is ال, and a feminine word carries ة, which the normaliser
    already folds to ه.
    """
    w = (word or "").strip()
    if not w:
        return []
    bases = {w}
    if w.endswith("ة"):
        bases.add(w[:-1])
    forms = set()
    for b in bases:
        n = _pol_norm(b).strip()
        if not n:
            continue
        forms.add(n)
        forms.add("ال" + n)
        if n.endswith("ه"):
            forms.add(n[:-1])
            forms.add("ال" + n[:-1])
        else:
            forms.add(n + "ه")
            forms.add("ال" + n + "ه")
    return sorted(forms, key=len, reverse=True)


def _word_hit(word, t):
    """A short word matches whole, in every form it takes; a long one may match inside a word."""
    for n in _pol_forms(word):
        if (" %s " % n) in t:
            return True
        if len(n) >= 6 and n in t:
            return True
    return False


def _pol_norm(text):
    """The same letters for both sides of a comparison, so a hamza does not hide a subject."""
    return " %s " % " ".join(_norm_words(text or ""))


# Local politics reads the same way national politics does: a governance actor plus a civic demand, or a
# public body answering a viral claim. The channels are not for either, whatever the field says.
GOVERNANCE_ACTORS = ("رئيس", "محافظ", "المحافظة", "مديرية", "مجلس المدينة", "مجلس محلي", "عمدة",
                     "وزارة", "وزير", "هيئة", "نقابة", "مجلس النواب")
CIVIC_DEMANDS = ("مطالب", "المواطنين", "شكاوى", "استجابة", "خدمات", "قرار", "توجيهات")
PUBLIC_BODIES = ("جامعة", "وزارة", "مديرية", "محافظة", "هيئة", "نقابة", "مجلس")
RUMOUR_FRAMES = ("المتداول", "متداول", "حقيقة", "تنفي", "نفي", "شائعة", "تحقيق")


def governance_subject(title):
    """Whether the subject is local governance or a public body answering a rumour, and on what words."""
    t = _pol_norm(title)
    def hit(words):
        return [w for w in words if w and _word_hit(w, t)]
    actors, demands = hit(GOVERNANCE_ACTORS), hit(CIVIC_DEMANDS)
    if actors and demands:
        return True, "local governance: %s + %s" % (", ".join(actors[:2]), ", ".join(demands[:2]))
    bodies, frames = hit(PUBLIC_BODIES), hit(RUMOUR_FRAMES)
    if bodies and frames:
        return True, "public body answering a claim: %s + %s" % (", ".join(bodies[:2]), ", ".join(frames[:2]))
    return False, None


LOCAL_BODIES = ("محافظ", "المحافظ", "محافظة", "مديرية", "الوحدة المحلية", "مجلس المدينة",
                "رئيس الحي", "حي ", "مجلس المحافظة")
LOCAL_EVENTS = ("يشهد", "افتتح", "افتتحت", "تفقد", "أعلن", "أعلنت", "قرر", "قررت", "شهد",
                "كرّم", "كرّمت", "بحث", "ناقش", "التقى", "عقد",
                "تسويات", "ندوات", "ندوة", "قوافل", "حملات", "حملة", "معرض", "مبادرة")


def local_governance_subject(title):
    """Whether a story is a local-government event, which has no property and no reader here.

    2026-12-23: «محافظ الدقهلية يشهد إبداعات أطفال الروضة في تجسيد تاريخ مصر» was filed history and
    would have been published as one. It is neither history nor any other field: it is a governor's
    event. The engine has no local desk, so the honest answer is that this row has no destination -
    it leaves the feed and says why, instead of sitting in whichever field knew one of its words.
    """
    t = _pol_norm(title or "")
    body = [w for w in LOCAL_BODIES if w and _word_hit(w, t)]
    event = [w for w in LOCAL_EVENTS if w and _word_hit(w, t)]
    if body and event:
        return True, "local government event: %s + %s" % (", ".join(body[:2]), ", ".join(event[:2]))
    return False, None


def political_subject(title, field=None):
    """Whether a subject belongs to politics, armed conflict or religion, and on what evidence."""
    t = _pol_norm(title)
    field = field or classify(title or "").get("field")
    if field in POLITICAL_FIELDS:
        words = FIELDS.get(field, {}).get("ar", []) + FIELDS.get(field, {}).get("en", [])
        if any(_word_hit(w, t) for w in words if w):
            return True, "field: %s" % field
    hits = [w for w in POLITICAL_TERMS if w and _word_hit(w, t)]
    if hits:
        return True, "words: %s" % ", ".join(sorted(set(hits))[:4])
    return governance_subject(title)


# "kids" is a direction, not a word. A story that mentions children is not a children's topic: on
# 2026-12-11 «أطفال الحديدة.. حين يصبح البقاء معركة يومية» was filed as field kids because the
# title carries «الأطفال», and a war story was routed to a kids channel. The bare subject words
# therefore no longer create the field on their own, and a war, crisis or crime context vetoes it
# outright. A children's topic still names children AND something children are raised with:
# parenting, school, play, stories, health, growth.
KIDS_SUBJECT_ONLY = {"أطفال", "الأطفال", "طفل", "الطفل", "أطفالنا", "الطفولة",
                     "kids", "children", "child", "baby", "babies", "toddler"}
CONFLICT_TERMS = ("حرب", "معركة", "قصف", "غارة", "غارات", "حصار", "قتال", "اشتباك", "اشتباكات",
                  "ضحايا", "قتلى", "قتيل", "جرحى", "مجاعة", "نزوح", "نازحين", "تهجير", "تفجير",
                  "هجوم", "إرهاب", "مقتل", "اغتيال", "جثة", "جثث", "اعتقال", "سجن",
                  "war", "airstrike", "shelling", "siege", "famine", "massacre", "killed",
                  "attack", "bombing", "displaced", "refugee")


def _term_hit(term, text):
    """Whether a term occurs in the text as a word, not inside a longer one.

    THE RULE, learned the hard way on 2026-12-11: a term of three letters or fewer, Arabic or Latin,
    has to start a word. There is no exception.

    Every field error that night came from this one defect, and each one put a story on a channel
    that had nothing to do with it: «عيد» inside «مواعيد», «تعيد» and «البعيدة» filed a bus timetable
    and a tax piece as religion; "ev" inside "review" filed a phone review as a car story; "ai"
    inside "Chairman"; "iss" inside "mission"; "tea" inside "teacher". Eight rows of the 235 in
    history were filed wrong for this reason alone.

    Arabic starts at four letters rather than three because the article «ال» glues onto the word and
    a headline drops it as often as not, so «الطفل» has to reach «طفل»; that is stricter than the
    rule, never looser. Longer terms keep the substring test so a feminine ending still matches.
    """
    term = term.strip()
    if not term:
        return False
    arabic = bool(re.search(r"[\u0621-\u064A]", term))
    if arabic and len(term) <= 4:
        # Arabic glues its particles onto the word as well as the article: «سهم» prints as «لسهم»
        # and «بالسهم», and a rule that only allowed «ال» filed a stock story as a sports story
        # because the headline's own word «سهم» sat behind a «ل» and did not match.
        return re.search(r"(?:^|(?<![\u0621-\u064A]))[وفبلك]{0,2}(?:ال)?" + re.escape(term), text) is not None
    if not arabic and len(term) <= 3:
        # Latin three-letter terms match inside longer words far more than they name a subject: the
        # cars term "ev" hit "review" and filed a phone review as a car story, and "car" sits inside
        # "career". A short Latin term has to start a word - and, since 2026-12-23, has to end one
        # too, allowing only a plural. "ev" starting a word was still enough to file «Christmas Eve
        # supermoon» as cars: "eve" begins with "ev". A short term now matches itself or its plural
        # and nothing else, so "car" still reaches "cars" and "ev" no longer reaches "eve", "even",
        # "every" or "event".
        return re.search(r"(?<![0-9a-z])" + re.escape(term) + r"(?:s|es)?(?![0-9a-z])",
                         text) is not None
    return term in text


def _conflict_context(text):
    n = norm_title(text or "")
    return [w for w in CONFLICT_TERMS if w and norm_title(w) in n]


# A figure of speech is not a subject. "not rocket science" is a diplomacy story, "Samsung Galaxy" is a
# phone and a company can be in orbit: one ambiguous word must not carry a field on its own. The
# owner's rule, 2026-12-11: when the field is not certain, leave the row without one rather than file
# it wrong. A space story carries more than one of its words, so a single ambiguous hit is not enough.
# The ambiguous list is English only: «مجرة» and «مذنب» name the thing in Arabic, while "galaxy" is a
# phone and "orbit" is a company as often as they are astronomy.
IDIOM_PHRASES = ("not rocket science", "rocket science", "not brain surgery", "brain surgery")
SPACE_AMBIGUOUS = ("rocket", "orbit", "galaxy", "comet")


def classify(title, context=""):
    """Field by keyword evidence. A hit in the topic's own title counts double a hit in a headline."""
    t_low = " %s " % norm_title(title)
    c_low = (" " + norm_title(context) + " ") if context else ""
    for ph in IDIOM_PHRASES:
        t_low = t_low.replace(ph, " ")
        if c_low:
            c_low = c_low.replace(ph, " ")
    hits = []
    _conflict = _conflict_context(title)
    # The field is what the story is about, not which of its words we happen to have a list for. A
    # stock story that names an AI company carries one AI word and three market words: the old score
    # counted hits and let the single specific word win, so «سهم أنثروبيك» was filed ai and «المجرة
    # الميتة» was filed mystery. The score now asks how much of the headline the field explains, and
    # a field whose words are a framing rather than a subject loses a tie.
    _content = [w for w in norm_title(title or "").split() if len(w) >= 3 and w not in STOP]
    _n_content = max(1, len(_content))
    for field, d in FIELDS.items():
        if field == "kids" and _conflict:
            continue
        matched, points = [], 0
        for w in d["en"] + d["ar"]:
            w2 = w.strip()
            if not w2:
                continue
            if field == "kids" and w2 in KIDS_SUBJECT_ONLY:
                continue
            # Arabic writes the article onto the word, and a headline drops it as often as not:
            # "دوري أبطال أوروبا" has to reach the term "الدوري", or a cup tie is filed as general
            # and then lands on whichever blog shares a context word.
            bare = w2[2:] if (w2.startswith("\u0627\u0644") and len(w2) > 4) else None
            in_title = ((" %s " % w2) in t_low or _term_hit(w2, t_low)
                        or (bare is not None and _term_hit(bare, t_low)))
            in_ctx = bool(c_low) and ((" %s " % w2) in c_low or (len(w2) > 4 and w2 in c_low))
            if in_title:
                points += 2
                matched.append(w2)
            elif in_ctx:
                # context can reinforce a field the title already names, never create one
                points += 0
                matched.append(w2 + "*")
        if points:
            _distinct = len({m.strip("*").lower() for m in matched})
            # where the headline first names this field: the first subject a headline names is the
            # story's subject, and it settles a tie that vocabulary alone cannot («طفل أسواني يعشق
            # التاريخ» names history before it says «عن ظهر قلب»; «جاذبية القمر» names the moon
            # before it says «نوم»).
            _pos = min((t_low.find(m.strip("*").lower()) for m in matched
                        if t_low.find(m.strip("*").lower()) >= 0), default=len(t_low))
            hits.append({"field": field, "points": points, "hits": matched[:6], "n": len(matched),
                         "coverage": round(_distinct / _n_content, 3), "distinct": _distinct,
                         "first_pos": _pos})
    # A tie is not a coin toss between a competition and a figure of speech: "enters Champions
    # League history" is a football story that uses the word history, not a history story. When a
    # sport word is in the line and something else ties with it, the sport word is the subject.
    # A bare "تاريخ" followed by a digit is a date, not history: a bank's disclosure
    # date was filed history at rank 2 because of it. When تاريخ is the only history word
    # and a digit follows it, the history hit goes.
    if hits:
        _hist = [h for h in hits if h["field"] == "history"]
        if len(_hist) == 1 and {str(w).strip("*") for w in _hist[0]["hits"]} == {"تاريخ"} \
                and re.search("تاريخ\\s*[\\d\\u0660-\\u0669]", t_low):
            hits = [h for h in hits if h["field"] != "history"]
            if not hits:
                return {"field": "general", "fields": [],
                        "basis": "the history word was a date (a digit follows it), not a subject",
                        "confidence": 0.0, "all": []}
    hits.sort(key=lambda h: (-h["points"], 0 if h["field"] == "sport" else 1, h["field"]))
    # A holiday name is a date, not a subject. The supermoon row was filed cars by a keyword defect,
    # and fixing that alone made it religion - which is worse, because religion is a field the
    # operator took off the source, so a moon story would leave the feed entirely. When religion
    # rests on an occasion word alone and the line names something in the sky, the sky is the story.
    OCCASION_ONLY = {"عيد", "ميلاد", "christmas", "eid", "رمضان", "ramadan", "احتفالات", "احتفال"}
    SKY_SUBJECT = ("قمر", "بدر", "خسوف", "كسوف", "شهاب", "نيزك", "moon", "supermoon", "eclipse",
                   "meteor", "lunar")
    if hits and hits[0]["field"] == "religion":
        _rel = [h for h in hits if h["field"] == "religion"][0]
        _rel_words = {str(w).strip("*").lower() for w in _rel["hits"]}
        if _rel_words and _rel_words <= OCCASION_ONLY and any(_term_hit(w, t_low) for w in SKY_SUBJECT):
            hits = [h for h in hits if h["field"] != "religion"]
            if not hits:
                return {"field": "general", "fields": [],
                        "basis": "religion rested on a holiday name and the subject is in the sky",
                        "confidence": 0.0, "all": []}
    if hits and hits[0]["field"] == "space":
        sp = hits[0]
        weak = [h.strip("*").lower() for h in sp["hits"] if h.strip("*").lower() in SPACE_AMBIGUOUS]
        if sp["n"] <= 1 and weak:
            hits = hits[1:]
            if not hits:
                return {"field": "general", "fields": [],
                        "basis": "space rested on one ambiguous word (%s), which is a figure of speech or "
                                 "a product name as often as a subject" % weak[0],
                        "confidence": 0.0, "all": []}
    if not hits:
        return {"field": "general", "fields": [], "basis": "no field keyword matched", "confidence": 0.0,
                "all": []}
    top = hits[0]
    return {"field": top["field"], "fields": [h["field"] for h in hits[:3]],
            "basis": "keywords: " + ", ".join(top["hits"]),
            "confidence": round(min(1.0, top["points"] / 4.0), 2), "all": hits[:4]}


FAMILIES = {"google_trends": "search", "gnews_edition": "news", "apple_chart": "app store",
            "hn": "tech community", "github_trending": "code", "coingecko": "market",
            "arxiv": "research", "wiki_top": "reading"}


def families(g, news=None):
    out = set()
    for d in g["discovery"]:
        sig = d.get("signal") or {}
        out.add(FAMILIES.get(sig.get("kind"), sig.get("kind") or d.get("source")))
        if sig.get("news"):
            out.add("news coverage")
    if news and any((news.get(l) or {}).get("articles") for l in ("en", "ar")):
        out.add("news search")
    return out


def headline_sources(g):
    """The outlet headlines behind a candidate, with their link, language and publication time."""
    out = []
    for d in g.get("discovery") or []:
        sig = d.get("signal") or {}
        if sig.get("kind") == "world_feed":
            out.append({"outlet": sig.get("outlet"), "lang": sig.get("lang"),
                        "published_at": sig.get("published_at"), "link": sig.get("link"),
                        "endpoint": d.get("endpoint"), "fetched_at": d.get("fetched_at")})
    return out


def publishing_use(g):
    """What this candidate is for.

    A headline that arrived from an outlet's feed is a signal to write our own piece about the thing
    behind it: the headline is evidence that something happened, not a sentence to republish. The
    payload therefore hands over the topic and the angle, and marks a feed headline as a signal with
    its outlet, link and publication time so nobody downstream can mistake it for a draft.
    """
    if headline_sources(g):
        return ("signal: write our own piece about the thing behind this headline; the headline text is "
                "not republished, and the outlet is credited as the signal, not as the source of the article")
    return "topic: no outlet headline stands behind this candidate"


SIGNAL_VERDICTS = ("topic", "topic_without_home", "signal")


def signal_layer(g, fit, field):
    """What a headline from an outlet's feed actually is.

    topic: it has a home on the estate, so it can become a candidate.
    topic_without_home: a real subject that no property publishes, which is the verdict worth seeing,
      because it names work we cannot do yet rather than work we chose not to do.
    signal: something happened, and there is no article behind it for us. A statement, a protest, a
      fixture, a physical attack.

    The question is a template built from the headline, not editorial judgment, and it says so.
    """
    heads = headline_sources(g)
    if not heads:
        return None
    route = fit.get("route_to")
    has_home = bool(fit.get("niche")) and route not in (None, "excluded", "needs a new property")
    if has_home:
        verdict = "topic"
    elif route == "needs a new property" or (field and field != "general"):
        verdict = "topic_without_home"
    else:
        verdict = "signal"
    title = g.get("title") or ""
    question = None
    if verdict != "signal":
        question = ("اكتب عن «%s»: إيه اللي حصل، مين المتأثر، وإيه اللي لسه مش معروف؟" % title)
    return {"verdict": verdict, "language": heads[0].get("lang") or g.get("lang"),
            "field": field, "route_to": route, "has_home": has_home,
            "question": question, "question_kind": "template" if question else None,
            "headline_sources": heads}


def has_story(g, news):
    if any((d.get("signal") or {}).get("news") for d in g["discovery"]):
        return True
    if news:
        return any((news.get(l) or {}).get("articles") for l in ("en", "ar"))
    return False


def story_headlines(g, news):
    """Every fetched headline this candidate was scored against, from the news pass and its own feeds."""
    heads = []
    if news:
        for lang in ("en", "ar"):
            heads.extend((news.get(lang) or {}).get("headlines") or [])
    for d in g.get("discovery") or []:
        for ni in ((d.get("signal") or {}).get("news") or []):
            if ni.get("title"):
                heads.append(ni["title"])
    return heads


def angle_words(g, news):
    """How many words the best fetched headline shares with the title, and how many headlines exist.

    One shared word is a weak angle and is recorded as such: a title and a seed can share a subject
    word like "فيزياء" and still be about nothing. The count is what tells us whether the one-word
    case is rare or is doing most of the work.
    """
    title_words = (_tokens(g.get("title") or "") | _tokens(g.get("title_ar") or "")) - GENERIC_WORDS
    heads = story_headlines(g, news)
    best = 0
    for h in heads:
        best = max(best, len(title_words & (_tokens(h) - GENERIC_WORDS)))
    return best, len(heads)


DAY_MARKERS = ("غدا", "غدًا", "غداً", "اليوم", "أمس", "امس", "الآن", "الان", "الليلة",
               "today", "tomorrow", "tonight", "yesterday")


def standing_subject(g, wiki, hist, news, frames=None):
    """Whether a topic is a subject a site can be built on, or a bulletin about one day.

    The needs-a-new-property lists propose a whole site, so a row has to be something a reader would
    still search for next month. Two things carry that case, and the one that did is recorded:
      asks why/how - the title or a fetched headline asks why or how: a standing question by itself
      wiki         - the topic resolves to an encyclopedia article, so it is a thing, not a day
    Nothing about how long it has been listed counts either way: a feed repeats the same bulletin
    for hours, so a run count measures the feed, not the subject, and first_seen is stamped per run
    rather than per topic. The test is the topic's own form.
    A title that names a day (today, tomorrow, tonight, yesterday, غدًا، اليوم، أمس) is a bulletin
    unless it also asks why or how. Nothing here touches routing: a filtered topic keeps its
    route_to and its place in items, it only stops being proposed as a new site.
    """
    title = "%s %s" % (g.get("title") or "", g.get("title_ar") or "")
    if frames is None:  # a caller that already counted the frames (a replay) passes its own
        frames = frames_in([title] + story_headlines(g, news))
    asks = frames.get("why", 0) + frames.get("howto", 0)
    runs = len((hist or {}).get("points") or [])
    age = _age_hours((hist or {}).get("first_seen"))
    low = norm_title(title)
    day = next((m for m in DAY_MARKERS if m in low), None)
    out = {"runs_before": runs, "first_seen_age_hours": None if age is None else round(age, 1),
           "wiki": bool(wiki), "day_marker": day,
           "frames": {k: v for k, v in frames.items() if k in ("why", "howto")}}
    if asks:
        return dict(out, ok=True, basis="asks why or how: a standing question")
    if wiki:
        return dict(out, ok=True, basis="resolves to an encyclopedia page: a thing, not a day")
    if day:
        return dict(out, ok=False, basis="a bulletin that names a day (%s) and asks no why or how" % day)
    return dict(out, ok=False, basis="one-day item: no why/how question and no encyclopedia page")


def angle_from_story(g, news):
    """Whether there is an angle that points at this story.

    An angle exists only when a fetched headline is about the story itself: it shares a word with
    the title that is not one of the generic words every post in the field uses. A frame name taken
    from the field's default list is a placeholder, not an angle, so a scored angle component does
    not by itself prove there is anything to write. With no headline to read, there is no angle
    either, and the count of headlines read is recorded so the log shows which case it was.
    """
    title_words = (_tokens(g.get("title") or "") | _tokens(g.get("title_ar") or "")) - GENERIC_WORDS
    heads = story_headlines(g, news)
    if not title_words or not heads:
        return False
    return any(title_words & (_tokens(h) - GENERIC_WORDS) for h in heads)


def load_property_list():
    """The properties and the subjects each covers, supplied by the sites line. Absent means fit is unknown."""
    try:
        with open(os.path.join("data", "properties.json")) as f:
            data = json.load(f)
        return data.get("properties") or data
    except Exception:  # noqa: BLE001
        return None


# The only property that carries a political story. akhbar is the news desk: "the day's news in five
# lines a story". The other two rows in the index that declare politics do not carry it - cairoontheline
# is Cairo transport and riyadh-moves is Riyadh transport, and politics in their fields is a description
# error, not an invitation: a political story on a metro blog is wrong editorially even when a word
# matches. If akhbar ever leaves the index, political stories go back to excluded_political rather than
# spreading across the estate.
POLITICS_DESKS = ("akhbar",)
POLITICS_DESK_REFUSED = ("cairoontheline", "riyadh-moves")


def _politics_desk():
    """The news desk row from the index, whatever kind of row it is.

    akhbar is in UTILITY, so it is deliberately absent from blog_niches: a utility page is not a
    routing target. It is still the desk the operator named for political stories, so it is read
    from the index by name instead of through the niche list. If it is missing, political stories
    have no destination and say so.
    """
    for row in (load_property_list() or []):
        if row.get("slug") in POLITICS_DESK_REFUSED:
            # named in the index as carrying politics, refused here: their subject is transport
            continue
        if row.get("slug") in POLITICS_DESKS:
            return {"slug": row.get("slug"), "name": row.get("name"), "url": row.get("url"),
                    "lang": (row.get("lang_code") or "ar")[:2],
                    "fields": list(row.get("fields") or [])}
    return None


# 2027-01-01 (main): التوجيه بالمجال، مش بوجود المستند.
# مستند إداري أو اقتصادي (وزارة مالية، بنك مركزي، برلمان، رئاسة، وكالة أنباء رسمية) خبره مكانه
# موقع الأخبار — مش مدونة تاريخ ولا مدونة أطفال. ومستند وكالة علمية (NASA/ESA) مكانه المدونة
# العلمية زي ما هو. المقيس 2027-01-01 على ٨ لقطات: ١١ صف بمستند رسمي، ١٠ منهم مكانهم صح، وواحد
# (mof.gov.eg) رايح tarikh-hadarat — والقاعدة دي بتصلحه وبتقفل الباب على مثيلاته.
_ADMIN_DOC = re.compile(
    r"(?:^|\.)(?:mof\.gov\.[a-z]{2}|mof\.gov|cbe\.org\.eg|parliament\.[a-z.]+|presidency\.[a-z.]+|"
    r"spa\.gov\.sa|wam\.ae|qna\.org\.qa|kuna\.net\.kw|petra\.gov\.jo|mena\.org\.eg|sana\.sy|"
    r"gov\.eg|gov\.sa|gov\.ae|gov\.jo|gov\.ma|gov\.tn|gov\.dz)$", re.I)
_SCI_DOC = re.compile(r"(?:^|\.)(?:nasa\.gov|esa\.int|noaa\.gov|usgs\.gov|nsf\.gov)$", re.I)
NEWS_ROUTES = ("ala-ras-kol-daqiqa", "akhbar")


def official_document_route(item, outlets, route):
    """(route, why) when an administrative document sends this row to the news site, else (None, None)."""
    doms = {str(d).strip().lower() for d in (item.get("source_domains") or []) if d}
    doms |= {str(o).strip().lower() for o in (outlets or []) if o}
    if not doms:
        return None, None
    if any(_SCI_DOC.search(d) for d in doms):
        return None, None
    admin = sorted(d for d in doms if _ADMIN_DOC.search(d))
    if not admin or route in NEWS_ROUTES:
        return None, None
    return "ala-ras-kol-daqiqa", {"rule": "official_document", "documents": admin, "was": route}


# 2027-01-01 (main): الفضاء مش تاريخ. «سبيس إكس — استعادة ستارشيب» راح `tarikh-hadarat` من مصدر
# فضاء، ونفس عيلة `mof.gov.eg`: الخبر صح والوجهة غلط. اللي مصدره فضاء/علوم ومكانه مش مدونة
# فضاء/علوم بيتوجّه لمدونة الفضاء. المقيس على فيد 06:19:01Z: ٤ صفوف فضاء، واحد منهم في التاريخ.
_SPACE_DOC = re.compile(
    r"(?:^|\.)(?:space\.com|nasa\.gov|phys\.org|universetoday\.com|skyandtelescope\.org|"
    r"esa\.int|astronomy\.com|skynewsarabia\.com|spacex\.com)$", re.I)
SPACE_HOMES = ("hekayat-alnojoom", "simple-science-explained", "ulum-basita-science")


def space_domain_route(item, outlets, route):
    """(route, why) when a space/science source lands on a property that is not a science home."""
    doms = {str(d).strip().lower() for d in (item.get("source_domains") or []) if d}
    doms |= {str(o).strip().lower() for o in (outlets or []) if o}
    space = sorted(d for d in doms if _SPACE_DOC.search(d))
    if not space or route in SPACE_HOMES or route in NEWS_ROUTES:
        return None, None
    return "hekayat-alnojoom", {"rule": "space_domain", "documents": space, "was": route}


# 2027-01-01 08:49 (main): ٤٥ من ٥٧ صف جاهز كان رايح مدونة مش بتنشر (٧٩٪). دي مش مشكلة مصادر ولا
# بوابات — دي وجهة ميتة. القاعدة: وجهة ميتة أو بلا باني بتتحوّل لهدف حيّ بنفس الموضوع.
# **التعريف الواحد لـ«شغّالة»** (مقيس 2027-01-01 08:50 على props.json + شجرة ريبو الموقع +
# empire-app/data/blogspot-records/، ومفيش في الكود أي `property_status`):
#   موقع = له مجلد صفحة في ريبو الموقع · مدونة = لها مجلد في blogspot-records ومش في BLOGSPOT_HOLD
#   ومش جوه تجميد بلوجر. التاريخ بيتقاس لوحده فالقاعدة بتنعكس لوحدها يوم ٦ يناير.
# المقيس 2027-01-01 08:51 على الصفحة نفسها: `ala-ras-kol-daqiqa` ٤٩ رابط مقال · `ashum` ١٩ ·
# `akhbar` عنده gate بيدّي eligible=1. و`simple-explainers` (٤٫٤KB، رابط واحد) و`thikaa` (١٢٫٦KB،
# صفر روابط) قشرتين بلا مقال — دول «بلا باني» ومش أهداف نشر، صفوفهم بتتحوّل لهدف حيّ.
LIVE_SITES = ("ala-ras-kol-daqiqa", "akhbar", "ashum")
BUILDER_BLOGS = ("alamaq-albihar", "arabeytak", "hekayat-alnojoom", "little-hearts-world-tv",
                 "matbakh-elbait", "mostaqbal-alalam", "sekainosetsumei", "simple-science-explained",
                 "thiqa-oneworld")
BLOGSPOT_HOLD = ("mostaqbal-alalam",)
BLOGGER_FREEZE_UNTIL = "2027-01-06"          # قرار محمد: مفيش نشر بلوجر قبل ٦ يناير
# 2027-01-01 08:51 (main): «الافتراضي الموقع» غلط — `ala-ras-kol-daqiqa` موقع أخبار وبتراجع أدسنس،
# و٤٨٥ صف أطفال/علوم/تاريخ عليه بيحل مشكلة توجيه بمشكلة محتوى. فالقاعدة بتحوّل بس لما فيه **هدف حيّ
# مطابق للموضوع**. مفيش مطابق → الصف `held` لحد ٦ يناير (المدونات بترجع وهي واخدة بتاعها).
# والاستثناء: صف خبر فعلي (سياسة · اقتصاد) مالوش وجهة حيّة → الموقع، لأن ده مكانه أصلًا.
TOPIC_LIVE = {"flosk-bebasata": "ashum"}     # فلوس/أسواق → أسهم (موقع حيّ بنفس الموضوع)
NEWS_FIELDS = ("politics", "business")
DEFAULT_LIVE = "ala-ras-kol-daqiqa"
_LEAVE_ROUTE = ("needs a new property",)


def live_fallback(route, target, field=None, today=None):
    """(route, why) — هدف حيّ مطابق للموضوع، أو خبر على الموقع، أو `held` لحد ما المدونات ترجع.

    target_blog بيغلب route_to في النشر، فالاختبار على الاتنين والتحويل على الاتنين — وإلا النشر
    بيرجّع الصف للمدونة الميتة من `route_conflict`. و`None` مع `held_until` معناها: سيب الوجهة
    زي ما هي وعلّم الصف `held` — مفيش هدف حيّ مطابق للموضوع النهاردة.
    """
    r = str(route or "").strip()
    t = str(target or "").strip()
    day = today or time.strftime("%Y-%m-%d", time.gmtime())
    for s in (t, r):
        if s.startswith("excluded") or s.startswith("capped:") or s in _LEAVE_ROUTE:
            return None, None

    def ok(s):
        if s in LIVE_SITES:
            return True
        if s in BUILDER_BLOGS and s not in BLOGSPOT_HOLD and day >= BLOGGER_FREEZE_UNTIL:
            return True
        return False

    if ok(t) or ok(r):
        return None, None
    home = t or r
    to = TOPIC_LIVE.get(home)
    if to and ok(to):
        return to, {"rule": "live_fallback", "was": home or None, "to": to}
    if str(field or "").strip().lower() in NEWS_FIELDS:
        return DEFAULT_LIVE, {"rule": "news_to_site", "was": home or None, "to": DEFAULT_LIVE}
    why = {"rule": "held_for_blog", "was": home or None, "held_until": BLOGGER_FREEZE_UNTIL}
    if not home:
        why["why"] = "route_to فاضي"
    return None, why


# 2027-01-02 08:50 (main): بذور الحرب والصراع اللي اتوافق عليها بالاسم. بتُقرا في المسار
# السياسي عشان تدّي سكور حقيقي بدل الـ٧٠ الثابت — «اللي عارف يسبق اللي مش عارف».
# `CONFLICT_TERMS` القديمة ملمستش: دي بتُستخدم لحاجة تانية (منع `kids`).
CONFLICT_SEEDS = ("حرب", "قصف", "غارة", "غارات", "صاروخ", "صواريخ", "مسيّرة", "اشتباك", "معارك",
                  "هجوم", "ضربة", "ضربات", "قتلى", "جرحى", "نزوح", "هدنة", "تصعيد", "جيش", "قوات",
                  "إيران", "ايران", "إسرائيل", "اسرائيل", "غزة", "حزب الله", "الحوثي", "طهران",
                  "تل أبيب", "war", "airstrike", "missile", "drone", "ceasefire")


def conflict_evidence(title):
    """The conflict seeds a headline actually carries.

    One seed is enough here, and that is the operator's decision (2027-01-02 09:00): this call is not
    classifying, it is deciding whether the row is about armed conflict at all. «في خيام غزة» is a war
    story with one seed in it. Whether the story is real is the two-source link gate's question, not
    this one - fit says what it is about, the gate says whether it happened.
    """
    n = norm_title(title or "")
    return [w for w in CONFLICT_SEEDS if w and _term_hit(w, n)]


def fit_for(title, title_ar=None, field=None, market=None):
    """Fit is the niche verdict: which blog the estate already publishes could carry this topic.

    The niche pass is the only scorer that knows what the estate covers, so its answer is the fit.
    A topic with no niche is not fitted to anything the estate owns: it is marked as needing a new
    property, which in practice means nobody publishes it.
    """
    loc, why_loc = local_governance_subject(title)
    if loc:
        return {"score": None, "property": None, "properties": [], "route_to": "excluded_local",
                "confidence": "local_governance", "needs_new_site": False,
                "basis": "no local desk on the estate: %s" % why_loc}
    pol, why_pol = political_subject(title, field)
    if pol:
        # 2026-12-23: the political filter is off, but the routing is not open. The operator took the
        # filter off so the news desk can publish politics - not so every blog can. A political story
        # used to be excluded at this step because a niche pass that reads subject words will happily
        # send it to a science channel; with the exclusion gone the same story needs a named desk,
        # or it is excluded exactly as before. One desk, by name, so the rule is readable: akhbar.
        desk = _politics_desk()
        _war = conflict_evidence(title or title_ar)
        if desk and _war:
            # 2027-01-02 09:00 (main): one conflict seed is 80, the shortlist floor; two or more is the
            # ceiling. A fixed 70 is the engine saying it does not know what the row is, and a row whose
            # headline carries a war word is not unknown. The strictness belongs to the two-source link
            # gate, which decides whether the story is corroborated - not here.
            return {"score": (80.0 if len(_war) == 1 else 100.0),
                    "property": desk["slug"], "properties": [desk["slug"]],
                    "route_to": desk["slug"], "confidence": "conflict_evidence",
                    "needs_new_site": False,
                    "basis": "armed conflict: %d of the conflict seeds in the headline (%s)"
                             % (len(_war), ", ".join(_war[:6])),
                    "matched_terms": _war, "vetoed": [], "widened_subject": None, "market": None,
                    "niche": None, "niche_reason": "conflict story with evidence, routed to the news desk",
                    "gate": None}
        if desk:
            # A named desk whose own subject carries the field is at least as good a fit as a niche
            # match on subject words, and it is scored like one. Leaving it None cost the political
            # row the whole fit component (weight 0.07) while every other row was scored on it: the
            # row was ranked below the line by a component that was empty because of the route, not
            # because the fit was weak.
            return {"score": 70.0, "property": desk["slug"], "properties": [desk["slug"]],
                    "route_to": desk["slug"], "confidence": "political_desk",
                    "needs_new_site": False,
                    "basis": "political story: %s is the only desk that carries it (%s)"
                             % (desk["slug"], why_pol)
                             + ("" if _war else "; no conflict evidence: 0 of the conflict seeds"),
                    "matched_terms": _war, "vetoed": [], "widened_subject": None, "market": None,
                    "niche": None, "niche_reason": "political story routed to the news desk",
                    "gate": None}
        return {"score": None, "property": None, "properties": [], "route_to": "excluded_political",
                "confidence": "political", "needs_new_site": False,
                "basis": "no news desk in the index, so this political story has no destination: %s"
                         % why_pol}
    r = niche_fit(title, title_ar, field)
    n = r.get("niche")
    if not n:
        return {"score": None, "property": None, "properties": [],
                "route_to": "needs a new property", "confidence": "no_niche",
                "basis": r.get("reason"), "needs_new_site": True,
                "matched_terms": [], "vetoed": [], "widened_subject": None, "market": None,
                "niche": None, "niche_reason": r.get("reason"), "gate": r.get("gate")}
    return {"score": min(100.0, 40.0 + 5.0 * n["score"]), "property": n["slug"],
            "properties": [n["slug"]],
            "route_to": n["slug"], "confidence": n.get("basis"),
            "basis": n.get("reason"), "needs_new_site": False,
            "matched_terms": (n.get("seed_hits") or []) + (n.get("lexicon_hits") or []),
            "vetoed": [], "widened_subject": None, "market": None,
            "niche": n, "niche_reason": r.get("reason")}


def fit_for_legacy(field):
    owned = [k for k, p in PROPERTIES.items() if field in p["fields"]]
    if owned:
        return {"score": 100.0, "basis": "owned property: " + ", ".join(owned), "property": owned[0],
                "properties": owned, "needs_new_site": False}
    d = FIELDS.get(field, {})
    if field == "general":
        return {"score": 45.0, "basis": "no field matched: general interest only",
                "property": None, "properties": [], "needs_new_site": False, "general": True}
    return {"score": 35.0, "basis": "no property covers %s today: new site candidate" % field,
            "property": None, "properties": [], "needs_new_site": True,
            "new_site": d.get("new_site", field + "-ar")}


def merge(cands):
    groups = {}
    for c in cands:
        n = c["norm"]
        if not n:
            continue
        key = None
        for k in groups:
            if k == n or (len(k) > 6 and (k in n or n in k) and min(len(k), len(n)) / max(len(k), len(n)) > 0.7):
                key = k
                break
        key = key or n
        g = groups.setdefault(key, {"key": key, "title": c["title"], "norm": n, "lang": c["lang"],
                                    "geos": set(), "discovery": [], "titles": set()})
        g["titles"].add(c["title"])
        if c.get("geo"):
            g["geos"].add(c["geo"])
        g["discovery"].extend(c["discovery"])
        # A per-property beat source stamps forced_property on the candidate it produced. merge() builds
        # a new group per story and carries only the fields it names, so without this line the stamp is
        # gone before pre_rank and nothing downstream can tell a beat candidate from a world one.
        if c.get("forced_property") and not g.get("forced_property"):
            g["forced_property"] = c["forced_property"]
        if is_arabic(c["title"]) and not is_arabic(g["title"]):
            g["title_ar"] = c["title"]
    return list(groups.values())


def best_signal(g):
    """The strongest raw number discovery gave us, with the endpoint that produced it."""
    best = {"value": None, "metric": None, "source": None, "endpoint": None, "fetched_at": None}
    for d in g["discovery"]:
        s = d.get("signal") or {}
        cand = None
        if s.get("kind") == "google_trends" and s.get("approx_traffic"):
            cand = (s["approx_traffic"], "google_trends approx_traffic")
        elif s.get("kind") == "wiki_top" and s.get("views"):
            cand = (s["views"], "wikipedia top-article views (1 day)")
        elif s.get("kind") == "hn" and s.get("points"):
            cand = (s["points"] * 12, "hacker news points (scaled x12 to a views-like number)")
        elif s.get("kind") == "github_trending" and s.get("stars_today"):
            cand = (s["stars_today"] * 40, "github stars today (scaled x40)")
        if cand and (best["value"] is None or cand[0] > best["value"]):
            best = {"value": cand[0], "metric": cand[1], "source": d["source"],
                    "endpoint": d["endpoint"], "fetched_at": d["fetched_at"]}
    return best


def component_velocity(g, wiki, news):
    ev = []
    ratio, slope, basis = None, None, None
    views_24h = None
    if wiki:
        best = max(wiki.values(), key=lambda w: w.get("views_24h") or 0)
        views_24h = best.get("views_24h")
        ratio = best.get("ratio_vs_median")
        slope = best.get("slope_views_per_day")
        ev.append({"metric": "wikipedia views 24h vs prior median", "value": ratio,
                   "endpoint": best.get("endpoint"), "fetched_at": best.get("fetched_at"),
                   "detail": {"article": best.get("resolved_title"), "lang": best.get("lang"),
                              "views_24h": views_24h, "median_prev_days": best.get("median_prev_days"),
                              "slope_views_per_day": slope}})
        basis = "wikipedia pageview ratio (%s:%s)" % (best.get("lang"), best.get("resolved_title"))
    score = None
    if ratio is not None:
        score = linear_score(math.log2(max(ratio, 0.01)) + 2, 0, 4)  # ratio 0.25x -> 0, 4x -> 100
    hn = [d for d in g["discovery"] if (d.get("signal") or {}).get("kind") == "hn"]
    if score is None and hn:
        pts = max((d["signal"].get("points") or 0) for d in hn)
        hrs = min((d["signal"].get("age_hours") or 24) for d in hn)
        score = linear_score(pts / max(hrs, 1.0), 0.2, 12)
        basis = "hacker news points per hour (no wikipedia article)"
        ev.append({"metric": "hn points per hour", "value": round(pts / max(hrs, 1.0), 2),
                   "endpoint": hn[0]["endpoint"], "fetched_at": hn[0]["fetched_at"],
                   "detail": {"points": pts, "age_hours": hrs}})
    tr = [d for d in g["discovery"] if (d.get("signal") or {}).get("kind") == "google_trends"]
    if score is None and tr:
        ranks = [d["signal"].get("rank") for d in tr if d["signal"].get("rank")]
        score = linear_score(20 - min(ranks), 0, 19)
        basis = "position in %d google trends country lists (no wikipedia article)" % len(tr)
        ev.append({"metric": "best google trends rank", "value": min(ranks), "endpoint": tr[0]["endpoint"],
                   "fetched_at": tr[0]["fetched_at"], "detail": {"lists": len(tr)}})
    if score is None and news and news.get("en") and news["en"].get("newest_hours") is not None:
        score = linear_score(24 - news["en"]["newest_hours"], 0, 24)
        basis = "recency of newest news article (no other velocity signal)"
    return {"score": round(score, 1) if score is not None else None, "basis": basis or "no velocity signal available",
            "raw": {"views_24h": views_24h, "ratio_vs_median": ratio, "slope_views_per_day": slope},
            "evidence": ev}


def component_volume(g, wiki):
    best = best_signal(g)
    views = None
    if wiki:
        views = max((w.get("views_24h") or 0) for w in wiki.values()) or None
    value = max([v for v in [best["value"], views] if v], default=None)
    ev = []
    if views:
        b = max(wiki.values(), key=lambda w: w.get("views_24h") or 0)
        ev.append({"metric": "wikipedia views 24h", "value": views, "endpoint": b.get("endpoint"),
                   "fetched_at": b.get("fetched_at"), "detail": {"lang": b.get("lang")}})
    if best["value"]:
        ev.append({"metric": best["metric"], "value": best["value"], "endpoint": best["endpoint"],
                   "fetched_at": best["fetched_at"]})
    if value is None:
        return {"score": None, "basis": "no measured volume", "raw": {}, "evidence": []}
    return {"score": log10_score(value, 100, 300000), "basis": "largest measured audience number across sources",
            "raw": {"value": value, "metric": best["metric"] or "wikipedia views 24h",
                    "sources_agreeing": len(ev)}, "evidence": ev}


def component_competition(g, news):
    arts, outlets, editions = 0, 0, len(g["geos"])
    ev = []
    if news:
        for lang in ("en", "ar"):
            n = news.get(lang)
            if n:
                arts += n.get("articles") or 0
                outlets += n.get("outlet_count") or 0
                ev.append({"metric": "google news articles (%s)" % n["edition"], "value": n.get("articles"),
                           "endpoint": n.get("endpoint"), "fetched_at": n.get("fetched_at"),
                           "detail": {"outlets": n.get("outlets", [])[:8], "newest_hours": n.get("newest_hours")}})
    if not ev and not editions:
        return {"score": None, "basis": "no competition measure", "raw": {}, "evidence": []}
    if arts < 3:
        return {"score": 50.0,
                "basis": "fewer than 3 articles found: too thin to call the space open, scored neutral instead",
                "raw": {"articles_24h": arts, "distinct_outlets": outlets, "trend_lists_carrying": editions},
                "evidence": ev}
    saturated = linear_score(arts, 0, 120) * 0.7 + linear_score(outlets, 0, 40) * 0.3
    score = round(100.0 - saturated, 1)  # 100 = wide open
    return {"score": score, "basis": "news articles and outlets already on it (fewer = more open)",
            "raw": {"articles_24h": arts, "distinct_outlets": outlets, "trend_lists_carrying": editions},
            "evidence": ev}


def component_angle(g, field, news):
    heads = []
    if news:
        for lang in ("en", "ar"):
            n = news.get(lang) or {}
            heads.extend(n.get("headlines") or [])
    for d in g["discovery"]:
        s = d.get("signal") or {}
        for ni in (s.get("news") or []):
            if ni.get("title"):
                heads.append(ni["title"])
    counts = frames_in(heads)
    expected = EXPECTED_FRAMES.get(field, ["why", "howto"])
    missing = [f for f in expected if counts.get(f, 0) == 0]
    covered = [f for f in expected if counts.get(f, 0) > 0]
    if not heads:
        return {"score": None, "basis": "no headlines fetched, angle read unavailable", "raw": {}, "evidence": []}
    score = round(100.0 * len(missing) / max(len(expected), 1), 1)
    return {"score": score,
            "basis": "frames present in %d fetched headlines vs frames this field rewards" % len(heads),
            "raw": {"frames_present": counts, "frames_expected": expected, "frames_missing": missing,
                    "frames_covered": covered},
            "unused_angle": ("cover it as %s: no fetched headline does" % ", ".join(missing)) if missing
                            else "every expected frame is already covered; the opening is depth, not angle",
            "evidence": [{"metric": "headlines scanned", "value": len(heads),
                          "endpoint": (news or {}).get("en", {}).get("endpoint") if news else None,
                          "fetched_at": (news or {}).get("en", {}).get("fetched_at") if news else None,
                          "detail": {"sample": heads[:8]}}]}


def component_language(g, wiki, news, title=None, title_ar=None):
    ar_views = sum((w.get("views_24h") or 0) for l, w in (wiki or {}).items() if l == "ar")
    other = sum((w.get("views_24h") or 0) for l, w in (wiki or {}).items() if l != "ar")
    ev = []
    for l, w in (wiki or {}).items():
        ev.append({"metric": "wikipedia views 24h (%s)" % l, "value": w.get("views_24h"),
                   "endpoint": w.get("endpoint"), "fetched_at": w.get("fetched_at"),
                   "detail": {"article": w.get("resolved_title")}})
    total = ar_views + other
    ar_share = round(ar_views / total, 3) if total else None
    ar_editions = len([geo for geo in g["geos"] if geo in ("EG", "SA", "AE", "PK")])
    if ar_share is None and not ar_editions:
        return {"score": None, "basis": "no language split measured", "raw": {}, "evidence": ev}
    score = 0.0
    # 2026-12-23: counting Arabic trend lists was a stand-in that read as a verdict. A political story
    # with no Wikipedia split and one Arabic edition scored 33.3 - which looks like "only a third of the
    # audience wants this" and actually means "we found one list". When no audience split was measured
    # and the story itself is written in Arabic, the story's own language is the measurement: this
    # estate publishes Arabic, so an Arabic topic is not a partial match for it.
    _arabic_topic = bool(title and is_arabic(title)) or bool(title_ar)
    if ar_share is not None:
        score = linear_score(ar_share, 0.05, 0.6)
        _basis = "share of measured audience reading it in Arabic"
    elif _arabic_topic:
        score = 100.0
        _basis = ("the story is written in Arabic and no audience split was measured, so the story's "
                  "own language is the measurement")
    elif ar_editions:
        score = linear_score(ar_editions, 0, 3)
        _basis = "share of measured audience reading it in Arabic"
    else:
        _basis = "no language split measured"
    return {"score": round(score, 1), "basis": _basis,
            "raw": {"ar_views_24h": ar_views, "other_views_24h": other, "ar_share": ar_share,
                    "arabic_trend_lists": ar_editions}, "evidence": ev}


def component_sustained(hist, velocity_score):
    """Direction over runs: a climb for weeks outranks a spike that appeared today."""
    pts = [p for p in (hist.get("points") or []) if p.get("score") is not None]
    if len(pts) < 2:
        return {"score": 45.0, "basis": "first run for this topic: no history yet, so direction is neutral "
                                       "until a second run measures it", "raw": {"runs": len(pts)}, "evidence": []}
    scores = [p["score"] for p in pts][-21:]
    n = len(scores)
    xs = list(range(n))
    mx = sum(xs) / n
    my = sum(scores) / n
    den = sum((x - mx) ** 2 for x in xs) or 1
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, scores)) / den
    days = len({p.get("date") for p in pts})
    trend = linear_score(slope * 10 + 50, 0, 100)  # slope 0 -> 50, +5 pts/run -> 100
    presence = linear_score(days, 0, 14)
    score = round(0.7 * trend + 0.3 * presence, 1)
    pattern = ("rising" if slope > 1.5 else "flat" if slope > -1.5 else "fading")
    if velocity_score is not None and velocity_score > 75 and slope <= 1.5:
        pattern = "spike"
    return {"score": score, "basis": "slope of this topic's score over %d runs across %d days" % (n, days),
            "raw": {"runs": n, "days_seen": days, "score_slope_per_run": round(slope, 2),
                    "pattern": pattern, "score_history": scores[-14:]}, "evidence": []}


def no_fit_summary(built):
    """What the routing rule turned away, and why. The count is the cost of the rule.

    A rule whose cost is invisible is not being run, it is being guessed at: the broad/specific gate
    can only be judged if every pass says how many topics it kept out and under which verdict.
    """
    counts = {}
    for b in built:
        if (b.get("niche") or {}).get("slug"):
            continue
        f = b.get("fit") or {}
        if f.get("gate") == "broad_seed":
            key = "broad_seed"
        elif (b.get("route_to") or f.get("route_to")) == "excluded":
            key = "excluded"
        else:
            key = "no_topic"
        counts[key] = counts.get(key, 0) + 1
    return {"counts": counts, "total": sum(counts.values()),
            "note": "broad_seed: a broad seed word on its own, a field or a metaphor without a second "
                    "word beside it. excluded: a family the estate does not publish (a sport fixture, "
                    "an enrolment notice). no_topic: no blog in the index covers it."}


def signal_summary(built):
    """How the candidates split between topic, topic without a home, and signal.

    no_headline is not a failure: a row that came from a trend list has no outlet headline behind it,
    so there is nothing to judge. It is counted rather than hidden, because a layer that returns
    nothing for every row and a layer that returns nothing because there is nothing to say look the
    same from outside.
    """
    counts = {}
    without_home = []
    for b in built:
        sl = b.get("signal_layer")
        if not sl:
            counts["no_headline"] = counts.get("no_headline", 0) + 1
            continue
        v = sl.get("verdict") or "unknown"
        counts[v] = counts.get(v, 0) + 1
        if v == "topic_without_home":
            without_home.append({"title": b.get("title"), "field": b.get("field"),
                                 "question": sl.get("question"),
                                 "question_kind": sl.get("question_kind"),
                                 "source_url": b.get("source_url"),
                                 "source_url_kind": b.get("source_url_kind")})
    total = sum(counts.values())
    judged = total - counts.get("no_headline", 0)
    if judged == 0:
        coverage = ("the layer judged 0 of %d rows: every row came from a trend list with no outlet "
                    "headline behind it. This is zero coverage, not a zero verdict - the layer has "
                    "nothing to say about these rows and must not be read as saying they are signals."
                    % total)
    elif judged < total:
        coverage = ("the layer judged %d of %d rows; the other %d came from trend lists with no outlet "
                    "headline, so they are uncovered rather than judged." % (judged, total, total - judged))
    else:
        coverage = "the layer judged every row in this run."
    return {"counts": counts, "rows": total, "judged": judged, "coverage": coverage,
            "topic_without_home": without_home[:25],
            "note": "topic: it has a home on the estate. topic_without_home: a real subject no property "
                    "publishes, which is the verdict worth seeing. signal: something happened with no "
                    "article behind it for us. no_headline: the row came from a trend list, not an "
                    "outlet feed."}


def build(item, wiki, news, hist):
    ctx = []
    for d in item["discovery"]:
        for ni in ((d.get("signal") or {}).get("news") or [])[:2]:
            ctx.append(ni.get("title") or "")
    if news:
        for lang in ("en", "ar"):
            ctx.extend(((news.get(lang) or {}).get("headlines") or [])[:3])
    cls = classify(item["title"], " ".join(ctx[:6]))
    field = cls["field"]
    fit = fit_for(item["title"], item.get("title_ar"), field,
                  (sorted(item["geos"])[0] if item.get("geos") else None))
    # 2026-12-22: a candidate that arrived on a property's own beat feed already has a home. The niche
    # pass reads the subject words and can find no match (it is the row that produced "needs a new
    # site with nowhere to go" while carrying target_blog=9amazon in the same payload). The beat is the
    # explicit route, so it wins, and the disagreement is recorded instead of being thrown away.
    forced = item.get("forced_property")
    if forced and fit.get("needs_new_site"):
        fit = dict(fit, needs_new_site=False, route_to=forced, confidence="beat_source",
                   niche_reason="produced by %s's own beat feed; the niche pass found no subject match"
                                % forced)
    comps = {
        "reach": component_reach(item, wiki, news),
        "velocity": component_velocity(item, wiki, news),
        "volume": component_volume(item, wiki),
        "competition": component_competition(item, news),
        "angle": component_angle(item, field, news),
        "fit": {"score": fit["score"], "basis": fit["basis"], "raw": fit, "evidence": []},
        "language": component_language(item, wiki, news, item.get("title"), item.get("title_ar")),
    }
    comps["sustained"] = component_sustained(hist, comps["velocity"]["score"])
    total_w, acc, used = 0.0, 0.0, []
    for k, w in WEIGHTS.items():
        c = comps[k]["score"]
        if c is None:
            continue
        total_w += w
        acc += w * c
        used.append(k)
    # No component could be computed is not a score of zero: it is a topic the engine could not
    # measure. A zero here would rank it last and look like a verdict.
    score = round(acc / total_w, 1) if total_w else None
    explain = []
    for k in ("reach", "sustained", "velocity", "volume", "angle", "competition", "fit", "language"):
        c = comps[k]
        if c["score"] is None:
            explain.append("%s: unavailable (%s)" % (k, c["basis"]))
        else:
            explain.append("%s %s (%s)" % (k, c["score"], c["basis"]))
    sent_heads = []
    if news:
        for lang in ("en", "ar"):
            n = news.get(lang) or {}
            sent_heads.extend(n.get("headlines") or [])
    sent = sentiment(sent_heads)
    outlets = sorted({o for lang in ("en", "ar") for o in ((news or {}).get(lang) or {}).get("outlets", [])})
    platforms = sorted({d["source"] for d in item["discovery"]})
    _route = fit.get("route_to")
    _doc_route, _doc_why = official_document_route(item, outlets, _route)
    if _doc_route:
        _route = _doc_route
    _sp_route, _sp_why = space_domain_route(item, outlets, _route)
    if _sp_route:
        _route, _doc_why = _sp_route, _sp_why
    _target = item.get("forced_property") or fit.get("property")
    _held = None
    _live_route, _live_why = live_fallback(_route, _target, field)
    if _live_route:
        _route, _target, _doc_why = _live_route, _live_route, _live_why
    elif _live_why and _live_why.get("held_until"):
        _held = _live_why
    return {
        "slug": slug(item["title"]),
        "title": item["title"],
        "title_ar": item.get("title_ar") or (item["title"] if is_arabic(item["title"]) else None),
        "field": field, "fields": cls["fields"], "classification": cls,
        "geographies": sorted(item["geos"]),
        "languages": sorted({w.get("lang") for w in (wiki or {}).values()} | {item["lang"]}),
        "score": score, "components": comps, "weights": WEIGHTS, "weights_used": used,
        "explain": explain,
        "fit": fit, "needs_new_site": fit.get("needs_new_site", False),
        "suggested_property": fit.get("property"),
        "route_to": _route, "route_confidence": fit.get("confidence"),
        "route_rule": _doc_why, "held": _held,
        "niche": fit.get("niche"), "niche_reason": fit.get("niche_reason"),
        "target_blog": _target,
        "niche_basis": fit.get("confidence"),
        "sentiment": sent, "frames": comps["angle"]["raw"].get("frames_present", {}),
        "unused_angle": comps["angle"].get("unused_angle"),
        # 2027-01-01 (main): قاعدة المصدرين تحمي من النقل الأعمى، مش تمنع الخبر الرسمي.
        # مستند رسمي = مصدر تاني.
        # سجل عنده منفذ صحفي واحد + مستند رسمي (بيان رئاسة، مفوضية أوروبية، وكالة رسمية، بيان
        # مؤسسة دولية) عنده مصدرين مستقلين، والعدّ هنا لازم يعرف يفرّق بين الاتنين.
        # والمستند مش منفذ: موقع وزارة هو مصدر الخبر نفسه، مش ناشر تالت بيأكده — فمتحسبهوش تالت.
        # المقيس 2027-01-01: ٨ قصص بمستند رسمي في ٨ لقطات، صفر منهم راح لموقع الأخبار؛ سبعة
        # NASA/فضاء مكانهم المدونات العلمية، وواحد (mof.gov.eg) مكانه غلط. التوجيه يتصلح بالمجال،
        # مش بقاعدة واحدة على كل مستند.
        "outlets": outlets[:15], "outlet_count": len(outlets), "platforms": platforms,
        "reach": comps["reach"]["raw"],
        "discovery": item["discovery"][:12],
        "headline_sources": headline_sources(item),
        "publishing_use": publishing_use(item),
        "signal_layer": signal_layer(item, fit, field),
        "history": {"runs": len(hist.get("points") or []), "first_seen": hist.get("first_seen")},
        "wiki_subject": bool(wiki),
        # 2026-12-29 03:07 (main): the subject itself, not a flag. The engine resolved Wikipedia pages
        # per language and published bool(wiki), so the one canonical name a story has was thrown away in
        # the line that reported it. Additive: wiki_subject is unchanged, and this only carries the
        # resolved titles so a later pass can say two stories are the same subject instead of guessing
        # from shared words.
        "wiki_titles": {l: (w.get("resolved_title") or w.get("article"))
                        for l, w in (wiki or {}).items()
                        if (w.get("resolved_title") or w.get("article"))},
        # The other subjects the same search returned, strong matches only, so a story can carry two or
        # three names instead of one. Additive: wiki_titles keeps its shape and nothing reads this yet
        # except the publisher's subject matching.
        "wiki_entities": sorted({t for w in (wiki or {}).values()
                                 for t in (w.get("alt_titles") or [])
                                 if t not in {(w.get("resolved_title") or w.get("article"))}})[:3],
        "standing": standing_subject(item, wiki, hist, news,
                                     comps["angle"]["raw"].get("frames_present")),
        "pattern": comps["sustained"]["raw"].get("pattern", "unknown"),
    }

# ==================== estate.py ====================
from concurrent.futures import ThreadPoolExecutor, as_completed


ESTATE_PROPERTIES = [
    ("sharh-bebasata", "https://sharh-bebasata.blogspot.com"),
    ("ulum-basita-science", "https://ulum-basita-science.blogspot.com"),
    ("simple-science-explained", "https://simple-science-explained.blogspot.com/"),
    ("star-stories", "https://hekayat-alnojoom.blogspot.com"),
    ("history-civilizations", "https://tarikh-hadarat.blogspot.com"),
    ("arabic-animal-world", "https://arabic-animal-world-ar.blogspot.com"),
    ("little-hearts-world", "https://little-hearts-world-tv.blogspot.com"),
    ("english-bel-arabiyy", "https://english-bel-arabiyy.blogspot.com"),
    ("architecture-engineer", "https://architecture-engineer.blogspot.com"),
    ("mystery-puzzles", "https://ghumood-wa-alghaz.blogspot.com"),
    ("mostaqbal-alalam", "https://mostaqbal-alalam.blogspot.com"),
    ("oneworld-explained", "https://oneworldbyai.wordpress.com"),
    ("hub", "https://msalah3003-blip.github.io"),
]


# 2026-12-22: a 429 is the endpoint asking us to slow down, not a dead site, and this check wrote it
# down as a failure. Measured on the run of 2026-12-22T12:43Z: 11 of the estate's 13 properties came
# back HTTP 429 and every one was recorded live=false with changed="went down", while the same
# properties' sitemaps answered 200 in the same pass. The cause is our own polling: page + sitemap +
# robots per property, six properties at a time, is 39 requests at one host family in a few seconds.
# So: fewer workers, a short stagger, a real pause before re-asking, and a throttled check is never
# written as "down". A property is live when its page answers, or when its sitemap answers while the
# page is throttled; live is false only when the host actually refused or did not answer at all.
THROTTLE_CODES = (429, 500, 502, 503, 504)


def check_one(name, url):
    out = {"property": name, "url": url, "checked_at": now_iso(), "throttled": False, "attempts": 0}
    status, text, err = None, None, None
    for wait in (0, 4, 10):
        if wait:
            time.sleep(wait)
        out["attempts"] += 1
        status, text, err = fetch_text(url, timeout=20, retries=0)
        if status is None or status not in THROTTLE_CODES:
            break
    out["http_status"] = status
    out["throttled"] = status in THROTTLE_CODES
    out["live"] = bool(status and 200 <= status < 400)
    out["error"] = None if out["live"] else err
    if text:
        out["bytes"] = len(text)
        low = text.lower()
        out["has_canonical"] = 'rel="canonical"' in low
        out["has_jsonld"] = "application/ld+json" in low
    sm = url.rstrip("/") + "/sitemap.xml"
    s_status, s_text, s_err = fetch_text(sm, timeout=20, retries=1)
    out["sitemap_url"] = sm
    out["sitemap_status"] = s_status
    out["sitemap_ok"] = bool(s_status and 200 <= s_status < 400)
    out["sitemap_urls"] = s_text.count("<loc>") if s_text else 0
    out["sitemap_error"] = s_err
    robots = url.rstrip("/") + "/robots.txt"
    r_status, r_text, _ = fetch_text(robots, timeout=15, retries=1)
    out["robots_status"] = r_status
    out["robots_sitemap_line"] = bool(r_text and "sitemap" in r_text.lower())
    if out["throttled"] and not out["live"]:
        if out["sitemap_ok"]:
            # the host is serving this property, it only refused the page; that is a throttle, not a fault
            out["live"] = True
            out["live_basis"] = "sitemap answered %s while the page was throttled" % s_status
            out["error"] = None
        else:
            out["error"] = "HTTP %s after %d attempts: throttled, not confirmed down" % (status, out["attempts"])
    return out


def estate_health(prev=None):
    results = []
    # three at a time with a stagger, not six at once: see the note above check_one
    with ThreadPoolExecutor(max_workers=3) as ex:
        futs = []
        for n, u in ESTATE_PROPERTIES:
            futs.append(ex.submit(check_one, n, u))
            time.sleep(0.8)
        for f in as_completed(futs):
            try:
                results.append(f.result())
            except Exception as e:  # noqa: BLE001
                results.append({"property": "unknown", "error": str(e), "live": False})
    results.sort(key=lambda r: r["property"])
    prev_map = {p["property"]: p for p in ((prev or {}).get("estate") or [])}
    for r in results:
        old = prev_map.get(r["property"])
        r["changed"] = None
        if old:
            if old.get("live") != r.get("live"):
                if r.get("throttled") and not r.get("live"):
                    # a throttle says nothing about the property's state, so it is not a change
                    r["changed"] = None
                elif r.get("throttled") and r.get("live") and old.get("live"):
                    r["changed"] = None
                else:
                    r["changed"] = "came back" if r.get("live") else "went down"
            elif old.get("sitemap_urls") not in (None, r.get("sitemap_urls")):
                delta = (r.get("sitemap_urls") or 0) - (old.get("sitemap_urls") or 0)
                r["changed"] = "sitemap %+d urls" % delta
    return results

# ==================== render.py ====================
"""Static dashboard. One file, no build step, reads the same JSON the app reads."""

CSS = """
:root{--bg:#0d1117;--card:#161b22;--line:#243040;--txt:#e6edf3;--dim:#8b949e;--acc:#3fb950;--warn:#d29922;--bad:#f85149;--blue:#58a6ff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--txt);font:15px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"Noto Sans Arabic",Arial,sans-serif}
a{color:var(--blue);text-decoration:none}a:hover{text-decoration:underline}
header{padding:22px 20px 10px;border-bottom:1px solid var(--line)}
h1{margin:0;font-size:22px;letter-spacing:-.3px}h1 span{color:var(--dim);font-weight:400;font-size:15px;margin-left:8px}
.sub{color:var(--dim);font-size:13px;margin-top:6px}
.lead{color:var(--txt);font-size:13.5px;margin-top:12px;line-height:1.5}
.lead b{color:var(--dim);font-weight:500;letter-spacing:.04em;font-size:11.5px;text-transform:uppercase;margin-right:8px}
.lead span{color:var(--dim)}
.lead .li{display:inline-flex;gap:7px;align-items:baseline;margin-right:14px;unicode-bidi:isolate}
.lead .rk{color:var(--dim);font-variant-numeric:tabular-nums}
.lead em{font-style:normal;color:var(--acc);font-variant-numeric:tabular-nums}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-top:12px}
.chip{background:var(--card);border:1px solid var(--line);border-radius:999px;padding:4px 11px;font-size:12.5px;color:var(--dim)}
.chip b{color:var(--txt);font-weight:600}
.chip.ok b{color:var(--acc)}.chip.bad b{color:var(--bad)}
main{padding:16px 20px 60px;max-width:1180px;margin:0 auto}
.bar{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin:14px 0 6px}
input[type=search],select{background:var(--card);border:1px solid var(--line);color:var(--txt);border-radius:8px;padding:8px 10px;font-size:14px}
input[type=search]{flex:1;min-width:200px}
label.tg{color:var(--dim);font-size:13px;display:flex;gap:6px;align-items:center}
.fields{display:flex;flex-wrap:wrap;gap:6px;margin:10px 0 4px}
.f{background:#11161d;border:1px solid var(--line);border-radius:6px;padding:3px 8px;font-size:12px;color:var(--dim);cursor:pointer}
.f.on{border-color:var(--blue);color:var(--txt)}
.item{background:var(--card);border:1px solid var(--line);border-radius:10px;margin:10px 0;overflow:hidden}
.row{display:grid;grid-template-columns:44px 60px 1fr;gap:12px;padding:12px 14px;cursor:pointer;align-items:start}
.rank{color:var(--dim);font-variant-numeric:tabular-nums;font-size:13px;padding-top:3px}
.score{font-size:20px;font-weight:650;font-variant-numeric:tabular-nums;color:var(--acc)}
.score.mid{color:var(--warn)}.score.low{color:var(--dim)}
.t{font-weight:600;font-size:16px}
.meta{color:var(--dim);font-size:12.5px;margin-top:5px;display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.tag{background:#0f151c;border:1px solid var(--line);border-radius:5px;padding:1px 7px;font-size:11.5px}
.tag.new{border-color:var(--warn);color:var(--warn)}
.tag.own{border-color:var(--acc);color:var(--acc)}
.mini{display:flex;gap:3px;margin-top:8px}
.mini i{height:4px;border-radius:2px;background:#21303f;flex:1;display:block;overflow:hidden}
.mini i b{display:block;height:4px;background:var(--blue)}
.detail{display:none;border-top:1px solid var(--line);padding:14px;background:#11161d}
.item.open .detail{display:block}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid #1c2530;vertical-align:top}
th{color:var(--dim);font-weight:500;font-size:12px;text-transform:uppercase;letter-spacing:.4px}
td.num{font-variant-numeric:tabular-nums;white-space:nowrap}
.pill{font-size:11.5px;border-radius:5px;padding:1px 6px;border:1px solid var(--line);color:var(--dim)}
.pill.pos{color:var(--acc);border-color:#1f4d2b}.pill.neg{color:var(--bad);border-color:#5a2222}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:18px}
@media(max-width:760px){.grid2{grid-template-columns:1fr}.row{grid-template-columns:36px 50px 1fr}}
h3{font-size:13px;text-transform:uppercase;letter-spacing:.5px;color:var(--dim);margin:16px 0 8px}
.note{color:var(--dim);font-size:12.5px;margin:6px 0}
.health{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:8px}
.h{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:8px 10px;font-size:12.5px}
.h b{display:block;font-size:12.5px;margin-bottom:2px}
.h.fail{border-color:#5a2222}
code{background:#0b0f14;padding:1px 5px;border-radius:4px;font-size:12px;color:#c9d1d9}
footer{color:var(--dim);font-size:12px;padding:20px;border-top:1px solid var(--line);margin-top:20px}
"""

JS = """
const S = document.getElementById('stage');
let DATA = null, field = null, geo = null, q = '', onlyNew = false;
function esc(s){return (s||'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
function cls(s){return s>=60?'':s>=40?'mid':'low';}
function bar(v){return v==null?0:Math.max(0,Math.min(100,v));}
function fmt(n){if(n==null)return 'n/a';if(n>=1e6)return (n/1e6).toFixed(1)+'M';if(n>=1e3)return (n/1e3).toFixed(1)+'k';return String(n);}
function render(){
  const items=(DATA.items||[]).filter(it=>{
    if(field && it.field!==field) return false;
    if(geo && !(it.geographies||[]).includes(geo)) return false;
    if(onlyNew && !it.needs_new_site) return false;
    if(q && !((it.title+' '+(it.title_ar||'')+' '+(it.fields||[]).join(' ')).toLowerCase().includes(q.toLowerCase()))) return false;
    return true;});
  document.getElementById('count').textContent = items.length+' topics';
  S.innerHTML = items.map(it=>{
    const c=it.components||{};
    const order=['sustained','velocity','volume','angle','competition','fit','language'];
    const mini=order.map(k=>{const v=c[k]&&c[k].score;return '<i title="'+k+' '+(v==null?'n/a':v)+'"><b style="width:'+bar(v)+'%"></b></i>';}).join('');
    const sent=it.sentiment||{};
    const tags=[];
    if(it.target_blog) tags.push('<span class="tag own">blog: '+esc(it.target_blog)+'</span>');
    else tags.push('<span class="tag new">no niche</span>');
    if(it.taken) tags.push('<span class="tag own" title="'+esc(it.taken.url||'')+'">taken \u00b7 '+esc(it.taken.blog||'')+'</span>');
    if(it.route_to==='needs a new property') tags.push('<span class="tag new">needs a new property</span>');
    else if(it.route_to) tags.push('<span class="tag own">route: '+esc(it.route_to)+(it.route_confidence==='seed_terms'?' (seed terms)':'')+'</span>');
    (it.geographies||[]).slice(0,6).forEach(g=>tags.push('<span class="tag">'+g+'</span>'));
    (it.languages||[]).slice(0,4).forEach(l=>tags.push('<span class="tag">'+l+'</span>'));
    tags.push('<span class="tag">'+esc(it.pattern||'')+'</span>');
    if(sent.label) tags.push('<span class="pill '+(sent.label==='positive'?'pos':sent.label==='negative'?'neg':'')+'">'+sent.label+' '+sent.score+'</span>');
    const comps=order.map(k=>{const x=c[k]||{};return '<tr><td>'+k+'</td><td class="num">'+(x.score==null?'n/a':x.score)+'</td><td>'+esc(x.basis||'')+'</td><td><code>'+esc(JSON.stringify(x.raw||{}).slice(0,220))+'</code></td></tr>';}).join('');
    const ev=[].concat(...order.map(k=>((c[k]||{}).evidence||[]))).filter(e=>e.endpoint);
    const evrows=ev.slice(0,8).map(e=>'<tr><td>'+esc(e.metric)+'</td><td class="num">'+esc(String(e.value))+'</td><td><a href="'+esc(e.endpoint)+'" target="_blank" rel="noopener">source</a></td><td class="num">'+esc(e.fetched_at||'')+'</td></tr>').join('');
    const outs=(it.outlets||[]).map(o=>'<span class="tag">'+esc(o)+'</span>').join(' ');
    const plats=(it.platforms||[]).map(o=>'<span class="tag">'+esc(o)+'</span>').join(' ');
    return '<div class="item"><div class="row" onclick="this.parentNode.classList.toggle(\\'open\\')">'
      +'<div class="rank">#'+it.rank+'</div><div class="score '+cls(it.score)+'">'+it.score+'</div>'
      +'<div><div class="t" dir="auto">'+esc(it.title)+'</div>'
      +'<div class="meta"><span class="tag">'+esc(it.field)+'</span>'+tags.join('')+'</div>'
      +'<div class="mini">'+mini+'</div></div></div>'
      +'<div class="detail"><div class="grid2"><div><h3>Why this score</h3><table><tr><th>component</th><th>score</th><th>basis</th><th>raw</th></tr>'+comps+'</table>'
      +'<p class="note">'+esc((it.explain||[]).join(' | '))+'</p></div>'
      +'<div><h3>Sentiment and virality</h3><p class="note">'+esc(sent.basis||'')+' &middot; positive hits '+esc(String(sent.positive_hits))+' &middot; negative hits '+esc(String(sent.negative_hits))+'</p>'
      +'<p class="note"><b>Outlets carrying it:</b> '+(outs||'none fetched')+'</p>'
      +'<p class="note"><b>Platforms where it appeared:</b> '+(plats||'none')+'</p>'
      +'<p class="note"><b>Angle not taken:</b> '+esc(it.unused_angle||'n/a')+'</p>'
      +'<h3>Evidence endpoints</h3><table><tr><th>metric</th><th>value</th><th>source</th><th>read at</th></tr>'+evrows+'</table></div></div></div></div>';
  }).join('') || '<p class="note">Nothing matches this filter.</p>';
}
fetch('./data/latest.json').then(r=>r.json()).then(d=>{
  DATA=d;
  document.getElementById('gen').textContent = d.generated_at;
  var leadEl = document.getElementById('lead');
  if (leadEl) {
    var lead = (d.run && d.run.lead) || '';
    leadEl.innerHTML = lead ? '<b>leading</b>' + lead.split(' | ').map(function(x){
      var i = x.lastIndexOf(' (');
      var head = i > 0 ? x.slice(0, i) : x;
      var sc = i > 0 ? x.slice(i + 2, x.length - 1) : '';
      var m = head.match(/^(\\d+)\\.\\s*(.*)$/);
      var rk = m ? m[1] : '';
      var ttl = m ? m[2] : head;
      return '<span class="li">' + (rk ? '<span class="rk">' + rk + '</span>' : '') +
             '<span dir="auto">' + esc(ttl) + '</span>' +
             (sc ? '<em>' + esc(sc) + '</em>' : '') + '</span>';
    }).join('') : '';
  }
  document.getElementById('stats').innerHTML =
    '<span class="chip">topics <b>'+d.run.topics_measured+'</b></span>'+
    '<span class="chip">candidates <b>'+d.run.candidates_seen+'</b></span>'+
    '<span class="chip ok">sources ok <b>'+d.coverage.sources_ok+'</b></span>'+
    '<span class="chip bad">failed <b>'+d.coverage.sources_failed+'</b></span>'+
    '<span class="chip">geographies <b>'+d.coverage.geographies.length+'</b></span>'+
    '<span class="chip">languages <b>'+d.coverage.languages.length+'</b></span>'+
    '<span class="chip">fields <b>'+Object.keys(d.coverage.fields).length+'</b></span>'+
    '<span class="chip">run <b>'+d.run.duration_seconds+'s</b></span>'+
    (function(){var n=d.niches||{};if(n.share_pool==null)return '';
      return '<span class="chip">estate fit <b>'+n.share_pool+'%</b> of '+((n.pool||{}).candidates||0)+' candidates</span>'+
             '<span class="chip">measured fit <b>'+n.share+'%</b> of '+n.topics+'</span>'+
             (n.pool&&n.pool.excluded?'<span class="chip bad">excluded <b>'+n.pool.excluded+'</b></span>':'');})();
  const geos=d.coverage.geographies;
  document.getElementById('geo').innerHTML='<option value="">all geographies</option>'+geos.map(g=>'<option>'+g+'</option>').join('');
  document.getElementById('fields').innerHTML=Object.entries(d.coverage.fields).sort((a,b)=>b[1]-a[1]).map(([f,n])=>'<span class="f" data-f="'+f+'">'+f+' '+n+'</span>').join('');
  document.querySelectorAll('.f').forEach(el=>el.onclick=()=>{field=field===el.dataset.f?null:el.dataset.f;document.querySelectorAll('.f').forEach(x=>x.classList.toggle('on',x.dataset.f===field));render();});
  document.getElementById('q').oninput=e=>{q=e.target.value;render();};
  document.getElementById('geo').onchange=e=>{geo=e.target.value;render();};
  document.getElementById('onlyNew').onchange=e=>{onlyNew=e.target.checked;render();};
  const src=(d.sources||[]).map(s=>'<div class="h '+(s.status==='failed'?'fail':'')+'"><b>'+esc(s.name)+'</b>'+(s.status==='ok'?('ok &middot; '+s.items+' items'):('FAILED &middot; '+esc(s.error||'')))+'<br><a href="'+esc(s.endpoint)+'" target="_blank" rel="noopener">endpoint</a> &middot; '+esc(s.fetched_at||'')+'</div>').join('');
  document.getElementById('health').innerHTML=src;
  const dir=(d.direction||[]).map(x=>'<tr><td>'+esc(x.title)+'</td><td>'+esc(x.field)+'</td><td class="num">'+x.sustained+'</td><td>'+esc(x.pattern)+'</td><td class="num">'+x.score+'</td></tr>').join('');
  document.getElementById('dir').innerHTML=dir;
  var prow=(d.properties&&d.properties.rows)||[];
  document.getElementById('sites').innerHTML='<tr><th>property</th><th>subject</th><th>routed</th><th>top topics this run</th></tr>'+
    prow.filter(r=>r.topic_count>0).concat(prow.filter(r=>!r.topic_count)).map(r=>
      '<tr><td>'+esc(r.slug)+'</td><td>'+esc(r.subject||'')+'</td><td>'+r.topic_count+'</td><td>'+
      (r.topics.length?r.topics.slice(0,3).map(t=>esc(t.title)+' ('+Math.round(t.score)+')').join(' &middot; '):'nothing in this run')+
      '</td></tr>').join('');
  render();
}).catch(e=>{S.innerHTML='<p class="note">Could not load data/latest.json: '+esc(String(e))+'</p>';});
"""

HTML = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Trend Engine &middot; ONE WORLD</title>
<meta name="description" content="A live ranking of what is rising right now across fields and languages, every number carrying the endpoint it came from and the time it was read. &middot; عالم واحد">
<style>__CSS__</style></head><body>
<header><h1>Trend Engine <span dir="rtl">محرك التريندات</span></h1>
<div class="sub">Generated <b id="gen">__GEN__</b> UTC &middot; every number below carries the endpoint it came from &middot;
JSON feed: <a href="https://msalah3003-blip.github.io/data/trends/latest.json">data/trends/latest.json</a> &middot; <span id="count"></span></div>
<div class="lead" id="lead">__LEAD__</div>
<div class="chips" id="stats">__STATS__</div></header>
<main>
<div class="fields" id="fields"></div>
<div class="bar"><input type="search" id="q" placeholder="search a topic"><select id="geo"></select>
<label class="tg"><input type="checkbox" id="onlyNew"> needs a new site</label></div>
<div id="stage"></div>
<h3>Direction, sustained vs spike</h3><table id="dir"><tr><th>topic</th><th>field</th><th>sustained</th><th>pattern</th><th>score</th></tr></table>
<h3>Sites and the topics routed to them</h3><table id="sites"></table>
<h3>Source health</h3><div class="health" id="health"></div>
<p class="note">Weights: __WEIGHTS__. __FORMULA__</p>
</main>
<footer>Trend Engine v1.0 &middot; runs free on GitHub Actions, data committed to the repo. Sources that do not answer are listed as failed rather than filled in.</footer>
<div id="ow-network" style="max-width:1000px;margin:36px auto 18px;padding:20px 18px 0;border-top:1px solid rgba(128,128,128,.32);text-align:center;font-size:15px;line-height:1.9;direction:rtl">
<div style="font-weight:700;font-size:17px">عالم واحد</div>
<div style="font-size:12px;letter-spacing:.14em;opacity:.65;margin-top:2px">ONE WORLD</div>
<div style="margin-top:10px;opacity:.85"><a href="https://msalah3003-blip.github.io/book/all-channels.html">كل المواقع والقنوات</a> · <a href="https://msalah3003-blip.github.io/about/">من نحن</a></div>
<div style="margin-top:8px;font-size:13px;opacity:.6">مواقع وقنوات تشرح العلوم والتاريخ والقصص واللغة والتقنية ببساطة، وكل رقم فيه مصدره.</div>
</div>
<script>__JS__</script></body></html>"""


DASHBOARD_TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "dashboard.html")
DASHBOARD_SENTINEL = '<section class="sec" id="s-topics">'


def render_dashboard(payload=None):
    """The dashboard is a page the run builds, not a template it copies.

    2026-12-24: the markup moved to build_dashboard.py. The served page used to be the raw template,
    which fetched the 2.7 MB feed in the browser on every visit; it is now built from the feed at run
    time, with its section fragments and per-topic detail written next to it. A failed feed read
    raises here instead of leaving an older page in place, because a silent downgrade is the one
    failure nobody notices until it is the only thing on the screen.
    """
    import build_dashboard
    return build_dashboard.render_dashboard(payload)

def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def _score_key(b):
    """Rank by score, with an unmeasurable topic last instead of crashing the sort."""
    v = b.get("score")
    return -(v if v is not None else -1e9)


def pre_rank(items):
    """Spend the expensive measurement on topics the estate could publish, then on volume."""

    def key(it):
        b = best_signal(it)
        v = b["value"] or 0
        fams = len(families(it))
        fits = 1 if niche_fit(it["title"], it.get("title_ar"), None)["niche"] else 0
        return (fits, fams, v * (1 + 0.15 * len(it["geos"])))
    return sorted(items, key=key, reverse=True)


def served_fields(index_path="data/properties.json"):
    """The fields some property on the estate actually covers.

    A field with no property behind it has no destination, so a topic in it has no place in the
    feed, and the field quota below must not reserve a seat for it: three seats held for food or
    sport would be three seats taken from a field that publishes.
    """
    out = set()
    for n in blog_niches(index_path):
        for f in (n.get("fields") or []):
            if f:
                out.add(f)
    # 2026-12-31 (A-132): akhbar is in UTILITY, so it is absent from blog_niches and its fields
    # never reached this set. politics was therefore an unserved field, and the quota reserved no
    # seat for the only property that carries it: measured on the 05:50:48Z snapshot, 0 of 60 seats,
    # 26 feed rows, 0 politics. The desk is read by name here, the same way _politics_desk reads it.
    desk = _politics_desk()
    if desk:
        for f in (desk.get("fields") or []):
            if f:
                out.add(f)
    return out


@lru_cache(maxsize=40000)
def candidate_field(title, title_ar=None):
    """A candidate's field before it is scored.

    The quota has to know a candidate's field while it is still a raw candidate. The scored row
    carries "field", but scoring happens after the list is chosen, so a quota that read r["field"]
    found nothing on every row, filled its budget in the plain global order and reported zero seats:
    it looked installed and did nothing. The field is read here with the same classifier build()
    uses, so the seat a candidate takes is the field it will be published under.
    """
    try:
        return (classify(title, title_ar or "") or {}).get("field")
    except Exception:  # noqa: BLE001
        return None


def quota_pick(rows, budget, per_field=3, served=None, title_of=lambda r: r.get("title"),
               field_of=None):
    """Fill a budget from a ranked list, with at most per_field rows per served field first.

    The estate used to get its field spread by accident: every property ran its own news search, so
    every property arrived with its own rows and took its own place. One news search per field
    removed that accident along with the duplication, and the shared score then filled the whole
    list from the two or three fields whose stories score highest. The quota is the guarantee the
    accident was providing: each served field gets its own seats before the global order fills the
    rest, and the global order still decides who takes them.
    """
    field_of = field_of or (lambda r: r.get("field"))
    chosen, seen, per = [], set(), {}
    for r in rows:
        f = field_of(r) or "general"
        if served is not None and f not in served:
            continue
        if per.get(f, 0) >= per_field:
            continue
        t = title_of(r)
        if t in seen:
            continue
        chosen.append(r)
        seen.add(t)
        per[f] = per.get(f, 0) + 1
        if len(chosen) >= budget:
            return chosen, per
    for r in rows:
        t = title_of(r)
        if t in seen:
            continue
        chosen.append(r)
        seen.add(t)
        if len(chosen) >= budget:
            break
    return chosen, per


def cap_by_blog(built, cap=8):
    """No single blog may take more than `cap` places in the feed. The overflow is kept in the file
    marked capped rather than dropped: a pile-up on one subject is the signal that the estate needs
    another property there, and that signal should be visible, not lost."""
    counts, kept, capped = {}, [], []
    for b in built:
        # 2027-01-01 08:51 (main): الصف الـheld مش بينافس على مكان — هو مش نازل النهاردة أصلًا،
        # فلو خد مكان من الثمانية كان هيقفل الباب على صف نازل.
        if b.get("held"):
            kept.append(b)
            continue
        slug = b.get("target_blog")
        if slug and counts.get(slug, 0) >= cap:
            c = dict(b)
            c["capped"] = True
            c["capped_blog"] = slug
            c["route_to"] = "capped: " + slug
            capped.append(c)
            continue
        if slug:
            counts[slug] = counts.get(slug, 0) + 1
        kept.append(b)
    return kept, capped


def _pool_share(pool):
    """Estate fit over every candidate, or None when the pool pass itself failed."""
    p = pool or {}
    n = p.get("candidates") or 0
    if not n:
        return None
    if p.get("errors") and p["errors"] >= n:
        return None
    return round(100.0 * p.get("fitted", 0) / n, 1)


def apply_notice_ceiling(ranked, top=5):
    """A notice may not lead the feed.

    A halved score is still a high score when the base was high, so a story that only reports that
    something was announced can outrank a topic that changes a reader's day. The score stays honest
    and stays in the file; only the position moves, below the top slots, and the item records where
    it came from so the move is visible rather than silent.
    """
    head = [b for b in ranked[:top] if is_notice(b["title"], b.get("title_ar"))]
    if not head:
        return ranked, []
    moved_ids = {id(b) for b in head}
    kept = [b for b in ranked if id(b) not in moved_ids]
    at = min(top, len(kept))
    out = kept[:at] + head + kept[at:]
    for b in head:
        b["notice_ceiling"] = {"moved_from": b.get("rank"),
                               "moved_to": out.index(b) + 1}
    for i, b in enumerate(out, 1):
        b["rank"] = i
    return out, head


def niche_rows(built, capped=None, pool=None):
    """How much of this run's feed the estate could actually publish, and where each topic belongs."""
    blogs = blog_niches()
    fitted = [b for b in built if b.get("target_blog")]
    per = {}
    for b in fitted:
        per[b["target_blog"]] = per.get(b["target_blog"], 0) + 1
    return {"note": "A topic's niche is scored against the blogs in the sites index on three signals: "
                    "the index's own seed terms, the engine's bilingual subject words for that blog, "
                    "and the topic's field appearing in the blog's subject. basis says which one "
                    "decided it: index_seed_terms or engine_lexicon. engine_lexicon is the engine's "
                    "reading of the blog's subject line, not the sites line's words. A topic with no "
                    "niche fits nothing the estate publishes and is noise for this estate, whatever "
                    "its global score.",
            "blogs": len(blogs), "topics": len(built), "fitted": len(fitted),
            # Two denominators, because one of them alone can lie. share_pool is the share of every
            # candidate this run discovered that fits a blog, measured before pre_rank can push the
            # non-fitting ones out of the sample. share is the same share over the measured set, and
            # reads high whenever the gate or the rate limits thin that set. A share of 100 means the
            # sample was pre-filtered, not that the estate suddenly fits everything.
            "share_pool": _pool_share(pool),
            "pool": pool or {},
            "share": round(100.0 * len(fitted) / len(built), 1) if built else None,
            "per_blog": sorted(per.items(), key=lambda kv: -kv[1]),
            "cap_per_blog": 8, "capped": len(capped or []),
            "capped_topics": [{"title": b["title"], "field": b["field"], "score": b["score"],
                               "target_blog": b.get("capped_blog"), "route_to": b.get("route_to"),
                               "niche_reason": b.get("niche_reason")}
                              for b in (capped or [])],
            "items": [{"title": b["title"], "field": b["field"], "score": b["score"],
                       "target_blog": b["target_blog"], "niche_reason": b.get("niche_reason"),
                       "niche_basis": b.get("niche_basis"),
                       "niche_score": (b.get("niche") or {}).get("score")}
                      for b in fitted[:25]]}


def _fit_hits(fit):
    """The match detail the Arabic fit line names. It lives inside the fit verdict's niche object, not
    on the verdict itself; a topic with no niche still gets the empty shape, so the caller is safe."""
    n = (fit or {}).get("niche") or {}
    return {"seed_hits": n.get("seed_hits") or [], "lexicon_hits": n.get("lexicon_hits") or [],
            "subject_hits": n.get("subject_hits") or [], "field_hit": bool(n.get("field_hit"))}


def property_rows(built):
    """One row per property in the sites index, with the topics the engine routes to it."""
    rows = []
    for prop in (load_property_list() or []):
        slug = prop.get("slug")
        routed = [b for b in built if b.get("route_to") == slug]
        routed.sort(key=_score_key)
        rows.append({"slug": slug, "name": prop.get("name"), "url": prop.get("url"),
                     "subject": prop.get("subject"), "language": prop.get("language"),
                     "market": prop.get("market"),
                     "topics": [{"title": b["title"], "title_ar": b.get("title_ar"),
                                 "field": b["field"], "score": b["score"], "rank": b["rank"],
                                 "sustained": b["components"]["sustained"]["score"],
                                 "route_to": b.get("route_to"),
                                 "route_confidence": b.get("route_confidence"),
                                 "niche_reason": b.get("niche_reason"),
                                 "matched_terms": (b.get("fit") or {}).get("matched_terms"),
                                 # The Arabic fit line is written from these, so a routed topic can
                                 # never be printed as "no match in the index".
                                 "fit_hits": _fit_hits(b.get("fit")),
                                 "angle": b.get("unused_angle")}
                                for b in routed[:6]],
                     "topic_count": len(routed)})
    return {"note": "Topics the engine routes to each property in the sites index. Fit here comes "
                    "from the property's own seed terms (route_confidence seed_terms), not from a "
                    "demonstrated match on a published page. Empty topics means nothing in this run "
                    "matched that property's subject.",
            "rows": rows}


# ==================== dupcheck: the estate-wide repeat guard ====================
# taken() asks "has this blog published it". The pick needs the harder question: has anyone on the
# estate published it. dupcheck.py answers that against every blog feed and site page, using the
# opening paragraph as well as the headline, so three posts on one NASA release share no words and
# are still one topic. It runs once per pass; the snapshot it compares against is cached with the
# time it was fetched.
# A desk feed's item link is the publisher's own article page, so it belongs here. It was missing,
# and that one omission is why every row in the estate carried the search feed as its address and no
# article at all: the Arabic desks were fetched, their links were known, and they were thrown away.
LEAD_SIGNAL_KINDS = ("world_feed", "field_news", "property_news", "gnews_edition", "niche_feed")
LEAD_CAP = 60
LEAD_MAX_CHARS = 700
LEAD_UA = {"User-Agent": "trend-engine/1.0 (+https://msalah3003-blip.github.io/)"}
ESTATE_CACHE_PATH = os.path.join(DATA, "cache", "estate.json")
# The owner's rule, 2026-12-12: a three-day-old snapshot makes the coverage comparison blind, and a
# site that published a story this morning looked uncovered. Two hours is one pass: the estate is
# fetched once per pass at most, so this costs one crawl an hour instead of one every six.
ESTATE_TTL_HOURS = 2
BLOCKED_PATH = os.path.join(DATA, "blocked_topics.json")
REVIEW_NOTE = "راجعه قبل الكتابة"
LEAD_SKIP = ("cookie", "cookies", "subscribe", "newsletter", "sign in", "sign up", "log in",
             "accept all", "all rights reserved", "share this", "follow us",
             "ملفات تعريف الارتباط", "الكوكيز", "اشترك", "سجل الدخول", "تسجيل الدخول",
             "اقرا ايضا", "اقرا أيضا", "تابعنا", "جميع الحقوق محفوظه", "جميع الحقوق محفوظة",
             "شاهد ايضا", "شاهد أيضا", "اقرأ المزيد")

# Hosts whose pages are not the article. A Google News RSS item points at news.google.com, which
# answers with the News app shell (616 KB, no article text, no recoverable URL), so a lead taken from
# it would be whatever boilerplate the shell happens to contain.
LEAD_BLOCKED_HOSTS = ("news.google.com", "googleusercontent.com")


# Words that say who published or attributed a story, or come from the page furniture around it, never
# what the story is about. The 09:10Z pass called two space stories duplicates of an Arabic piece on
# English mistakes because both leads carried "agree" and "information" from a consent line, and called
# a Perseverance update a duplicate of a piece on twinkling stars because both credit Caltech and JPL.
# A newsroom name is a source, not a subject, so it is removed from both sides before anything is
# compared. This is a word list, not a threshold: no score is moved.
NOISE_TOKENS = frozenset(norm(w) for w in (
    "cookie cookies consent privacy policy terms javascript browser website newsletter subscribe "
    "subscription advertisement advertising information agree agreed disagreement share shares "
    "follow following comments comment copyright rights reserved updated published author editor "
    "source sources credit image images photo photos getty shutterstock afp epa reuters ap bbc cnn "
    "caltech jpl nasa esa spacecom spacenews xinhua sputnik anadolu aljazeera npr cbs abc nbc "
    "كوكيز الخصوصيه سياسه الشروط معلومات نوافق موافق اشترك النشره الاعلانات حقوق محفوظه المصدر "
    "المصادر صوره صور وكاله ناسا رويترز").split())


def _toks(text):
    """Tokens with the noise list removed, so a source name cannot stand in for a subject."""
    if dupcheck_tool is None:
        return set()
    return {t for t in set(dupcheck_tool.norm_tokens(text)) if t not in NOISE_TOKENS}



def _usable_link(link):
    try:
        host = urllib.parse.urlsplit(link or "").netloc.lower()
    except Exception:  # noqa: BLE001
        return False
    return bool(host) and not any(h in host for h in LEAD_BLOCKED_HOSTS)


try:
    import dupcheck as dupcheck_tool
except Exception:  # noqa: BLE001
    dupcheck_tool = None
    try:
        import importlib.util
        _spec = importlib.util.spec_from_file_location("dupcheck", os.path.join(ROOT, "dupcheck.py"))
        if _spec and _spec.loader:
            dupcheck_tool = importlib.util.module_from_spec(_spec)
            _spec.loader.exec_module(dupcheck_tool)
    except Exception:  # noqa: BLE001
        dupcheck_tool = None


def _age_hours(stamp):
    try:
        then = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None
    if then.tzinfo is None:
        then = then.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - then).total_seconds() / 3600.0


# Google News hands out a redirect, not an article address, and following it lands back on Google: the
# final URL is news.google.com itself and the canonical link points at itself. The publisher URL is
# still recoverable from the article page's own signature: the page carries data-n-a-sg and data-n-a-ts,
# and the internal endpoint that resolves the wrapper answers with the real address. Everything that
# cannot be resolved this way is named unresolvable_google_news rather than reported as a network fault.
GNEWS_RESOLVED = {}
GNEWS_RESOLVE_BUDGET = [100]
# The lead pass spends the budget above on the first sixty candidates it tries. source_url runs after
# it, for the rows that will actually be published, so it gets its own: on the 22:24Z pass the shared
# budget was gone by the time source_url asked, and forty rows fell through to the feed endpoint while
# every one of their links resolved on the first try from another host.
SRC_RESOLVE_BUDGET = [150]


def is_gnews(link):
    return "news.google.com" in (urllib.parse.urlsplit(link or "").netloc or "")


def resolve_gnews(link, budget=None, attempts=2):
    """The publisher URL behind a Google News article link, or None when it will not resolve.

    A resolution that fails is retried once before the link is called unresolvable, and a failure is
    never cached: the same link answered with a publisher URL a second later in the same pass, so a
    failure says nothing about the link, only about that attempt. Only an answer is remembered.
    """
    if not is_gnews(link):
        return link
    if link in GNEWS_RESOLVED:
        return GNEWS_RESOLVED[link]
    budget = GNEWS_RESOLVE_BUDGET if budget is None else budget
    for attempt in range(max(1, attempts)):
        url = _resolve_gnews_once(link, budget)
        if url:
            GNEWS_RESOLVED[link] = url
            return url
        if budget[0] <= 0:
            break
    return None


def _resolve_gnews_once(link, budget):
    if budget[0] <= 0:
        return None
    budget[0] -= 1
    ua = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/120 Safari/537.36"}
    try:
        req = urllib.request.Request(link, headers=ua)
        # the signature sits past the first 400 KB of the page, so the whole body is read
        page = urllib.request.urlopen(req, timeout=20).read().decode("utf-8", "replace")
        sg = re.search(r'data-n-a-sg="([^"]+)"', page)
        ts = re.search(r'data-n-a-ts="([^"]+)"', page)
        if not (sg and ts):
            return None
        aid = link.split("/articles/")[1].split("?")[0]
        inner = json.dumps(["garturlreq", [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1,
                                            None, None, None, None, None, 0, 1], "X", "X", 1, [1, 1, 1],
                                            1, 1, None, 0, 0, None, 0], aid, ts.group(1), sg.group(1)])
        payload = json.dumps([[["Fbv4je", inner]]])
        body = urllib.parse.urlencode({"f.req": payload}).encode()
        req2 = urllib.request.Request("https://news.google.com/_/DotsSplashUi/data/batchexecute",
                                      data=body, headers=dict(ua, **{
                                          "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"}))
        out = urllib.request.urlopen(req2, timeout=20).read().decode("utf-8", "replace")
        found = re.findall(r'https?://(?!news\.google)[^"\\ ]+', out)
        return found[0] if found else None
    except Exception:  # noqa: BLE001
        return None


BING_RESOLVED = {}
BING_BUDGET = [40]
_bing_lock = threading.Lock()


def _bing_news_urls(query, count=10, lang="ar", cc="eg"):
    """Bing News results for one query, as (title, url) pairs with Bing's wrapper unwrapped."""
    q = urllib.parse.quote(query)
    url = ("https://www.bing.com/news/search?q=%s&format=RSS&setlang=%s&cc=%s&count=%d"
           % (q, lang, cc, count))
    status, text, err = fetch_text(url, timeout=15, retries=1)
    if err or not text:
        return []
    out = []
    for raw in re.findall(r"(?is)<item>(.*?)</item>", text):
        t = re.search(r"(?is)<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", raw)
        l = re.search(r"(?is)<link>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</link>", raw)
        if not (t and l):
            continue
        link = html.unescape(l.group(1).strip())
        m = re.search(r"[?&]url=([^&]+)", link)
        if m:
            link = urllib.parse.unquote(m.group(1))
        if _usable_link(link) and not is_gnews(link):
            out.append((strip_tags(html.unescape(t.group(1).strip())), link))
    return out


def resolve_via_bing(title, budget=None):
    """The article address for a headline, from Bing News, when Google's redirect will not resolve.

    Google serves its article page to the runner in a shape the resolver cannot read: the same
    links resolve from another host in 0.2s each, and 41 of 41 failed inside the runner. Bing News
    answers a headline query with the publisher's own address inside its apiclick wrapper, and the
    hub's site line already uses that endpoint from the same runner. The match has to be the same
    headline - a similar one is a different story, and a wrong URL is worse than no URL - so the
    titles have to share most of their words, not just a name.
    """
    if not title or title in BING_RESOLVED:
        return BING_RESOLVED.get(title)
    budget = BING_BUDGET if budget is None else budget
    with _bing_lock:
        if budget[0] <= 0:
            return None
        budget[0] -= 1
    want = set(norm(title).split())
    if len(want) < 3:
        return None
    best = None
    for t, link in _bing_news_urls(title):
        got = set(norm(t).split())
        if not got:
            continue
        overlap = len(want & got) / float(len(want | got))
        if overlap >= 0.6 and (best is None or overlap > best[0]):
            best = (overlap, link)
    if best:
        BING_RESOLVED[title] = best[1]
        return best[1]
    return None


def lead_links(g):
    """Article URLs behind a candidate, best first.

    Google News search results are deliberately not here: their link is a news.google.com redirect
    that returns the News app shell (616 KB, no article text, no recoverable URL), so a lead taken
    from it would always be missing and the guard would look blind for the wrong reason. These are
    links that resolve to a publisher's own page.
    """
    out = []
    for d in g.get("discovery") or []:
        sig = d.get("signal") or {}
        if sig.get("kind") in LEAD_SIGNAL_KINDS and is_gnews(sig.get("link")):
            out.append({"kind": "google_news_redirect", "outlet": sig.get("outlet") or d.get("source"),
                        "link": sig.get("link"), "needs_resolve": True,
                        "endpoint": d.get("endpoint"), "fetched_at": d.get("fetched_at")})
        elif sig.get("kind") in LEAD_SIGNAL_KINDS and _usable_link(sig.get("link")):
            out.append({"kind": sig.get("kind"), "outlet": sig.get("outlet") or d.get("source"),
                        "link": sig.get("link"), "endpoint": d.get("endpoint"),
                        "fetched_at": d.get("fetched_at")})
        for n in sig.get("news") or []:
            if isinstance(n, dict) and _usable_link(n.get("url")):
                out.append({"kind": "trends_news", "outlet": n.get("source"),
                            "link": n["url"], "endpoint": d.get("endpoint"),
                            "fetched_at": d.get("fetched_at")})
    return out


def link_state(g):
    """Why a candidate has or has no usable lead link: a page link, a redirect only, or nothing."""
    page = redirects = 0
    for d in g.get("discovery") or []:
        sig = d.get("signal") or {}
        cands = [sig.get("link")] + [n.get("url") for n in (sig.get("news") or [])
                                     if isinstance(n, dict)]
        for u in cands:
            if not u:
                continue
            if _usable_link(u):
                page += 1
            else:
                redirects += 1
    if page:
        return "page link"
    if redirects:
        return "google news redirect"
    return "no link"


def source_url(g):
    """The page a topic's headline came from, and the feed as the fallback when there is none.

    A row with no URL cannot be checked by a reader, so every signal carries one. The article page
    wins when a feed gave a link that resolves to a publisher: lead_links() already drops the
    news.google.com redirect, which returns the News app shell with no recoverable address. When no
    article link exists, the endpoint of the feed that produced the headline is the honest answer,
    and source_url_kind says "feed" so a feed address is never read as an article page.

    2026-12-25: a news.google.com address is never published as a row's source_url. It is a redirect,
    not an article: a reader cannot cite it, the site drops it, and the 13 rows carrying one in the
    21:36Z feed were rows whose story had a publisher address all along - every one of them resolved
    on the first try when this was measured. The redirect is resolved here, and when it will not
    resolve the row falls back to the feed endpoint rather than to a link that leads back to Google.
    """
    lead = g.get("lead_source") or {}
    read = bool((g.get("lead") or "").strip()) and not lead.get("error")
    if read and _usable_link(lead.get("link")):
        return {"source_url": lead["link"], "source_url_kind": "article"}
    # a link the lead pass resolved is a publisher address; we read no paragraph from it, so it is a
    # candidate address rather than a verified article
    if _usable_link(lead.get("link")) and not is_gnews(lead.get("link")):
        return {"source_url": lead["link"], "source_url_kind": "article_unverified"}
    for cand in lead_links(g)[:3]:
        link = cand.get("link")
        if not link:
            continue
        if is_gnews(link):
            resolved = resolve_gnews(link, budget=SRC_RESOLVE_BUDGET)
            if not resolved:
                # Google's own route is the first choice and it is the one the runner cannot take.
                # Bing is the second route, and it answers from the same runner.
                resolved = resolve_via_bing(g.get("title"))
            if resolved:
                return {"source_url": resolved, "source_url_kind": "article_unverified"}
            # It would not resolve from here. Saying "unresolved" and keeping the redirect beside it
            # is honest and still useful: the redirect is not a citation, but it is the one pointer
            # back to the story, and a reader can follow it. The feed endpoint is a worse answer for
            # this case - it is the search that found the headline, not anything about the story.
            return {"source_url": None, "source_url_kind": "unresolved_google_news",
                    "source_redirect": link}
        continue
        return {"source_url": link, "source_url_kind": "article_unverified"}
    for d in g.get("discovery") or []:
        if d.get("endpoint"):
            return {"source_url": d["endpoint"], "source_url_kind": "feed"}
    return {"source_url": None, "source_url_kind": None}


def lead_from_html(page, limit=LEAD_MAX_CHARS):
    """The first real paragraph of an article page, or None.

    Nav text, cookie notices and share prompts are the first <p> on a lot of pages, so a paragraph
    has to be a sentence of a dozen words with none of the boilerplate markers in it to count.
    """
    if not page:
        return None
    body = re.sub(r"(?is)<(script|style|noscript|header|footer|nav|aside|form)[^>]*>.*?</\1>", " ", page)
    for m in re.finditer(r"(?is)<p[^>]*>(.*?)</p>", body):
        t = re.sub(r"\s+", " ", strip_tags(m.group(1))).strip()
        if len(t.split()) < 12:
            continue
        low = t.lower()
        if any(k in low for k in LEAD_SKIP):
            continue
        if len(t) > limit:
            t = t[:limit].rsplit(" ", 1)[0] + "…"
        return t
    m = re.search(r"""(?is)<meta[^>]+name=["']description["'][^>]+content=["']([^"']{60,})""", page)
    if m:
        return strip_tags(m.group(1))[:limit]
    return None


# The article page's own publication date, when it states one. The feed's pubDate is the outlet's
# date for a story it wrote, and Google's index time for one it only linked to; the page is the
# publisher's own statement, so it is the date a reader can check. Order: schema.org datePublished,
# then article:published_time, then the first <time datetime>. dateModified is never used: an edit
# is not a publication.
DATE_RX = (
    re.compile(r'"datePublished"\s*:\s*"([^"]+)"'),
    re.compile(r"""(?is)<meta[^>]+property=["']article:published_time["'][^>]+content=["']([^"']+)"""),
    re.compile(r"""(?is)<meta[^>]+content=["']([^"']+)["'][^>]+property=["']article:published_time"""),
    re.compile(r"""(?is)<time[^>]+datetime=["']([^"']+)"""),
)


def parse_any_dt(text):
    """A date from a page, or None. Accepts the shapes publishers actually print."""
    t = (text or "").strip()
    if not t or len(t) < 8:
        return None
    t = t.replace("Z", "+00:00")
    t = re.sub(r"\s+", " ", t)
    for shape in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S%z",
                  "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M%z", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(t[:len(datetime.now().strftime(shape))], shape)
            return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
        except Exception:  # noqa: BLE001
            continue
    try:
        dt = datetime.fromisoformat(t)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
    except Exception:  # noqa: BLE001
        return None


def page_published(page, now=None):
    """The page's own published date as an ISO string, or None when it states none we can trust.

    A date in the future by more than six hours, or older than thirty days, is a template default
    or a "last updated" stamp rather than this story's publication, and is refused: a wrong date
    is worse than a missing one, because the site ages the row with it.
    """
    if not page:
        return None
    now = now or datetime.now(timezone.utc)
    for rx in DATE_RX:
        for m in rx.finditer(page[:400000]):
            dt = parse_any_dt(m.group(1))
            if not dt:
                continue
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            age_h = (now - dt).total_seconds() / 3600.0
            if -6 <= age_h <= 24 * 30:
                return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return None


def page_title(page):
    m = re.search(r"(?is)<title[^>]*>(.*?)</title>", page or "")
    if m:
        return strip_tags(m.group(1))
    m = re.search(r"(?is)<h1[^>]*>(.*?)</h1>", page or "")
    return strip_tags(m.group(1)) if m else ""


# A translated headline has to still be a headline: the name and what happened. The owner's rule,
# 2026-12-11, after the payload carried «جديد» for a NASA story and «صفقة» for an IPO: a one- or
# two-word title is not a short title, it is a missing one, and it takes the place of a row that could
# have been read. Four content words is the floor: three-word titles in this payload are fragments like
# «أنثروبيك: السعر السهم», and every title at four or more reads as a sentence.
TITLE_MIN_CONTENT_WORDS = 4


def title_complete(title, min_words=TITLE_MIN_CONTENT_WORDS):
    """(complete, content words, reason) for a headline that has been through translation."""
    words = [w for w in norm_title(title or "").split() if len(w) >= 3 and w not in STOP]
    if not words:
        return False, 0, "the title has no content word at all"
    if len(words) < min_words:
        return False, len(words), ("%d content words: the translation kept a fragment, not a headline "
                                  "(the name and what happened)" % len(words))
    return True, len(words), ""


def _title_variants(b):
    """Every wording of this story we hold, so a page in another language can still be recognised."""
    out = [b.get("title"), b.get("title_ar"), b.get("title_original")]
    for inst in b.get("story_instances") or []:
        if isinstance(inst, dict):
            out += [inst.get("title"), inst.get("title_ar")]
    return [t for t in out if t]


def _shares(a, b, need=2):
    ta = {t for t in norm(a).split() if len(t) > 3}
    tb = {t for t in norm(b).split() if len(t) > 3}
    return len(ta & tb) >= need


def fetch_lead(link, variants=()):
    """The opening paragraph, but only from a page that is this story.

    A link that lands on a homepage, a paywall or a consent wall still has <p> tags. The page title or
    the paragraph has to share two words with one of the story's wordings, or the lead is reported as
    unverified rather than passed on: a wrong paragraph would make the guard call the wrong topic a
    duplicate, which is worse than having no paragraph at all.

    The page's own published date comes back with the lead, because this is the only place in a pass
    where the article page is read: taking it here costs no extra request, and a date read from the
    publisher's own markup is the one the feed can hand the site as verified.
    """
    status, text, err = fetch_text(link, timeout=20, retries=1, extra_headers=LEAD_UA)
    if err:
        return None, err, status, None
    pub = page_published(text)
    lead = lead_from_html(text)
    if not lead:
        return None, "no article paragraph on the page", status, pub
    pt = page_title(text)
    if variants and not any(_shares(pt, v) or _shares(lead, v) for v in variants):
        return None, "page does not look like this story (title: %s)" % (pt[:70] or "none"), status, pub
    return lead, None, status, pub


# How long the whole lead batch may take. A request has its own 25s timeout and two retries; this is the
# ceiling on the batch, so one wedged future cannot eat the pass's whole budget.
LEAD_BATCH_DEADLINE = 180


def lead_pass(log, built, cap=LEAD_CAP, workers=6):
    """The opening paragraph behind the top candidates, fetched once per pass.

    A candidate whose page did not come back is lead_missing, not clear: the guard reports what it
    could not read instead of calling it a duplicate on a headline alone.
    """
    # A publisher that answers 401 once in a pass answers it for every candidate it carries, so the
    # host is remembered for the rest of the pass and its other links are not fetched. The count of
    # attempts this saves is reported rather than estimated.
    walled, walled_lock, saved = {}, threading.Lock(), [0]
    todo = []
    for b in built[:cap]:
        links = lead_links(b)
        if links:
            todo.append((b, links[0]))

    def job(b, src):
        # A publisher that answers 401 or 403 has the story behind a wall, not missing: the same
        # story is usually carried by another outlet, so the next link is tried before the candidate
        # is called leadless. Any other failure ends the attempt, because another outlet will not fix
        # a timeout or a page that is not this story.
        tried = []
        cands = [src] + [x for x in lead_links(b) if x is not src]
        for c in cands[:3]:
            link = c["link"]
            if c.get("needs_resolve") or is_gnews(link):
                resolved = resolve_gnews(link)
                if resolved:
                    c = dict(c, link=resolved, kind="google_news_resolved")
                else:
                    # The runner cannot read Google's article page; Bing answers from the same runner.
                    # Without this the whole lead pass starves on a pass where the redirects fail:
                    # 11 of 58 candidates got a lead on the 22:24Z pass, against 36 of 51 before.
                    resolved = resolve_via_bing(b.get("title"))
                    if not resolved:
                        tried.append("unresolvable_google_news")
                        continue
                    c = dict(c, link=resolved, kind="bing_resolved")
                link = c["link"]
            host = urllib.parse.urlsplit(link).netloc or "?"
            with walled_lock:
                known = walled.get(host)
                if known:
                    saved[0] += 1
            if known:
                tried.append("not retried: %s answered %s earlier in this pass" % (host, known))
                continue
            lead, err, status, pub = fetch_lead(link, _title_variants(b))
            if lead:
                return b["title"], lead, None, c, status, pub
            if status in (401, 403):
                with walled_lock:
                    walled[host] = status
                tried.append("paywalled (%s) at %s" % (status, host))
                continue
            tried.append(err or "no lead")
            break
        return b["title"], None, "; ".join(tried) or "no lead", src, None, None

    got = {}
    # A deadline on the whole batch, not just on each request. On 2026-12-12 a pass sat in this
    # as_completed until the runner killed it at 900s with nothing written: one future never came back
    # and the pass had no way to stop waiting for it. Whatever has not answered by the deadline is
    # recorded as unfinished and the pass moves on.
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(job, b, s) for b, s in todo]
        try:
            for f in as_completed(futs, timeout=LEAD_BATCH_DEADLINE):
                try:
                    title, lead, err, src, status, pub = f.result()
                    got[title] = {"lead": lead, "link": src["link"], "kind": src["kind"],
                                  "outlet": src.get("outlet"), "fetched_at": now_iso(),
                                  "error": err, "http_status": status, "published_at": pub}
                except Exception as e:  # noqa: BLE001
                    log.fail("lead_fetch", "lead paragraph", "-", e)
        except FuturesTimeout:
            done = sum(1 for f in futs if f.done())
            log.fail("lead_fetch", "lead paragraph", "-",
                     "batch deadline %ds: %d of %d answered, the rest abandoned"
                     % (LEAD_BATCH_DEADLINE, done, len(futs)))
    rows = []
    for b in built[:cap]:
        r = got.get(b["title"]) or {"lead": None, "link": None, "kind": None, "outlet": None,
                                    "fetched_at": None, "http_status": None,
                                    "error": "no resolvable article link (%s)" % link_state(b)}
        b["lead"] = r.get("lead")
        b["lead_source"] = {"link": r.get("link"), "kind": r.get("kind"), "outlet": r.get("outlet"),
                            "fetched_at": r.get("fetched_at"), "error": r.get("error"),
                            "published_at": r.get("published_at")}
        rows.append({"title": b["title"], "link": r.get("link"), "kind": r.get("kind"),
                     "link_state": link_state(b), "got": bool(r.get("lead")),
                     "error": r.get("error")})
    missing = [r for r in rows if not r["got"]]
    if missing:
        log.fail("lead_fetch", "lead paragraph", "discovery.signal.link",
                 "%d of %d candidates have no lead (%d had no resolvable link, %d redirect only); "
                 "first: %s"
                 % (len(missing), len(rows),
                    sum(1 for r in missing if r["link_state"] == "no link"),
                    sum(1 for r in missing if r["link_state"] == "redirect only"),
                    missing[0]["error"]))
    return {"cap": cap, "candidates": len(built), "attempted": len(todo),
            "with_lead": len(rows) - len(missing), "lead_missing": len(missing),
            "paywall_skipped": saved[0],
            "no_link": sum(1 for r in rows if r["link_state"] == "no link"),
            "redirect_only": sum(1 for r in rows if r["link_state"] == "redirect only"),
            "rows": rows}


def estate_snapshot(log, ttl_hours=ESTATE_TTL_HOURS):
    """The published estate as one list, fetched at most once per pass and kept with its fetch time.

    load_estate() reads the registry, five blog feeds and a sitemap crawl per site, which took 42
    seconds. The snapshot is stored in data/cache/estate.json with the time it was fetched and reused
    while it is younger than the TTL, so a pass pays for it once instead of once per comparison.
    """
    cached = load_json(ESTATE_CACHE_PATH, None)
    if isinstance(cached, dict) and cached.get("items"):
        age = _age_hours(cached.get("fetched_at"))
        if age is not None and age < ttl_hours:
            return cached["items"], {"source": "cache", "fetched_at": cached.get("fetched_at"),
                                     "age_hours": round(age, 2), "items": len(cached["items"]),
                                     "ttl_hours": ttl_hours}
    if dupcheck_tool is None:
        return [], {"source": "unavailable", "error": "dupcheck.py could not be imported"}
    t0 = time.time()
    try:
        items = dupcheck_tool.load_estate()
    except Exception as e:  # noqa: BLE001
        log.fail("dupcheck_estate", "estate snapshot", "dupcheck.load_estate", e)
        if isinstance(cached, dict) and cached.get("items"):
            return cached["items"], {"source": "stale cache", "fetched_at": cached.get("fetched_at"),
                                     "age_hours": round(_age_hours(cached.get("fetched_at")) or 0.0, 2),
                                     "items": len(cached["items"]), "error": str(e)[:200]}
        return [], {"source": "failed", "error": str(e)[:200]}
    fetched = now_iso()
    took = round(time.time() - t0, 1)
    write_json(ESTATE_CACHE_PATH, {"fetched_at": fetched, "items": items})
    return items, {"source": "fetched", "fetched_at": fetched, "age_hours": 0.0,
                   "items": len(items), "seconds": took, "ttl_hours": ttl_hours}


def _prep_estate(items, df, cut):
    """Token sets and rare-term sets for every published item, computed once per pass.

    dupcheck.compare() normalizes both sides of every pair, which is right for one topic and 33,000
    normalizations for a pass of sixty. The numbers here are the same ones it computes.
    """
    out = []
    for it in items:
        t = it.get("title") or ""
        l = it.get("lead") or ""
        # A post is in the language its headline is in, judged by the script that has most of the
        # letters, so a Latin site suffix on an Arabic title or an Arabic one on a Latin title does
        # not change it. A lead in the other script is page furniture or a quoted fragment, not
        # the piece, and counts for nothing in a same-language comparison.
        plang = _script_lang(t)
        if l and _script_lang(l) != plang:
            l = ""
        l = _lead_body(l)
        tt = _script_tokens(t, plang)
        lt = _script_tokens(l, plang)
        allt = tt | lt
        out.append((it, tt, lt, {x for x in allt if df.get(x, 0) <= cut}, plang))
    return out


# A caption, a photo credit and a quoted fragment are not the piece. The 09:51 replay marked a
# Perseverance update TAKEN because the post it was compared with described an image in its lead:
# a Mars rotate true-colour credit to Wikimedia. Those words belong to the picture.
# No straight single quote: in French and Italian it is the elision in l'atmosphère, and a span
# between two of them swallowed the sentence the lead was about.
_QUOTED_SPAN = re.compile(r"«[^»]*»|\"[^\"]*\"|“[^”]*”|\([^)]*\)")
_CREDIT_MARKS = ("ملكية عامة", "ويكيميديا", "عبر ويكيميديا", "image credit", "getty images",
                 "shutterstock", "via wikimedia", "ap photo", "photo by", "تصوير:")


def _lead_body(text):
    """The lead with the quoted fragments, the bracketed asides and the credit sentences out."""
    t = _QUOTED_SPAN.sub(" ", text or "")
    keep = []
    for sent in re.split(r"(?<=[.!?\u061F])\s+", t):
        low = norm(sent)
        if low and any(m in low for m in _CREDIT_MARKS):
            continue
        keep.append(sent)
    return " ".join(keep)


def _script_tokens(text, lang):
    """Only the tokens written in the language's own script.

    The owner's rule is "same question, same language". An Arabic post about English grammar carries
    Latin words inside its Arabic lead, and those words matched English headlines: a shopping item
    was TAKEN because it shared "get" and "off" with a phrasal-verbs post. A Latin word is not part
    of an Arabic sentence's phrasing, so it does not count in an Arabic-to-Arabic comparison. The
    cost, accepted by the owner: a Latin name inside an Arabic post (NASA, Perseverance) no longer
    counts there either; the Arabic subject words still do.
    """
    out = set()
    for t in _toks(text):
        if bool(re.search(r"[\u0600-\u06FF]", t)) == (lang == "ar"):
            out.add(t)
    return out


def _script_lang(text):
    """'ar' when Arabic letters outnumber Latin ones, 'en' for Latin text, else the hinted language."""
    ar = len(re.findall(r"[\u0600-\u06FF]", text or ""))
    la = len(re.findall(r"[A-Za-z\u00C0-\u024F]", text or ""))
    if ar > la:
        return "ar"
    return (topic_lang(re.sub(r"[\u0600-\u06FF]+", " ", text or "")) or "en")[:2]


def _best_match(ct, cl, cand_dist, prep, df, cut, n, target_lang=None, self_url=None, self_title=None):
    """The published item that most looks like this candidate, with the numbers behind the verdict.

    Same arithmetic as dupcheck.compare(): title and lead Jaccard, the rare terms in common, and their
    summed inverse document frequency. dupcheck.verdict() names the verdict, so the tool stays the
    reference for what counts as a duplicate.
    """
    best = None
    for it, tt, lt, dist, plang in prep:
        # The owner's rule is "same question, same language". A post in another language is not
        # the same piece for the reader this one is written for, so it is not compared at all.
        if target_lang and plang != target_lang:
            continue
        # 2026-12-30 15:17 (main): the estate snapshot carries the candidate itself once the story is
        # already published, and the row then matched its own title at 1.00 and its own first_published
        # - nine of nine TAKEN rows. A story is never its own duplicate.
        if self_url and (it.get("url") or "") == self_url:
            continue
        if self_title and (it.get("title") or "").strip() == str(self_title).strip():
            continue
        shared = sorted(cand_dist & dist)
        weight = sum(dupcheck_tool.idf(df, n, t) for t in shared) if shared else 0.0
        s = {"title": dupcheck_tool.jac(ct, tt), "lead": dupcheck_tool.jac(cl, lt),
             "shared": shared, "weight": weight}
        v = dupcheck_tool.verdict(s)
        if v is None:
            continue
        r = dupcheck_tool.rank(s)
        if best is None or r > best[0]:
            best = (r, v, it, s)
    if not best:
        return None
    return {"raw_verdict": best[1],
            "match": {"where": best[2].get("where"), "kind": best[2].get("kind"),
                      "title": best[2].get("title"), "url": best[2].get("url")},
            "title_overlap": round(best[3]["title"], 3), "lead_overlap": round(best[3]["lead"], 3),
            "shared": best[3]["shared"][:8], "weight": round(best[3]["weight"], 2)}


def _target_lang(b, index_path="data/properties.json"):
    """The language this topic will be written in: its target blog's, else the headline's own."""
    slug = b.get("target_blog") or b.get("route_to")
    if slug:
        try:
            rows = load_json(index_path, {}) or {}
            rows = rows.get("properties") if isinstance(rows, dict) else rows
            for r in (rows or []):
                if isinstance(r, dict) and r.get("slug") == slug and r.get("lang_code"):
                    return str(r["lang_code"]).lower()[:2]
        except Exception:  # noqa: BLE001
            pass
    return (topic_lang(b.get("title"), b.get("title_ar")) or "en")[:2]


def blocked_entries(path=BLOCKED_PATH):
    """The operator's own block list. A data file, so it is emptied there and not in code."""
    data = load_json(path, None)
    if not isinstance(data, dict):
        return [], "no %s" % path
    rows = [r for r in (data.get("blocked") or []) if isinstance(r, dict)]
    return rows, None


def blocked_hit(b, entries):
    """A named topic, not a score: every term group in the entry has to hit the title.

    The list holds the topics the operator named after seeing them published, so the match is exact
    and the reason is the operator's own. A similarity threshold would have been a guess about
    headlines nobody has seen yet.
    """
    text = norm((b.get("title") or "") + " " + (b.get("title_ar") or ""))
    for e in entries:
        groups = [g for g in (e.get("all") or []) if g]
        if not groups:
            continue
        if all(any(norm(t) in text for t in g) for g in groups):
            return e
    return None


# 2027-01-02 08:35 (main): عنوان الهاشتاجات مش عنوان. صف rank ١ في niche_first كان
# «خمسينة اقتصاد… #ايران #إيران #السعودية #اليمن» ومصنّف mystery وماشي على akhbar: التصنيف
# بيقول «مش عارف ده إيه» وبيبعته برضه. والقاعدة: اللي مش عارف إيه مايتصنّفش، ومايتصنّفش مايتبعتش.
HASHTAG_MIN_TAGS = 3
HASHTAG_SHARE = 0.4


def hashtag_title(title):
    """A headline whose words are mostly hashtags, or that is only hashtags.

    A hashtag is a label somebody attached to a post, not the sentence the post is about: it carries
    no subject, no verb and no claim. Counting it as a field is how a YouTube description line became
    the first row of the feed.
    """
    t = (title or "").strip()
    if not t:
        return False
    toks = t.split()
    tags = [w for w in toks if w.startswith("#") or w.startswith("＃")]
    if len(tags) < HASHTAG_MIN_TAGS:
        return False
    body = [w for w in toks if not (w.startswith("#") or w.startswith("＃"))]
    return (len(tags) / float(len(toks)) >= HASHTAG_SHARE) or len(body) <= 6


def blocked_field_entries(path=BLOCKED_PATH):
    """Fields the operator took off the source. Same data file as the named topics.

    A field block is not a judgement about the stories in it: it says nothing on the estate wants
    that field, so the cheapest place to stop it is where it enters, before it is scored, routed or
    counted as a miss.
    """
    data = load_json(path, None)
    if not isinstance(data, dict):
        return []
    return [r for r in (data.get("blocked_fields") or []) if isinstance(r, dict)]


def blocked_field_hit(row, entries):
    """A row whose classified field is on the operator's field list."""
    field = str((row or {}).get("field") or "").strip().lower()
    if not field:
        return None
    for e in entries:
        if field == str(e.get("field") or "").strip().lower():
            return e
    return None


# The owner's rule, 2026-12-09: a country and "government" are not a subject. A DUP verdict needs
# a real title overlap and at least one shared term that is not a generic place or actor, and a
# comparison that fails that bar comes back as CHECK, not CLEAR: a wrong CLEAR publishes a repeat,
# a wrong CHECK costs one read. "بريطانيا ترجح مسؤولية إيران عن هجوم سيبراني" was TAKEN against a
# post about the social-media age in Britain on "بريطانيا" and "الحكومه" alone.
GENERIC_ENTITIES = frozenset(norm(w) for w in (
    "مصر", "السعوديه", "الامارات", "قطر", "الكويت", "البحرين", "عمان", "بريطانيا", "امريكا", "فرنسا",
    "المانيا", "ايطاليا", "اسبانيا", "الصين", "روسيا", "اليابان", "الهند", "تركيا", "ايران",
    "اسرائيل", "فلسطين", "غزه", "لبنان", "سوريا", "العراق", "الاردن", "المغرب", "تونس", "الجزاير",
    "ليبيا", "السودان", "اليمن", "كندا", "استراليا", "البرازيل", "الحكومه", "حكومه", "وزاره",
    "الوزاره", "الشركه", "شركه", "المدينه", "مدينه", "البرلمان", "الرئيس", "الوزير", "الجيش",
    "egypt", "saudi", "emirates", "qatar", "kuwait", "bahrain", "oman", "britain", "uk", "usa",
    "america", "france", "germany", "italy", "spain", "china", "russia", "japan", "india", "turkey",
    "iran", "israel", "palestine", "gaza", "lebanon", "syria", "iraq", "jordan", "morocco", "tunisia",
    "algeria", "libya", "sudan", "yemen", "canada", "australia", "brazil", "government", "ministry",
    "company", "city", "parliament", "president", "minister", "officials"))
# 2026-12-30 (main): العتبة كانت 0.12 وكانت بتحجب قصص حقيقية. المقيس: صف «أداة ذكاء اصطناعي جديدة
# تكشف مبكراً التهاب عضلة القلب» اتقفل TAKEN بـ title_overlap 0.143 على عنوان «ليه أشعتك سليمة
# والقلب في خطر؟ الحكاية في التهاب مش باين» — المشترك كلمتين (التهاب، القلب) وخلاص، يعني موضوع
# واحد مش خبر واحد. 0.143 على عنوانين مختلفين مش تكرار بأي مقياس.
# العتبة الجديدة 0.35 ومش لوحدها: لازم كمان كلمتين مشتركتين على الأقل من غير العام، والقرار
# بيتكتب بالأرقام في strong_reason عشان يتقرا في اللوج وفي البايلود.
DUP_TITLE_FLOOR = 0.35
DUP_MIN_SHARED = 2


def _strong_duplicate(m):
    """Whether a DUP verdict has a subject behind it, not just two names every headline carries."""
    overlap = m.get("title_overlap") or 0.0
    if overlap < DUP_TITLE_FLOOR:
        return False, ("title overlap %.3f is below %.2f (floor %.2f, need %d shared subject terms)"
                       % (overlap, DUP_TITLE_FLOOR, DUP_TITLE_FLOOR, DUP_MIN_SHARED))
    shared = [t for t in (m.get("shared") or []) if t not in GENERIC_ENTITIES]
    if len(shared) < DUP_MIN_SHARED:
        return False, ("overlap %.3f but only %d shared subject term(s) (%s), need %d"
                       % (overlap, len(shared), ", ".join(shared) or "-", DUP_MIN_SHARED))
    return True, ("overlap %.3f with %d shared subject terms: %s"
                  % (overlap, len(shared), ", ".join(shared[:4])))


# Topics the estate fit found no home for, filled over the whole pool before the ranking and read
# again once the estate snapshot is in hand. The operator's rule is that a repeat is refused and a
# different piece on the same subject is wanted, so a homeless topic that matches a page the estate
# already publishes is reported as a refresh signal for that page, never as a route.
HOMELESS = []
HOMELESS_CAP = 800
# The properties whose pages own a subject, so a page there can be refreshed. A news digest, a games
# board and the shop are not: a shared word with them says nothing about demand for that page.
REFRESH_PROPERTIES = frozenset(("awraq", "adawatik", "thikaa", "namazij", "ai-sehha", "mozakra"))
# Words that carry no subject: prepositions and the site's own furniture words. The match has to
# come from the page's subject phrase, so these cannot count towards it.
SIGNAL_STOP = frozenset("علي على ايه يوم واحد عالم اساس كامل حاله صفحه صفحه the and for with what "
                        "this from has claims more".split())


def _bare(tok):
    """The token without the Arabic definite article, so "سفر" meets "السفر"."""
    return tok[2:] if tok.startswith("ال") and len(tok) > 4 else tok


def _note_homeless(it):
    if len(HOMELESS) >= HOMELESS_CAP:
        return
    HOMELESS.append(dict({"title": it.get("title"), "title_ar": it.get("title_ar"),
                          "field": it.get("field"),
                          "outlets": it.get("outlet_count") or len(it.get("outlets") or [])},
                         **source_url(it)))


def _refresh_signals(estate_items, limit=8, min_shared=2):
    """What the feed saw that no property covers and that a property already has a page about."""
    note = ("topics the estate fit left without a home, matched against the pages a property "
            "already publishes. A row is a refresh signal for that page, not a route: the same "
            "subject with other elements, never the same post again.")
    if not HOMELESS or not estate_items:
        return {"note": note, "count": 0, "rows": []}
    raw = {}
    for it in estate_items:
        where = it.get("where") or ""
        if where not in REFRESH_PROPERTIES:
            continue
        title = it.get("title") or ""
        subject = re.split(r"[·—]", title)[0]
        toks = {x for x in (_bare(t) for t in _toks(subject + " " + (it.get("lead") or "")))
                if len(x) >= 3 and x not in GENERIC_ENTITIES and x not in SIGNAL_STOP}
        if toks:
            raw.setdefault(where, []).append((it, toks))
    # A token on most of one property's pages is the site's own furniture, not the subject of the
    # page, so it cannot carry a match on its own.
    pages, index = [], {}
    for where, rows in raw.items():
        df = {}
        for _, toks in rows:
            for t in toks:
                df[t] = df.get(t, 0) + 1
        ceiling = max(1, int(0.4 * len(rows)))
        for it, toks in rows:
            keep = {t for t in toks if df.get(t, 0) <= ceiling}
            if len(keep) < 2:
                continue
            i = len(pages)
            pages.append((where, it.get("title"), it.get("url"), keep))
            for t in keep:
                index.setdefault(t, set()).add(i)
    rows, seen = [], set()
    for cand in sorted(HOMELESS, key=lambda c: -(len(c.get("title") or ""))):
        if len(rows) >= limit:
            break
        ct = {_bare(t) for t in _toks((cand.get("title") or "") + " " + (cand.get("title_ar") or ""))}
        hits = {}
        for t in ct:
            for i in index.get(t, ()):
                hits[i] = hits.get(i, 0) + 1
        best = [(n, i) for i, n in hits.items() if n >= min_shared]
        if not best:
            continue
        best.sort(reverse=True)
        n, i = best[0]
        where, ptitle, purl, ptoks = pages[i]
        key = (cand.get("title") or "")[:80]
        if key in seen:
            continue
        seen.add(key)
        rows.append({"topic": cand.get("title"), "property": where, "page_title": ptitle,
                     "page_url": purl, "matched": sorted(ct & ptoks)[:6],
                     "outlets": cand.get("outlets") or None,
                     # page_url is the page on our own site; source_url is where the headline came from.
                     "source_url": cand.get("source_url"),
                     "source_url_kind": cand.get("source_url_kind")})
    return {"note": note, "count": len(rows), "rows": rows}


DUPLICATE_RULE = ("an identical copy of the post is refused. Write it only as a different piece: other "
                  "tools, elements and definitions, or another angle, or turn it into a different topic. "
                  "A rewording of the same thing is not enough.")


def dupcheck_pass(log, built, cap=LEAD_CAP):
    """Compare every ranked topic with the whole estate and mark what is already published.

    TAKEN comes off the pick and the payload says why. CHECK stays in the line marked
    «راجعه قبل الكتابة». A candidate whose article page did not come back is lead_missing: its
    title-only comparison is reported with the numbers, but it is never TAKEN on that alone.
    """
    result = {"checked_at": now_iso(),
              "rule": ("estate-wide: a topic any blog or site on the estate has published is TAKEN for "
                       "every blog, judged on the headline and the opening paragraph, plus the "
                       "operator's named block list. BLOCKED leaves the pick; TAKEN and CHECK stay marked "
                       "«%s»." % REVIEW_NOTE),
              "estate": {}, "lead_pass": {}, "counts": {}, "comparisons": []}
    entries, err = blocked_entries()
    if err:
        log.fail("blocked_topics", "blocked list", BLOCKED_PATH, err)
    result["blocked_list"] = [{"id": e.get("id"), "reason": e.get("reason"), "all": e.get("all")}
                              for e in entries]
    result["lead_pass"] = lead_pass(log, built, cap=cap)
    items, estate_info = estate_snapshot(log)
    try:
        result["refresh_signals"] = _refresh_signals(items)
    except Exception as e:  # noqa: BLE001
        log.fail("refresh_signals", "homeless topics against published pages", ESTATE_CACHE_PATH, e)
        result["refresh_signals"] = {"note": "failed this pass", "count": 0, "rows": [],
                                     "error": str(e)[:200]}
    prep, df, cut = [], None, None
    if items and dupcheck_tool is not None:
        df, cut = dupcheck_tool.build_index(items)
        prep = _prep_estate(items, df, cut)
        estate_info["index"] = {"distinctive_cut": cut, "terms": len(df)}
    result["estate"] = estate_info
    counts = {"TAKEN": 0, "CHECK": 0, "CLEAR": 0, "BLOCKED": 0}
    for b in built:
        row = {"title": b["title"], "title_ar": b.get("title_ar"), "slug": b.get("slug"),
               "target_blog": b.get("target_blog"), "score": b.get("score"),
               "lead": ("yes" if b.get("lead") else "missing (%s)" % link_state(b)),
               "lead_link": (b.get("lead_source") or {}).get("link")}
        hit = blocked_hit(b, entries)
        if hit:
            row.update(verdict="BLOCKED", blocked_id=hit.get("id"),
                       reason="on the operator's block list: %s" % (hit.get("reason") or hit.get("id")))
            b["taken"] = {"source": "blocked_topics", "blocked_id": hit.get("id"), "verdict": "BLOCKED",
                          "reason": row["reason"], "matched_at": result["checked_at"],
                          "instance_id": b.get("slug") or b.get("title")}
            counts["BLOCKED"] += 1
            b["dupcheck"] = dict(row)
            result["comparisons"].append(row)
            continue
        if not prep:
            row.update(verdict="CLEAR", reason="no estate snapshot this pass, so nothing was compared")
            b["dupcheck"] = dict(row)
            counts["CLEAR"] += 1
            result["comparisons"].append(row)
            continue
        tl = _target_lang(b)
        row["compared_language"] = tl
        ct = _script_tokens(b["title"], tl)
        cl = _script_tokens(_lead_body(b.get("lead") or ""), tl)
        cand_dist = {t for t in (ct | cl) if df.get(t, 0) <= cut}
        m = _best_match(ct, cl, cand_dist, prep, df, cut, len(items), tl,
                        self_url=(b.get("source_url") or b.get("url")),
                        self_title=b.get("title"))
        row["compared"] = len(items)
        if m:
            row.update(m)
            raw = m["raw_verdict"]
            strong, why = _strong_duplicate(m)
            row["strong_duplicate"] = strong
            row["strong_reason"] = why
            if raw in ("DUP title", "DUP lead", "DUP topic") and not strong:
                row.update(verdict="CHECK",
                           reason=("%s on %s, but %s, so it is not TAKEN; read the post before writing"
                                   % (raw, m["match"].get("where"), why)))
                b["review_before_writing"] = {"verdict": "CHECK", "reason": row["reason"],
                                              "note": REVIEW_NOTE}
                counts["CHECK"] += 1
            elif raw in ("DUP title", "DUP lead", "DUP topic"):
                if b.get("lead"):
                    row.update(verdict="TAKEN",
                               reason=("already published: %s on %s shares %s"
                                       % (raw, m["match"].get("where"),
                                          ", ".join(m["shared"][:4]) or "the headline")))
                    # Owner's rule, 2026-12-09: an identical copy is refused, a second piece on the
                    # same subject with other tools, elements and definitions is wanted. So a
                    # dupcheck TAKEN does not leave the line: it stays, marked, with the post it
                    # resembles and the angle that has not been used. Only the operator's own block
                    # list takes a topic out for good.
                    # 2026-12-30 (main): كل صف بيتقفل بالتشابه بيتسجل بعدد ونص العنوانين، ويتقرا من
                    # البايلود لمدة يومين - عشان لو العتبة الجديدة فتحت الباب واسع يبان من الأرقام.
                    result.setdefault("taken_log", []).append({
                        "at": result["checked_at"], "title": b.get("title_ar") or b.get("title"),
                        "matched_title": m["match"].get("title"), "where": m["match"].get("where"),
                        "overlap": m.get("title_overlap"), "shared": (m.get("shared") or [])[:6],
                        "floor": DUP_TITLE_FLOOR, "min_shared": DUP_MIN_SHARED,
                        "strong_reason": why})
                    print("dupcheck TAKEN: overlap=%.3f shared=%d | %s || matched: %s"
                          % (m.get("title_overlap") or 0.0,
                             len([t for t in (m.get("shared") or []) if t not in GENERIC_ENTITIES]),
                             (b.get("title_ar") or b.get("title") or "")[:50],
                             (m["match"].get("title") or "")[:50]))
                    b["duplicate_of"] = {"verdict": "TAKEN", "raw_verdict": raw,
                                         "blog": m["match"].get("where"), "url": m["match"].get("url"),
                                         "post_title": m["match"].get("title"),
                                         "matched_on": m["shared"][:8], "matched_at": result["checked_at"],
                                         "instance_id": b.get("slug") or b.get("title"),
                                         "rule": DUPLICATE_RULE}
                    b["review_before_writing"] = {"verdict": "TAKEN", "reason": row["reason"],
                                                  "note": DUPLICATE_RULE}
                    counts["TAKEN"] += 1
                else:
                    row.update(verdict="CHECK",
                               reason=("%s on a headline-only comparison with %s, and the article page "
                                       "did not come back, so it is not TAKEN"
                                       % (raw, m["match"].get("where"))))
                    b["review_before_writing"] = {"verdict": "CHECK", "reason": row["reason"],
                                                  "note": REVIEW_NOTE}
                    counts["CHECK"] += 1
            else:
                row.update(verdict="CHECK",
                           reason="one rare term in common with %s; read it before writing"
                                  % m["match"].get("where"))
                b["review_before_writing"] = {"verdict": "CHECK", "reason": row["reason"],
                                              "note": REVIEW_NOTE}
                counts["CHECK"] += 1
        else:
            row.update(verdict="CLEAR", reason="nothing published on the estate comes close")
            counts["CLEAR"] += 1
        b["dupcheck"] = dict(row)
        result["comparisons"].append(row)
    result["counts"] = counts
    result["counts"]["candidates"] = len(built)
    result["counts"]["taken_titles"] = [c["title"] for c in result["comparisons"]
                                        if c.get("verdict") in ("TAKEN", "BLOCKED")]
    return result


def _handoff_row(b):
    """One row of the publishing handoff, shaped the same wherever it came from."""
    row = {"title": b["title"], "field": b["field"], "score": b["score"],
           "target_blog": b.get("target_blog"), "niche_reason": b.get("niche_reason"),
           "property": b["suggested_property"], "route_to": b.get("route_to"),
           "route_confidence": b.get("route_confidence"), "angle": b["unused_angle"],
           "sentiment": b["sentiment"]["label"], "rank": b["rank"],
           # The page the headline came from, so the writer opens the story instead of searching for it.
           "source_url": b.get("source_url"), "source_url_kind": b.get("source_url_kind")}
    # The estate-wide verdict travels with the row: a CHECK is written only after someone reads the
    # post it resembles, and a row that is TAKEN never reaches this function at all.
    dc = b.get("dupcheck") or {}
    if dc.get("verdict"):
        row["dupcheck"] = {k: dc.get(k) for k in ("verdict", "reason", "shared", "match", "weight")}
    if b.get("review_before_writing"):
        row["review_before_writing"] = REVIEW_NOTE
    if b.get("duplicate_of"):
        row["duplicate_of"] = {k: b["duplicate_of"].get(k) for k in
                               ("blog", "url", "post_title", "matched_on", "rule")}
        row["review_before_writing"] = DUPLICATE_RULE
    return row


def _published_counts(ledger):
    counts = {}
    for t in (ledger or {}).get("taken") or []:
        blog = t.get("blog")
        if blog:
            counts[blog] = counts.get(blog, 0) + 1
    return counts


def _not_in_line(built, line):
    """Every ranked row that did not reach the publishing line, with the rule that kept it out.

    2026-12-22: the handoff listed what went downstream and nothing listed what did not. A reader - the
    news desk, another agent, a person - saw an absence and had to guess whether a story had been
    dropped or never fetched at all. Measured on the 20:54Z feed: 38 ranked rows, 15 on the line, and a
    NASA story at 40.6 with two Arabic publishers was absent from both the line and any dropped list,
    because it was excluded as political on one word (عسكري) and recorded only in a separate
    excluded_political block. A row is now accounted for exactly once: on the line, or here with the
    rule that kept it out and the reason the rule fired.
    """
    on = {r.get("title") for r in line}
    out = []
    for b in built:
        if b.get("title") in on:
            continue
        taken = b.get("taken") or {}
        fit = b.get("fit") or {}
        route = b.get("route_to") or fit.get("route_to")
        if taken:
            reason = "taken"
            detail = taken.get("reason") or ("already published on %s" % taken.get("blog"))
        elif route == "excluded_local":
            reason = "excluded_local"
            detail = fit.get("basis") or "a local-government event with no desk on the estate"
        elif route in ("excluded_political", "excluded"):
            reason = "excluded_political"
            detail = fit.get("basis") or b.get("niche_reason") or "kept out by the political rule"
        elif b.get("needs_new_site") or route == "needs a new property":
            reason = "no_home"
            detail = b.get("niche_reason") or "no property in the index covers this subject"
        elif not (b.get("target_blog") or b.get("suggested_property")):
            reason = "no_target"
            detail = "the niche pass named no property for it"
        else:
            reason = "below_the_line"
            detail = ("rank %s is outside the shared top-20 line and below any property floor"
                      % b.get("rank"))
        out.append({"title": b.get("title"), "title_ar": b.get("title_ar"), "field": b.get("field"),
                    "score": b.get("score"), "rank": b.get("rank"), "reason": reason,
                    "detail": detail, "source_url": b.get("source_url")})
    return out


def _publishing_line(built, ledger, index_path="data/properties.json"):
    """The publishing handoff: the shared top of the list, plus a property still building its first
    posts.

    A property with no published posts has never been allowed to reach the shared floor, so the
    shared floor cannot be evidence about it. A row in the index may set "floor" (the score its own
    topics must reach to go to the line) and "floor_until_posts" (how many published posts end the
    exception). The count comes from the published ledger, so the exception ends by itself and the
    shared rule takes over without anyone remembering to switch it back. Every row that comes in this
    way carries floor and floor_basis, so a reader can see why it is on the line.
    """
    line = [_handoff_row(b) for b in built[:20]
            if (b.get("target_blog") or b["suggested_property"]) and not b.get("taken")]
    have = {r["title"] for r in line}
    counts = _published_counts(ledger)
    rows, _ = load_index(index_path)
    for row in rows or []:
        floor = row.get("floor")
        slug = row.get("slug")
        until = row.get("floor_until_posts") or 0
        if floor is None or not slug or counts.get(slug, 0) >= until:
            continue
        for b in built:
            if b["title"] in have or b.get("taken"):
                continue
            if (b.get("route_to") or b.get("target_blog")) != slug:
                continue
            if (b.get("score") or 0) < floor:
                continue
            r = _handoff_row(b)
            r["floor"] = floor
            r["floor_basis"] = ("%s has %d of %d published posts, so its own floor is %s instead of "
                                "the shared top-20 line" % (slug, counts.get(slug, 0), until, floor))
            line.append(r)
            have.add(b["title"])
    return line



# ==================== demand: what people search for, and what is left unanswered
DEMAND_LOCALES = [("ar", "EG"), ("ar", "SA"), ("ar", "AE"), ("ar", "MA"), ("ar", "JO"),
                  ("en", "US"), ("en", "GB"), ("en", "IN"), ("es", "ES"),
                  ("de", "DE"), ("tr", "TR"), ("fr", "FR"), ("pt", "BR")]
DEMAND_TOPICS = 30
DEMAND_BACKFILL = 48  # extra topics built only when rows are excluded, so the list still fills
# nineteen properties at five pieces a day is ninety-five rows a day: one row an hour cannot feed
# that, and repeating a row for a second hour is worth nothing. The list keeps enough rows for a
# pass to hand every property its own row instead of one row for the whole estate.
DEMAND_ROWS = 36
DEMAND_CACHE_PATH = os.path.join(DATA, "cache", "demand.json")
# A row handed downstream is remembered with the time it was delivered and the age of its own
# evidence, so the next pass can keep it in the list instead of withdrawing it because its headline
# left the feed. The evidence age wins over the delivery: a row whose story has aged past the news
# window does not come back, however recently it was delivered.
DELIVERED_PATH = os.path.join(DATA, "cache", "delivered.json")
CARRY_MAX_AGE_HOURS = 168
CARRY_MAX_ROWS = 6
DELIVERED_KEEP_HOURS = 336


def _load_delivered():
    try:
        d = load_json(DELIVERED_PATH, {})
    except Exception:  # noqa: BLE001
        d = {}
    return d if isinstance(d, dict) else {}


def _save_delivered(d):
    try:
        if os.path.dirname(DELIVERED_PATH) and not os.path.isdir(os.path.dirname(DELIVERED_PATH)):
            os.makedirs(os.path.dirname(DELIVERED_PATH))
        write_json(DELIVERED_PATH, d)
    except Exception:  # noqa: BLE001
        pass


def _carried_age_hours(rec):
    """The story's age now: its age when delivered plus the time since that delivery."""
    age = rec.get("event_age_hours")
    if age is None:
        return None
    since = _age_hours(rec.get("last_delivered_at"))
    if since is None:
        return None
    return float(age) + float(since)
DEMAND_CACHE_HOURS = 20
SUGGEST_WEB = "https://suggestqueries.google.com/complete/search?client=firefox&hl=%s&gl=%s&q=%s"
SUGGEST_YT = "https://suggestqueries.google.com/complete/search?client=firefox&ds=yt&hl=%s&gl=%s&q=%s"
GNEWS_SEARCH = "https://news.google.com/rss/search?q=%s&hl=ar&gl=EG&ceid=EG:ar"
DEMAND_QUESTION_FRAMES = (("كيف", "how"), ("لماذا", "why"), ("هل", "is_it"), ("ما هو", "what_is"),
                          ("متى", "when"), ("ليه", "why"), ("إزاي", "how"))


# Words a headline uses to frame a story rather than to name it.
_HEADLINE_FRAME_RAW = (
    "تحت عنوان خلال بالصور بالفيديو فيديو حصريا حصريه شاهد تعرف اعرف بالتفاصيل التفاصيل "
    "بالارقام الارقام بالاسم كامله كامل بيان توضيح رد تعليق")
_HEADLINE_FRAME = None
_FIELD_WORD_SET = None
_GENERIC_STEMS = None


def _headline_frame():
    global _HEADLINE_FRAME
    if _HEADLINE_FRAME is None:
        _HEADLINE_FRAME = frozenset(_norm_words(_HEADLINE_FRAME_RAW))
    return _HEADLINE_FRAME


def _field_word_set():
    """Every word the field lexicons carry: the vocabulary of a subject, not of a story."""
    global _FIELD_WORD_SET
    if _FIELD_WORD_SET is None:
        words = set()
        for d in FIELDS.values():
            for w in (d.get("ar") or []) + (d.get("en") or []):
                words.update(_norm_words(w))
        _FIELD_WORD_SET = words
    return _FIELD_WORD_SET


def _generic_stems():
    """Three-letter stems of the words the engine already knows as subject, frame or filler.

    Exact matching fails on Arabic shapes: the lexicon carries «علم» and the headline says «العلوم».
    The first three letters are the root the two share.
    """
    global _GENERIC_STEMS
    if _GENERIC_STEMS is None:
        words = set(_field_word_set()) | set(GENERIC_WORDS) | set(SIGNAL_STOP)
        words |= set(DESCRIPTIVE_WORDS) | set(GENERIC_ENTITIES) | set(_headline_frame())
        stems = set()
        for w in words:
            for part in _norm_words(w):
                if len(part) >= 3:
                    stems.add(part[:3])
        _GENERIC_STEMS = stems
    return _GENERIC_STEMS


# the shapes a standing question takes in Arabic: why, how, is, when, where, how much, who
QUESTION_FORMS = ("ليه", "إزاي", "هل", "امتى", "فين", "كام", "مين")
SUGGEST_CAP = 10  # the suggest endpoint returns at most ten completions: ten is a ceiling, not a count


def question_demand(cache, counters, seed, field=None, hl="ar", gl="EG"):
    """The Arabic demand for the standing question this subject raises.

    A trending story gives an hour of readers; a question people type every day gives a page that
    keeps answering. The completions of every form in QUESTION_FORMS on the subject are read from the
    same endpoint as the other Arabic numbers, and each form carries its own phrase, count and time,
    so the number can be checked against the wording it was read on. raw is the sum over the forms,
    so it grows with the number of forms: forms_used and raw_per_form travel with it so a reading
    taken over seven forms can be compared with one taken over three.
    """
    out = {"seed": seed, "field": field, "forms": [], "value": 0, "raw": 0, "floor": 0,
           "capped_forms": 0, "saturated": False, "has_demand": False, "unit": "suggest_completions",
           "endpoint": (SUGGEST_WEB % (hl, gl, "")).split("&q=")[0], "fetched_at": now_iso(),
           "note": ("completions Google offers for the subject written as a standing question: how many "
                    "ways people already ask it, per form, with the phrase each count was read on. The "
                    "endpoint returns at most ten completions, so a form that returns ten is a ceiling, "
                    "not a measurement: raw is the sum, floor is ten for each capped form, and value is "
                    "the excess over the floor. A saturated subject shows the ceiling on every form, so "
                    "its excess is zero while its demand is at least the ceiling; saturated is that state.")}
    if not seed:
        out["note"] = "no subject word to write a question on"
        return out
    total = 0
    for form in QUESTION_FORMS:
        phrase = "%s %s" % (form, seed)
        r = suggest_probe(cache, phrase, hl, gl)
        counters["suggest"] += 1
        _count_error(counters, "question_demand", r.get("endpoint"), r.get("error"))
        out["forms"].append({"form": form, "phrase": phrase, "count": r.get("count"),
                             "completions": (r.get("items") or [])[:4],
                             "endpoint": r.get("endpoint"), "fetched_at": r.get("fetched_at"),
                             "error": r.get("error")})
        total += r.get("count") or 0
    capped = len([f for f in out["forms"] if (f.get("count") or 0) >= SUGGEST_CAP])
    out["raw"] = total
    out["forms_used"] = len(QUESTION_FORMS)
    out["raw_per_form"] = round(total / float(len(QUESTION_FORMS)), 2) if QUESTION_FORMS else 0.0
    out["capped_forms"] = capped
    out["floor"] = SUGGEST_CAP * capped
    out["value"] = total - out["floor"]
    out["saturated"] = capped == len(QUESTION_FORMS)
    # A subject whose every form comes back full is the strongest case this endpoint can show and the
    # one it cannot measure past: netting the ceiling to zero would read it as no demand at all.
    out["has_demand"] = out["value"] > 0 or out["saturated"]
    out["formula"] = ("raw %d over %d forms (%.2f each) - %d x %d capped forms = %d%s"
                      % (total, len(QUESTION_FORMS), out["raw_per_form"], SUGGEST_CAP, capped, out["value"],
                         " (saturated: at or above the ceiling on every form)" if out["saturated"] else ""))
    if not out["has_demand"]:
        out["note"] = ("no standing-question demand: raw %d completions are the floor of %d capped forms, "
                       "so the subject raises no question people already ask" % (total, capped))
    return out


def story_words_in_titles(titles, title):
    """The words that name this story, found in the videos' own titles.

    A number is the story's demand only when the videos behind it are about the story. The test is the
    videos themselves: a word of the headline that names something, carried by at least one returned
    video title. A phrase that only shares a subject word with the headline ("العلوم") brings back
    videos that name nothing in this story, and the number stays the phrase's.
    """
    stems = _generic_stems()
    wanted = []
    for w in _norm_words(title or ""):
        # a word that can name this story has to be long enough to be a name rather than a common
        # news word, and unknown to the vocabularies the engine already carries
        if len(w) >= 5 and w[:3] not in stems and w not in wanted:
            wanted.append(w)
    if not wanted:
        # the caller unpacks a pair: a headline whose words are all short or generic names nothing
        return [], {}
    counts = {}
    for vt in titles or []:
        vw = set(_norm_words(vt))
        for w in wanted:
            if w in vw:
                counts[w] = counts.get(w, 0) + 1
    # one video carrying the word is a mention, not a subject: two is the bar, so a descriptive word
    # that happens to appear once does not make a phrase's number look like the story's
    return [w for w in wanted if counts.get(w, 0) >= 2], counts


def _field_vocabulary():
    """Every word the field lists already know. A phrase built only from these searches the field, not
    the story: «علوم وتقنيات» returns generic science videos that never name anything."""
    out = set()
    for d in FIELDS.values():
        for w in (d.get("en") or []) + (d.get("ar") or []):
            w = norm_title(str(w))
            if w:
                out.add(w)
                out.update(w.split())
    return out


FIELD_WORDS = None


def _story_headline(title):
    """The headline without the section label an outlet prints in front of it.

    «علوم وتقنيات / مركز مستقبل الفضاء يطلق أطلس ...» opens with the section, not the story, and the
    phrase picker took the first two words it saw. A short label before a separator is dropped.
    """
    t = title or ""
    for sep in (" / ", " | ", " — ", " – ", " - ", ": ", ".."):
        head, found, rest = t.partition(sep)
        if found and rest.strip() and len(head.strip()) <= 25:
            return rest.strip()
    return t


def _phrase_candidates(title):
    """Phrasings of the subject itself, in the order they appear in the headline.

    The phrase is what the demand number is measured on, so it has to name the story: a phrase built
    from field words measures the field, and the videos behind it never name anything, which is why
    the science channel's rows carried a number no gate would accept. Candidates are two- and
    three-word spans of the headline after the section label is dropped, and a span made only of
    field words is kept last rather than first.
    """
    global FIELD_WORDS
    if FIELD_WORDS is None:
        FIELD_WORDS = _field_vocabulary()
    words = []
    for w in norm_title(_story_headline(title)).split():
        w = w.strip(".,:;!?\"'()[]«»،؛")
        if len(w) < 3 or w in GENERIC_WORDS or w in GENERIC_ENTITIES or w in SIGNAL_STOP:
            continue
        if w not in words:
            words.append(w)
    spans = []
    # three words first: a name is longer than two words, and «مركز مستقبل» alone is a fragment that
    # the videos answer without ever naming the thing
    for n in (3, 2):
        for i in range(0, max(0, len(words) - n + 1)):
            spans.append(" ".join(words[i:i + n]))
    story = [sp for sp in spans if any(w not in FIELD_WORDS for w in sp.split())]
    out = (story or spans)[:6]
    if not out and words:
        out = [" ".join(words[:2])]
    return out


def _pick_phrase(cache, counters, cands):
    """The phrasing Google actually completes, chosen by asking rather than by guessing grammar.

    A headline opens with a verb, so its first words are a poor search phrase. The picker asks the
    Arabic endpoint which candidate pair people type, keeps the one with the most completions, and
    records every probe it used so the choice can be checked.
    """
    best = cands[0] if cands else None
    best_n = -1
    probes = []
    for p in cands:
        r = suggest_probe(cache, p, "ar", "EG")
        counters["suggest"] += 1
        _count_error(counters, "pick_phrase", r.get("endpoint"), r.get("error"))
        probes.append({"phrase": p, "count": r["count"], "endpoint": r["endpoint"],
                       "fetched_at": r["fetched_at"], "error": r.get("error")})
        if (r["count"] or 0) > best_n:
            best, best_n = p, r["count"] or 0
    return best, probes


TRANSIENT = re.compile(r"HTTP (?:429|5\d\d)|timed? ?out|timeout|URLError|Connection|reset by peer",
                       re.I)


def _cached(entry):
    age = _age_hours((entry or {}).get("fetched_at"))
    ok = entry is not None and age is not None and age < DEMAND_CACHE_HOURS
    if ok and (entry or {}).get("error") and TRANSIENT.search(str(entry.get("error"))):
        # an old entry written before this rule still carries its transient failure: read it as a miss
        ok = False
    PROBE_CACHE["hits" if ok else "misses"] += 1
    return ok


# Why a probe failed matters: a 429 is the endpoint asking us to slow down, a 403 is the endpoint
# refusing us, and a 5xx is the endpoint having a bad day. The demand list carries the tally so the
# answer to "why are these calls failing" is evidence, not a guess.
PROBE_FAILURES = {}


def _note_failure(surface, url, err):
    host = urllib.parse.urlsplit(url).netloc or url[:40]
    key = "%s | %s | %s" % (surface, host, str(err)[:40])
    PROBE_FAILURES[key] = PROBE_FAILURES.get(key, 0) + 1


def _count_error(counters, surface, url, err):
    """Count a failed probe and record why, at the one place a failure is counted.

    A counter that reads 84 while the reason list reads empty is worse than no counter: every later
    diagnosis looks clean when it is not. Each counted failure goes through here, and the probe
    functions no longer note failures on their own, so the counter and the reason list describe the
    same failures by construction.
    """
    if not err:
        return False
    counters["errors"] = counters.get("errors", 0) + 1
    _note_failure(surface, url, err)
    return True


def suggest_probe(cache, phrase, hl, gl, surface="web"):
    """What Google completes a phrase to, in one language and country.

    The completion list is the demand evidence: it is what people type next after these words. The
    endpoint and the time it was read travel with the count, and a cached read keeps its own
    fetched_at so a row never claims to be fresher than it is.
    """
    url = (SUGGEST_YT if surface == "yt" else SUGGEST_WEB) % (hl, gl, urllib.parse.quote(phrase))
    key = "%s|%s|%s|%s" % (surface, hl, gl, phrase)
    hit = cache.get(key)
    if _cached(hit):
        # a cached failure is still a failure this pass counts, so it belongs in the tally too:
        # otherwise sixty-six failed probes can show an empty reason list
        if hit.get("error"):
            pass  # counted by _count_error where the failure is counted
        return dict(hit, cached=True)
    out = {"surface": surface, "locale": "%s-%s" % (hl, gl), "phrase": phrase, "endpoint": url,
           "fetched_at": now_iso(), "count": 0, "items": [], "top": None, "error": None}
    # 2026-12-28 21:55: 25s x 3 attempts made one unanswered probe cost 78 seconds, and this row asks
    # 28 of them. The completion list is evidence, not the only evidence: a probe that has not answered
    # in eight seconds is a probe with nothing to say this pass.
    status, data, err = fetch_json(url, timeout=8, retries=0)
    if err:
        out["error"] = err
    elif not isinstance(data, list) or len(data) < 2:
        out["error"] = "unexpected body from the suggest endpoint"
    else:
        items = [strip_tags(str(x)) for x in (data[1] or []) if x]
        out["count"] = len(items)
        out["items"] = items[:6]
        out["top"] = items[0] if items else None
    cache[key] = out
    return dict(out, cached=False)


def news_answers_probe(cache, phrase, hl="ar", gl="EG"):
    """How many news results already answer this phrase, searched in the language of the query."""
    url = GNEWS_SEARCH % urllib.parse.quote('"%s"' % phrase)
    if (hl, gl) != ("ar", "EG"):
        url = "https://news.google.com/rss/search?q=%s&hl=%s&gl=%s&ceid=%s:%s" % (
            urllib.parse.quote('"%s"' % phrase), hl, gl, gl, hl)
    key = "gnews|%s|%s|%s" % (hl, gl, phrase)
    hit = cache.get(key)
    if _cached(hit):
        if hit.get("error"):
            pass  # counted by _count_error where the failure is counted
        return dict(hit, cached=True)
    out = {"endpoint": url, "fetched_at": now_iso(), "count": None, "error": None}
    status, text, err = fetch_text(url)
    if err:
        out["error"] = err
    else:
        out["count"] = text.count("<item>")
        names = {m.strip() for m in re.findall(r"<source[^>]*>([^<]+)</source>", text)}
        out["outlets"] = sorted(n for n in names if n)
    cache[key] = out
    return dict(out, cached=False)


def trends_traffic(items):
    """The traffic figures Google Trends published for its own trending queries, keyed by query."""
    out = {}
    for it in items:
        for d in it.get("discovery") or []:
            sig = d.get("signal") or {}
            if sig.get("kind") != "google_trends" or not sig.get("approx_traffic"):
                continue
            k = norm_title(it.get("title"))
            prev = out.get(k)
            if not prev or (sig.get("approx_traffic") or 0) > (prev.get("traffic") or 0):
                out[k] = {"title": it.get("title"), "traffic": sig.get("approx_traffic"),
                          "text": sig.get("approx_traffic_text"),
                          "geo": sig.get("geo"), "trend_rank": sig.get("rank"),
                          "endpoint": d.get("endpoint"), "fetched_at": d.get("fetched_at"),
                          "seed_source": "google_trends"}
    return out


def wiki_demand(items):
    """What Arabic readers actually opened, keyed by article title.

    Google Trends answers with what people type, and in the Arabic geos that answer is mostly
    foreign football fixtures. The Arabic Wikipedia top-pageviews table answers with what people
    read, which is the question the demand layer is actually asking. Views are the demand figure,
    the rank is the position on that day's table, and the row carries its own seed_source so a
    report can always split what came from here from what came from Trends.
    """
    out = {}
    for it in items:
        for d in it.get("discovery") or []:
            sig = d.get("signal") or {}
            if sig.get("kind") != "wiki_top" or sig.get("lang") != "ar" or not sig.get("views"):
                continue
            k = norm_title(it.get("title"))
            prev = out.get(k)
            if not prev or (sig.get("views") or 0) > (prev.get("traffic") or 0):
                out[k] = {"title": it.get("title"), "traffic": sig.get("views"),
                          "text": str(sig.get("views")),
                          "geo": "AR", "lang": "ar", "trend_rank": sig.get("rank"),
                          "article": sig.get("article"),
                          "endpoint": d.get("endpoint"), "fetched_at": d.get("fetched_at"),
                          "seed_source": "wiki_top"}
    return out


def _traffic_for(title, traffic):
    k = norm_title(title or "")
    if k in traffic:
        return dict(traffic[k], matched="the trending query itself")
    toks = set(k.split())
    best, n_best = None, 0
    for q, row in traffic.items():
        n = len(toks & set(q.split()))
        if n >= 2 and n > n_best:
            best, n_best = dict(row, matched="shares %d words with the trending query «%s»" % (n, q)), n
    return best


def _traffic_points(traffic):
    t = traffic or 0
    for cut, pts in ((100000, 100), (10000, 85), (5000, 75), (1000, 60), (500, 45), (100, 30), (1, 15)):
        if t >= cut:
            return pts
    return 0


def _script_ok(locale, text):
    """Whether a completion is written in the language of the locale it was asked in.

    Google answers an Arabic seed with Arabic completions from every endpoint, so a count taken
    without this would claim a topic is demanded in Spain and Germany when nothing there is in
    Spanish or German. A locale counts only when the completion is written in its own script.
    """
    arabic_locale = locale.startswith("ar")
    return is_arabic(text or "") if arabic_locale else not is_arabic(text or "")


def suggest_match(cache, counters, seed, needle, hl, gl, surface="web"):
    """Where the topic appears in what Google completes the seed to, in one language and country."""
    r = suggest_probe(cache, seed, hl, gl, surface)
    counters["suggest" if surface == "web" else "youtube"] += 1
    _count_error(counters, "suggest_match", r.get("endpoint"), r.get("error"))
    rank, matched_on = None, None
    for i, sug in enumerate(r.get("items") or [], 1):
        if needle and needle in norm_title(sug):
            rank, matched_on = i, sug
            break
    locale = "%s-%s" % (hl, gl)
    return {"count": r["count"], "rank": rank, "matched_on": matched_on,
            "in_locale_script": bool(matched_on) and _script_ok(locale, matched_on),
            "top": r["top"], "endpoint": r["endpoint"], "fetched_at": r["fetched_at"],
            "error": r.get("error")}


_ARABIC_INDEX = {"rows": None}


def _arabic_rows():
    """The Arabic properties in the estate index, read once."""
    if _ARABIC_INDEX["rows"] is None:
        rows, _src = load_index("data/properties.json")
        _ARABIC_INDEX["rows"] = [r for r in (rows or [])
                                 if str(r.get("lang_code") or r.get("lang") or r.get("language") or "")
                                 .lower().startswith("ar")]
    return _ARABIC_INDEX["rows"]


def _fit_block(fitr, channel, field):
    """Does the property this row names actually cover this subject?

    Three things have to line up: the niche pass has to name a property at all, it has to be the same
    property the row names, and where that property declares which fields it covers, the row's field
    has to be one of them. A property that declares no fields can only be judged by the niche pass.
    The verdict is written on the row so a reader can see why it is or is not a suggestion, and the
    row stays in the list either way.
    """
    prop = fitr.get("property")
    declared = []
    for row in _arabic_rows():
        if row.get("slug") == channel:
            declared = list(row.get("fields") or [])
            break
    if not declared:
        p = PROPERTIES.get(channel) or {}
        declared = list(p.get("fields") or [])
    field_declared = (field in declared) if (declared and field) else None
    if not prop:
        verdict, why = "no_property", "the niche pass names no property for this subject"
    elif prop != channel:
        verdict, why = "wrong_property", "the niche pass names %s, not %s" % (prop, channel)
    elif field_declared is False:
        verdict, why = "field_not_covered", ("%s declares %s and this row's field is %s"
                                             % (channel, "/".join(declared), field))
    else:
        verdict, why = "covered", ("%s carries this field" % channel if field_declared
                                   else "%s declares no fields; the niche pass names it" % channel)
    return {"route_to": fitr.get("route_to"), "confidence": fitr.get("confidence"),
            "score": fitr.get("score"), "basis": fitr.get("basis"),
            "matched_terms": fitr.get("matched_terms") or [],
            "is_property": bool(prop), "agrees_with_channel": bool(prop) and prop == channel,
            "declared_fields": declared, "field": field, "field_declared": field_declared,
            "verdict": verdict, "verdict_basis": why,
            "note": "the niche verdict for this topic: a property name means the estate covers the "
                    "subject, 'needs a new property' means nobody publishes it, and verdict says "
                    "whether this row may be suggested for the property it names"}


# One story is not one property's story. The same news is a forecast on one site, a precedent on
# another and a mechanism on a third, and that is how nineteen properties get fed by twenty or
# thirty rows a day. Each property keeps its own angle; the list hands the topic to every property
# whose own subject covers it, with the angle that property would take.
SITE_ANGLE = {
    "mostaqbal-alalam": "\u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u0647\u064a\u062d\u0635\u0644 \u0628\u0639\u062f \u0643\u062f\u0647: \u0627\u0644\u0623\u062b\u0631 \u0648\u0627\u0644\u062a\u0648\u0642\u0639",
    "tarikh-hadarat": "\u062d\u0627\u062c\u0629 \u0632\u064a \u062f\u064a \u062d\u0635\u0644\u062a \u0642\u0628\u0644 \u0643\u062f\u0647 \u0627\u0645\u062a\u0649: \u0627\u0644\u0633\u064a\u0627\u0642 \u0627\u0644\u062a\u0627\u0631\u064a\u062e\u064a",
    "ulum-basita-science": "\u0625\u0632\u0627\u064a \u062f\u0647 \u0628\u064a\u0634\u062a\u063a\u0644 \u0623\u0635\u0644\u064b\u0627: \u0627\u0644\u062a\u0641\u0633\u064a\u0631",
    "simple-explainers": "\u0625\u0632\u0627\u064a \u062f\u0647 \u0628\u064a\u0634\u062a\u063a\u0644\u060c \u0628\u0634\u0631\u062d \u0648\u0627\u062d\u062f \u0642\u0635\u064a\u0631",
    "thikaa": "\u0627\u0644\u0623\u062f\u0627\u0629 \u0646\u0641\u0633\u0647\u0627: \u0628\u062a\u0639\u0645\u0644 \u0625\u064a\u0647 \u0648\u0625\u0632\u0627\u064a \u062a\u0633\u062a\u062e\u062f\u0645\u0647\u0627 \u0628\u0627\u0644\u0639\u0631\u0628\u064a",
    "ghumood-wa-alghaz": "\u0627\u0644\u0644\u063a\u0632 \u0646\u0641\u0633\u0647: \u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u0644\u0633\u0647 \u0645\u0634 \u0645\u0639\u0631\u0648\u0641",
    "hekayat-alnojoom": "\u0627\u0644\u062d\u0643\u0627\u064a\u0629: \u0627\u0644\u0642\u0635\u0629 \u0627\u0644\u0644\u064a \u0648\u0631\u0627 \u0627\u0644\u0631\u0642\u0645",
    "little-hearts-world-tv": "\u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u0627\u0644\u0637\u0641\u0644 \u0645\u062d\u062a\u0627\u062c\u0647: \u0627\u0644\u062a\u0637\u0628\u064a\u0642 \u0627\u0644\u0639\u0645\u0644\u064a \u0644\u0644\u0623\u0633\u0631\u0629",
    "ashum": "\u0627\u0644\u0642\u0631\u0627\u0631 \u0627\u0644\u0645\u0627\u0644\u064a: \u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u064a\u062a\u0639\u0645\u0644 \u0628\u0627\u0644\u0641\u0644\u0648\u0633",
    "english-bel-arabiyy": "\u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u062f\u0647 \u0628\u064a\u0639\u0644\u0645\u0647 \u0641\u064a \u0627\u0644\u0625\u0646\u062c\u0644\u064a\u0632\u064a\u060c \u0628\u0645\u062b\u0627\u0644 \u0639\u0631\u0628\u064a",
    "architecture-engineer": "\u0625\u0632\u0627\u064a \u062f\u0647 \u0627\u062a\u0628\u0646\u0649: \u0627\u0644\u0647\u0646\u062f\u0633\u0629 \u0627\u0644\u0644\u064a \u0648\u0631\u0627\u0647",
    "arabic-animal-world-ar": "\u0627\u0644\u062d\u064a\u0648\u0627\u0646 \u0646\u0641\u0633\u0647: \u0625\u0632\u0627\u064a \u0628\u064a\u0639\u0645\u0644 \u0643\u062f\u0647",
    "cairoontheline": "\u0625\u0632\u0627\u064a \u062a\u062a\u062d\u0631\u0643 \u0641\u064a \u0627\u0644\u0642\u0627\u0647\u0631\u0629: \u0627\u0644\u062e\u0637 \u0648\u0627\u0644\u0645\u0648\u0639\u062f",
    "ai-sehha": "\u0627\u0644\u0623\u062f\u0627\u0629 \u0627\u0644\u0637\u0628\u064a\u0629: \u0628\u062a\u0642\u0631\u0627 \u0625\u064a\u0647 \u0648\u0628\u062a\u0641\u064a\u062f \u0645\u064a\u0646",
    "thughrat": "\u0627\u0644\u062b\u063a\u0631\u0629: \u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u0627\u062a\u0643\u0634\u0641 \u0648\u0625\u064a\u0647 \u0627\u0644\u0644\u064a \u064a\u062a\u0639\u0645\u0644",
    "9amazon": "\u0627\u0644\u0637\u0644\u0628: \u0625\u0632\u0627\u064a \u062a\u062f\u0628\u0651\u0631\u0647 \u0645\u0646 \u0623\u0645\u0627\u0632\u0648\u0646",
    "akhbar": "\u0627\u0644\u062e\u0628\u0631 \u0641\u064a \u062e\u0645\u0633\u0629 \u0633\u0637\u0648\u0631",
    "adawatik": "\u0627\u0644\u062d\u0627\u0633\u0628\u0629: \u0627\u062d\u0633\u0628\u0647\u0627 \u0628\u0646\u0641\u0633\u0643",
    "mozakra": "\u0627\u0644\u062f\u0631\u0633: \u0627\u0644\u0641\u0643\u0631\u0629 \u0641\u064a \u0635\u0641\u062d\u0629",
    "laab": "\u0627\u0644\u0644\u0639\u0628\u0629: \u0625\u0632\u0627\u064a \u062a\u062a\u0644\u0639\u0628",
    "namazij": "\u0627\u0644\u0646\u0645\u0648\u0630\u062c: \u0627\u0646\u0633\u062e\u0647 \u0648\u0627\u0633\u062a\u062e\u062f\u0645\u0647",
    "awraq": "\u0627\u0644\u0648\u0631\u0642\u0629: \u0625\u064a\u0647 \u0627\u0644\u0645\u0637\u0644\u0648\u0628 \u0648\u0641\u064a\u0646",
}
# at most three properties per story: a forecast, a precedent, a mechanism is the shape the owner
# asked for, and a topic offered to fifteen blogs at once is not three angles, it is one text
SITE_CAP = 3


def site_fits(title, title_ar=None, field=None, cap=SITE_CAP):
    """Every property whose own subject covers this topic, with the angle it would take.

    The field is the story's subject as the classifier read it; a property is offered the story when
    that field is among the fields read off the property's own posts. The row still names the one
    property it was built for, and this list is what lets the same story feed two or three of them.
    """
    if not field:
        return []
    out = []
    cands = [n for n in blog_niches()
             if n.get("lang") == "ar" and field in (n.get("fields") or [])]
    # a property with its own angle written for it comes before one that would take the generic line
    cands.sort(key=lambda n: (0 if n["slug"] in SITE_ANGLE else 1, n.get("order") or 0))
    for n in cands:
        out.append({"slug": n["slug"], "name": n.get("name"), "field": field,
                    "angle": SITE_ANGLE.get(n["slug"]) or
                             ("the property's own angle: %s" % (n.get("subject") or "")[:80])})
        if len(out) >= cap:
            break
    return out


def arabic_channel_for(title, title_ar, field):
    """The Arabic property that publishes this topic, by name, or nothing.

    The list is handed to production, so every row has to name a channel that exists in Arabic: a
    language blog is not a video target and a property that does not exist yet is not a channel. The
    topic's own words are tried first; then the field's owned property; then a property whose subject
    carries one of the field's own words. If none answers, the topic is not a row.
    """
    ar_slugs = {r.get("slug") for r in _arabic_rows()}
    # A property that is aimed at children, pupils or families only takes topics filed in its own
    # fields. Without this the word-match fallback below hands a general or politics topic to a kids
    # blog whenever the blog's subject happens to share a word, which is how a war story about
    # children kept landing on a children's channel after the field was fixed.
    def _takes(row):
        """A property takes what is in its own fields and nothing else. A food blog does not take a
        political-history topic because the fallback below found a shared word, and a kids blog does
        not take a war story because the title mentions children."""
        pf = [str(f).lower() for f in (row.get("fields") or [])]
        if not pf:
            return True
        return str(field or "").lower() in pf

    r = fit(title or "", title_ar, field, lang="ar")
    slug = (r.get("niche") or {}).get("slug")
    if slug and slug in ar_slugs:
        rows_by_slug = {x.get("slug"): x for x in _arabic_rows()}
        if _takes(rows_by_slug.get(slug) or {}):
            return slug, "matched on the topic's own words: %s" % (r.get("basis") or "")
    owned = FIELDS.get(field or "", {}).get("owned")
    if owned and owned in ar_slugs:
        rows_by_slug = {x.get("slug"): x for x in _arabic_rows()}
        if _takes(rows_by_slug.get(owned) or {}):
            return owned, "the field's owned property in the estate"
    words = [w for w in (FIELDS.get(field or "", {}).get("ar") or []) if len(w) > 3][:8]
    for row in _arabic_rows():
        if not _takes(row):
            continue
        blob = norm(" ".join([row.get("subject") or "", row.get("name") or "",
                              " ".join(row.get("match_terms") or [])]))
        for w in words:
            if norm(w) and norm(w) in blob:
                return row.get("slug"), "the property's own subject carries the field's word \u00ab%s\u00bb" % w
    # A declared field is enough on its own. Requiring a shared word in the property's description
    # left 34 rows homeless in one pass although akhbar declares politics, ai-sehha declares health
    # and 9amazon declares business: the property exists and publishes that field, so the topic has
    # a home. The most specific property (fewest fields) wins, then the estate's own order.
    declaring = [r for r in _arabic_rows()
                 if (r.get("fields") or [])
                 and str(field or "").lower() in [str(f).lower() for f in (r.get("fields") or [])]]
    if declaring:
        declaring.sort(key=lambda r: len(r.get("fields") or []))
        return declaring[0].get("slug"), "the property declares this field"
    return None, None



TRENDS_EXPLORE = "https://trends.google.com/trends/api/explore?hl=%s&tz=120&req=%s"
TRENDS_MULTI = "https://trends.google.com/trends/api/widgetdata/multiline?hl=%s&tz=120&req=%s&token=%s"
WIKIDATA_SEARCH = ("https://www.wikidata.org/w/api.php?action=wbsearchentities&search=%s&language=%s"
                   "&uselang=%s&format=json&limit=3&origin=*")
WIKIDATA_ENTITY = ("https://www.wikidata.org/w/api.php?action=wbgetentities&ids=%s"
                   "&props=sitelinks|descriptions|labels&sitefilter=arwiki&format=json&origin=*")
WIKIDATA_CLAIMS = ("https://www.wikidata.org/w/api.php?action=wbgetclaims&entity=%s&property=P31"
                   "&format=json&origin=*")


def _strip_trends(text):
    """Google's trends endpoints prefix the json with a )]}' line."""
    if not text:
        return None
    t = text
    if t.startswith(")]}'"):
        t = t.split("\n", 1)[1] if "\n" in t else t[4:]
    try:
        return json.loads(t)
    except Exception:  # noqa: BLE001
        return None


def _trends_batch(cache, counters, terms, geo, hl):
    """One Trends request: the average interest of each term over the week, on a 0-100 scale."""
    key = "tcmp|%s|%s|%s" % (geo, hl, "|".join(terms))
    hit = cache.get(key)
    if _cached(hit):
        return dict(hit, cached=True)
    out = {"values": None, "endpoint": None, "fetched_at": now_iso(), "error": None}
    req = json.dumps({"comparisonItem": [{"keyword": t, "geo": geo, "time": "now 7-d"} for t in terms],
                      "category": 0, "property": ""}, ensure_ascii=False)
    url = TRENDS_EXPLORE % (hl, urllib.parse.quote(req))
    out["endpoint"] = url
    status, text, err = fetch_text(url, extra_headers={"Accept-Language": hl})
    counters["trends"] = counters.get("trends", 0) + 1
    if err:
        out["error"] = err
        cache[key] = dict(out)
        return out
    data = _strip_trends(text)
    widget = None
    for w in (data or {}).get("widgets") or []:
        if w.get("id") == "TIMESERIES":
            widget = w
            break
    if not widget:
        out["error"] = "trends returned no timeseries widget"
        cache[key] = dict(out)
        return out
    murl = TRENDS_MULTI % (hl, urllib.parse.quote(json.dumps(widget.get("request"), ensure_ascii=False)),
                           urllib.parse.quote(widget.get("token") or ""))
    status2, text2, err2 = fetch_text(murl, extra_headers={"Accept-Language": hl})
    counters["trends"] = counters.get("trends", 0) + 1
    if err2:
        out["error"] = err2
        cache[key] = dict(out)
        return out
    d2 = _strip_trends(text2)
    timeline = ((d2 or {}).get("default") or {}).get("timelineData") or []
    if not timeline:
        out["error"] = "trends timeseries was empty"
        cache[key] = dict(out)
        return out
    sums = [0.0] * len(terms)
    for point in timeline:
        vals = point.get("value") or []
        for i in range(min(len(terms), len(vals))):
            sums[i] += float(vals[i] or 0)
    n = len(timeline) or 1
    out["values"] = {t: round(sums[i] / n, 1) for i, t in enumerate(terms)}
    cache[key] = dict(out)
    return out


YT_SEARCH = "https://www.youtube.com/results?search_query=%s&hl=%s&gl=%s"
_YT_NUM = (("K", 1e3), ("M", 1e6), ("B", 1e9), ("ألف", 1e3), ("مليون", 1e6), ("مليار", 1e9))


def _brace_json(text, i):
    """The JSON object that starts at i, by brace matching, or None."""
    if i < 0:
        return None
    depth, instr, esc = 0, False, False
    for j in range(i, len(text)):
        c = text[j]
        if instr:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == '"':
                instr = False
            continue
        if c == '"':
            instr = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                try:
                    return json.loads(text[i:j + 1])
                except Exception:  # noqa: BLE001
                    return None
    return None


def _yt_initial(raw):
    """The JSON the search page carries, in whichever of its two shapes this page arrived in.

    Most pages put the object in a script as `var ytInitialData = {...}`. Some arrive with the same
    object inside a `<script type="application/json">` element that the page parses itself; there the
    only mention of ytInitialData is the line that reads that element, so brace matching from the name
    landed on an empty object and the seed was written down as "no ytInitialData on the page" while the
    data was on the page. The element is read when the assignment is missing or empty.
    """
    text = raw.decode("utf-8", "replace")
    i = text.find("var ytInitialData")
    if i < 0:
        i = text.find("ytInitialData = ")
    if i >= 0:
        data = _brace_json(text, text.find("{", i))
        if isinstance(data, dict) and data:
            return data
    for m in re.finditer(r'<script[^>]*type="application/json"[^>]*>(.*?)</script>', text, re.S):
        try:
            cand = json.loads(m.group(1))
        except Exception:  # noqa: BLE001
            continue
        if isinstance(cand, dict) and cand and (
                "responseContext" in cand or "contents" in cand or "estimatedResults" in cand):
            return cand
    return None


def _yt_count(text):
    """A view or result count as a number: Arabic-Indic digits, thousands marks and K/M/B suffixes."""
    if not text:
        return None
    t = text.translate(str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789"))
    t = t.replace("٬", "").replace(",", "").replace("\u00a0", " ")
    mult = 1.0
    for suf, m in _YT_NUM:
        if suf in t:
            mult = m
            break
    mm = re.search(r"(\d+(?:\.\d+)?)", t)
    if not mm:
        return None
    return int(round(float(mm.group(1)) * mult))


YT_WEEK_SP = "EgIIAw%3D%3D"  # the search filter for uploads from the last seven days
YT_RECENT_DAYS = 7
YT_TOP_SHARE_MAX = 0.5
DEMAND_EVENT_DAYS = 7  # a story whose newest publication is older than this is not this week's event
SERIES_SHARE_MAX = 0.5
YT_SHARE_MIN_VIDEOS = 20  # below this a share of the week says nothing about the row  # this much of the week sharing one title skeleton is a lesson series

_AGE_UNITS = (("دقيق", 1 / 60.0), ("minute", 1 / 60.0), ("ساع", 1.0), ("hour", 1.0),
              ("يوم", 24.0), ("أيام", 24.0), ("يومين", 48.0), ("day", 24.0),
              ("أسبوع", 168.0), ("أسابيع", 168.0), ("اسبوع", 168.0), ("week", 168.0),
              ("شهر", 720.0), ("أشهر", 720.0), ("month", 720.0),
              ("سنة", 8760.0), ("سنوات", 8760.0), ("year", 8760.0))


def _video_age_hours(text):
    """How old a video is, from the relative time YouTube prints beside it.

    Named for the video surface on purpose: this used to be called _age_hours and it shadowed the
    ISO-stamp version defined earlier in the file, so every caller that passed a fetched_at got None
    back and served no cache at all.
    """
    if not text:
        return None
    t = text.translate(str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")).lower()
    mm = re.search(r"(\d+)", t)
    n = float(mm.group(1)) if mm else 1.0
    if "نصف" in t or "half" in t:
        n = 0.5
    for unit, hours in _AGE_UNITS:
        if unit in t:
            return round(n * hours, 1)
    return None


def _median(vals):
    vals = sorted(vals)
    n = len(vals)
    if not n:
        return None
    mid = n // 2
    return int(vals[mid]) if n % 2 else int(round((vals[mid - 1] + vals[mid]) / 2.0))


def _yt_videos(obj, out):
    """Every video on a search page, wherever the page nests it: the layout moves, the key does not."""
    if isinstance(obj, dict):
        vr = obj.get("videoRenderer")
        if isinstance(vr, dict):
            out.append(vr)
        for v in obj.values():
            _yt_videos(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _yt_videos(v, out)


def _yt_find(obj, key):
    """The first value stored under a key anywhere in the page, e.g. the continuation token."""
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            r = _yt_find(v, key)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = _yt_find(v, key)
            if r is not None:
                return r
    return None


def _yt_client(raw):
    text = raw.decode("utf-8", "replace")
    key = re.search(r'"INNERTUBE_API_KEY":"([^"]+)"', text)
    ver = re.search(r'"INNERTUBE_CLIENT_VERSION":"([^"]+)"', text)
    return (key.group(1) if key else None), (ver.group(1) if ver else None)


def _post_json(url, payload, timeout=25):
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers={"User-Agent": UA, "Content-Type": "application/json",
                                          "Accept-Language": "ar,en;q=0.8"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return r.status, json.loads(raw.decode("utf-8", "replace")), None
    except urllib.error.HTTPError as e:
        return e.code, None, "HTTP %s" % e.code
    except Exception as e:  # noqa: BLE001
        return 0, None, str(e)


def _yt_title(vr):
    return "".join((r or {}).get("text") or "" for r in (((vr.get("title") or {}).get("runs")) or []))


def youtube_recent(cache, counters, phrase, hl="ar", gl="EG"):
    """The axis: what the last seven days of YouTube say about this seed in Arabic.

    The search is filtered to the last week before anything is counted, each result's own relative date
    is read as well, and the second page is read too: twenty results are too few for a share to mean
    anything, and a row was being thrown out because one of twenty videos was big. The number that ranks
    the row is the median of those videos' views, not their sum. Two readings come beside it: the newest
    video's age, and how much of the week shares one title skeleton, which is what a lesson series looks
    like and a news event does not.
    """
    url = (YT_SEARCH % (urllib.parse.quote(phrase), hl, gl)) + "&sp=" + YT_WEEK_SP
    counters["youtube_search"] = counters.get("youtube_search", 0) + 1
    out = {"phrase": phrase, "endpoint": url, "fetched_at": now_iso(), "window_days": YT_RECENT_DAYS,
           "pages": 0, "videos_7d": 0, "views_median_7d": None, "views_sum_7d": None,
           "top_share_7d": None, "newest_age_hours": None, "result_count_7d": None,
           "title_series_share": None, "top_channel_share": None, "error": None,
           "note": "search filtered to uploads from the last seven days, first page and the page after it; "
                   "each result's own date is read too, so nothing older enters. Median views rank the row, "
                   "the sum is kept for the reading only, and the series share says whether the week is one "
                   "title skeleton repeated."}
    try:
        status, raw, err = _get(url, extra_headers={"Accept-Language": "ar,en;q=0.8"})
    except Exception as e:  # noqa: BLE001
        status, raw, err = 0, b"", str(e)
    if err or status != 200:
        out["error"] = err or ("HTTP %s" % status)
        counters["errors"] = counters.get("errors", 0) + 1
        _note_failure("youtube_search", url, out["error"])
        return out
    data = _yt_initial(raw)
    if not data:
        out["error"] = "no ytInitialData on the page"
        counters["errors"] = counters.get("errors", 0) + 1
        _note_failure("youtube_search", url, out["error"])
        return out
    vids = []
    try:
        _yt_videos(data, vids)
        out["pages"] = 1
        out["result_count_7d"] = _yt_count(str(_yt_find(data, "estimatedResults") or ""))
        token = _yt_find(data, "continuationCommand")
        token = token.get("token") if isinstance(token, dict) else None
        key, ver = _yt_client(raw)
        if token and key and ver:
            st2, d2, err2 = _post_json("https://www.youtube.com/youtubei/v1/search?key=%s" % key,
                                       {"context": {"client": {"clientName": "WEB", "clientVersion": ver,
                                                               "hl": hl, "gl": gl}},
                                        "continuation": token})
            if d2:
                more = []
                _yt_videos(d2, more)
                vids.extend(more)
                out["pages"] = 2
            else:
                out["second_page_error"] = err2 or "no body"
        seen, rows = set(), []
        for vr in vids:
            vid = vr.get("videoId")
            if vid and vid in seen:
                continue
            seen.add(vid)
            age = _video_age_hours(((vr.get("publishedTimeText") or {}).get("simpleText")) or "")
            v = _yt_count(((vr.get("viewCountText") or {}).get("simpleText")) or "")
            if age is None or v is None or age > YT_RECENT_DAYS * 24:
                continue
            ch = "".join((r or {}).get("text") or "" for r in
                         (((vr.get("ownerText") or {}).get("runs")) or [])).strip()
            rows.append((age, v, _yt_title(vr), ch))
        out["videos_7d"] = len(rows)
        # the titles travel with the number: a median without the videos it came from cannot be judged
        # again later, and the judgement this row needs is whether those videos are about the story
        out["titles"] = [r[2] for r in rows]
        # the owner asked on 2026-12-11 what a big median actually is: the top three videos travel with
        # their channel and their views, so a number made by two large channels can be told apart from
        # demand spread across many.
        out["top_videos"] = [{"title": r[2], "views": r[1], "channel": r[3] if len(r) > 3 else ""}
                             for r in sorted(rows, key=lambda r: -r[1])[:3]]
        out["views_median_7d"] = _median([r[1] for r in rows])
        out["views_sum_7d"] = sum(r[1] for r in rows) if rows else None
        out["newest_age_hours"] = min(r[0] for r in rows) if rows else None
        if rows and sum(r[1] for r in rows):
            out["top_share_7d"] = round(max(r[1] for r in rows) / float(sum(r[1] for r in rows)), 3)
        # a lesson series repeats one title skeleton; a news event does not
        heads = {}
        for row in rows:
            w = _norm_words(row[2])[:4]
            if not w:
                continue
            k = " ".join(w)
            heads[k] = heads.get(k, 0) + 1
        if heads and rows:
            out["title_series_share"] = round(max(heads.values()) / float(len(rows)), 3)
        # one channel making all of the week's videos is a series, not an event
        chans = {}
        for row in rows:
            c = row[3] if len(row) > 3 else ""
            if c:
                chans[c] = chans.get(c, 0) + 1
        if chans:
            out["top_channel_share"] = round(max(chans.values()) / float(len(rows)), 3)
            out["top_channel"] = max(chans, key=chans.get)
    except Exception as e:  # noqa: BLE001
        out["error"] = "parse: %s" % e
        counters["errors"] = counters.get("errors", 0) + 1
        _note_failure("youtube_search", url, out["error"])
    return out

def trends_compare(cache, counters, terms, geo="EG", hl="ar"):
    """Relative interest for many terms on one 0-100 scale.

    Google Trends answers only inside a request, so terms are read five at a time and every batch
    carries the same anchor term; each batch is rescaled on that anchor, which is what makes the
    numbers comparable across batches. Unlike a completion count this has no ceiling at ten.
    """
    terms = [t for t in dict.fromkeys(terms) if t]
    if not terms:
        return {"values": {}, "note": "no terms to compare"}
    anchor = terms[0]
    values, errors, anchor_base = {}, [], None
    for i in range(0, len(terms), 5):
        batch = terms[i:i + 5]
        if anchor not in batch:
            batch = [anchor] + batch[:4]
        r = _trends_batch(cache, counters, batch, geo, hl)
        if r.get("error") or not r.get("values"):
            errors.append({"batch": batch, "error": r.get("error")})
            continue
        base = r["values"].get(anchor) or 0
        if anchor_base is None:
            anchor_base = base
        scale = (anchor_base / base) if base else 1.0
        for t, v in r["values"].items():
            if t not in values:
                values[t] = round(v * scale, 1)
    return {"values": values, "anchor": anchor, "geo": geo, "language": hl, "errors": errors,
            "fetched_at": now_iso(),
            "note": "relative interest 0-100 for each term, measured inside one Trends request per five "
                    "terms with a shared anchor; no ceiling at ten like a completion count"}


def wikidata_entity(cache, name, lang="ar", want_kind=False):
    """The entity a name points at, and its Arabic encyclopedia article, verified rather than guessed."""
    key = "wd5|%s|%s|%s" % (lang, name, "kind" if want_kind else "plain")  # v5: P31 when asked
    hit = cache.get(key)
    if _cached(hit):
        return dict(hit, cached=True)
    out = {"name": name, "qid": None, "label": None, "description": None, "article": None,
           "instance_of": [],
           "endpoint": None, "entity_endpoint": None, "fetched_at": now_iso(), "error": None}
    # The label of Q116758847 is "Anthropic" in English and "أنثروبيك" in Arabic. Searching an English
    # name with language=ar returns the entity but labels it in Arabic script, so the exact-label test
    # can never pass and the right entity is thrown away as a look-alike. A Latin name is therefore
    # searched in English; the Arabic article still comes from its arwiki sitelink.
    search_lang = "en" if re.search(r"[A-Za-z]", name or "") else lang
    surl = WIKIDATA_SEARCH % (urllib.parse.quote(name), search_lang, search_lang)
    out["endpoint"] = surl
    status, data, err = fetch_json(surl)
    if err:
        # A failed call is not an answer and must not be cached. A 429 cached here was read back as
        # "this name has no entity" for the whole cache window: on 2026-12-11 that turned 39 of 60
        # world-feed headlines into no_entity and the outside path collapsed from 18 rows to 1.
        out["error"] = err
        out["transient"] = True
        return out
    hits = (data or {}).get("search") or []
    if not hits:
        out["error"] = "wikidata knows no entity by this name"
        cache[key] = dict(out)
        return out
    # the name has to BE the entity, not merely start it: "شركة بهارات" also prefixes an electrical
    # company, and "الحظر الأمريكي" prefixes an embargo on another country. Only an exact label counts
    # as the same thing; a prefix is kept, marked, and cannot carry a strong number.
    def _words(h):
        return _norm_words(h.get("label") or ((h.get("match") or {}).get("text")) or "")

    want = _norm_words(name)
    exact = [h for h in hits if _words(h) == want]
    # the name may also carry a generic word the label does not ("وكالة ناسا" -> "ناسا"): that still
    # names the same thing, so it counts. The other direction is the dangerous one, a label that only
    # starts with the name ("شركة بهارات" -> an electrical company), and that stays weak.
    subset = [h for h in hits if want and _words(h) and
              all(w in want for w in _words(h)) and len(_words(h)) < len(want)]
    prefix = [h for h in hits if want and _words(h) and
              all(w in _words(h) for w in want) and len(_words(h)) > len(want)]
    pick = (exact or subset or prefix or hits)[0]
    out["label_match"] = ("exact" if pick in exact else "subset" if pick in subset
                          else "prefix" if pick in prefix else "other")
    out["candidates"] = [h.get("label") for h in hits[:3]]
    qid = pick.get("id")
    out["qid"] = qid
    out["label"] = pick.get("label") or ((pick.get("match") or {}).get("text"))
    out["description"] = pick.get("description")
    eurl = WIKIDATA_ENTITY % qid
    out["entity_endpoint"] = eurl
    status2, ent, err2 = fetch_json(eurl)
    if err2:
        out["error"] = err2
    else:
        e = ((ent or {}).get("entities") or {}).get(qid) or {}
        link = ((e.get("sitelinks") or {}).get("arwiki") or {}).get("title")
        out["article"] = link
        # what kind of thing the entity is: a country or a person cannot stand for a story
        p31 = []
        for c in ((e.get("claims") or {}).get("P31") or []):
            dv = (((c or {}).get("mainsnak") or {}).get("datavalue") or {}).get("value") or {}
            if isinstance(dv, dict) and dv.get("id"):
                p31.append(dv["id"])
        out["instance_of"] = p31
        if want_kind and not p31:
            curl = WIKIDATA_CLAIMS % qid
            out["claims_endpoint"] = curl
            st3, cl, err3 = fetch_json(curl)
            if not err3:
                for c in (((cl or {}).get("claims") or {}).get("P31") or []):
                    dv = (((c or {}).get("mainsnak") or {}).get("datavalue") or {}).get("value") or {}
                    if isinstance(dv, dict) and dv.get("id"):
                        out["instance_of"].append(dv["id"])
        if not link:
            out["error"] = "the entity has no Arabic encyclopedia article"
    cache[key] = dict(out)
    return out


def headline_entities(title, n=3):
    """The named things a headline is about, in the order they are worth checking."""
    text = title or ""
    if ":" in text:
        text = text.split(":", 1)[1]
    raw = re.findall(r"[^\s\u060c.,;:!?()\[\]\u00ab\u00bb\"'|]+", text)
    keep = []
    for w in raw:
        nw = _norm_words(w)
        if not nw or all(x in DESCRIPTIVE_WORDS for x in nw):
            continue
        keep.append(w)
    # A headline is a sentence, not a name: the pairs this used to send first - "Stock Rises",
    # "Will This", "analyst cited" - resolved 3 times in 75 on 2026-12-11, and every miss was counted
    # as a Wikidata failure when the truth was that a verb phrase is not an entity. A single word
    # that looks like a name is tried first (a Latin word capitalised inside the sentence), then the
    # longest single words, then the pairs, which still carry Arabic names written as two words.
    singles = [w for w in keep if not re.match(r"^[a-z]", w)]
    singles = sorted(set(singles), key=lambda w: -len(w))
    cands = singles + ["%s %s" % (keep[i], keep[i + 1]) for i in range(len(keep) - 1)]
    out = []
    for c in cands:
        if c not in out:
            out.append(c)
    return out[:n]


def pageviews_for_article(cache, article, lang, days=14):
    """Reads of one named article over two weeks, split into this week and the week before."""
    key = "pva|%s|%s|%s" % (lang, article, days)
    hit = cache.get(key)
    if _cached(hit):
        return dict(hit, cached=True)
    out = {"article": article, "views": None, "days": days, "lang": lang, "endpoint": None,
           "fetched_at": now_iso(), "error": None, "match": "strong"}
    end = datetime.now(timezone.utc).date()
    start = end - timedelta(days=days)
    url = PAGEVIEWS_URL % (lang, urllib.parse.quote(article.replace(" ", "_")),
                           start.strftime("%Y%m%d"), end.strftime("%Y%m%d"))
    out["endpoint"] = url
    status, data, err = fetch_json(url)
    if err:
        out["error"] = err
        cache[key] = dict(out)
        return out
    views = [int(i.get("views") or 0) for i in ((data or {}).get("items") or [])]
    half = len(views) // 2
    if views:
        out["views"] = sum(views[-half:]) if half else sum(views)
        out["views_prev"] = sum(views[:-half]) if half else None
        if out["views_prev"]:
            out["change_pct"] = round(100.0 * (out["views"] - out["views_prev"]) / out["views_prev"], 1)
    cache[key] = dict(out)
    return out


def verified_pageviews(cache, counters, title, lang="ar"):
    """Pageviews on the article of the entity the headline names, verified through Wikidata first.

    A headline is not an article title, so the name is resolved before anything is read: Wikidata is
    asked which entity the candidate name is, and only the Arabic article that entity links to is read.
    A name Wikidata cannot place gives no number at all, rather than the pageviews of a look-alike.
    """
    fallback = None
    for cand in headline_entities(title):
        ent = wikidata_entity(cache, cand, lang)
        counters["wikidata"] = counters.get("wikidata", 0) + 1
        _ent_err = ent.get("error") or ""
        if "knows no entity" in _ent_err:
            # the candidate is not a name, so nothing was asked of the API and nothing failed: that
            # miss gets its own counter instead of being counted as a failed call
            counters["wikidata_no_entity"] = counters.get("wikidata_no_entity", 0) + 1
            _ent_err = ""
        _count_error(counters, "wikidata", ent.get("endpoint") or "wikidata",
                     (_ent_err if "no Arabic encyclopedia" not in _ent_err else None))
        if not ent.get("article"):
            continue
        pv = pageviews_for_article(cache, ent["article"], lang)
        counters["pageviews"] += 1
        _count_error(counters, "pageviews", pv.get("endpoint"), pv.get("error"))
        rec = dict(pv)
        rec.update({"entity": {"name": cand, "qid": ent.get("qid"), "label": ent.get("label"),
                               "label_match": ent.get("label_match"),
                               "description": ent.get("description"),
                               "wikidata_endpoint": ent.get("endpoint"),
                               "entity_endpoint": ent.get("entity_endpoint")},
                    "match": "strong" if (pv.get("views") is not None
                                          and ent.get("label_match") in ("exact", "subset")) else "weak",
                    "verified": True,
                    "basis": ("the article of the entity Wikidata resolved from \u00ab%s\u00bb, whose "
                              "label is %s the name" % (cand, "exactly" if ent.get("label_match") in
                                                        ("exact", "subset") else "not exactly"))})
        if rec["match"] == "strong":
            return rec
        if fallback is None:
            fallback = rec
    if fallback is not None:
        fallback["why_weak"] = ("Wikidata resolved \u00ab%s\u00bb to \u00ab%s\u00bb, which is not the same name, "
                                "so the number stays weak" % (fallback["entity"]["name"],
                                                              fallback["entity"]["label"]))
        return fallback
    return {"article": None, "views": None, "match": None, "verified": False,
            "miss": "no name in the headline resolved to an Arabic encyclopedia article through Wikidata",
            "endpoint": None, "fetched_at": now_iso(), "error": None}


def _demand_row(b, traffic_map, cache, counters):
    # the channel publishes in Arabic, so the row's subject is the Arabic headline and the probes run on
    # it: an English wire title is not what the reader will see, and a topic with no Arabic headline is
    # not a topic this channel can publish
    title_ar = b.get("title_ar") or ""
    title = title_ar if is_arabic(title_ar) else (b.get("title") or "")
    phrase, phrase_probes = _pick_phrase(cache, counters, _phrase_candidates(title))
    if not phrase:
        return None
    words = phrase.split()
    seed = max(words, key=len)                       # the subject word, not the verb
    needle = next((w for w in words if w != seed), None)
    probes = {}
    for hl, gl in DEMAND_LOCALES:
        probes["%s-%s" % (hl, gl)] = suggest_match(cache, counters, seed, needle, hl, gl)
    with_suggest = [loc for loc, p in probes.items() if p["rank"] and p["in_locale_script"]]
    yt = suggest_match(cache, counters, seed, needle, "ar", "EG", "yt")
    # The question has to be one a person typed. A frame asked of a two-word phrase the suggester
    # never completes comes back empty, which is why the rows carried template questions: the frames
    # are asked of the subject word, which is what people actually type after "كيف" or "لماذا".
    questions, seen_q = [], set()
    # a question has to be about this story, not about the word: "كيف مواجهة الخوف" carries the seed of
    # "مواجهة كونية" and answers nothing, so a completion is kept only when it carries at least two
    # words of the headline itself
    # four letters or more: the Arabic function words that glue a headline together are shorter,
    # and a match on one of those says nothing about the story
    topic_words = set(w for w in re.split(r"[^\w]+", norm_title(title)) if len(w) >= 4)
    # both surfaces, because the audience is on YouTube as much as on search: the same frame is asked
    # of the same word on each, and the same two-word test decides whether the answer is about this story
    for prefix, kind in DEMAND_QUESTION_FRAMES:
        for target in (seed, phrase):
            for surface in ("web", "yt"):
                qp = suggest_probe(cache, "%s %s" % (prefix, target), "ar", "EG", surface)
                counters["youtube" if surface == "yt" else "suggest"] += 1
                _count_error(counters, "question_demand", qp.get("endpoint"), qp.get("error"))
                for sug in (qp.get("items") or [])[:4]:
                    s = (sug or "").strip()
                    if not s.startswith(prefix) or s in seen_q:
                        continue
                    if sum(1 for w in topic_words if w in s) < 2:
                        continue
                    seen_q.add(s)
                    questions.append({"query": s, "kind": kind, "endpoint": qp["endpoint"],
                                      "fetched_at": qp["fetched_at"], "asked_of": target,
                                      "surface": "youtube_suggest" if surface == "yt" else "google_suggest",
                                      "locale": "ar-EG"})
                if len(questions) >= 6:
                    break
            if len(questions) >= 6:
                break
        if len(questions) >= 6:
            break
    # the channel that publishes this is an Arabic property: a row aimed at a language blog or at a
    # property that does not exist yet is not a row production can act on
    channel, channel_basis = arabic_channel_for(b.get("title"), b.get("title_ar"), b.get("field"))
    # the fit verdict travels with the row: the channel above answers "which Arabic property could
    # carry this", and the niche pass answers "does the estate actually cover this subject". A row
    # whose niche is another property, or no property at all, is not a suggestion for this channel.
    fitr = fit_for(b.get("title") or b.get("title_ar") or "", b.get("title_ar"), b.get("field"))
    if not channel:
        return None
    # the Arabic pageview count is read for every row: it is the one number on the Arabic surface
    # that has a magnitude (suggestion counts stop at ten completions)
    attention = verified_pageviews(cache, counters, b.get("title") or b.get("title_ar"), "ar")
    traffic = _traffic_for(b.get("title"), traffic_map)
    answer_for = (questions[0]["query"] if questions else phrase)
    ans = news_answers_probe(cache, answer_for)
    counters["gnews"] += 1
    _count_error(counters, "gnews_answer", ans.get("endpoint"), ans.get("error"))

    outlets = b.get("outlet_count") or 0
    loose = ans.get("count")
    competition = min(100, 6 * outlets) if outlets else None
    saturation = ("saturated" if outlets >= 12 else "some coverage" if outlets >= 5
                  else "thin" if outlets else None)
    volume_points = _traffic_points((traffic or {}).get("traffic"))
    volume = ({"value": traffic.get("text") or traffic.get("traffic"), "number": traffic.get("traffic"),
               "type": "google_trends_approx_traffic", "locale": traffic.get("geo"),
               "endpoint": traffic.get("endpoint"), "fetched_at": traffic.get("fetched_at"),
               "matched": traffic.get("matched")} if traffic else None)
    ar_probe = probes.get("ar-EG") or {}
    pv_views = (attention or {}).get("views")
    pv_match = (attention or {}).get("match")
    suggest_sum = (ar_probe.get("count") or 0) + (yt.get("count") or 0)
    if suggest_sum:
        # the number a row is ranked and taken on is the Arabic Suggest count: the completion has to
        # carry the topic's own needle, so it is measured on the topic and not near it
        match, match_basis = "strong", ("the number is the Arabic Suggest count for the topic's own seed: "
                                       "Google and YouTube complete it %d way(s) from Egypt" % suggest_sum)
        arabic_value, arabic_unit = suggest_sum, "suggest_completions"
    else:
        match, match_basis = "weak", "no Arabic Suggest completion carries this topic's seed"
        arabic_value, arabic_unit = 0, "none"
    arabic_volume = {
        "value": arabic_value,
        "unit": arabic_unit,
        "wikipedia_ar": {"match": pv_match,
                         "entity": (attention or {}).get("entity"),
                         "basis": (attention or {}).get("basis"),
                         "why_weak": (attention or {}).get("why_weak"),
                         "article": (attention or {}).get("article"), "views_7d": pv_views,
                         "views_prev_7d": (attention or {}).get("views_prev_7d"),
                         "change_pct": (attention or {}).get("change_pct"),
                         "endpoint": (attention or {}).get("endpoint"),
                         "fetched_at": (attention or {}).get("fetched_at"),
                         "error": (attention or {}).get("error") or (attention or {}).get("miss")},
        "google_suggest_ar_eg": {"count": ar_probe.get("count"), "rank": ar_probe.get("rank"),
                                 "matched_on": ar_probe.get("matched_on"),
                                 "endpoint": ar_probe.get("endpoint"),
                                 "fetched_at": ar_probe.get("fetched_at"),
                                 "error": ar_probe.get("error")},
        "youtube_suggest_ar_eg": {"count": yt.get("count"), "rank": yt.get("rank"),
                                  "matched_on": yt.get("matched_on"), "endpoint": yt.get("endpoint"),
                                  "fetched_at": yt.get("fetched_at"), "error": yt.get("error")},
        "locale": "ar-EG",
        "note": "the value is the Google plus YouTube completions for the Arabic seed read from Egypt, "
                "because that number is tied to the topic itself. wikipedia_ar carries the Arabic "
                "encyclopedia reads beside it with the article they were read from and its own match: "
                "strong when the article carries a word from the subject position of the headline, weak "
                "when it is a look-alike.",
    }
    volume_note = None
    if not volume:
        if arabic_volume["value"]:
            volume = {"value": arabic_volume["value"], "number": arabic_volume["value"],
                      # the type names the unit, not the engine: "youtube" in the old name read as video
                      # views when the number was search completions, and every reader took it that way
                      "type": ("wikipedia_pageviews_7d_ar" if arabic_volume["unit"] == "wikipedia_pageviews_7d"
                               else "suggest_completions_ar_eg"), "locale": "ar-EG",
                      "endpoint": arabic_volume["google_suggest_ar_eg"]["endpoint"]
                                  or arabic_volume["youtube_suggest_ar_eg"]["endpoint"],
                      "fetched_at": arabic_volume["google_suggest_ar_eg"]["fetched_at"]
                                    or arabic_volume["youtube_suggest_ar_eg"]["fetched_at"],
                      "matched": "Google %s + YouTube %s completions for the Arabic seed"
                                 % (ar_probe.get("count"), yt.get("count"))}
            volume_note = ("the Arabic demand number: Google Suggest and YouTube Suggest completions for "
                           "this topic's Arabic seed, read from Egypt")
        elif pv_match == "strong" and attention and attention.get("views") is not None:
            volume = {"value": attention["views"], "number": attention["views"],
                      "type": "wikipedia_pageviews_7d", "locale": attention.get("lang"),
                      "endpoint": attention.get("endpoint"),
                      "fetched_at": attention.get("fetched_at"),
                      "matched": "reads of the article \u00ab%s\u00bb in %d days"
                                 % (attention.get("article"), attention.get("days") or 7)}
            volume_note = ("not a search-volume figure: Google Trends carries no traffic figure for "
                           "this query, so the encyclopedia pageview count is the row's demand number")
        elif with_suggest:
            first = with_suggest[0]
            volume = {"value": len(with_suggest), "number": len(with_suggest),
                      "type": "google_suggest_locales", "locale": first,
                      "endpoint": probes[first]["endpoint"],
                      "fetched_at": probes[first]["fetched_at"],
                      "matched": "%d of %d locales complete the seed to this topic"
                                 % (len(with_suggest), len(DEMAND_LOCALES))}
            volume_note = ("not a search-volume figure: the number of locales whose Google Suggest "
                           "completes the seed to this topic")
        else:
            volume_note = ("no demand number this pass: no Google Trends traffic figure, no Suggest "
                           "completion carrying the topic, and %s"
                           % ((attention or {}).get("miss") or (attention or {}).get("error")
                              or "no encyclopedia pageview measure"))
    suggest_points = min(100, 12 * len(with_suggest) + (10 if (yt["rank"] and _script_ok("ar-EG", yt["matched_on"])) else 0))
    # a pageview count on a look-alike article must not move the row's opportunity
    attention_points = (_attention_points((attention or {}).get("views"))
                        if (attention or {}).get("match") == "strong" else 0)
    demand_points = max(volume_points, suggest_points, attention_points)
    opportunity = round(100.0 * demand_points / (100 + competition), 1) if (demand_points and competition is not None) else None
    if attention_points and not (volume_points or suggest_points):
        why = "Google has no completion for this topic today; its encyclopedia page is what shows the interest: «%s», %d reads in %d days" % (
            attention.get("article"), attention.get("views") or 0, attention.get("days") or 7)
    question = (questions[0]["query"] if questions else
                "إيه اللي بيحصل في «%s» وإيه اللي لسه مش معروف؟" % (b.get("title") or ""))
    why = "Google completes «%s» to a query with «%s» in %d of %d locales probed" % (
        seed, needle or seed, len(with_suggest), len(DEMAND_LOCALES))
    if traffic:
        why += "; Google Trends traffic %s (%s)" % (traffic.get("text") or traffic.get("traffic"), traffic.get("geo"))
    if outlets:
        why += "; %d outlets covered it in 24h" % outlets
    if yt["rank"]:
        why += "; YouTube Suggest completes it %d way(s)" % (yt["count"] or 0)
    if attention and attention.get("views") is not None:
        why += "; the %s article «%s» was read %d times in %d days" % (
            attention.get("lang") or "encyclopedia", attention.get("article"), attention["views"],
            attention.get("days") or 7)
    if arabic_volume["value"]:
        why += "; on the Arabic surface Google and YouTube complete the seed %d way(s) from Egypt" % arabic_volume["value"]
    if demand_points and competition is not None and outlets <= 4:
        why += ": the Arabic explainer is the gap"
    unavailable = []
    if not traffic:
        unavailable.append("google_trends_traffic: no traffic figure for this query in the geographies read")
    if not with_suggest:
        unavailable.append("suggestions: no locale completed the seed to this topic in its own script")
    if not questions:
        unavailable.append("question: no suggestion came back, so the row carries a template question")
    if competition is None:
        unavailable.append("competition: the topic had no measured outlet count this pass")
    if not (yt["rank"]):
        unavailable.append("youtube_suggest: no completion carrying the topic on the video surface")
    if attention is not None and attention.get("views") is None:
        unavailable.append("attention: %s" % (attention.get("miss") or attention.get("error")
                                              or "no encyclopedia pageviews"))
    return {
        "topic": title, "topic_en": b.get("title"), "title_ar": title_ar or None,
        "field": b.get("field"),
        "score": b.get("score"), "rank": b.get("rank"),
        "route_to": channel, "target_blog": channel,
        "fit": _fit_block(fitr, channel, b.get("field")),
        "sites": site_fits(b.get("title"), b.get("title_ar"), b.get("field")),
        "channel": {"slug": channel, "language": "ar", "basis": channel_basis,
                    "note": "the Arabic property in the estate that carries this topic; never a "
                            "language channel and never a property that does not exist yet"},
        "search": {"phrase": phrase, "seed": seed, "needle": needle, "phrase_probes": phrase_probes},
        "volume": volume,
        "volume_note": volume_note,
        "arabic_volume": arabic_volume,
        "match": match,
        "match_basis": match_basis,
        "suggest": {"locales_probed": ["%s-%s" % l for l in DEMAND_LOCALES],
                    "locales_demanding": with_suggest, "by_locale": probes,
                    "note": "a locale counts when Google completes the seed to this topic in that "
                            "locale's own script; rank is the completion's position, 1 is first"},
        "youtube_suggest": {"count": yt["count"], "rank": yt["rank"], "matched_on": yt["matched_on"],
                            "endpoint": yt["endpoint"], "fetched_at": yt["fetched_at"],
                            "error": yt["error"]},
        "demand_locales": with_suggest,
        "attention": ({"views_7d": attention.get("views"), "article": attention.get("article"),
                       "lang": attention.get("lang"), "days": attention.get("days") or 7,
                       "probed": attention.get("probed"), "endpoint": attention.get("endpoint"),
                       "search_endpoint": attention.get("search_endpoint"),
                       "fetched_at": attention.get("fetched_at"),
                       "error": attention.get("error") or attention.get("miss")} if attention else None),
        "attention_note": (None if attention else
                           "not probed: Google Suggest already showed demand for this topic"),
        "direction": {"signal_score": b.get("score"), "pattern": b.get("pattern"),
                      "sustained": (b.get("components") or {}).get("sustained", {}).get("score"),
                      "basis": "our own score and the sustained component; pattern is the run history",
                      "endpoint": "https://msalah3003-blip.github.io/data/trends/latest.json",
                      "fetched_at": now_iso()},
        "competition": {"outlets_covering": outlets, "saturation": saturation, "score": competition,
                        "news_results_for_phrase": loose,
                        "news_results_cap": 100,
                        "news_results_note": "a loose phrase match from the Arabic news search, not "
                                             "verified answers; the RSS page holds at most 100 items, "
                                             "so 100 means 100 or more; saturation is read from the "
                                             "outlet count",
                        "endpoint": ans.get("endpoint"), "fetched_at": ans.get("fetched_at"),
                        "error": ans.get("error")},
        "opportunity": opportunity,
        "question_ar": question,
        "question_kind": ("what people type in Google Suggest" if questions else "template"),
        "questions_seen": questions[:5],
        "why_it_can_rank": why,
        "unavailable": unavailable,
        "source_url": b.get("source_url"), "source_url_kind": b.get("source_url_kind"),
    }



DEMAND_SEED_GEOS = ("EG", "SA", "AE", "US", "ES", "DE", "TR", "FR", "BR")
GEO_LANG = {"EG": "ar", "SA": "ar", "AE": "ar", "US": "en", "ES": "es",
            "DE": "de", "TR": "tr", "FR": "fr", "BR": "pt"}
DEMAND_SEED_CAP = 18
PAGEVIEWS_URL = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/"
                 "%s.wikipedia/all-access/user/%s/daily/%s/%s")


WIKI_SEARCH_URL = ("https://%s.wikipedia.org/w/api.php?action=query&list=search&srsearch=%s"
                   "&srlimit=5&srprop=snippet&format=json&formatversion=2")


def _norm_words(text):
    """Words with the marks that make Arabic spelling vary taken off, so two spellings can meet."""
    t = re.sub(r"[\u064B-\u0652\u0670\u0640]", "", text or "")
    t = (t.replace("\u0623", "\u0627").replace("\u0625", "\u0627").replace("\u0622", "\u0627")
         .replace("\u0629", "\u0647").replace("\u0649", "\u064A"))
    out = []
    for w in re.split(r"[^0-9A-Za-z\u0600-\u06FF]+", t.lower()):
        if len(w) < 3:
            continue
        out.append(w[2:] if w.startswith("\u0627\u0644") and len(w) > 4 else w)
    return out


# A pageview figure is only worth carrying when the article is about the topic's own entity: a name of
# a person, an organisation, a place or a named phenomenon. A descriptive word (lower, level, new,
# first, big, worst) is neutral and never matches an article on its own, because a shared adjective
# lands on an unrelated page and the count then looks like evidence for the wrong subject.
DESCRIPTIVE_WORDS = {
    "ادني", "اعلي", "مستوي", "جديد", "جديده", "اول", "اكبر", "اصغر", "كبير", "كبيره",
    "صغير", "صغيره", "اسوا", "افضل", "اليوم", "امس", "غدا", "عاجل", "الان", "سبب", "اسباب",
    "طريقه", "كيف", "لماذا", "هل", "بعد", "قبل", "خلال", "حسب", "نحو", "ضد", "بين", "حول",
    "هذا", "هذه", "ذلك", "التي", "الذي", "كما", "علي", "الي", "من", "في", "عن", "مع", "كل",
    "بعض", "اكثر", "اقل", "عدد", "الف", "مليون", "مليار", "نسبه", "المئويه", "تقرير", "خبر",
    "اخبار", "جديدا", "مره", "اولي", "ثاني", "ثالث", "اخير", "سابق", "مقبل", "حالي",
    "طلبه", "طلاب", "مستخدمين", "الناس", "سكان", "اطفال", "نساء", "رجال", "شخص", "اشخاص",
    "new", "first", "big", "small", "worst", "best", "today", "why", "how", "top", "level",
    "lowest", "highest", "near", "me", "now", "report", "news", "the", "and", "with", "for",
    "students", "users", "people", "residents", "children", "women", "men", "person", "many",
    "more", "less", "number", "percent", "after", "before", "during", "about", "against",
}


def entity_words(text):
    """The words of a topic that name something an encyclopedia article could be about."""
    out = []
    for w in _norm_words(text):
        if w in DESCRIPTIVE_WORDS or len(w) < 3:
            continue
        out.append(w)
    return out


def wiki_resolve(lang, probe, cache):
    """The encyclopedia article that is really about this wording, or nothing at all.

    The encyclopedia's search returns some page for almost any string, so a title on its own proves
    nothing: the top five results are read with their snippets, and the first one whose title or
    snippet actually carries the subject word is taken. Anything else is a miss, because a pageview
    count on an unrelated article is a number that looks like evidence and is not.
    """
    words = sorted(entity_words(probe), key=len, reverse=True)
    if not words:
        return None, None, None, "the wording carries no entity to match an article against"
    subject = set(subject_words(probe)) or set(words[:3])
    must = words[0]
    wanted = set(words)
    url = WIKI_SEARCH_URL % (lang, urllib.parse.quote(probe))
    key = "wikir|%s|%s" % (lang, probe)
    hit = cache.get(key)
    if _cached(hit):
        got = dict(hit, cached=True)
    else:
        status, data, err = fetch_json(url)
        if err:
            return None, url, None, err
        pages = (data or {}).get("query", {}).get("search") or []
        top = pages[0].get("title") if pages else None
        got = {"top": top, "title": None, "must": must, "endpoint": url,
               "fetched_at": now_iso(), "error": None}
        for pg in pages:
            # the article's own title has to carry one of the words the topic is written with; a
            # snippet mention is too weak a link to hang a traffic figure on
            title_now = pg.get("title") or ""
            if title_now.endswith(("\u062a\u0648\u0636\u064a\u062d)", "disambiguation)")):
                continue
            title_words = set(_norm_words(title_now))
            if subject & title_words:
                got["title"] = title_now
                got["match"] = "strong"
                break
            if wanted & title_words and not got.get("weak_title"):
                got["weak_title"] = title_now
                got["weak_match"] = sorted(wanted & title_words)[:3]
        cache[key] = {k: v for k, v in got.items() if k != "cached"}
    if got.get("error"):
        return None, url, got.get("top"), got["error"]
    if not got.get("title") and got.get("weak_title"):
        return None, url, got.get("top"), ("the only article carrying a word of this topic is «%s», "
                                           "which is not its subject" % got["weak_title"]), "weak", got["weak_title"]
    if not got.get("title"):
        return None, url, got.get("top"), ("no article title carries the topic's subject words «%s»"
                                           % (got.get("must") or probe)), None, None
    return got["title"], url, got.get("top"), None, got.get("match") or "strong", None


def pageviews_probe(cache, query, lang, days=14, article=None):
    """How many times the topic's encyclopedia article was read in the last week.

    A free, keyless measure of attention that exists for subjects with no search query of their own:
    the article is resolved first, then its daily views are summed, and both endpoints travel with
    the number so the figure can be opened and checked. `article` pins the page by its exact title
    instead of resolving one, for a field whose plain word resolves to a neighbouring article; the
    pinned title is recorded as such, so a pinned number is never mistaken for a search match.
    """
    key = ("pv|%s|%s|%s" % (lang, query, days) if article is None else
           "pv|%s|%s|%s|pin:%s" % (lang, query, days, article))
    hit = cache.get(key)
    if _cached(hit):
        if hit.get("error"):
            pass  # counted by _count_error where the failure is counted
        return dict(hit, cached=True)
    out = {"article": None, "views": None, "days": days, "lang": lang,
           "endpoint": None, "search_endpoint": None,
           "fetched_at": now_iso(), "error": None, "miss": None}
    if article:
        title, surl, top, err = article, None, None, None
        out["match"] = "pinned"
        out["pinned_article"] = article
        out["search_endpoint"] = None
        out["top_article"] = article
    else:
        resolved = wiki_resolve(lang, query, cache)
        title, surl, top, err = resolved[0], resolved[1], resolved[2], resolved[3]
        out["match"] = resolved[4] if len(resolved) > 4 else None
        out["lookalike_article"] = resolved[5] if len(resolved) > 5 else None
        out["search_endpoint"] = surl
        out["top_article"] = top
    out["probe_entities"] = entity_words(query)[:6]
    if err or not title:
        out["miss"] = err or "no encyclopedia article matched this wording"
    else:
        out["article"] = title
        end = datetime.now(timezone.utc).date()
        start = end - timedelta(days=days)
        url = PAGEVIEWS_URL % (lang, urllib.parse.quote(title.replace(" ", "_")),
                               start.strftime("%Y%m%d"), end.strftime("%Y%m%d"))
        out["endpoint"] = url
        status, data, err2 = fetch_json(url)
        if err2:
            out["error"] = err2
        else:
            items = (data or {}).get("items") or []
            series = [(i.get("timestamp") or "")[:8] for i in items]
            views = [int(i.get("views") or 0) for i in items]
            half = len(views) // 2
            if views:
                out["views"] = sum(views[-half:]) if half else sum(views)
                out["views_prev"] = sum(views[:-half]) if half else None
                out["views_14d"] = sum(views)
                if out["views_prev"]:
                    out["change_pct"] = round(100.0 * (out["views"] - out["views_prev"]) / out["views_prev"], 1)
                out["series_days"] = len(views)
                out["series_from"] = series[0] if series else None
                out["series_to"] = series[-1] if series else None
    cache[key] = {k: v for k, v in out.items() if k != "cached"}
    return dict(out, cached=False)


def _attention_points(views):
    """Interest read as a scale, so a pageview count can sit beside a suggestion count."""
    if views is None:
        return 0
    for cap, pts in ((100, 10), (1000, 25), (10000, 45), (100000, 70)):
        if views < cap:
            return pts
    return 90


def attention_for_topic(cache, counters, title, phrase, lang, article=None):
    """Real interest when Google has no query for the topic: how often its encyclopedia page is read.

    The article is resolved from the shortest wording first, because a full headline almost never
    matches an article title; the wording that resolved, the article and both endpoints are kept.
    """
    # the probe is the subject words of the headline, not the whole sentence and not its frame:
    # a full headline almost never matches an article title, and the opening words are often a
    # country or a place whose article is exactly the look-alike to avoid
    tries = []
    for cand in (title,):
        if cand and cand not in tries:
            tries.append(cand)
    best = None
    for cand in tries:
        pv = pageviews_probe(cache, cand, lang, article=article)
        counters["pageviews"] += 1
        _count_error(counters, "pageviews", pv.get("endpoint"), pv.get("error"))
        pv["probed"] = cand
        if pv.get("views") is not None and pv.get("match") == "strong":
            return pv
        if pv.get("views") is not None and best is None:
            best = pv
            continue
        # the reason worth reporting comes from a wording that actually carried an entity
        if best is None or (pv.get("probe_entities") and not best.get("probe_entities")):
            best = pv
    return best


def _seed_row(q, r, cache, counters, log):
    """One trending query, carried to a property of ours, with what people type under it."""
    geo = r.get("geo")
    lang = r.get("lang") or GEO_LANG.get(geo, "en")
    src = r.get("seed_source") or "google_trends"
    title = r.get("title") or q
    field = classify(title)["field"]
    home, _cb = arabic_channel_for(title, None, field)
    route = home
    # a seed row is judged the same way a listed row is: without this the app cannot tell whether the
    # property it names covers the subject, and a trending query in another language lands on an
    # Arabic blog with nothing checking it
    fitr = fit_for(title, None, field)
    refusal = _family_refusal(title, home) if home else None
    if refusal:
        return None, {"query": title, "geo": geo, "traffic": r.get("traffic"), "field": field,
                      "reason": refusal}
    if not home:
        return None, {"query": title, "geo": geo, "traffic": r.get("traffic"), "field": field,
                      "reason": "no Arabic property in the estate carries this trending query"}
    ex = suggest_probe(cache, title, lang, geo)
    counters["suggest"] += 1
    _count_error(counters, "web", ex.get("endpoint"), ex.get("error"))
    questions = [s for s in (ex.get("items") or [])][:5]
    ans = news_answers_probe(cache, title, lang, geo)
    counters["gnews"] += 1
    _count_error(counters, "gnews_answer", ans.get("endpoint"), ans.get("error"))
    loose = ans.get("count")
    seed_outlets = ans.get("outlets")
    competition = min(100, 2 * loose) if loose is not None else None
    saturation = (None if loose is None else "saturated" if loose >= 25
                  else "some coverage" if loose >= 8 else "thin")
    pv = None
    if not questions:
        pv = pageviews_probe(cache, title, lang)
        counters["pageviews"] += 1
        _count_error(counters, "pageviews", pv.get("endpoint"), pv.get("error"))
    demand_points = _traffic_points(r.get("traffic"))
    opportunity = (round(100.0 * demand_points / (100 + competition), 1)
                   if (demand_points and competition is not None) else None)
    loc = "%s-%s" % (lang, geo)
    why = (("%s views on the Arabic Wikipedia top-read table, article rank %s, so people are reading "
            "this today" % (r.get("text"), r.get("trend_rank"))) if src == "wiki_top" else
           ("سؤال تعليمي بيقرأه جمهور القناة: الطلب هو رقم يوتيوب للعبارة «%s» نفسها، مش قايمة "
            "ترندينج — محدش بيدوّر عليها كخبر" % title) if src == "english_learning" else
           ("people in %s are searching this today: Google Trends rank %s with %s"
            % (geo, r.get("trend_rank"), r.get("text") or r.get("traffic"))))
    if questions:
        why += "; Google Suggest puts %d query(ies) under it, first «%s»" % (len(questions), questions[0])
    if pv and pv.get("views") is not None:
        why += "; the %s article was read %d times in %d days" % (lang, pv["views"], pv["days"])
    if loose is not None:
        why += "; %d news results already cover it" % loose
    unavailable = []
    if loose is None:
        unavailable.append("competition: the news search failed for this query")
    if not questions:
        unavailable.append("suggestions: Google Suggest returned no completion for the query")
    if pv is not None and pv.get("views") is None:
        unavailable.append("attention: %s" % (pv.get("miss") or pv.get("error") or "no pageviews"))
    return {
        "source": "demand_seed",
        "seed_source": src,
        "topic": title, "title_ar": None, "field": field, "score": None, "rank": None,
        "route_to": route, "target_blog": home,
        "fit": _fit_block(fitr, home, field),
        "search": {"phrase": title, "seed": title, "needle": None, "phrase_probes": [],
                   "note": ("the topic is a top-read Arabic Wikipedia article, not a headline we scored"
                            if src == "wiki_top" else
                            "the query is a Google Trends item, not a headline we scored")},
        "volume": {"value": r.get("text") or r.get("traffic"), "number": r.get("traffic"),
                   "type": ("ar_wikipedia_pageviews" if src == "wiki_top" else "google_trends_approx_traffic"),
                   "locale": geo,
                   "endpoint": r.get("endpoint"), "fetched_at": r.get("fetched_at"),
                   "matched": ("top-read article, rank %s on Arabic Wikipedia" % r.get("trend_rank")
                               if src == "wiki_top" else
                               "trending query, rank %s in %s" % (r.get("trend_rank"), geo))},
        "volume_note": None,
        "suggest": {"locales_probed": [loc],
                    "locales_demanding": [loc] if questions else [],
                    "by_locale": {loc: {"count": ex.get("count"), "rank": 1 if questions else None,
                                        "top": ex.get("top"), "endpoint": ex.get("endpoint"),
                                        "fetched_at": ex.get("fetched_at"), "error": ex.get("error")}},
                    "note": "the query is expanded in the language and country it is trending in"},
        "youtube_suggest": {"count": None, "rank": None, "matched_on": None, "endpoint": None,
                            "fetched_at": None, "error": "not probed for a trending query"},
        "demand_locales": [loc] if questions else [],
        "attention": ({"views_7d": pv.get("views"), "article": pv.get("article"),
                       "days": pv.get("days"), "views_prev_7d": pv.get("views_prev"),
                       "change_pct": pv.get("change_pct"), "endpoint": pv.get("endpoint"),
                       "search_endpoint": pv.get("search_endpoint"),
                       "fetched_at": pv.get("fetched_at"), "error": pv.get("error")} if pv else None),
        "direction": {"signal_score": None,
                      "pattern": ("top-read on Arabic Wikipedia" if src == "wiki_top"
                                  else "trending in Google Trends today"),
                      "sustained": None, "trend_rank": r.get("trend_rank"),
                      "basis": ("Arabic Wikipedia top-pageviews table for the day Wikimedia answered, "
                                "not our own run history" if src == "wiki_top" else
                                "Google Trends daily list for this geography, not our own run history"),
                      "endpoint": r.get("endpoint"), "fetched_at": r.get("fetched_at")},
        "competition": {"outlets_covering": (len(seed_outlets) if seed_outlets is not None else None),
                        "saturation": saturation, "score": competition,
                        "outlets": seed_outlets,
                        "news_results_for_phrase": loose, "news_results_cap": 100,
                        "news_results_note": "a loose phrase match from the news search in the query's "
                                             "own language; the page holds at most 100 items",
                        "endpoint": ans.get("endpoint"), "fetched_at": ans.get("fetched_at"),
                        "error": ans.get("error")},
        "opportunity": opportunity,
        "question_ar": (questions[0] if questions else "إيه اللي بيخلي «%s» تترند النهاردة؟" % title),
        "question_kind": ("what people type under the trend" if questions else "template"),
        "questions_seen": [{"query": s, "kind": "suggestion", "endpoint": ex.get("endpoint"),
                            "fetched_at": ex.get("fetched_at")} for s in questions],
        "why_it_can_rank": why,
        "unavailable": unavailable,
        # the page a reader can open: for a top-read article it is the article itself, not the
        # Wikimedia API address that listed it. Without this every wiki row failed the article gate
        # by construction and the new layer could never reach a pick.
        "source_url": (("https://ar.wikipedia.org/wiki/%s" % r.get("article"))
                       if (src == "wiki_top" and r.get("article")) else r.get("endpoint")),
        "source_url_kind": ("article" if (src == "wiki_top" and r.get("article")) else "feed"),
        "match": "strong",
        "match_basis": "the trending query itself is the demand; the traffic figure is read on it",
    }, None


# A strong story can still be the wrong story for the channel it would run on. The property's own
# declared fields are the allow-list, and a crime, abuse or violence story never lands on a property
# whose fields are kids, education or family, however many people searched for it.
SENSITIVE_SAFE_FIELDS = {"kids", "education", "family"}
SENSITIVE_WORDS = ("استغلال الأطفال", "استغلال أطفال", "تحرش", "اغتصاب", "إساءة", "عنف", "قتل",
                   "جثة", "انتحار", "مخدرات", "اتجار بالبشر", "خطف", "اختطاف", "جنسانية",
                   "abuse", "assault", "rape", "murder", "killed", "suicide", "trafficking", "sexuality")


def _property_fields(slug):
    for p in (load_property_list() or []):
        if p.get("slug") == slug:
            return [str(f).lower() for f in (p.get("fields") or [])]
    return []


def _family_refusal(title, home):
    """Why this topic may not run on this property, or nothing. Fit before strength."""
    pf = _property_fields(home)
    if not (set(pf) & SENSITIVE_SAFE_FIELDS):
        return None
    n = norm(title or "")
    hit = [w for w in SENSITIVE_WORDS if norm(w) and norm(w) in n]
    if not hit:
        return None
    return ("a sensitive story (%s) on a property whose fields are %s"
            % (", ".join(hit[:3]), "/".join(pf)))


# The English-teaching property's content is not news, so Google Trends will never hand it a row:
# nobody searches «كلمات إنجليزية» as an event. Its seed is the questions its audience actually asks,
# and the demand is measured on YouTube for the phrase, which is the axis every row in the list carries.
ENGLISH_SEED_QUERIES = ["تعلم الإنجليزية", "كلمات إنجليزية", "قواعد اللغة الإنجليزية",
                        "نطق الإنجليزية", "جمل إنجليزية يومية"]
ENGLISH_SEED_PROPERTY = "english-bel-arabiyy"
ENGLISH_SEED_ENDPOINT = "https://www.youtube.com/results?search_query=%s&hl=ar&gl=EG&sp=EgIIAw%3D%3D"


def _english_endpoint(q):
    """The YouTube list for one phrase. Built with replace, not %-formatting: the endpoint carries
    %3D inside its own query string and %-formatting read that as a format spec and crashed."""
    return ENGLISH_SEED_ENDPOINT.replace("%s", str(q).replace(" ", "%20"))


def english_seed(cache, counters, log):
    """Educational demand for the English-teaching property, seeded from the questions people ask."""
    rows, dropped = [], []
    for q in ENGLISH_SEED_QUERIES:
        r = {"geo": "EG", "lang": "ar", "title": q, "seed_source": "english_learning", "traffic": None,
             "endpoint": _english_endpoint(q), "fetched_at": now_iso()}
        try:
            res = _seed_row(q, r, cache, counters, log)
        except Exception as e:  # noqa: BLE001
            log.fail("english_seed", "educational query", q[:40], e)
            counters["demand_seed_failed"] = counters.get("demand_seed_failed", 0) + 1
            continue
        row, skip = (res if isinstance(res, tuple) and len(res) == 2 else (res, None))
        if not row:
            dropped.append(skip or {"query": q, "reason": "the seed row was empty"})
            continue
        # the query names what the property teaches, so the property is the home whatever the field
        # classifier says about the words: education is a field many properties declare, and only one
        # of them teaches English to Arabic speakers
        row["route_to"] = ENGLISH_SEED_PROPERTY
        row["target_blog"] = ENGLISH_SEED_PROPERTY
        row["seed_source"] = "english_learning"
        row["fit"] = _fit_block(fit_for(q, None, row.get("field")), ENGLISH_SEED_PROPERTY,
                                row.get("field"))
        row["search"]["note"] = ("an educational question this property's audience asks, not a news "
                                 "headline; the demand is the YouTube number for this phrase")
        # the property's own language and slug, so the app can name where it runs: a seed row that
        # names a blog but no language writes "in None" into the instruction
        row["channel"] = {"slug": ENGLISH_SEED_PROPERTY, "language": "ar",
                          "basis": "the property that teaches English to Arabic speakers",
                          "note": "the row is an educational question, so the property is named by the "
                                  "seed rather than by the field classifier"}
        row["volume"] = {"value": None, "number": None, "type": "youtube_median_views_7d",
                         "locale": "EG", "endpoint": _english_endpoint(q),
                         "fetched_at": now_iso(),
                         "matched": "measured on the video list for this phrase, in the demand pass"}
        row["why_seed"] = ("تعليمي: مش خبر. الطلب بيتقاس على يوتيوب مباشرة للعبارة نفسها، مش على "
                           "قايمة الترندينج — محدش بيدوّر «%s» كخبر." % q)
        rows.append(row)
    return rows, dropped


EXPLAINER_CHANNELS = {"ulum-basita-science"}

# A fixed reading list, not today's ranking. The owner's decision, 2026-12-11: the channel cannot be a
# hostage of a table that is football one day and drama the next. These are science subjects whose
# Arabic Wikipedia articles are read every day; the pageviews are read per article and a subject above
# the floor becomes a candidate. Nothing here is a headline, so no publication date and no outlet count
# is invented for it: what is measured is that people read the subject, and the YouTube number for the
# question about it.
SCIENCE_SUBJECTS = [
    ("السماء", "ليه السما زرقا؟"),
    ("النوم", "إيه اللي بيحصل في الدماغ وقت النوم؟"),
    ("بعوض", "إزاي البعوضة بتلاقي دمك؟"),
    ("ثقب أسود", "إيه اللي بيحصل جوه الثقب الأسود؟"),
    ("انقراض الديناصورات", "إزاي انقرضت الديناصورات؟"),
    ("احتباس حراري", "إيه اللي بيحصل للأرض مع الاحتباس الحراري؟"),
    ("الجهاز المناعي", "إزاي جهاز المناعة بيدافع عن الجسم؟"),
    ("لقاح", "إزاي اللقاح بيشتغل؟"),
    ("حمض نووي ريبوزي منقوص الأكسجين", "إيه اللي بيعمله الحمض النووي في جسمك؟"),
    ("خلايا جذعية", "إيه فايدة الخلايا الجذعية؟"),
    ("زلزال", "ليه بتحصل الزلازل؟"),
    ("بركان", "إزاي بيحصل البركان؟"),
    ("مياه جوفية", "منين بتيجي المياه الجوفية؟"),
    ("أوزون", "إيه اللي بيحصل في طبقة الأوزون؟"),
    ("نظرية النسبية", "إيه معنى النظرية النسبية؟"),
    ("ميكانيكا الكم", "إيه اللي بتقوله ميكانيكا الكم؟"),
    ("جاذبية", "ليه الأرض بتجذب الأشياء؟"),
    ("ضوء", "إزاي الضوء بيوصلنا من الشمس؟"),
    ("صوت", "ليه الصوت بيسمع أسرع في الماء؟"),
    ("طاقة شمسية", "إزاي بنحوّل ضوء الشمس لكهرباء؟"),
    ("طاقة نووية", "إزاي المفاعل النووي بيشتغل؟"),
    ("سرطان", "إزاي بيبدأ السرطان في الجسم؟"),
    ("فيروس", "إيه الفرق بين الفيروس والبكتيريا؟"),
    ("بكتيريا", "إزاي البكتيريا بتنفع أو بتضر؟"),
    ("مجرة", "إيه اللي موجود في مجرتنا؟"),
    ("المريخ", "ليه بنبعت مركبات للمريخ؟"),
    ("القمر", "ليه القمر بيغيّر شكله؟"),
    ("انتقاء طبيعي", "إزاي الانتقاء الطبيعي بيشتغل؟"),
    ("حفرية", "إزاي بتتكوّن الحفرية؟"),
    ("نحل العسل", "إزاي النحل بيعمل العسل؟"),
    ("دماغ", "إزاي الدماغ بيخزّن الذاكرة؟"),
    ("هرمون", "إيه اللي بتعمله الهرمونات؟"),
    ("إنزيم", "إزاي الإنزيمات بتسرّع التفاعل؟"),
    ("أيض", "إيه اللي بيحصل في الأيض؟"),
    ("تلوث الهواء", "إيه اللي بيعمله تلوث الهواء في الرئة؟"),
    ("محيط", "إيه اللي بيحصل في أعماق المحيط؟"),
    ("شعاب مرجانية", "ليه الشعاب المرجانية بتموت؟"),
    ("مناعة", "إزاي الجسم بيكتسب المناعة؟"),
    ("تغير المناخ", "إيه اللي بيتغير في مناخ الأرض؟"),
    ("كيمياء", "إيه اللي بيحصل في التفاعل الكيميائي؟"),
]
SCIENCE_VIEWS_FLOOR = 2000  # reads over the pageviews window; below it the subject is not being read


# The owner's decision, 2026-12-11 (second call): we publish on YouTube, so the demand that matters is
# YouTube's. The question seeds are real completed questions, the number is the median views of the
# videos for that exact question, and a video that does not answer the question does not count. The
# encyclopedia article is the page the row is checked against - it does not have to pass a read floor.
SCIENCE_QUESTION_FRAMES = ["ليه", "إزاي", "إيه اللي بيحصل لما"]
# A question whose everyday meaning is a different subject is not a science question: «ليه الكهرباء
# بتموت» is a power cut, and the encyclopedia article about electricity does not cover it. The owner's
# rule, 2026-12-11: the check has to happen before the row passes, not after reading the page.
SCIENCE_QUESTION_REJECT = ["بتموت", "بتقطع", "بتغلى", "فاتورة", "سعر", "انقطاع", "مش بتنزل",
                           "بتخلص", "بتضعف", "بتزيد", "بتقل", "مش بتشتغل", "بتوقف"]
SCIENCE_QUESTION_MIN_VIEWS = 500
SCIENCE_QUESTION_WORDS = [
    "السماء", "الدماغ", "النوم", "البعوض", "الديناصورات", "الثقب الأسود", "الزلازل", "البراكين",
    "اللقاح", "المناعة", "البحر", "النجوم", "المجرة", "المريخ", "القمر", "السرطان", "الفيروسات",
    "البكتيريا", "النحل", "النمل", "الملح", "السكر", "الطاقة", "الضوء", "الصوت", "الجاذبية",
    "الكهرباء", "المناخ", "التلوث", "الأوزون", "الحفريات", "الخلايا", "الدم", "القلب", "الهرمونات",
    "الذاكرة", "الأحلام", "الانقراض", "المحيط", "الأمطار", "الحرارة", "البرق", "الصدأ", "العفن",
]


def science_question_seed(cache, counters, log):
    """Science questions people actually type, measured on YouTube, checked against a page."""
    rows, dropped = [], []
    seen = set()
    counters.setdefault("pageviews", 0)
    for frame in SCIENCE_QUESTION_FRAMES:
        for word in SCIENCE_QUESTION_WORDS:
            try:
                sug = suggest_probe(cache, "%s %s" % (frame, word), "ar", "EG")
            except Exception as e:  # noqa: BLE001
                log.fail("science_question", "suggest", word[:30], e)
                continue
            counters["suggest"] += 1
            _count_error(counters, "science_question", sug.get("endpoint"), sug.get("error"))
            for q in (sug.get("items") or [])[:4]:
                q = (q or "").strip()
                if not q or q in seen or not q.startswith(frame) or len(q.split()) < 3:
                    continue
                if any(cue in q for cue in SCIENCE_QUESTION_REJECT):
                    dropped.append({"question": q, "reason": "the everyday meaning is not the science one"})
                    continue
                seen.add(q)
                yr = youtube_recent(cache, counters, q)
                median = (yr or {}).get("views_median_7d")
                titles = (yr or {}).get("titles") or []
                matched, counts = story_words_in_titles(titles, q)
                if not median or median < SCIENCE_QUESTION_MIN_VIEWS or not matched:
                    dropped.append({"question": q, "median": median,
                                    "reason": ("no video for it names the question's own words"
                                               if median else "no week of videos came back for it")})
                    continue
                pv = pageviews_for_article(cache, word, "ar")
                counters["pageviews"] += 1
                article = "https://ar.wikipedia.org/wiki/%s" % urllib.parse.quote(word.replace(" ", "_"))
                rows.append({
                    "source": "demand_seed", "seed_source": "explainer_question",
                    "topic": q, "topic_en": None, "title_ar": q, "field": "science",
                    "score": None, "rank": None, "opportunity": None,
                    "route_to": "ulum-basita-science", "target_blog": "ulum-basita-science",
                    "fit": _fit_block(fit_for(q, None, "science"), "ulum-basita-science", "science"),
                    "sites": None,
                    "channel": {"slug": "ulum-basita-science", "language": "ar",
                                "basis": "the explainer channel for science questions",
                                "note": "an explainer question, not an event"},
                    "search": {"phrase": q, "seed": word, "needle": None, "phrase_probes": [],
                               "note": ("a completed question from Google Suggest, measured on the videos "
                                        "for the question itself")},
                    "volume": {"value": median, "number": median, "type": "youtube_median_views_7d",
                               "locale": "EG", "endpoint": (yr or {}).get("endpoint"),
                               "fetched_at": (yr or {}).get("fetched_at"),
                               "matched": "median views of the videos for this question"},
                    "volume_note": None, "arabic_volume": None,
                    "match": "strong",
                    "match_basis": "the videos for the question carry its own words",
                    "story_match": {"eligible": True, "matched_words": matched,
                                    "matched_in_videos": counts, "videos_read": len(titles),
                                    "basis": ("the videos for this question answer it: %s"
                                              % ", ".join(matched[:3]))},
                    "why_it_can_rank": ("سؤال كامل من Suggest، وفيديوهات الأسبوع بتجاوبه فعلًا: %s وسيط "
                                        "مشاهدات في 7 أيام. الصفحة المرجعية: مقال «%s» على ويكيبيديا "
                                        "العربية." % (format(median, ","), word)),
                    "source_url": article, "source_url_kind": "article",
                    "suggest": None, "demand_locales": ["ar-EG"], "unavailable": [],
                    "attention": {"article": word, "views_7d": pv.get("views"), "days": pv.get("days"),
                                  "endpoint": pv.get("endpoint")},
                })
    counters.setdefault("science_question_seed", {}).update(
        {"questions_seen": len(seen), "rows": len(rows), "dropped": len(dropped)})
    return rows, dropped


def science_pageviews_seed(cache, counters, log):
    """Science subjects read on Arabic Wikipedia today, from a fixed list rather than today's ranking."""
    rows, dropped = [], []
    counters.setdefault("pageviews", 0)
    for title, question in SCIENCE_SUBJECTS:
        try:
            pv = pageviews_for_article(cache, title, "ar")
        except Exception as e:  # noqa: BLE001
            log.fail("science_seed", "article pageviews", title[:40], e)
            continue
        counters["pageviews"] += 1
        _count_error(counters, "pageviews", pv.get("endpoint"), pv.get("error"))
        views = pv.get("views")
        if not isinstance(views, int) or views < SCIENCE_VIEWS_FLOOR:
            dropped.append({"article": title, "views": views,
                            "reason": ("read %s times, below the %d floor" % (views, SCIENCE_VIEWS_FLOOR))
                            if isinstance(views, int) else ("no pageviews came back: %s"
                                                            % (pv.get("error") or pv.get("miss")))})
            continue
        article_url = "https://ar.wikipedia.org/wiki/%s" % urllib.parse.quote(title.replace(" ", "_"))
        rows.append({
            "source": "demand_seed", "seed_source": "explainer_pageviews",
            "topic": question, "topic_en": None, "title_ar": question, "field": "science",
            "score": None, "rank": None, "route_to": "ulum-basita-science",
            "target_blog": "ulum-basita-science",
            "fit": _fit_block(fit_for(question, None, "science"), "ulum-basita-science", "science"),
            "sites": None,
            "channel": {"slug": "ulum-basita-science", "language": "ar",
                        "basis": "the explainer channel for science subjects",
                        "note": "an explainer subject from a fixed reading list, not an event"},
            "search": {"phrase": question, "seed": title, "needle": None, "phrase_probes": [],
                       "note": ("a subject on the science reading list, read on Arabic Wikipedia; the "
                                "demand is the YouTube number for the question about it")},
            "volume": {"value": views, "number": views, "type": "ar_wikipedia_pageviews",
                       "locale": "AR", "endpoint": pv.get("endpoint"), "fetched_at": pv.get("fetched_at"),
                       "matched": "reads of this article over the pageviews window"},
            "volume_note": None, "arabic_volume": None,
            "match": "strong", "opportunity": None,
            "match_basis": "the subject is a named encyclopedia article, not a search query",
            "why_it_can_rank": ("سؤال محدد له مقال يُقرأ: %s قراءة على ويكيبيديا العربية في %s يوم "
                                "(«%s»)، والصفحة نفسها مرجع يتأكد منه الصف. مش خبر، فمفيش وسايل ولا "
                                "تاريخ نشر." % (format(views, ","), pv.get("days"), title)),
            "source_url": article_url, "source_url_kind": "article",
            "suggest": None, "demand_locales": ["ar-EG"], "unavailable": [],
            "attention": {"article": title, "views_7d": views, "days": pv.get("days"),
                          "endpoint": pv.get("endpoint")},
        })
    counters.setdefault("science_seed", {}).update(
        {"list": len(SCIENCE_SUBJECTS), "rows": len(rows), "dropped": len(dropped),
         "floor": SCIENCE_VIEWS_FLOOR})
    return rows, dropped
EXPLAINER_FIELDS = {"science", "space", "weather"}


def explainer_seed(items, cache, counters, log):
    """Science questions for the explainer channel, taken from what Arabic readers opened.

    An explainer is not news: no outlets, no publication date, no story to match. Its seed is a
    science subject people actually read on Arabic Wikipedia today, and its demand is the YouTube
    number for the question about it. The page the subject came from is the source a reader can check
    the row against, which is the one condition the explainer path asks for.
    """
    rows, dropped = [], []
    seen = set()
    for it in items:
        for d in it.get("discovery") or []:
            sig = d.get("signal") or {}
            if sig.get("kind") != "wiki_top" or sig.get("lang") != "ar":
                continue
            title = it.get("title") or ""
            if not title or title in seen:
                continue
            field = classify(title)["field"]
            if field not in EXPLAINER_FIELDS:
                continue
            seen.add(title)
            article = sig.get("article") or ""
            if not article:
                dropped.append({"topic": title, "reason": "the article page was not recorded"})
                continue
            r = {"geo": "AR", "lang": "ar", "title": title, "seed_source": "explainer_wiki",
                 "traffic": sig.get("views"), "text": str(sig.get("views")),
                 "trend_rank": sig.get("rank"), "endpoint": d.get("endpoint"),
                 "fetched_at": d.get("fetched_at"), "article": article}
            try:
                res = _seed_row(title, r, cache, counters, log)
            except Exception as e:  # noqa: BLE001
                log.fail("explainer_seed", "science subject", title[:40], e)
                counters["demand_seed_failed"] = counters.get("demand_seed_failed", 0) + 1
                continue
            row, skip = (res if isinstance(res, tuple) and len(res) == 2 else (res, None))
            if not row:
                dropped.append(skip or {"topic": title, "reason": "the seed row was empty"})
                continue
            row["route_to"] = "ulum-basita-science"
            row["target_blog"] = "ulum-basita-science"
            row["seed_source"] = "explainer_wiki"
            row["channel"] = {"slug": "ulum-basita-science", "language": "ar",
                              "basis": "the explainer channel for science subjects",
                              "note": "an explainer row: a subject people read about, not an event"}
            row["source_url"] = article
            row["source_url_kind"] = "article"
            row["fit"] = _fit_block(fit_for(title, None, field), "ulum-basita-science", field)
            rows.append(row)
    counters.setdefault("explainer_seed", {})["candidates"] = len(seen)
    counters["explainer_seed"]["rows"] = len(rows)
    counters["explainer_seed"]["dropped"] = len(dropped)
    return rows, dropped


def demand_seed(items, traffic_map, cache, counters, log, wiki_map=None):
    """Demand first: what people are searching today, carried to a topic instead of the other way.

    Google Trends publishes what is being searched in each geography with an approximate traffic
    figure, so every one of those queries is demand that exists before we write anything. The path
    starts there: the query, the country and language it is being searched in, what Google completes
    it to, whether one of our properties can carry it, and what already competes with it. A trending
    query that fits no property is counted and listed, not dressed up as a row.
    """
    # both counters exist on every pass, so a zero is a reading and not a missing key
    counters.setdefault("demand_seed_ok", 0)
    counters.setdefault("demand_seed_failed", 0)
    # a drop with no counter is a hole in the book: the seed layer loses a candidate three ways and
    # only two of them were ever counted, so "fewer seeds than last pass" arrived with no reason
    # attached. Every path out of the loop below leaves a mark here.
    drop = counters.setdefault("demand_seed_drop", {})
    cands = [(q, r) for q, r in traffic_map.items() if r.get("geo") in DEMAND_SEED_GEOS]
    cands.sort(key=lambda x: -(x[1].get("traffic") or 0))
    # what Arabic readers actually opened comes first: one pass built 1 row out of 30 Arabic-geo
    # trending queries, while the Arabic Wikipedia top-read table put 45 articles on a property in
    # the same day. The cap is shared, so the order decides which layer gets to use it.
    wiki_cands = list((wiki_map or {}).items())
    wiki_cands.sort(key=lambda x: -(x[1].get("traffic") or 0))
    cands = wiki_cands + cands
    rows, unmatched = [], []
    # the English seed is its own layer: it does not compete for the trending cap, because it is not a
    # trending query and the cap exists to divide trending queries between Trends and Wikipedia
    eng_rows, eng_dropped = english_seed(cache, counters, log)
    exp_rows, exp_dropped = explainer_seed(items, cache, counters, log)
    q_rows, q_dropped = science_question_seed(cache, counters, log)
    exp_rows.extend(q_rows)
    eng_rows.extend(exp_rows)
    counters.setdefault("explainer_seed_dropped", []).extend(
        [{"topic": d.get("topic"), "reason": d.get("reason")} for d in exp_dropped][:10])
    rows.extend(eng_rows)
    for d in eng_dropped:
        drop["english_no_property"] = drop.get("english_no_property", 0) + 1
    for q, r in cands:
        if len(rows) >= DEMAND_SEED_CAP:
            drop["cap"] = 1
            break
        try:
            res = _seed_row(q, r, cache, counters, log)
            # the seed row's own return shape is a pair, but a bare dict is still a row: unpacking a
            # dict raised ValueError on every successful seed and threw the whole trending layer away
            if isinstance(res, tuple) and len(res) == 2:
                row, skip = res
            else:
                row, skip = res, None
        except Exception as e:  # noqa: BLE001
            log.fail("demand_seed", "trending query", q[:40], e)
            counters["demand_seed_failed"] = counters.get("demand_seed_failed", 0) + 1
            drop["exception"] = drop.get("exception", 0) + 1
            continue
        if row:
            pol, why_pol = political_subject(row.get("topic"), row.get("field"))
            if pol:
                row["excluded_political"] = why_pol
                drop["political"] = drop.get("political", 0) + 1
                continue
            rows.append(row)
        elif skip:
            unmatched.append(skip)
            drop["no_property"] = drop.get("no_property", 0) + 1
        else:
            drop["empty"] = drop.get("empty", 0) + 1
    # the seed layer threw every row away for weeks and the failure read as a network error, so the
    # pass counts what it produced as well as what it lost
    counters["demand_seed_ok"] = counters.get("demand_seed_ok", 0) + len(rows)
    by_src = counters.setdefault("demand_seed_by_source", {})
    for r in rows:
        src = r.get("seed_source") or "google_trends"
        by_src[src] = by_src.get(src, 0) + 1
    return rows, unmatched


EVENT_MERGE_JACCARD = 0.6  # this much shared wording means two outlets writing one event


def _event_tokens(text):
    """The words that identify the event, spelled the way the rest of the engine compares Arabic.

    _norm_words drops the article and the short particles, so «الشيخ» and «شيخ» meet here; without that
    two outlets writing one story kept two places in the list.
    """
    return {w for w in _norm_words(text or "") if w not in STOP and w not in GENERIC_WORDS}


def _merge_same_event(rows):
    """One row per event: two outlets writing the same story are one topic carrying both sources.

    The row keeps the wider week (the rows arrive sorted by it) and gains the other row's coverage, so
    the list does not spend two places on one piece of news and the sources stay with the topic.
    """
    out = []
    for r in rows:
        toks = _event_tokens("%s %s" % (r.get("topic") or "", r.get("topic_en") or ""))
        hit = None
        qid = ((r.get("seed_entity") or {}).get("qid"))
        for k in out:
            shared = toks & k["_toks"]
            union = toks | k["_toks"]
            same_event = bool(union) and (len(shared) / float(len(union))) >= EVENT_MERGE_JACCARD
            # two headlines that only share the name still describe one event when they are about the
            # same Wikidata entity and agree on three content words beside it
            if not same_event and qid and qid == (k.get("seed_entity") or {}).get("qid") and len(shared) >= 3:
                same_event = True
            if same_event:
                hit = k
                break
        if hit is None:
            r["_toks"] = toks
            out.append(r)
            continue
        hit.setdefault("merged_from", []).append({"topic": r.get("topic"),
                                                  "topic_en": r.get("topic_en"),
                                                  "target_blog": r.get("target_blog")})
        cov = hit.setdefault("coverage", {"sources": [], "external": []})
        for field in ("sources", "external"):
            have = cov.setdefault(field, [])
            for src in ((r.get("coverage") or {}).get(field) or []):
                if src not in have:
                    have.append(src)
    for r in out:
        r.pop("_toks", None)
    return out


COUNTRY_QIDS = {"Q6256", "Q3624078", "Q7275"}  # country, sovereign state, state
HUMAN_QIDS = {"Q5"}  # human


def _event_age_hours(b):
    """How old the story's newest publication date is, from the signals that carried it."""
    best = None
    for sig in (b or {}).get("discovery") or []:
        p = (sig.get("signal") or {}).get("pub_date")
        a = age_hours(p) if p else None
        if a is not None and (best is None or a < best):
            best = a
    return best


def _entity_kind(ent):
    """Country or person, when Wikidata says so: a seed that names one measures fame, not a story."""
    q = set((ent or {}).get("instance_of") or [])
    if q & COUNTRY_QIDS:
        return "country"
    if q & HUMAN_QIDS:
        return "person"
    return None


OUTSIDE_CACHE_PATH = os.path.join(DATA, "cache", "outside.json")


def outside_archive(items, cap=30, workers=3, attempt_cap=60):
    """Rows measured from headlines that did not come from our own archive.

    The owner's objection on 2026-12-11 was exact: 104 of 105 ready rows were questions we wrote from
    titles we had already published, so the engine was feeding production from its archive instead of
    from the world. This path reads the world feeds only - an outlet's own headline, in its own
    language - and keeps a row only when a number was actually measured for it:

      the entity the headline names (Wikidata), the Arabic article behind that entity, its reads over
      two weeks and the change against the week before, how many outlets in this pass carry the same
      story, the language, the outlet and endpoint that brought it, and when it was measured.

    A headline whose entity cannot be resolved is not emitted: an unmeasured row is not a trend row.
    """
    _t0 = time.time()
    cache = load_json(OUTSIDE_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    counters = {"wikidata": 0, "pageviews": 0, "errors": 0, "wikidata_no_entity": 0}
    cache_hits = [0]
    heads = []
    for it in items or []:
        for d in (it.get("discovery") or []):
            sig = d.get("signal") or {}
            if sig.get("kind") == "world_feed" and sig.get("link"):
                heads.append((it.get("title_original") or it.get("title") or "", sig, it))
                break
    def _keys(t):
        return (_tokens(t) | set()) - GENERIC_WORDS
    keyed = [(t, sig, it, _keys(t)) for t, sig, it in heads if t]
    rows, tried = [], 0
    # The owner's objection on 2026-12-11, second round: three measured rows out of 108 is not a pick
    # problem, it is a measurement rate problem. The first version walked the headlines one at a time -
    # 40 attempts in 36.5 seconds - so the archive never gets measured. This runs the same work in a
    # small pool: six at a time, 200 attempts a pass, which is the same rate per request and a much
    # shorter wall clock. A miss is cheap and cached; the pass keeps going.
    lock = threading.Lock()

    def _job(entry):
        title, sig, _it, keys = entry
        with lock:
            counters["in_flight"] = counters.get("in_flight", 0) + 1
        pv = verified_pageviews(cache, counters, title, (sig.get("lang") or "en")[:2])
        return title, sig, keys, pv

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_job, e) for e in keyed[:attempt_cap]]
        for f in as_completed(futs):
            if len(rows) >= cap:
                for _f in futs:
                    _f.cancel()
                break
            try:
                title, sig, keys, pv = f.result()
            except Exception as e:  # noqa: BLE001
                counters["errors"] = counters.get("errors", 0) + 1
                log_note = repr(e)[:120]
                continue
            tried += 1
            if pv.get("cached"):
                cache_hits[0] += 1
            if pv.get("views") is None:
                continue
            outlets = {sig.get("outlet")} if sig.get("outlet") else set()
            for t2, sig2, _it2, k2 in keyed:
                if len(k2 & keys) >= 2 and sig2.get("outlet"):
                    outlets.add(sig2.get("outlet"))
            rows.append({
                "topic": title, "language": sig.get("lang"),
                "entity": (pv.get("entity") or {}),
                "article": pv.get("article"),
                "views": pv.get("views"), "views_prev": pv.get("views_prev"),
                "change_pct": pv.get("change_pct"), "window_days": pv.get("days") or 14,
                "outlets": len(outlets), "outlet_names": sorted(outlets)[:6],
                "source": {"outlet": sig.get("outlet"), "endpoint": None,
                           "link": sig.get("link"), "published_at": sig.get("published_at")},
                "measured_at": pv.get("fetched_at") or now_iso(),
                "pageviews_endpoint": pv.get("endpoint"),
            })
    try:
        write_json(OUTSIDE_CACHE_PATH, cache)
    except Exception:  # noqa: BLE001
        pass
    return {"count": len(rows), "headlines_seen": len(keyed), "tried": tried,
            "attempt_cap": attempt_cap, "workers": workers,
            "cap_hit": bool(tried >= attempt_cap and len(rows) < cap),
            "cache_hits": cache_hits[0], "elapsed_seconds": round(time.time() - _t0, 1),
            "no_entity": counters.get("wikidata_no_entity", 0),
            "note": ("rows measured on world-feed headlines only: the estate's own published titles and "
                     "its question lists are not in this path. A row is emitted only with a measured "
                     "pageview number, the entity it resolved to, the outlets carrying it, its language, "
                     "the source that brought it and the time it was measured."),
            "rows": rows}


ARTICLE_CACHE_PATH = os.path.join(DATA, "cache", "articles.json")
# the same floor the app uses for a pick: a subject below it is not demand worth acting on
ARTICLE_DEMAND_FLOOR = 1000

# Words that describe rather than name. The owner's finding on 2026-12-11: a video about a tarantula
# hunt carries «عملاقة», so «الحيوانات العملاقة» matched an article about a cat the size of a house and
# reported 152,214 views of somebody else's subject. A match has to be on the name, and a name is at
# least two distinctive words.
GENERIC_DESCRIPTIVE = {"عملاقة", "عملاق", "ضخم", "ضخمة", "كبيرة", "كبير", "روتين", "جديد", "جديدة",
                       "أفضل", "احسن", "أحسن", "غريب", "غريبة", "عجيبة", "عجيب", "مذهل", "مذهلة",
                       "غامض", "غامضة", "يومي", "يومية", "سري", "سريعة", "حقيقي", "حقيقية",
                       "الاول", "الأول", "الاولى", "الأولى", "أغلى", "أقوى", "أشهر", "أكبر",
                       "أصغر", "الكبير", "الصغير", "شاهد", "بالفيديو", "صور"}


def distinctive_match(titles, subject, lang="ar"):
    """Two of the subject's distinctive words in one video title, in the article's own language.

    The rule the owner set on 2026-12-11, after a tarantula hunt and a Lao channel were behind a 152,214
    figure for an article about a cat the size of a house:
      1. take the subject (the name, as the article path already does);
      2. drop the words that describe rather than name;
      3. require two of the remaining words in one video title, not one;
      4. only count video titles in the article's own language;
      5. and the sample still has to reach ten after those filters.
    """
    generic = {g for x in GENERIC_DESCRIPTIVE for g in _norm_words(x)}
    words = [w for w in _norm_words(subject or "") if len(w) >= 3 and w not in generic]
    if len(words) < 2:
        return {"eligible": False, "words": words, "matched_titles": 0,
                "basis": "the subject has fewer than two distinctive words, so a match would be a "
                         "description rather than a name"}
    hits = []
    for t in titles or []:
        arabic = bool(re.search(r"[\u0600-\u06ff]", t or ""))
        want_ar = (lang or "ar")[:2] != "en"
        if want_ar and not arabic:
            continue
        if not want_ar and arabic:
            continue
        vw = set(_norm_words(t))
        got = [w for w in words if w in vw]
        if len(got) >= 2:
            hits.append((t, got))
    return {"eligible": bool(hits), "words": words, "matched_titles": len(hits),
            "example": (hits[0][0][:90] if hits else None),
            "basis": (("%d video titles carry two of the subject's distinctive words (%s)"
                       % (len(hits), ", ".join(hits[0][1][:3]))) if hits else
                      "no video title in the article's language carries two of the subject's "
                      "distinctive words")}


def article_candidates(cap=150, workers=3):
    """Candidates generated from the estate's own published articles, then measured.

    The owner's finding on 2026-12-11: one grade-A row in 108, and the 107 were generic phrases
    («ذكاء اصطناعي», «تعلم الإنجليزية») that can never become a story however well they are measured.
    A published article is already a specific subject with a question and an angle in it, so this path
    starts there instead of at a keyword: the article's own title is the phrase, the channel that
    published it is the channel that takes it, and the number is measured afterwards.

    Each row records the article URL, the phrase, the median views of the last seven days of videos for
    that phrase, how many video titles carry a word that names the subject, the channel, and when it was
    measured. A cursor in the cache moves through the archive, so a pass reads new articles rather than
    the same twenty-five every time.
    """
    cache = load_json(ARTICLE_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    snap = load_json(ESTATE_CACHE_PATH, {}) or {}
    items = [i for i in (snap.get("items") or []) if i.get("title") and i.get("url")]
    if not items:
        return {"count": 0, "measured": 0, "eligible": 0, "rows": [],
                "note": "no estate snapshot on disk, so no article could be read"}
    # url host -> property slug, so a row names the channel that published the article
    hosts = {}
    for slug, p in (PROPERTIES or {}).items():
        try:
            hosts[urllib.parse.urlsplit(p.get("url") or "").netloc] = slug
        except Exception:  # noqa: BLE001
            continue
    cur = int(cache.get("cursor") or 0) % max(1, len(items))
    window = [items[(cur + i) % len(items)] for i in range(min(cap, len(items)))]
    counters = {"youtube": 0, "errors": 0}
    lock = threading.Lock()

    def _subject(title):
        """The thing the article is about, with the question form taken off.

        The owner's finding on 2026-12-11: matching a video against the whole question measures the
        wording, not the demand. A video about «الصابون» is demand for an article called «ليه الصابون
        ينضف؟». The question words and the question mark are removed; what is left is the subject the
        article and the video can share.
        """
        t = (title or "").strip()
        t = re.sub(r"[؟?]+\s*$", "", t).strip()
        for lead in ("ليه ", "لماذا ", "إزاي ", "ازاي ", "كيف ", "ماذا ", "ما هو ", "ما هي ", "هل ",
                     "ايه ", "إيه ", "why ", "how ", "what "):
            if t.lower().startswith(lead):
                t = t[len(lead):].strip()
                break
        # the owner's decision, 2026-12-11: search the name. Anything after a colon or a comma is the
        # second half of the title («حاجز الدم والدماغ: ما هو، ولماذا يتعطل…» searched whole returned
        # zero videos; the name alone returned 32).
        for cut in (":", "،", " - "):
            if cut in t:
                t = t.split(cut)[0].strip()
        return t

    def _job(it):
        title = (it.get("title") or "").strip()
        if len(title) < 8:
            return None
        # The owner's decision on 2026-12-11: the measured phrase is the subject, not the question.
        # A five-word question returns four videos because the search is narrow, not because the demand
        # is absent, and a verdict on four videos is not a verdict. The full title is still matched
        # against the same video set, so the two numbers are comparable on one sample.
        subject = _subject(title) or title
        _lang = topic_lang(title) or "ar"
        yr = youtube_recent(cache, counters, subject)
        titles = (yr or {}).get("titles") or []
        # A verb narrows the search as much as a question does: «الصابون بينضف» returned one video while
        # the name alone is the subject people search. When the sample is under ten, drop the last word
        # once and search again - measured, not guessed, and never more than one step.
        shortened = False
        if ((yr or {}).get("videos_7d") or 0) < 10 and len(subject.split()) > 1:
            short = " ".join(subject.split()[:-1])
            yr2 = youtube_recent(cache, counters, short)
            if ((yr2 or {}).get("videos_7d") or 0) > ((yr or {}).get("videos_7d") or 0):
                subject, yr, shortened = short, yr2, True
                titles = (yr or {}).get("titles") or []
        matched, counts = story_words_in_titles(titles, title)
        s_matched, s_counts = story_words_in_titles(titles, subject) if subject else ([], {})
        return {"topic": title, "phrase": subject,
                "channel": hosts.get(urllib.parse.urlsplit(it.get("url") or "").netloc),
                "channel_label": it.get("where"),
                "article_url": it.get("url"),
                "views_median_7d": (yr or {}).get("views_median_7d"),
                "videos_7d": (yr or {}).get("videos_7d"),
                "story_match": {"eligible": bool(matched), "matched_words": matched,
                                "matched_in_videos": counts, "videos_read": len(titles)},
                # the second measure sits beside the first and replaces nothing: a video about the
                # subject is demand for the subject, whether or not it repeats the question's wording
                "subject": subject, "shortened": shortened,
                "distinctive": distinctive_match(titles, subject, _lang),
                "subject_match": {"eligible": bool(s_matched), "matched_words": s_matched,
                                  "matched_in_videos": s_counts, "videos_read": len(titles)},
                "measured_at": (yr or {}).get("fetched_at") or now_iso(),
                "endpoint": (yr or {}).get("endpoint"),
                "source": "published article"}
    rows = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for r in ex.map(_job, window):
            if r:
                rows.append(r)
    cache["cursor"] = (cur + len(window)) % max(1, len(items))
    try:
        write_json(ARTICLE_CACHE_PATH, cache)
    except Exception:  # noqa: BLE001
        pass
    measured = [r for r in rows if isinstance(r.get("views_median_7d"), (int, float))]
    # THE SAMPLE RULE (owner's decision, 2026-12-11): a verdict needs at least ten videos. Below that
    # the row is marked "small sample" and leaves both the numerator and the denominator - it is not
    # counted as eligible and it is not counted as ineligible either, because it was never measured.
    MIN_SAMPLE = 10
    small = [r for r in measured if (r.get("videos_7d") or len((r.get("story_match") or {}).get("videos_read") or [])) is not None
             and ((r.get("videos_7d") if isinstance(r.get("videos_7d"), int) else (r.get("story_match") or {}).get("videos_read")) or 0) < MIN_SAMPLE]
    large = [r for r in measured if r not in small]
    for r in small:
        r["sample"] = "small"
    for r in large:
        r["sample"] = "ok"
    eligible = [r for r in large if (r.get("distinctive") or {}).get("eligible")]
    eligible_subject = [r for r in large if (r.get("subject_match") or {}).get("eligible")]
    eligible_old = [r for r in large if (r.get("story_match") or {}).get("eligible")]
    # the owner's rule: a subject match does not publish anything on its own. The subject has to clear
    # the same demand floor, and the decision to act on it is his, so both counts are reported and
    # neither is used to pick anything yet.
    subject_with_demand = [r for r in eligible_subject
                           if (r.get("views_median_7d") or 0) >= ARTICLE_DEMAND_FLOOR]
    return {"count": len(rows), "measured": len(measured), "eligible": len(eligible),
            "small_sample": len(small), "large_sample": len(large), "min_sample": MIN_SAMPLE,
            "eligible_subject": len(eligible_subject),
            "eligible_old_single_word": len(eligible_old),
            "subject_with_demand": len(subject_with_demand),
            "demand_floor": ARTICLE_DEMAND_FLOOR,
            "eligible_subject_rows": [{"topic": r["topic"], "subject": r.get("subject"),
                                       "views": r.get("views_median_7d"),
                                       "article": r.get("article_url")}
                                      for r in sorted(subject_with_demand,
                                                      key=lambda x: -(x.get("views_median_7d") or 0))[:15]],
            "cursor": cache["cursor"], "archive_size": len(items), "cap": cap,
            "note": ("candidates generated from the estate's own published articles, not from keywords: "
                     "the article's title is the phrase, the publishing channel is the channel that takes "
                     "it, and a row counts as eligible only when the week's video titles name the subject."),
            "rows": rows}


def demand_list(built, items, log):
    """The daily demand list: the topics people are making Arabic videos about this week.

    The axis is the last seven days on YouTube, filtered to the week before anything is counted: how
    many videos the seed pulls, the median views of those videos, and the age of the newest one. The
    median rather than the sum, because a sum over all history measures the fame of the words and one
    hit video carries it. A row where a single video holds most of the week's views, or whose seed names
    a country or a person, leaves the list with its reason written down instead of being ranked on a
    name. Google Trends is not the axis: it answers HTTP 429 to this environment, and the attempt is
    recorded in source_ledger rather than dressed up.
    """
    field_blocks = blocked_field_entries()
    field_blocked = []
    hashtag_blocked = []
    mystery_blocked = []
    named_blocks, _nb = blocked_entries()
    named_blocked = []
    note = ("one row per topic with the last seven days measured on YouTube in Arabic: videos made this "
            "week, the median views of those videos, and the age of the newest one. The order is that "
            "median, not a sum, because one hit video is a name and a spread of videos is a topic. A row "
            "whose week leans on one video, or whose seed names a country or a person, is listed as "
            "excluded with its reason and is not taken. Volume stays the Arabic Suggest count beside it, "
            "never zero when unmeasured.")
    cache = load_json(DEMAND_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    traffic_map = trends_traffic(items)
    wiki_map = wiki_demand(items)
    counters = {"suggest": 0, "youtube": 0, "gnews": 0, "errors": 0, "pageviews": 0}
    PROBE_FAILURES.clear()
    seed_rows, unmatched = demand_seed(items, traffic_map, cache, counters, log, wiki_map)
    rows, no_channel, kept, excluded, no_arabic = [], [], [], [], []
    tried = 0
    budget = min(len(built), DEMAND_TOPICS + DEMAND_BACKFILL)

    def _consider(r, b=None):
        """Measure the week on a row, then decide whether it is a topic or just a name."""
        rows.append(r)
        if r.get("match") != "strong":
            return
        ph = (r.get("search") or {}).get("phrase") or r.get("topic")
        yr = youtube_recent(cache, counters, ph) if ph else None
        r["yt_recent"] = yr
        vol = r.get("volume") or {}
        median = (yr or {}).get("views_median_7d")
        titles = (yr or {}).get("titles") or []
        matched, matched_counts = story_words_in_titles(
            titles, r.get("topic") or r.get("title_ar") or "")
        r["story_match"] = {
            "eligible": bool(matched),
            "matched_words": matched,
            "matched_in_videos": matched_counts,
            "videos_read": len(titles),
            "basis": (("the videos for this phrase carry a word that names this story: %s"
                       % ", ".join("%s (%d of %d videos)" % (w, matched_counts.get(w, 0), len(titles))
                                   for w in matched[:3]))
                      if matched else
                      ("none of the %d video titles carries a word that names this story: the number is "
                       "the search phrase's, not the story's" % len(titles)))}
        st = (b or {}).get("standing") or {}
        r["standing_ok"] = st.get("ok")
        r["standing_basis"] = st.get("basis")
        # the question is asked about the same wording the row's number was measured on, not about the
        # row's longest word: a seed of «القاهرة» asks about the city while the story is the university
        r["question_demand"] = question_demand(cache, counters, ph,
                                               r.get("field"))
        r["axes"] = {
            "rank": {"axis": "youtube_views_7d_median" if median is not None else "suggest_completions",
                     "phrase": ph,
                     "scope": "story" if matched else "query",
                     "scope_basis": r["story_match"]["basis"],
                     "scope_note": ("the number is the median views of the YouTube results for the search "
                                    "phrase «%s», and the videos behind it %s."
                                    % (ph or "", "name this story" if matched else
                                       "never name this story: it is the phrase's number, not the story's")),
                     "value": median if median is not None else vol.get("number"),
                     "unit": "views" if median is not None else (vol.get("type") or "completions"),
                     "endpoint": (yr or {}).get("endpoint") if median is not None else vol.get("endpoint"),
                     "fetched_at": (yr or {}).get("fetched_at") if median is not None else vol.get("fetched_at"),
                     "error": (yr or {}).get("error")},
            "volume": {"axis": vol.get("type"), "value": vol.get("number"),
                       "endpoint": vol.get("endpoint"), "fetched_at": vol.get("fetched_at"),
                       "note": "the Arabic demand number shown beside the row; it does not set the order"},
        }
        r["demand_axis"] = r["axes"]["rank"]["axis"]
        ent = wikidata_entity(cache, ph, "ar", want_kind=True) if ph else {}
        counters["wikidata"] = counters.get("wikidata", 0) + 1
        kind = _entity_kind(ent)
        r["seed_entity"] = {"name": ph, "qid": ent.get("qid"), "label": ent.get("label"),
                            "kind": kind, "label_match": ent.get("label_match"),
                            "instance_of": ent.get("instance_of"),
                            "wikidata_endpoint": ent.get("endpoint")}
        if kind in ("country", "person"):
            r["excluded_reason"] = ("the seed names a %s, so the number would be the fame of the name, "
                                    "not demand for a story" % kind)
            excluded.append(r)
            return
        # coverage means a news outlet carried the story: the property search is a Google News query over
        # the open web, so what matters is who wrote the piece, not which of our queries found it. A
        # channel upload of our own lesson counts for nothing here.
        sigs = []
        for sig in (b or {}).get("discovery") or []:
            src = sig.get("source") or ""
            outlet = ((sig.get("signal") or {}).get("outlet") or "").strip()
            news = (not src.startswith("pnews_")) or (bool(outlet) and outlet.lower() != "youtube")
            sigs.append({"source": src, "outlet": outlet, "counts_as_coverage": bool(news)})
        srcs = sorted({x["source"] for x in sigs if x["source"]})
        external = sorted({x["source"] for x in sigs if x["counts_as_coverage"] and x["source"]})
        outlets = sorted({x["outlet"] for x in sigs if x["counts_as_coverage"] and x["outlet"]})
        r["coverage"] = {"sources": srcs, "external": external, "outlets": outlets}
        if b is not None and not external:
            r["excluded_reason"] = ("no news outlet carried this story: only our own channel or an "
                                    "unattributed feed, so it is a lesson or a catalogue post, not news")
            excluded.append(r)
            return
        ea = _event_age_hours(b)
        r["event_age_hours"] = ea
        if ea is not None:
            # What production needs is the age of the story, so an old event is not written up as
            # today's news. The feed carries publication dates, not the event's own date, so the
            # field says which one it is instead of pretending to know the other.
            r["event_date"] = (datetime.now(timezone.utc)
                               - timedelta(hours=ea)).strftime("%Y-%m-%dT%H:%M:%SZ")
            r["age_days"] = round(ea / 24.0, 2)
            r["date_basis"] = ("newest publication date among the signals that carried the story; "
                               "the event's own date is not in the feed")
        if b is not None and ea is None:
            r["excluded_reason"] = "no publication date on the story: nothing says it is this week's event"
            excluded.append(r)
            return
        if ea is not None and ea > DEMAND_EVENT_DAYS * 24:
            r["excluded_reason"] = ("the newest publication date for this story is %.0f hours old: not this "
                                    "week's event" % ea)
            excluded.append(r)
            return
        ss = (yr or {}).get("title_series_share")
        cs = (yr or {}).get("top_channel_share")
        if cs is not None and cs >= SERIES_SHARE_MAX:
            r["excluded_reason"] = ("%.0f%% of this week's videos come from one channel (%s): a series, not "
                                    "an event" % (cs * 100, (yr or {}).get("top_channel")))
            excluded.append(r)
            return
        if ss is not None and ss >= SERIES_SHARE_MAX:
            r["excluded_reason"] = ("%.0f%% of this week's videos share one title skeleton: a lesson series, "
                                    "not an event" % (ss * 100))
            excluded.append(r)
            return
        if yr is not None and not yr.get("error") and not yr.get("videos_7d"):
            r["excluded_reason"] = "no Arabic video about this seed in the last seven days"
            excluded.append(r)
            return
        share = (yr or {}).get("top_share_7d")
        n_week = (yr or {}).get("videos_7d") or 0
        # a share needs a set under it: over eight videos one big one is a sample, not a verdict, and
        # rows were flipping in and out of the list between passes on exactly that
        if share is not None and share > YT_TOP_SHARE_MAX and n_week >= YT_SHARE_MIN_VIDEOS:
            r["excluded_reason"] = ("one video carries %.0f%% of the last week's views on this seed: a name, "
                                    "not a topic" % (share * 100))
            excluded.append(r)
            return
        kept.append(r)

    for r in seed_rows:
        _consider(r)
    for b in built[:budget]:
        if len(kept) >= DEMAND_ROWS:
            break
        tried += 1
        # An Arabic headline is one the source published in Arabic. A machine translation we ran
        # ourselves is our sentence, not the channel's, so it does not make a topic a row for an
        # Arabic channel however well the script reads. The label is written where the Arabic is
        # assigned; an item that carries no label yet is not silently treated as translated, because
        # this stage runs before that assignment and a strict test here empties the whole list.
        if not is_arabic(b.get("title_ar") or "") or (
                b.get("title_ar_source") or "source") == "machine_translation:mymemory":
            no_arabic.append(b.get("title"))
            continue
        try:
            r = _demand_row(b, traffic_map, cache, counters)
        except Exception as e:  # noqa: BLE001
            log.fail("demand", "demand row", b.get("title", "")[:40], e)
            continue
        if not r:
            no_channel.append(b.get("title"))
            continue
        pol, why_pol = political_subject(r.get("topic"), r.get("field"))
        if pol:
            r["excluded_political"] = why_pol
            continue
        named = blocked_hit({"title": r.get("topic"), "title_ar": r.get("title_ar")}, named_blocks)
        if named:
            named_blocked.append({"topic": r.get("topic"), "blocked_id": named.get("id"),
                                  "reason": named.get("reason")})
            continue
        if hashtag_title(r.get("topic") or r.get("title") or r.get("title_ar")):
            hashtag_blocked.append({"topic": (r.get("topic") or "")[:120],
                                    "reason": "hashtag title: a label, not a headline"})
            continue
        if str(r.get("field") or "").strip().lower() == "mystery":
            mystery_blocked.append({"topic": (r.get("topic") or "")[:120],
                                    "reason": "field mystery: 'not known' is not a field"})
            continue
        blk = blocked_field_hit(r, field_blocks)
        if blk:
            field_blocked.append({"topic": r.get("topic"), "field": blk.get("field"),
                                  "reason": blk.get("reason")})
            continue
        r["source"] = "our list"
        _consider(r, b)
    weak = [r for r in rows if r.get("match") != "strong"]

    def _axis(r):
        m = (r.get("yt_recent") or {}).get("views_median_7d")
        eligible = ((r.get("story_match") or {}).get("eligible"))
        qd = r.get("question_demand") or {}
        asked = bool(qd.get("has_demand"))
        standing = 0 if r.get("standing_ok") else 1
        if m is None:
            tier = 3
        elif eligible and asked:
            tier = 0
        elif eligible:
            tier = 1
        else:
            tier = 2
        # the question axis decides the tier and nothing else: ten completions is a ceiling per form,
        # so every saturated row is equal on it and ordering by the number would rank the ceiling
        return (tier, standing, -(float(m) if m is not None else 0.0),
                -(r["opportunity"] if r["opportunity"] is not None else -1.0))

    kept.sort(key=_axis)
    kept = _merge_same_event(kept)
    strong = kept[:DEMAND_ROWS]

    # A row that has been handed downstream is not withdrawn the next hour because its headline left
    # the feed: production spent a cycle on it. It comes back only while its own evidence is still
    # current, and the age wins over the delivery. Every row that does not come back leaves a reason.
    delivered = _load_delivered()
    delivered_now = now_iso()
    in_list = {(r.get("topic") or "").strip() for r in strong}
    carried, carried_out = [], []
    for topic, rec in list(delivered.items()):
        if topic in in_list:
            continue
        hours = _carried_age_hours(rec)
        if hours is None:
            reason = ("no evidence age was stored with this row, so it is not carried back: a delivery "
                      "alone is not evidence that the story is still news")
        elif hours > CARRY_MAX_AGE_HOURS:
            reason = ("the story is %.0f hours old, past the %.0f-hour news window, so it leaves: being "
                      "delivered earlier is not evidence that it is still news"
                      % (hours, CARRY_MAX_AGE_HOURS))
        elif len(carried) >= CARRY_MAX_ROWS:
            reason = ("%d rows are already carried this pass; this one keeps its record and waits"
                      % CARRY_MAX_ROWS)
        else:
            row = dict(rec.get("row") or {})
            if not row:
                delivered.pop(topic, None)
                continue
            row["carried"] = {"first_delivered_at": rec.get("first_delivered_at"),
                              "last_delivered_at": rec.get("last_delivered_at"),
                              "delivered_n": rec.get("delivered_n", 1),
                              "evidence_age_hours": round(hours, 1),
                              "why": ("delivered on %s and still inside the %.0f-hour news window at %.0f "
                                      "hours old; its headline left this pass's feed, so it stays until it "
                                      "is taken or ages out"
                                      % (rec.get("first_delivered_at"), CARRY_MAX_AGE_HOURS, hours))}
            row["event_age_hours"] = round(hours, 1)
            carried.append(row)
            in_list.add(topic)
            continue
        carried_out.append({"topic": topic, "reason": reason})
        rec["dropped_reason"] = reason
        if hours is None or hours > CARRY_MAX_AGE_HOURS:
            delivered.pop(topic, None)
    strong = strong + carried
    for r in strong:
        t = (r.get("topic") or "").strip()
        rec = delivered.get(t) or {"first_delivered_at": delivered_now, "delivered_n": 0}
        rec.setdefault("first_delivered_at", delivered_now)
        rec["row"] = r
        rec["event_age_hours"] = r.get("event_age_hours")
        rec["delivered_n"] = rec.get("delivered_n", 0) + 1
        rec["last_delivered_at"] = delivered_now
        rec.pop("dropped_reason", None)
        delivered[t] = rec
    for t in [t for t, rec in delivered.items()
              if (_age_hours(rec.get("last_delivered_at")) or 0) > DELIVERED_KEEP_HOURS]:
        delivered.pop(t, None)
    _save_delivered(delivered)
    axis_rows = {}
    scope_rows = {}
    for r in kept:
        ax = (r.get("axes") or {}).get("rank") or {}
        a = ax.get("axis") or "unmeasured"
        axis_rows[a] = axis_rows.get(a, 0) + 1
        sc = ax.get("scope") or "unmeasured"
        scope_rows[sc] = scope_rows.get(sc, 0) + 1
    asked_rows = len([1 for r in kept if (r.get("question_demand") or {}).get("has_demand")])
    both_rows = len([1 for r in kept
                     if ((r.get("story_match") or {}).get("eligible"))
                     and (r.get("question_demand") or {}).get("has_demand")])
    saturated_rows = len([1 for r in kept if (r.get("question_demand") or {}).get("saturated")])
    # Trends is not used. One request is made so the ledger says what it answered today instead of
    # repeating an old status, and its result never enters the order.
    probe_seed = (((kept[0].get("search") or {}).get("phrase") if kept else None)
                  or (built[0].get("title") if built else None))
    probe = _trends_batch(cache, counters, [probe_seed], "EG", "ar") if probe_seed else {"error": "no seed"}
    source_ledger = [{"source": "google_trends_explore", "endpoint": TRENDS_EXPLORE.split("?")[0],
                      "status": 429 if probe.get("error") else 200, "error": probe.get("error"),
                      "checked_at": now_iso(), "seed": probe_seed,
                      "action": "not used as the axis; demand_axis is yt_recent",
                      "note": "the endpoint answers HTTP 429 to this environment; the axis is the recent "
                              "YouTube one until it answers, and this line is the record of the attempt"}]
    try:
        if os.path.dirname(DEMAND_CACHE_PATH) and not os.path.isdir(os.path.dirname(DEMAND_CACHE_PATH)):
            os.makedirs(os.path.dirname(DEMAND_CACHE_PATH))
        write_json(DEMAND_CACHE_PATH, cache)
    except Exception as e:  # noqa: BLE001
        log.fail("demand_cache", "demand probe cache", DEMAND_CACHE_PATH, e)
    if counters["errors"]:
        log.fail("demand_suggest", "Google Suggest and the Arabic answer search",
                 "suggestqueries.google.com", "%d of %d demand probes failed"
                 % (counters["errors"], counters["suggest"] + counters["youtube"] + counters["gnews"]))
    return {"note": note, "count": len(strong), "kept_total": len(kept),
            "field_block": {"note": ("rows whose classified field the operator took off the source. "
                                     "They leave before they are ranked, and every one is listed here "
                                     "with its title so the rule stays visible."),
                            "blocked": [{"field": e.get("field"), "added": e.get("added"),
                                         "reason": e.get("reason")} for e in field_blocks],
                            "dropped": field_blocked},
            "hashtag_block": {"note": ("a headline made of hashtags is a label, not a claim: it leaves "
                                       "before ranking, with its title kept here"),
                              "count": len(hashtag_blocked), "rows": hashtag_blocked[:40],
                              "mystery": {"note": "'mystery' means the engine does not know what the row "
                                                  "is; a field it cannot name is not a route",
                                          "count": len(mystery_blocked), "rows": mystery_blocked[:40]}},
            "named_block": {"note": ("rows that hit a topic the operator named. The gate used to mark "
                                     "them TAKEN and leave them in the list; they are removed here, at "
                                     "the source, with the id and the operator's reason."),
                            "dropped": named_blocked},
            "failed_by": dict(sorted(PROBE_FAILURES.items(), key=lambda kv: -kv[1])[:12]),
            "axes": {"rows": axis_rows, "scope": scope_rows,
                     "question_demand": {"gate_not_ruler": ("this axis is a gate, not a ruler: the "
                                                            "endpoint returns at most ten completions per "
                                                            "form, so a saturated row is at or above the "
                                                            "ceiling and every saturated row is equal on "
                                                            "it. Rows are ordered by the video story match, "
                                                            "the standing test and the trending number, "
                                                            "never by this number. A zero here means no "
                                                            "question people ask, not a weak one."),
                                         "rows_with_demand": asked_rows,
                                         "story_and_question": both_rows,
                                         "saturated_rows": saturated_rows,
                                         "note": "the standing-question axis: completions for «ليه …», "
                                                 "«إزاي …» and «هل …» on the row's subject, summed, "
                                                 "each form with its own phrase and time"},
                     "scope_note": ("story: the videos behind the number name the story and the row can "
                                    "rank on it. query: they do not, so the row stays in the list with its "
                                    "reason and does not rank."),
                     "youtube_probe_failed": len([1 for r in rows
                                                  if (r.get("yt_recent") or {}).get("error")]),
                     "note": "every row carries axes.rank (the axis and the number that set its place) and "
                             "axes.volume (the suggest count shown beside it, which never sets the order)"},
            "topics_probed": tried,
            "demand_axis": {"axis": "yt_recent",
                            "primary": "median views of Arabic YouTube videos from the last seven days",
                            "rules": ["search filtered to the last seven days, and each result's own date "
                                      "read so nothing older enters",
                                      "order is the median, not the sum: one hit video is a name",
                                      "a row where one video holds more than %.0f%% of the week's views is "
                                      "excluded, once the week has at least %d videos to take a share "
                                      "over" % (YT_TOP_SHARE_MAX * 100, YT_SHARE_MIN_VIDEOS),
                                      "a seed whose entity is a country or a person is excluded",
                                      "a topic with no Arabic headline is not a row for an Arabic channel",
                                      "two outlets writing one event are one row carrying both sources",
                                      "a story no news outlet carried is excluded: only our own channel or an unattributed feed",
                                      "a story with no publication date at all is excluded",
                                      "a story whose newest publication date is more than seven days old is "
                                      "excluded: an event has a date",
                                      "a week where half the videos come from one channel, or share one title "
                                      "skeleton, is a lesson series rather than an event, and is excluded"],
                            "measured_rows": len([1 for r in strong if (r.get("yt_recent") or {}).get("views_median_7d") is not None]),
                            "unmeasured_rows": len([1 for r in strong if (r.get("yt_recent") or {}).get("views_median_7d") is None]),
                            "excluded_rows": len(excluded),
                            "note": "each row carries yt_recent with the endpoint and fetched_at: videos "
                                    "made this week, their median views, the newest video's age in hours, "
                                    "and the share of the biggest one"},
            "source_ledger": source_ledger,
            "carried": {"count": len(carried),
                        "note": "rows handed downstream on an earlier pass whose headline left this "
                                "pass's feed: they stay while their own evidence is inside the news "
                                "window, and the evidence age wins over the delivery time. Each row "
                                "carries a 'carried' block saying when it was first delivered and how "
                                "old its story is now.",
                        "rows": [{"topic": (r.get("topic") or "")[:90],
                                  "evidence_age_hours": (r.get("carried") or {}).get("evidence_age_hours"),
                                  "first_delivered_at": (r.get("carried") or {}).get("first_delivered_at")}
                                 for r in carried],
                        "left": carried_out},
            "excluded": {"count": len(excluded),
                         "note": "rows that are a name or one hit video rather than a topic: listed with "
                                 "their reason so the research is not lost, and no video is taken from them",
                         "rows": excluded},
            "weak": {"count": len(weak),
                     "note": "rows whose number sits on a look-alike article, not on the topic: kept here so "
                             "the research is not lost, and no video is taken from them. Production reads "
                             "rows only.",
                     "rows": weak},
            "seed_path": {"note": "rows taken from Google Trends first: the query exists before the "
                                  "article does. Unmatched trend queries are counted, not dressed up.",
                          "geographies": list(DEMAND_SEED_GEOS), "rows": len(seed_rows),
                          "trend_queries_seen": len([1 for r in traffic_map.values()
                                                     if r.get("geo") in DEMAND_SEED_GEOS]),
                          "unmatched": unmatched[:10], "unmatched_count": len(unmatched)},
            "no_arabic": {"count": len(no_arabic), "titles": no_arabic[:10],
                          "note": "topics with no Arabic headline: the channel publishes in Arabic, so a "
                                  "story that exists only in English is not a row for it"},
            "no_channel": {"count": len(no_channel), "titles": no_channel[:10],
                           "note": "topics dropped from the list because no Arabic property in the estate "
                                   "carries them: a row aimed at a language channel or at a property that "
                                   "does not exist yet is not a row production can act on"},
            "locales": ["%s-%s" % l for l in DEMAND_LOCALES],
            "calls": {"google_suggest": counters["suggest"], "youtube_suggest": counters["youtube"],
                      "youtube_searches": counters.get("youtube_search", 0),
                      "google_news_searches": counters["gnews"],
                      "wikipedia_pageviews": counters["pageviews"],
                      "wikidata_lookups": counters.get("wikidata", 0),
                      "wikidata_no_entity": counters.get("wikidata_no_entity", 0),
                      "google_trends_requests": counters.get("trends", 0),
                      "demand_seed_ok": counters.get("demand_seed_ok", 0),
                      "demand_seed_failed": counters.get("demand_seed_failed", 0),
                      "demand_seed_drop": counters.get("demand_seed_drop", {}),
                      "demand_seed_by_source": counters.get("demand_seed_by_source", {}),
                      "failed": counters["errors"]},
            "cache": {"hits": len(CACHE_HITS),
                      "oldest_age_seconds": int(max(CACHE_HITS)) if CACHE_HITS else 0,
                      "probe_cache_hits": PROBE_CACHE["hits"],
                      "probe_cache_misses": PROBE_CACHE["misses"],
                      "run_elapsed_seconds": int(time.time() - PROCESS_START),
                      "path": DEMAND_CACHE_PATH, "hours": DEMAND_CACHE_HOURS,
                      "note": ("probes are reused for %d hours, so a two-hourly pass does not ask Google the "
                               "same question twelve times a day. probe_cache_hits and probe_cache_misses count "
                               "probe reads served from that cache against probe reads that had to be fetched; "
                               "hits counts HTTP responses served from the half-hour response cache"
                               % DEMAND_CACHE_HOURS)},
            "rows": strong}


# The map says of itself that the generator wrote it: a digest over the whole document, so a copy that was
# edited by hand no longer verifies and is rebuilt instead of being reused for a week.
AUDIENCE_STAMP_SKIP = ("source_stamp", "reused", "reuse_note", "previous_file_note")


def audience_stamp(doc):
    """The digest of a map document: every key except the stamp and the reuse bookkeeping."""
    body = {k: v for k, v in (doc or {}).items() if k not in AUDIENCE_STAMP_SKIP}
    blob = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def audience_stamp_ok(doc):
    """Whether this copy came out of the generator unchanged."""
    stamp = (doc or {}).get("source_stamp") or {}
    return bool(stamp.get("digest")) and stamp.get("digest") == audience_stamp(doc)


AUDIENCE_PATH = os.path.join(DATA, "audience_map.json")
AUDIENCE_REFRESH_HOURS = 168
AUDIENCE_MAX_FIELDS = 12
AUDIENCE_PRODUCT_FIELDS = ("gifts", "prayer", "kitchen", "clothing", "stationery", "care", "accessories")
AUDIENCE_SEEDS = 3
AUDIENCE_LOCALES = [("ar", "EG"), ("ar", "SA"), ("en", "US"), ("es", "ES"),
                    ("fr", "FR"), ("de", "DE"), ("tr", "TR"), ("pt", "BR")]
LANGUAGE_NAME = {"ar": "Arabic", "en": "English", "es": "Spanish", "fr": "French",
                 "de": "German", "tr": "Turkish", "pt": "Portuguese", "it": "Italian"}

def _field_seeds(field, lang):
    """The words a field is searched with, longest first, because a long term is the specific one."""
    words = [w.strip() for w in _field_def(field).get(lang, []) if w and w.strip()]
    words.sort(key=len, reverse=True)
    return words[:AUDIENCE_SEEDS]


def _field_platforms(field):
    """Where this field already has a home in the estate, with the format each one is written in."""
    rows = []
    for slug, p in PROPERTIES.items():
        if field in (p.get("fields") or []):
            rows.append({"platform": "video" if "video" in slug or p.get("kind") == "video" else
                         ("site" if p.get("kind") == "site" else "blog"),
                         "property": slug, "url": p.get("url"), "language": p.get("lang"),
                         "format": p.get("identity"), "basis": "our estate, from the property index"})
    return rows


def audience_map(built, log):
    """Who searches for each field, in what words, in which language and country, and where it lives.

    The base every product and post starts from: for each field, the real queries Google completes its
    seeds to in each locale (with the endpoint and the time), the interest measured on the encyclopedia
    page over the last two weeks, the competition that already answers the top query, and the platforms
    in the estate that carry it. Rebuilt weekly, because an audience does not change every two hours.
    """
    prev = load_json(AUDIENCE_PATH, {})
    hand_edited = bool(prev) and not audience_stamp_ok(prev)
    if hand_edited:
        prev = {}
    age = _age_hours((prev or {}).get("generated_at"))
    if prev and age is not None and age < AUDIENCE_REFRESH_HOURS:
        return dict(prev, reused=True,
                    reuse_note="rebuilt weekly; this copy is %.1f hours old" % age)
    cache = load_json(DEMAND_CACHE_PATH, {})
    if not isinstance(cache, dict):
        cache = {}
    counters = {"suggest": 0, "gnews": 0, "pageviews": 0, "errors": 0}
    fields, rows = [], []
    seen = set()
    for field in FIELDS:
        if len(rows) >= AUDIENCE_MAX_FIELDS:
            break
        if field in seen:
            continue
        props = _field_platforms(field)
        if not props:
            continue
        seen.add(field)
        try:
            rows.append(_audience_row(field, props, cache, counters))
        except Exception as e:  # noqa: BLE001
            log.fail("audience_map", "field", field, e)
    # The product fields are part of the map whether or not the estate carries them: they are what the
    # product line reads, and dropping them because no property exists would delete the measurement the
    # product decision is made on. They do not count against the property cap.
    for field in AUDIENCE_PRODUCT_FIELDS:
        if field in seen or not _field_def(field):
            continue
        seen.add(field)
        try:
            d = _field_def(field)
            row = _audience_row(field, _field_platforms(field), cache, counters)
            row["field_ar"] = d.get("field_ar") or field
            row["seed_ar"] = (_field_seeds(field, "ar") or [None])[0]
            row["added_at"] = d.get("added_at")
            row["added_by"] = PRODUCT_FIELD_ADDED_BY
            row["best_platform_basis"] = PRODUCT_FIELD_BASIS
            rows.append(row)
        except Exception as e:  # noqa: BLE001
            log.fail("audience_map", "product field", field, e)
    try:
        if os.path.dirname(DEMAND_CACHE_PATH) and not os.path.isdir(os.path.dirname(DEMAND_CACHE_PATH)):
            os.makedirs(os.path.dirname(DEMAND_CACHE_PATH))
        write_json(DEMAND_CACHE_PATH, cache)
    except Exception as e:  # noqa: BLE001
        log.fail("audience_cache", "audience probe cache", DEMAND_CACHE_PATH, e)
    if counters["errors"]:
        log.fail("audience_probe", "Google Suggest, news and pageviews for the audience map",
                 "suggestqueries.google.com", "%d probe(s) failed" % counters["errors"])
    doc = {
        "generated_at": now_iso(),
        "generated_by": "trend-engine trends.py, audience_map(): the generator is the only writer of this file",
        "source_note": ("the generator is the only source of this file: a copy that was edited by hand does not "
                        "verify against source_stamp and is rebuilt on the next pass instead of being reused"),
        "note": ("one row per field: the audiences that search it by language and country, the queries "
                 "they actually type, the interest measured on the encyclopedia page over two weeks, the "
                 "competition already answering the top query, the platforms in the estate that carry the "
                 "field and the format each is written in. Every number carries its endpoint and the time "
                 "it was read. Rebuilt weekly, not every pass."),
        "refresh_hours": AUDIENCE_REFRESH_HOURS,
        "count": len(rows),
        "calls": {"google_suggest": counters["suggest"], "google_news_searches": counters["gnews"],
                  "wikipedia_pageviews": counters["pageviews"], "failed": counters["errors"],
                  "probe_cache_hits": PROBE_CACHE["hits"], "probe_cache_misses": PROBE_CACHE["misses"]},
        "product_fields_added_at": PRODUCT_FIELD_ADDED_AT,
        "product_fields_added": PRODUCT_FIELD_ADDED,
        "product_fields_note_ar": PRODUCT_FIELD_NOTE_AR,
        "fields_shape": FIELD_SHAPE_DOC,
        "fields": rows,
    }
    if hand_edited:
        doc["previous_file_note"] = ("the copy on disk carried no valid source_stamp, so it was not produced by "
                                     "the generator: it was rebuilt rather than reused")
    doc["source_stamp"] = {"algo": "sha256", "covers": "every key of this document except source_stamp, reused, "
                                                      "reuse_note and previous_file_note",
                           "digest": audience_stamp(doc)}
    return doc


def _audience_row(field, platforms, cache, counters):
    """One field: audiences, keywords, interest, competition, platforms, and the gap to appear."""
    # a field the estate does not carry yet still has an audience: Arabic first, because that is the
    # language every property here publishes in
    langs = sorted({p.get("language") or "ar" for p in platforms}) or ["ar"]
    audiences, keywords, demand_total = [], {}, 0
    top_query = None
    for lang in langs:
        seeds = _field_seeds(field, lang)
        if not seeds:
            continue
        for hl, gl in AUDIENCE_LOCALES:
            if hl != lang:
                continue
            loc = "%s-%s" % (hl, gl)
            got, loc_count = [], 0
            for seed in seeds:
                ex = suggest_probe(cache, seed, hl, gl)
                counters["suggest"] += 1
                _count_error(counters, "web", ex.get("endpoint"), ex.get("error"))
                for q in (ex.get("items") or [])[:5]:
                    got.append({"query": q, "seed": seed, "endpoint": ex.get("endpoint"),
                                "fetched_at": ex.get("fetched_at")})
                loc_count += ex.get("count") or 0
            if not got:
                continue
            demand_total += loc_count
            keywords[loc] = got[:12]
            if top_query is None:
                top_query = dict(got[0], locale=loc)
            audiences.append({
                "locale": loc, "language": hl, "language_name": LANGUAGE_NAME.get(hl, hl),
                "country": gl,
                "who": ("people searching in %s, in %s; the thing they ask for most is \u00ab%s\u00bb"
                        % (loc, LANGUAGE_NAME.get(hl, hl), got[0]["query"])),
                "queries_seen": len(got),
                "demand": {"type": "google_suggest_completions", "value": loc_count, "locale": loc,
                           "endpoint": got[0]["endpoint"], "fetched_at": got[0]["fetched_at"],
                           "note": ("completions Google returned for this field's seed words in this "
                                    "locale" + (" (كلمة بذرة واحدة: جوجل بترجع 10 اقتراحات كحد أقصى "
                                                "للبذرة)" if len(seeds) == 1 else ""))},
            })
    interest = None
    seeds_ar = _field_seeds(field, "ar")
    interest_seed = _field_def(field).get("interest_seed") or (seeds_ar[0] if seeds_ar else None)
    interest_article = _field_def(field).get("interest_article")
    if interest_seed:
        interest = attention_for_topic(cache, counters, interest_seed, None, "ar", article=interest_article)
    competition, probes_comp = None, []
    if top_query:
        queries = [top_query]
        for k in queries:
            ans = news_answers_probe(cache, k["query"], top_query["locale"][:2], top_query["locale"][3:])
            counters["gnews"] += 1
            _count_error(counters, "gnews_answer", ans.get("endpoint"), ans.get("error"))
            probes_comp.append({"query": k["query"], "news_results": ans.get("count"),
                                "endpoint": ans.get("endpoint"), "fetched_at": ans.get("fetched_at"),
                                "error": ans.get("error")})
        counts = [c["news_results"] for c in probes_comp if c["news_results"] is not None]
        competition = {"news_results_for_top_query": (counts[0] if counts else None),
                       "news_results_cap": 100, "probes": probes_comp,
                       "note": "the news results already answering the field's top query, in the language "
                               "and country it is asked in"}
    demand_points = max(min(100, 3 * demand_total), _attention_points((interest or {}).get("views")))
    # a field is too broad for one opportunity number: the per-topic opportunity is measured in
    # handoff.demand_list against the topic's own query and its own competition
    opportunity = None
    return {
        "field": field,
        "platforms": platforms,
        "best_platform": (max(sorted({p["platform"] for p in platforms}),
                              key=lambda k: sum(1 for p in platforms if p["platform"] == k))
                          if platforms else None),
        "best_platform_basis": "counted in the estate: the platform this field already has the most "
                               "properties on, not a measured preference",
        "audiences": audiences,
        "audiences_count": len(audiences),
        "keywords": keywords,
        "languages": sorted(keywords),
        "interest": ({"measure": "wikipedia_pageviews", "seed": interest_seed,
                      "article": interest.get("article"), "views_7d": interest.get("views"),
                      "views_prev_7d": interest.get("views_prev"),
                      "change_pct": interest.get("change_pct"),
                      "endpoint": interest.get("endpoint"),
                      "fetched_at": interest.get("fetched_at"),
                      "error": interest.get("error") or interest.get("miss")} if interest else None),
        "direction": ((None if (interest or {}).get("change_pct") is None else
                       ("rising" if interest["change_pct"] > 10 else
                        "falling" if interest["change_pct"] < -10 else "flat")) if interest else None),
        "competition": competition,
        "opportunity": opportunity,
        "opportunity_note": ("not given per field: a whole field is too broad for one number. The "
                             "opportunity to appear is measured per topic in handoff.demand_list, on the "
                             "topic's own query and its own competition."),
        "unavailable": [u for u in [
            None if audiences else "audiences: no locale completed this field's seed words",
            None if (interest or {}).get("views") is not None else "interest: no encyclopedia pageview measure",
            None if (competition or {}).get("news_results_for_top_query") is not None
            else "competition: the news search failed for the top query",
        ] if u],
    }


def new_property_filter(built):
    """What the standing-subject test kept out of the new-property lists, with the reason.

    A row that fails the test keeps its route_to and stays in items; it only stops being a proposal
    for a new site. The rows are listed rather than counted so a filtered topic can be argued about
    instead of silently disappearing.
    """
    rows = []
    for b in built:
        if b.get("route_to") != "needs a new property" and not b.get("needs_new_site"):
            continue
        st = b.get("standing") or {}
        if st.get("ok"):
            continue
        rows.append({"title": b["title"], "field": b["field"], "score": b["score"],
                     "rank": b["rank"], "reason": st.get("basis"),
                     "source_url": b.get("source_url"), "source_url_kind": b.get("source_url_kind")})
    return {"note": ("a new property is proposed only for a topic that can be explained continuously: "
                     "it asks why or how, or it has an encyclopedia page, or the engine has seen it in "
                     "an earlier run. A one-day bulletin keeps its route and its place in items; it "
                     "stops being a site proposal. Nothing here changes routing."),
            "count": len(rows), "rows": rows}


def main():
    t_start = time.time()
    log = Log()
    topics = load_json(os.path.join(DATA, "topics.json"), {})
    prev = load_json(os.path.join(DATA, "latest.json"), {})
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    cands, field_signals = discover(log)
    items = merge(cands)
    # A story the ledger already carries inside the window does not enter again: the same event from
    # three feeds is one candidate after merge, and this is the same event on a later day.
    items, title_dedupe = drop_recent_titles(items, load_json(ledger_path(DATA), {}))
    # Estate fit over the whole candidate pool. pre_rank sorts fitting topics first, so a share
    # computed after it measures the sort rather than the supply; this is the denominator that
    # cannot be gamed by the ranking.
    pool_niches = blog_niches()
    pool_fitted = pool_excluded = pool_errors = pool_broad = 0
    for it in items:
        try:
            r = niche_fit(it["title"], it.get("title_ar"), None, pool_niches)
        except Exception as e:  # noqa: BLE001
            # Never swallow this into a zero: a broken pool pass and a pool that genuinely fits
            # nothing look identical in the feed unless the failure is counted and reported.
            pool_errors += 1
            if pool_errors == 1:
                log.fail("niche_pool", "estate fit over candidates", "engine:niche_fit", e)
            continue
        if r.get("excluded"):
            pool_excluded += 1
        elif r["niche"]:
            pool_fitted += 1
        elif r.get("gate") == "broad_seed":
            # The cost of the broad/specific rule, measured on the whole candidate pool and before
            # the ranking, not on the ninety rows that survived pre_rank: a share taken after the
            # sort measures the sort. No field is passed here, so this is the strict count.
            pool_broad += 1
            _note_homeless(it)
        else:
            _note_homeless(it)
    pool_stats = {"candidates": len(items), "fitted": pool_fitted, "excluded": pool_excluded,
                  "errors": pool_errors, "broad_seed": pool_broad}
    ranked = pre_rank(items)
    # A quota per served field before the global order fills the list: see quota_pick.
    _served = served_fields()
    _field_of = lambda r: r.get("field") or candidate_field(r.get("title"), r.get("title_ar"))
    measure_set, quota_counts = quota_pick(ranked, 90, per_field=SEAT_PER_FIELD, served=_served,
                                           field_of=_field_of)
    # 2026-12-31 (A-132): a seat is counted per field, and until now nothing named the row that took
    # it. Measured on 06:59:32Z: politics took 3 seats and left 0 rows in the feed, 0 in the watchlist,
    # 0 in either block list and 0 in the failures - the seats were spent and the rows were gone with
    # no record. The field is stamped here, before build() classifies again, so the snapshot can say
    # which rows changed field and which never came out the other side.
    _quota_field = {it["title"]: _field_of(it) for it in measure_set}
    # A property's own candidates get measured even when general trending is quiet on its subject,
    # so every site's dynamic strip can show a topic list instead of only run numbers.
    seen_titles = {it["title"] for it in measure_set}
    per_prop = {}
    extra_budget = 45
    for it in ranked:
        if extra_budget <= 0:
            break
        if it["title"] in seen_titles:
            continue
        props = {d.get("signal", {}).get("property") for d in it.get("discovery", [])}
        props.discard(None)
        for pslug in sorted(props):
            if per_prop.get(pslug, 0) < 3:
                per_prop[pslug] = per_prop.get(pslug, 0) + 1
                extra_budget -= 1
                measure_set.append(it)
                seen_titles.add(it["title"])
                break
    # A per-property beat source is bound to its property by construction: its candidates carry
    # forced_property and no discovery signal, so the rescue above never sees them and they sit
    # outside the top 90, dropped before any score exists. Give them their own budget so a source
    # that is read can actually arrive, and report where each one ended up.
    beat_budget = 10
    for it in ranked:
        if beat_budget <= 0:
            break
        prop = it.get("forced_property")
        if not prop or it["title"] in seen_titles:
            continue
        if per_prop.get(prop, 0) < 3:
            per_prop[prop] = per_prop.get(prop, 0) + 1
            beat_budget -= 1
            measure_set.append(it)
            seen_titles.add(it["title"])
    wiki_map = enrich(log, measure_set)

    # First-pass score without news, to decide who deserves the expensive news pass.
    first = []
    for it in measure_set:
        hist = topics.get(it["norm"], {})
        try:
            first.append(build(it, wiki_map.get(it["key"]), None, hist))
        except Exception as e:  # noqa: BLE001
            log.fail("score_first", "first-pass scoring", it["title"][:40], e)
    first.sort(key=_score_key)
    # The top 55 by first-pass score get the news pass. A candidate added after the top 90 (a
    # per-property rescue or a beat-feed item) scores low on the first pass because it has no news
    # yet, so it never reached the top 55, then was held back for having no news. They get their
    # own news budget, best first-pass score first, so a candidate that scored can be judged on
    # its coverage instead of being dropped for lacking it.
    # The same quota governs the news budget. Without it a quota seat that reached the scoring
    # pass still died at the news gate, because only the global top 55 ever got a news read.
    _news_rows, _ = quota_pick(first, NEWS_BUDGET, per_field=NEWS_PER_FIELD, served=_served,
                               field_of=_field_of)
    news_titles = {f["title"] for f in _news_rows}
    rescued_titles = {it["title"] for it in measure_set[90:]}
    news_extra = [f["title"] for f in first[NEWS_BUDGET:] if f["title"] in rescued_titles][:NEWS_EXTRA_BUDGET]
    news_titles.update(news_extra)
    news_set = [it for it in measure_set if it["title"] in news_titles]
    news_map = news_enrich(log, news_set)

    built = []
    for it in measure_set:
        hist = topics.get(it["norm"], {})
        try:
            built.append(build(it, wiki_map.get(it["key"]), news_map.get(it["key"]), hist))
        except Exception as e:  # noqa: BLE001
            log.fail("score", "scoring", it["title"][:40], e)
    # A field the operator took off the source leaves here, before gating and before ranking: a row
    # that never enters is not a row the gates have to judge.
    feed_field_blocks = blocked_field_entries()
    feed_field_blocked = []
    feed_named_blocks, _nbe = blocked_entries()
    feed_named_blocked = []
    if feed_field_blocks or feed_named_blocks:
        kept_rows = []
        for b in built:
            named = blocked_hit(b, feed_named_blocks)
            if named:
                feed_named_blocked.append({"title": b.get("title"), "blocked_id": named.get("id"),
                                           "reason": named.get("reason")})
                continue
            blk = blocked_field_hit(b, feed_field_blocks)
            if blk:
                feed_field_blocked.append({"title": b.get("title"), "field": blk.get("field"),
                                           "reason": blk.get("reason")})
                continue
            kept_rows.append(b)
        built = kept_rows
    gated, watch = [], []
    for b, it in zip(built, measure_set):
        pass
    by_title = {it["title"]: it for it in measure_set}
    for b in built:
        it = by_title.get(b["title"], {"discovery": [], "geos": set()})
        fams = sorted(families(it, news_map.get(it.get("key"))))
        b["source_families"] = fams
        # discovery_sources counts where we heard about the topic, not how many newsrooms reported
        # it; the old name cross_source read as independent outlets and was quoted that way.
        b["discovery_sources"] = len(fams)
        story = has_story(it, news_map.get(it.get("key")))
        b["has_story"] = story
        # A candidate that exists only because a seed word matched the title is not a signal to
        # write anything. The three conditions are recorded one by one so the log shows which one
        # does the work, and any single one of them resolving lets the candidate back in.
        guard = {
            "seed_only": b.get("route_confidence") in ("seed_terms", "index_seed_terms"),
            "single_outlet": (b.get("outlet_count") or 0) <= 1,
            "no_angle": not angle_from_story(it, news_map.get(it.get("key"))),
            "angle_heads": len(story_headlines(it, news_map.get(it.get("key")))),
            "angle_words": angle_words(it, news_map.get(it.get("key")))[0],
        }
        b["seed_guard"] = guard
        reason = None
        # A local-government event is read before the political veto, not after it. «حصاد مديريات
        # العمل بالمحافظات» carries «المحافظات», the veto takes it as politics, and the row left
        # under the political reason - so the local route existed in the code and never fired once.
        # The two are different things: a local event has no desk here, a political story has a
        # field. Read the narrow one first and the row says which it was.
        _loc, _loc_why = local_governance_subject(b["title"])
        if _loc:
            b["excluded_reason"] = "excluded_local"
            b["not_ranked_because"] = _loc_why
            b["fit"] = {"route_to": "excluded_local", "basis": _loc_why}
            watch.append(b)
            continue
        v = veto(b["title"], b.get("title_ar"), b["field"])
        if v:
            b["excluded_reason"] = v
            b["not_ranked_because"] = v
            watch.append(b)
            continue
        if all(guard.values()):
            n = b.get("outlet_count") or 0
            b["dropped_by"] = "seed_guard"
            b["not_ranked_because"] = (
                "seed-only candidate: routed by the property's seed terms, %d outlet%s behind it, "
                "and no angle pointing at the story" % (n, "" if n == 1 else "s"))
            watch.append(b)
            continue
        if not story:
            # 2026-12-31 (A-132): two different things were reported as one. A row that was searched
            # and found nothing is a story with no coverage yet. A row that never got a search is a
            # budget cut, and calling that "no news coverage fetched" sent the operator after a
            # provider that was answering 901 of 902 calls with 200.
            if b.get("title") not in news_titles:
                reason = ("cut by the news budget (%d rows, %d per field) before news read: "
                          "%d rows scored, %d got a news read"
                          % (NEWS_BUDGET, NEWS_PER_FIELD, len(first), len(news_titles)))
            else:
                reason = "no news coverage fetched: a search spike with no story yet"
        elif len(fams) < 2:
            reason = "only one source family (%s)" % (fams[0] if fams else "none")
        elif b["field"] == "general":
            reason = "no field keyword matched, so there is no property or angle to attach it to"
        if reason:
            b["not_ranked_because"] = reason
            watch.append(b)
        else:
            gated.append(b)
    gated.sort(key=_score_key)
    watch.sort(key=_score_key)
    for rank, b in enumerate(gated, 1):
        b["rank"] = rank
    gated, ceiling_moved = apply_notice_ceiling(gated, 5)
    built = gated
    built, capped_topics = cap_by_blog(built, 8)
    # What each seat row became, by title: None when the row never reached the output.
    _built_field = {b["title"]: b.get("field") for b in built}

    # What the blogs have already published. A topic that is already covered is marked taken and
    # kept out of the publishing handoff, so the line cannot publish the same story twice.
    try:
        consumption = published_taken(built, log)
        # When did this topic first enter our own list? A post published after that date is the
        # evidence that the line published from the feed rather than from somewhere else.
        for m in consumption.get("matches", []):
            h = topics.get(norm(m["topic"])) or {}
            m["topic_first_seen"] = h.get("first_seen")
            m["after_first_seen"] = bool(h.get("first_seen") and m.get("published")
                                         and m["published"] >= h["first_seen"][:10])
        published_ledger = update_published_ledger(consumption)
    except Exception as e:  # noqa: BLE001
        log.fail("published", "blog feeds", "engine:published", e)
        consumption = {"checked_at": now_iso(), "blogs_checked": 0, "blogs_failed": 0,
                       "posts_seen": 0, "matched": 0, "matches": [],
                       "error": str(e)[:200]}
        published_ledger = {"count": 0, "taken": []}

    # The estate-wide repeat guard, once per pass on the ranked list: a topic any blog or site on the
    # estate has published comes off the pick, and one that merely resembles a post stays marked.
    try:
        dup_result = dupcheck_pass(log, built)
    except Exception as e:  # noqa: BLE001
        log.fail("dupcheck", "estate-wide repeat guard", "data/cache/estate.json", e)
        dup_result = {"checked_at": now_iso(), "error": str(e)[:200], "comparisons": [],
                      "counts": {}, "blocked_list": [], "estate": {}, "lead_pass": {},
                      "refresh_signals": {"note": "failed this pass", "count": 0, "rows": []}}


    # Every row that leaves this engine carries the page its headline came from, and the feed it
    # arrived on when no article page resolved. Set here rather than in build() because the lead pass
    # is where a verified article link first exists.
    for b in built + watch:
        b.update(source_url(b))

    # No global news read here any more. The GDELT API answered two passes in a row with 429s and
    # with bodies that were not JSON, and a discovery layer that fails quietly makes the payload look
    # complete when it is blind. The cross-language read now comes from the world-language feeds in
    # data/world_feeds.json, which are ours to edit and which arrive in their own language.
    gdelt_reads = []

    # Persist direction history for every topic we measured, so the next run can tell a climb from a spike.
    for b in built:
        key = next((it["norm"] for it in measure_set if it["title"] == b["title"]), b["slug"])
        h = topics.setdefault(key, {"title": b["title"], "field": b["field"], "first_seen": now_iso(),
                                    "points": []})
        h["title"] = b["title"]
        h["field"] = b["field"]
        h["last_seen"] = now_iso()
        h["points"].append({"date": today, "ts": now_iso(), "score": b["score"],
                            "velocity": b["components"]["velocity"]["score"],
                            "volume": b["components"]["volume"]["score"], "rank": b["rank"]})
        h["points"] = h["points"][-60:]

    fields_seen = {}
    for b in built:
        fields_seen.setdefault(b["field"], []).append(b["title"])
    geos = sorted({g for b in built for g in b["geographies"]})
    langs = sorted({l for b in built for l in b["languages"] if l})
    # ---- what changed since the last run, and what deserves an alert
    prev_items = {i["title"]: i for i in (prev.get("items") or [])}
    prev_ranks = {t: i.get("rank") for t, i in prev_items.items()}
    new_entries, movers = [], []
    for b in built[:40]:
        old = prev_ranks.get(b["title"])
        if old is None:
            new_entries.append({"title": b["title"], "rank": b["rank"], "score": b["score"],
                                "field": b["field"]})
        elif old - b["rank"] >= 5:
            movers.append({"title": b["title"], "from": old, "to": b["rank"], "score": b["score"]})
    prev_failed = {f["source"] for f in (prev.get("failures") or [])}
    new_failures = [f for f in log.failures if f["source"] not in prev_failed]
    estate = estate_health(prev)
    alerts = []
    for e in new_entries[:5]:
        if e["rank"] <= 10:
            alerts.append({"level": "info", "kind": "new_entry",
                           "message": "%s entered the ranking at #%d (%s)" % (e["title"], e["rank"], e["field"]),
                           "evidence": "items where rank = %d in data/latest.json" % e["rank"]})
    for b in built[:20]:
        raw = b["components"]["sustained"]["raw"]
        if raw.get("pattern") == "rising" and (raw.get("days_seen") or 0) >= 3:
            alerts.append({"level": "info", "kind": "climbing",
                           "message": "%s has climbed %d days (slope %+.1f score points per run)"
                                      % (b["title"], raw["days_seen"], raw["score_slope_per_run"]),
                           "evidence": "data/topics.json"})
    for f in new_failures[:5]:
        alerts.append({"level": "warn", "kind": "source_down",
                       "message": "%s stopped answering: %s" % (f["name"], f["error"][:120]),
                       "evidence": f["endpoint"]})
    for e in estate:
        ch = e.get("changed") or ""
        if ch == "went down":
            alerts.append({"level": "warn", "kind": "property_down",
                           "message": "%s is not answering (%s)" % (e["property"], e.get("http_status")),
                           "evidence": e.get("url")})
        elif ch.startswith("sitemap") or ch == "came back":
            alerts.append({"level": "info", "kind": "property_change",
                           "message": "%s %s" % (e["property"], ch), "evidence": e.get("sitemap_url")})
    if not alerts:
        alerts.append({"level": "quiet", "kind": "none",
                       "message": "no movement worth an alert since the last run",
                       "evidence": "changes in data/latest.json"})

    ok_sources = [s for s in log.sources.values() if s["status"] == "ok"]
    failed_sources = [s for s in log.sources.values() if s["status"] == "failed"]

    pol_rows, built_ok = [], []
    for b in built:
        pol, why_pol = political_subject(b.get("title"), b.get("field"))
        if pol:
            pol_rows.append({"title": b["title"], "field": b["field"], "score": b["score"],
                             "rank": b["rank"], "route_to": b.get("route_to"),
                             "would_have_gone_to": b.get("target_blog"), "reason": why_pol,
                             "source_url": b.get("source_url"),
                             "source_url_kind": b.get("source_url_kind")})
        else:
            built_ok.append(b)
    try:
        aud = audience_map(built_ok, log)
    except Exception as e:  # noqa: BLE001
        log.fail("audience_map", "audience map", AUDIENCE_PATH, e)
        aud = {"count": 0, "generated_at": None, "error": str(e)}
    # the line first, then everything that did not reach it, so the two lists are built from one pass
    pub_line = _publishing_line(built, published_ledger)
    dropped_rows = _not_in_line(built, pub_line)
    # 2026-12-31 (A-132): 67 rows reached the build and the feed carried 26, and nothing said which
    # rows or why. Measured on 08:31:07Z: seats 90, reached 63, items 26 - and the two politics rows
    # that reached the build were not in the feed and not in the watchlist either. Every row that is
    # in built and not in the payload's items is listed here with a reason from a closed list, so the
    # causes can be counted instead of argued about. A free-text reason here would become forty
    # different reasons and count nothing.
    _capped_titles = {c.get("title") for c in (capped_topics or [])}
    _pol_titles = {r.get("title") for r in pol_rows}
    _dropped_titles = {r.get("title") for r in (dropped_rows or [])}
    _item_titles = {b["title"] for b in built[:60]}
    dropped_after_build = []
    for b in built:
        if b["title"] in _item_titles:
            continue
        if b["title"] in _capped_titles:
            why = "capped_per_blog"
        elif b["title"] in _pol_titles:
            why = "political_split"
        elif b["title"] in _dropped_titles:
            why = "not_on_the_line"
        elif b.get("taken"):
            why = "duplicate"
        elif (b.get("outlet_count") or 0) <= 1:
            why = "outlet_count_0"
        else:
            why = "other"
        dropped_after_build.append({"title": b["title"], "field": b.get("field"),
                                    "score": b.get("score"), "reason": why})

    gen_at = now_iso()
    payload = {
        "engine": {"name": "trend-engine", "version": "1.0", "repo": "https://github.com/msalah3003-blip/trend-engine",
                   "dashboard": "https://msalah3003-blip.github.io/trend-engine/",
                   "feed": "https://msalah3003-blip.github.io/trend-engine/data/latest.json"},
        "generated_at": gen_at,
        # Whether the feed itself is late, said in the feed rather than left to a reader to work out.
        # An age written at publish time is always zero and reads as healthy forever, so what is
        # published is the deadline: next_expected_by is the stamp plus one missed cycle. A consumer
        # compares its own clock to that and never subtracts two timestamps of unknown meaning.
        "feed_health": feed_health(gen_at, len(ok_sources), len(failed_sources), len(built)),
        "window_hours": 24,
        "run": {"duration_seconds": round(time.time() - t_start, 1), "topics_measured": len(built),
                "candidates_seen": len(items), "raw_items": len(cands),
                # 2027-01-02: how many rows actually paid the wiki pass, and where the ones added after
                # the cut ended up. The pass measures the top 90 by pre_rank plus a per-property rescue
                # and a beat budget; without these two numbers the size of the measured set can only be
                # guessed from the code, and the feed's own count says nothing about it.
                "measured_rows": len(measure_set),
                "measured_extra_rows": max(0, len(measure_set) - 90),
                "measured_extra_in_feed": len({it["title"] for it in measure_set[90:]}
                                              & {b.get("title") for b in built}),
                "wiki_calls": {k: v.get("calls", 0) for k, v in sorted(log.sources.items())
                               if k.startswith("wiki_")},
                # 2027-01-02 (main's order): which language's search brought the entity that published.
                # Two searches run per row and nothing said which one mattered, so any cut would have been
                # a guess. This is read off the map already in hand - no extra request: ar_only/en_only is
                # the row that one search alone could have found, both means either search would have, and
                # used_* is the language whose pageview series the score actually took (the same max over
                # views_24h that component_velocity and component_reach use). Counted over the published
                # rows only, because a row that did not publish cost its searches for nothing either way.
                "wiki_lang_attribution": _wiki_lang_attribution(measure_set, wiki_map, built),
                "previous_run": prev.get("generated_at"),
                "notice_ceiling_moved": len(ceiling_moved),
                "notice_ceiling": [{"title": b["title"], "score": b["score"],
                                    "moved_from": b["notice_ceiling"]["moved_from"],
                                    "moved_to": b["notice_ceiling"]["moved_to"]}
                                   for b in ceiling_moved],
                "lead": " | ".join("%d. %s (%s)" % (b["rank"], b["title"][:90], b["score"])
                                   for b in built[:3])},
        "config": {"weights": WEIGHTS, "formula": FORMULA,
                   "fields": list(FIELDS.keys()), "properties": PROPERTIES,
                   "new_site_candidates": new_site_candidates(),
                   "score_note": "every component stores its own raw numbers and the endpoint it came from; "
                                 "recompute by hand from components[].raw"},
        "coverage": {"geographies": geos, "languages": langs,
                     "trend_lists": len({g for b in built for g in b["geographies"]}),
                     "fields": {f: len(v) for f, v in sorted(fields_seen.items())},
                     "sources_ok": len(ok_sources), "sources_failed": len(failed_sources)},
        "sources": sorted(log.sources.values(), key=lambda s: s["id"]),
        "failures": log.failures,
        "failures_summary": {
            "total": len(log.failures),
            "by_kind": {k: sum(1 for f in log.failures if f.get("failure_kind") == k)
                        for k in sorted({f.get("failure_kind") or "other" for f in log.failures})},
            "rows": [{"url": f.get("endpoint"), "kind": f.get("failure_kind"),
                      "http_status": f.get("http_status"), "error": (f.get("error") or "")[:120]}
                     for f in log.failures],
            "note": "kind is one of 403/429/404/5xx/timeout/dns/tls/empty/other, read from the HTTP "
                    "status first and the error text second. A site builder reading this file must "
                    "carry the kind through rather than classify the refusal again.",
        },
        "field_signals": field_signals,
        "gdelt": gdelt_reads,
        "items": built[:60],
        "properties": property_rows(built),
        "dropped_after_build": {
            "built_total": len(built),
            "items_written": len(built[:60]),
            "count": len(dropped_after_build),
            "by_reason": {r: sum(1 for d in dropped_after_build if d["reason"] == r)
                          for r in sorted({d["reason"] for d in dropped_after_build})},
            "rows": dropped_after_build[:40],
            "note": "reason is a closed list: capped_per_blog, political_split, not_on_the_line, "
                    "duplicate, outlet_count_0, other. A row in built that is not in items is here.",
        },
        "field_quota": {
            "seats": [{"title": t, "field_at_quota": f,
                       "field_at_build": _built_field.get(t),
                       "reached": t in _built_field}
                      for t, f in _quota_field.items()],
            "seats_changed_field": sum(1 for t, f in _quota_field.items()
                                       if _built_field.get(t) and _built_field.get(t) != f),
            "seats_lost": sum(1 for t in _quota_field if t not in _built_field),
            "news_budget": NEWS_BUDGET,
            "news_per_field": NEWS_PER_FIELD,
            "note": "seats reserved per served field before the global order fills the list. A field "
                    "no property covers gets no seat: it has no destination on the estate.",
            "per_field": SEAT_PER_FIELD, "measure_budget": 90,
            "served_fields": sorted(_served),
            "seats_used": {f: c for f, c in sorted(quota_counts.items()) if c},
            "fields_in_measure_set": len({f for f in (_field_of(it) for it in measure_set) if f}),
            "fields_in_measure_set_list": sorted({f for f in (_field_of(it) for it in measure_set) if f}),
            "unserved_fields": sorted({f for f in (_field_of(it) for it in ranked) if f and f not in _served})},
        "niches": niche_rows(built, capped_topics,
                             dict(pool_stats, excluded_ranked=sum(
                                 1 for b in watch if b.get("excluded_reason")))),
        "niche_first": [{"title": b["title"], "title_ar": b.get("title_ar"), "field": b["field"],
                         "score": b["score"], "rank": b["rank"], "target_blog": b["target_blog"],
                         "niche_reason": b.get("niche_reason"), "niche_basis": b.get("niche_basis"),
                         "unused_angle": b.get("unused_angle")}
                        for b in sorted([b for b in built if b.get("target_blog")],
                                        key=lambda b: -b["score"])[:12]],
        "watchlist": watch[:25],
        "title_dedupe": title_dedupe,
        "feed_age": {
            "limit_hours": AGE_LIMIT_HOURS,
            "note": "Items older than the limit are dropped before they become candidates, counted per "
                    "feed. An item with no timestamp is kept and counted as undated: a missing date is "
                    "not evidence that the item is old. A feed whose newest item is already older than "
                    "the limit is reported here with zero kept rather than silently vanishing.",
            "feeds": sorted(AGE_DROPS.values(),
                            key=lambda f: (-(f.get("dropped_older_than_limit") or 0), f["outlet"])),
        },
        "field_block": {
            "note": "Rows whose classified field the operator took off the source. They leave before "
                    "gating and ranking, and every one is listed here with its title so the rule stays "
                    "visible rather than becoming a smaller feed nobody can explain.",
            "blocked": [{"field": e.get("field"), "added": e.get("added"), "reason": e.get("reason")}
                        for e in feed_field_blocks],
            "dropped": feed_field_blocked,
        },
        "named_block": {
            "note": "Rows that hit a topic the operator named. Marking them TAKEN kept them out of the "
                    "pick but left them in the feed, routed to a blog; the owner asked for the block at "
                    "the source, so they are removed here and listed with the id and the reason.",
            "dropped": feed_named_blocked,
        },
        "seed_guard": {
            "note": "Candidates kept out because they exist only as a seed-term match: routed by the "
                    "property's own seed terms, at most one outlet behind them, and no angle pointing "
                    "at the story. Any one of the three resolving lets the candidate back in. The "
                    "missing list names the conditions that held, so a week of this log shows whether "
                    "the seeds or the filter is doing the work.",
            "dropped": [{"title": b["title"], "route_to": b.get("route_to"),
                         "missing": sorted(k for k, v in b["seed_guard"].items()
                                           if v and k not in ("angle_heads", "angle_words")),
                         "angle_heads": b["seed_guard"].get("angle_heads"),
                         "angle_words": b["seed_guard"].get("angle_words"),
                         "outlet_count": b.get("outlet_count") or 0,
                         "discovery_sources": b.get("discovery_sources"),
                         "score": b["score"]}
                        for b in watch if b.get("dropped_by") == "seed_guard"],
        },
        "no_fit": dict(pool_stats, note="measured on the whole candidate pool before ranking: "
                       "broad_seed is the broad/specific gate without a field (the strict count), "
                       "excluded is a family the estate does not publish, the rest have no blog in "
                       "the index covering them"),
        "signal_layer": signal_summary(built),
        "alerts": alerts,
        "estate": estate,
        "changes": {"new_entries": new_entries[:25], "movers": movers[:15],
                    "new_source_failures": len(new_failures), "previous_run": prev.get("generated_at")},
        "handoff": {
            "publishing_line": pub_line,
            "dropped": dropped_rows,
            "reconciliation": {
                "ranked": len(built), "on_the_line": len(pub_line), "dropped": len(dropped_rows),
                "note": "every ranked row is in exactly one of these two lists; a row that is in "
                        "neither is a bug, not a choice. dropped[].reason names the rule: taken, "
                        "excluded_political, no_home, no_target, below_the_line."},
            "demand_list": demand_list(built, items, log),
            "needs_new_property": [{"title": b["title"], "field": b["field"], "score": b["score"],
                                    "route_to": b.get("route_to"), "angle": b["unused_angle"],
                                    "rank": b["rank"], "source_url": b.get("source_url"),
                                    "source_url_kind": b.get("source_url_kind")}
                                   for b in built[:25] if b.get("route_to") == "needs a new property"
                                   and (b.get("standing") or {}).get("ok")],
            "new_sites_line": [{"title": b["title"], "field": b["field"], "score": b["score"],
                                "new_site": b["fit"].get("new_site"), "angle": b["unused_angle"],
                                "rank": b["rank"], "source_url": b.get("source_url"),
                                "source_url_kind": b.get("source_url_kind")}
                               for b in built[:20] if b["needs_new_site"]
                               and (b.get("standing") or {}).get("ok")],
            "excluded_political": {
                "note": "politics, armed conflict and religion are kept out of the topic suggestions "
                        "by default on the science and education channels: the content closes the ad "
                        "category and brings an audience that is not theirs. Nothing is deleted, it is "
                        "listed here with the evidence so a subject that matters can still be argued "
                        "for by name.",
                "count": len(pol_rows), "rows": pol_rows[:25]},
        },
        "consumption": {"checked_at": consumption["checked_at"],
                        "blogs_checked": consumption.get("blogs_checked", 0),
                        "blogs_failed": consumption.get("blogs_failed", 0),
                        "posts_seen": consumption.get("posts_seen", 0),
                        "matched_this_run": consumption.get("matched", 0),
                        "taken_total": published_ledger.get("count", 0),
                        "recent": consumption_recent(consumption, published_ledger),
                        "recent_window": "every taken topic the ledger holds (up to 300), newest first, each with the field it was routed under and the URL it was published at",
                        "note": "A topic is taken when a post on its blog shares two distinctive "
                                "words or a two-word phrase with it. Taken topics stay out of "
                                "handoff.publishing_line and stay in the ledger across runs."},
        "new_property_filter": new_property_filter(built),
        "audience_map": {"url": "https://msalah3003-blip.github.io/data/trends/audience_map.json",
                         "path": AUDIENCE_PATH, "count": aud.get("count"),
                         "generated_at": aud.get("generated_at"), "reused": bool(aud.get("reused")),
                         "refresh_hours": AUDIENCE_REFRESH_HOURS,
                         "note": "the research base every product and post starts from: per field the "
                                 "audiences by language and country, the queries they type, the measured "
                                 "interest, the competition and the platforms. Rebuilt weekly."},
        "dupcheck": dup_result,
        "refresh_signals": dup_result.get("refresh_signals") or {"count": 0, "rows": []},
        "direction": [{"title": b["title"], "pattern": b["pattern"],
                       "sustained": b["components"]["sustained"]["score"], "score": b["score"],
                       "field": b["field"]} for b in built[:20]],
    }

    payload["specialist_reach"] = specialist_reach(ranked, measure_set, built, payload.get("items") or [],
                                                   watch=watch, capped=capped_topics)
    payload["specialist_reach"]["news_pass"] = {"top_by_first_score": 55, "extra_for_rescued": len(news_extra),
                                                "extra_budget": NEWS_EXTRA_BUDGET,
                                                "news_set_size": len(news_set)}

    _calls = ((payload.get("handoff") or {}).get("demand_list") or {}).get("calls") or {}
    payload["calls"] = _calls
    # The owner asked to read this line every pass: how many candidates got a real lead paragraph out
    # of how many tried. It lived only inside dupcheck.lead_pass, so it could not be found where he
    # looks for it.
    _lp = ((payload.get("dupcheck") or {}).get("lead_pass") or {})
    payload["lead_fetch"] = {k: _lp.get(k) for k in ("cap", "candidates", "attempted", "with_lead",
                                                     "lead_missing", "paywall_skipped", "no_link",
                                                     "redirect_only")}
    payload["lead_fetch"]["note"] = ("with_lead of attempted: candidates whose article page came back "
                                     "with a readable opening paragraph. lead_missing is reported, not "
                                     "estimated.")
    # The owner's order on 2026-12-11: write the payload first, measure after. The pass must not be
    # killed by a slow measurement step - a file with no outside rows is a usable file, a pass killed
    # at 900 seconds with nothing written is not. The measurement runs below, after latest.json exists,
    # and rewrites the file when it has something to add.
    payload["outside_archive"] = {"count": None, "rows": [],
                                  "status": "measured after this payload is written"}
    if _calls.get("demand_seed_ok") == 0 and (prev.get("calls") or {}).get("demand_seed_ok") == 0:
        log.fail("demand_seed", "the demand-first layer", "Google Trends",
                 "no seed row for two passes running: demand_seed_ok is 0 this pass and was 0 in the "
                 "previous one (%d failed this pass)"
                 % _calls.get("demand_seed_failed", 0))
    write_json(os.path.join(DATA, "latest.json"), payload)
    # ---- the measurement step, deliberately after the payload is on disk
    try:
        _oa = outside_archive(cands)
        payload["outside_archive"] = _oa
        write_json(os.path.join(DATA, "latest.json"), payload)
        print("outside archive: %s rows from %s attempts in %ss (cap hit: %s, cache hits: %s)"
              % (_oa.get("count"), _oa.get("tried"), _oa.get("elapsed_seconds"),
                 _oa.get("cap_hit"), _oa.get("cache_hits")))
    except Exception as _e:  # noqa: BLE001
        log.fail("outside_archive", "world-feed demand", "-", _e)
        payload["outside_archive"] = {"count": 0, "rows": [], "error": str(_e)[:200],
                                      "status": "failed after the payload was written"}
    try:
        _ac = article_candidates()
        payload["article_candidates"] = _ac
        write_json(os.path.join(DATA, "latest.json"), payload)
        print("article candidates: %s rows, %s measured, %s eligible (cursor %s of %s)"
              % (_ac.get("count"), _ac.get("measured"), _ac.get("eligible"),
                 _ac.get("cursor"), _ac.get("archive_size")))
    except Exception as _e:  # noqa: BLE001
        log.fail("article_candidates", "published articles", ESTATE_CACHE_PATH, _e)
        payload["article_candidates"] = {"count": 0, "rows": [], "error": str(_e)[:200]}
    try:
        write_json(AUDIENCE_PATH, aud)
    except Exception as e:  # noqa: BLE001
        log.fail("audience_map", "audience map file", AUDIENCE_PATH, e)
    # The demand list also goes out on its own address, because the app reads it directly and a
    # missing field there shows up in front of a person. generated_at is the run's, not the file's.
    demand = (payload.get("handoff") or {}).get("demand_list") or {}
    write_json(os.path.join(DATA, "demand_list.json"), {
        "generated_at": payload.get("generated_at"),
        "engine": payload.get("engine"),
        "feed": "https://msalah3003-blip.github.io/data/trends/demand_list.json",
        "note": demand.get("note"),
        "count": demand.get("count"),
        "topics_probed": demand.get("topics_probed"),
        "kept_total": demand.get("kept_total"),
        # the axis and question summaries were computed and then dropped by this writer: the file the
        # app reads is the one people see, so what the pass measured has to be in it
        "axes": demand.get("axes"),
        "locales": demand.get("locales"),
        "calls": demand.get("calls"),
        # the probe failures were tallied and then dropped by this writer, so the answer to "why are
        # these calls failing" never reached the file anyone reads
        "failed_by": demand.get("failed_by"),
        # a row handed downstream on an earlier pass stays in the list while its evidence is still
        # news; the writer dropped that block, so the file the app reads never showed it
        "carried": demand.get("carried"),
        "cache": demand.get("cache"),
        "rows": demand.get("rows") or [],
    })
    write_json(os.path.join(DATA, "history", today + ".json"), payload)
    write_json(os.path.join(DATA, "topics.json"), topics)
    # The archive copy under docs/ was retired on 2026-12-09: that path holds a static notice and the
    # dashboard reads the published feed, so writing it here only brings back the address that goes
    # stale without anyone noticing. docs/data/topics.json stays: the dashboard reads it.
    write_json(os.path.join(DOCS, "data", "topics.json"),
               {k: {"title": v["title"], "field": v["field"], "points": v["points"][-30:]}
                for k, v in topics.items()})
    html = render_dashboard(payload)
    os.makedirs(DOCS, exist_ok=True)
    with open(os.path.join(DOCS, "index.html"), "w") as f:
        f.write(html)

    print("run complete: %d topics ranked, %d sources ok, %d failed, %.1fs"
          % (len(built), len(ok_sources), len(failed_sources), time.time() - t_start))
    for b in built[:10]:
        print("  %2d  %5.1f  %-10s %s" % (b["rank"], b["score"], b["field"], b["title"][:60]))


# the score module refers to the niche pass by this name
def niche_fit(topic, title_ar=None, field=None, niches=None):
    return fit(topic, title_ar, field, niches)

def niche_for(topic, title_ar=None, field=None, niches=None):
    return fit(topic, title_ar, field, niches)

# the run module refers to the published-pass entry points by these names
def published_taken(built, log=None, limit=40):
    return taken(built, log, limit)

def update_published_ledger(result, data_dir="data", keep=400):
    return update_ledger(result, data_dir, keep)


if __name__ == "__main__":
    raise SystemExit(main())

