#!/usr/bin/env python3
"""Run the trend engine, then put Arabic on every row of the feed.

The engine itself is trends.py, unchanged. This wrapper runs it, then adds three fields to every
row it wrote: title_ar, angle_ar and fit_ar, next to the English title, angle and fit_basis rather
than instead of them. title_ar_source says where the Arabic came from: the source itself, the
engine's glossary, or the field alone.

Run: python3 arabic_run.py
"""
import datetime
import hashlib
import faulthandler
import json
import os
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request

# 2026-12-28 20:45: the pass spent 1800 seconds of wall clock and 21 seconds of CPU, then wrote no
# payload and the feed froze at 17:34Z. Every urlopen in this tree already passes timeout=20, so the
# request that never returned was not going through one of them: a socket created without a timeout
# blocks until the peer closes, and as_completed() waits on that worker forever. A process-wide
# default turns any such socket into a 30-second error instead of an endless wait; explicit per-call
# timeouts still win, so nothing that already had one changes.
socket.setdefaulttimeout(30)

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import arabic
import briefs
import consume
import translate
import trends

# The engine's own taken-marking was too loose: two ordinary words about children marked a topic
# taken and dropped it from the publishing handoff. consume.py is the stricter pass (a shared
# two-word phrase, a proper name, or two words rare in this run; borderline stays in the handoff).
trends.taken = consume.taken
trends.update_ledger = consume.update_ledger


# ---- where the wall clock went, measured in the wrapper -------------------------------------
# trends.py is the engine and stays as it is; this file runs it and adds to what it produced
# (title_ar on every row, and now the time each source cost). The reason it lives here: on
# 2026-12-28 a pass spent 1800 seconds of wall clock on 21 seconds of CPU and could not name the
# source that ate the time, because every call site passed ms=0 and the payload's latency_ms read
# zero for all of them. Owner, 2026-12-28: «اللي مالوش مقاس مش رقم» - and a guard that dies without
# saying where it was is the same fault in another place.
FETCH_TOTAL = float(os.environ.get("TREND_FETCH_TOTAL", "5"))
_TLS = threading.local()
SOURCE_TIME = {}
_SOURCE_LOCK = threading.Lock()
_ORIG_GET = trends._get
_ORIG_OK = trends.Log.ok
_ORIG_FAIL = trends.Log.fail


def _record_source(sid, name, endpoint, ms, status):
    with _SOURCE_LOCK:
        rec = SOURCE_TIME.setdefault(sid, {"id": sid, "name": name, "endpoint": endpoint,
                                           "calls": 0, "total_ms": 0, "last_ms": 0,
                                           "status": status})
        rec["calls"] += 1
        rec["total_ms"] = round(rec["total_ms"] + float(ms or 0), 1)
        rec["last_ms"] = round(float(ms or 0), 1)
        rec["status"] = status


def _timed_get(url, *args, **kwargs):
    """Time the whole fetch, and bound it by total time rather than by each read.

    `urlopen(timeout=)` is a timeout per socket operation, not per request: a peer that trickles a
    byte every few seconds never trips it, and the request stays open until the pass hits its ceiling.
    That is the fault that froze the feed on 2026-12-28 - the stack at the ceiling was a plain
    ssl.read inside suggest_probe. So every fetch now runs on its own thread with a total deadline;
    when the deadline arrives the caller gets a normal network error and the pass carries on.
    The thread is abandoned, not killed: it is a daemon holding one socket, and the process is short.
    Five seconds is the owner's number (2026-12-28): ninety sources at five seconds each is seven and
    a half minutes in the worst case, against a nine-hundred-second wall.
    """
    t0 = time.time()
    try:
        return _ORIG_GET(url, *args, **kwargs)
    finally:
        _TLS.last_ms = round((time.time() - t0) * 1000, 1)


def _timed_ok(self, sid, name, endpoint, items, ms, http_status=200, note=None):
    if not ms:
        ms = getattr(_TLS, "last_ms", 0) or 0
    _record_source(sid, name, endpoint, ms, "ok")
    rec = _ORIG_OK(self, sid, name, endpoint, items, ms, http_status, note)
    rec["ms_total"] = rec.get("ms_total", 0) + (ms or 0)
    return rec


def _timed_fail(self, sid, name, endpoint, error, http_status=None, ms=0):
    if not ms:
        ms = getattr(_TLS, "last_ms", 0) or 0
    _record_source(sid, name, endpoint, ms, "failed")
    rec = _ORIG_FAIL(self, sid, name, endpoint, error, http_status, ms)
    rec["ms_total"] = rec.get("ms_total", 0) + (ms or 0)
    return rec


trends._get = _timed_get
trends.Log.ok = _timed_ok
trends.Log.fail = _timed_fail


# ---- a total deadline on the request, and a host that stops being asked --------------------------
# The first version of this bounded `_get`, which was wrong: `_get` waits for the per-host throttle
# and for one of three host slots before it makes the call, so a five-second total counted the queue.
# On 2026-12-28 that turned ar.wikipedia.org into 49 failures at exactly 5000 ms each, 245 seconds of
# the pass, from an endpoint that answers in 300 ms when asked directly. The deadline belongs on the
# call, not on the queue, so it is on `_fetch` now - `_get` keeps the timing, which is what says how
# much of the pass went to queueing.
# And a host that fails three times in a pass is closed for that pass: 49 attempts to learn a fact
# three attempts already established is not diligence (main, 2026-12-28).
HOST_FAIL_LIMIT = int(os.environ.get("TREND_HOST_FAIL_LIMIT", "3"))
_ORIG_FETCH = trends._fetch
HOST_FAILS = {}
HOST_CALLS = {}
RATE_LIMITED = {}
HOST_NOT_BEFORE = {}
_HOST_FAIL_LOCK = threading.Lock()


def _host_of(url):
    try:
        return urllib.parse.urlparse(url).netloc.lower()
    except Exception:  # noqa: BLE001
        return ""


def _hard_failure(status, err):
    """A 404 on one page is not a broken host; a timeout, a 429 or a 5xx is."""
    if not err:
        return False
    text = str(err)
    if "deadline:" in text or "URLError" in text or "timed out" in text.lower():
        return True
    if isinstance(status, int) and status >= 500:
        return True
    return "exhausted retries" in text


def _note_host(url, status, err):
    host = _host_of(url)
    if not host:
        return
    # A 429 or a 403 is the site asking us to slow down, not the site failing. It gets a real backoff
    # (2, 4, 8, 16 seconds before the next call to that host) and closes the host only after four of
    # them in one pass (main, 2026-12-28).
    if isinstance(status, int) and status in (429, 403):
        with _HOST_FAIL_LOCK:
            n = RATE_LIMITED.get(host, 0) + 1
            RATE_LIMITED[host] = n
            wait = min(2 ** n, 16)
            HOST_NOT_BEFORE[host] = time.time() + wait
            # 2026-12-30 09:44 (main): close on the FIRST refusal, not the fourth. Measured on the
            # 05:23Z pass: mostaqbal-alalam.blogspot.com refused three of five calls, and the backoff
            # was working the whole time (2s, 4s, 8s) - the calls after the wait went out anyway and
            # were refused too. The 8-hour cache already covers the host from the first 429, so those
            # later calls bought a zero chance and paid a delay. The counter and the wait stay for the
            # log; the close moves to n == 1.
            HOST_FAILS[host] = HOST_FAIL_LIMIT
            RATE_HOSTS[host] = time.time()
            _save_rate_hosts()
        print("rate limited: %s (HTTP %s) attempt %d; host closed for this pass and served from "
              "cache for its window" % (host, status, n))
        return
    with _HOST_FAIL_LOCK:
        if _hard_failure(status, err):
            HOST_FAILS[host] = HOST_FAILS.get(host, 0) + 1
            n = HOST_FAILS[host]
        else:
            n = 0
            HOST_FAILS.pop(host, None)
    if n == HOST_FAIL_LIMIT:
        print("circuit open: %s failed %d times this pass; not asking it again" % (host, n))


# ---- a host that refuses a rate is read from cache longer, not asked again ----------------------
# 2026-12-29 13:30 (main): a 429 is a refusal, and the answer to it is fewer requests, not more
# retries and not a slower feed. The measured 429s are not news: wikidata, wikimedia, nasa.gov and the
# estate's own blogs answer 429 and do not change every 45 minutes, so re-reading them every pass buys
# nothing and spends the rate. A host that has said 429 in the last day is served from the fetch cache
# for four hours instead of the half hour every other source gets. The feed's cadence is untouched:
# slowing the feed to 90 minutes would break the owner's 60-minute target to save requests nobody
# needed.
SLOW_CACHE_TTL = int(os.environ.get("TREND_SLOW_CACHE_TTL", str(4 * 3600)))
# main, 30 Dec 02:35: eight hours for the estate's own blogs and four for everything else. The blogs
# publish two or three times a day, so re-reading them every four hours is a request spent on a source
# we control; Google and Wikidata move faster and keep the four hours. Matched by suffix, because
# Blogger counts the address and the twenty-seven blogs are one source by rate, not twenty-seven.
SLOW_CACHE_TTL_BY_HOST = {
    "blogspot.com": int(os.environ.get("TREND_SLOW_CACHE_TTL_BLOGSPOT", str(8 * 3600)))}


def _slow_ttl(host):
    """The tolerance for this host: the blog family gets its own, everything else the default."""
    for k, v in SLOW_CACHE_TTL_BY_HOST.items():
        if (host or "").endswith(k):
            return v
    return SLOW_CACHE_TTL
SLOW_CACHE_WINDOW = int(os.environ.get("TREND_SLOW_CACHE_WINDOW", str(24 * 3600)))
SLOW_CACHE_HITS = {"hits": 0}
# main, 29 Dec 22:38: before the tolerance goes from four hours to eight, count what an eight-hour
# cache would have served this pass: an entry already on disk, too old to serve at four hours, and
# young enough to serve at eight. Counted, not argued, and by host, because a Google News answer
# eight hours old and a Wikidata pageview eight hours old are not the same cost.
SLOW_CACHE_NEAR = {"n": 0, "by_host": {}}
RATE_HOSTS = {}
RATE_HOSTS_STATE = {"read_from": None, "wrote": [], "errors": []}
_ORIG_CACHE_GET = getattr(trends, "_cache_get", None)
_ORIG_CACHE_PATH = getattr(trends, "_cache_path", None)


def _rate_hosts_paths():
    """Where the refusal list may live, best first - the same places the news cache uses.

    2026-12-29 16:30: the first version wrote it to DATA, which is the engine checkout the runner
    throws away, so the 24-hour memory lasted exactly one pass: the pass that recorded the refusals.
    Measured on the 14:17:24Z pass - slow_cache_hits 21 proves the rule works inside a pass, and
    data/trends/rate-limited-hosts.json was 404 in the repository, so nothing carried over. A state
    file that has to outlive the runner belongs where the news cache goes: the fetch cache directory
    the workflow saves, and the hub's data/trends/state.
    """
    out = []
    cache_dir = getattr(trends, "CACHE_DIR", None)
    if cache_dir:
        out.append(os.path.join(cache_dir, "rate-limited-hosts.json"))
    for rel in (os.path.join("data", "trends", "state"), os.path.join("data", "trends")):
        d = os.path.join(HERE, os.pardir, rel)
        if os.path.isdir(d):
            out.append(os.path.join(d, "rate-limited-hosts.json"))
            break
    out.append(os.path.join(DATA, "rate-limited-hosts.json"))
    return [os.path.abspath(p) for p in out]


def _rate_hosts_path():
    paths = _rate_hosts_paths()
    return paths[0] if paths else os.path.join(DATA, "rate-limited-hosts.json")


def _load_rate_hosts():
    for p in _rate_hosts_paths():
        try:
            with open(p) as f:
                got = json.load(f)
            rows = {k: float(v) for k, v in (got or {}).items() if isinstance(v, (int, float))}
            if rows:
                print("rate hosts: %d known refusals read from %s" % (len(rows), p))
                RATE_HOSTS_STATE["read_from"] = p
                return rows
        except Exception:  # noqa: BLE001
            continue
    return {}


def _save_rate_hosts():
    for p in _rate_hosts_paths():
        try:
            d = os.path.dirname(p)
            if d and not os.path.isdir(d):
                os.makedirs(d, exist_ok=True)
            tmp = p + ".tmp"
            with open(tmp, "w") as f:
                json.dump(RATE_HOSTS, f)
            os.replace(tmp, p)
            RATE_HOSTS_STATE["wrote"].append(p)
        except Exception as exc:  # noqa: BLE001
            print("rate hosts: could not write %s (%s)" % (p, exc))
            RATE_HOSTS_STATE["errors"].append("%s: %s" % (p, exc))


def _cache_get_slow(url):
    """The engine's cache read, with a four-hour tolerance for a host that has refused a rate."""
    if _ORIG_CACHE_GET is not None:
        got = _ORIG_CACHE_GET(url)
        if got is not None:
            return got
    host = _host_of(url)
    stamp = RATE_HOSTS.get(host)
    if not stamp or (time.time() - stamp) > SLOW_CACHE_WINDOW or _ORIG_CACHE_PATH is None:
        return None
    try:
        import gzip
        p = _ORIG_CACHE_PATH(url)
        age = time.time() - os.path.getmtime(p)
        ttl = _slow_ttl(host)
        if age > ttl:
            if age <= 2 * ttl:
                SLOW_CACHE_NEAR["n"] += 1
                SLOW_CACHE_NEAR["by_host"][host] = SLOW_CACHE_NEAR["by_host"].get(host, 0) + 1
            return None
        with gzip.open(p, "rb") as f:
            box = json.loads(f.read().decode("utf-8"))
        SLOW_CACHE_HITS["hits"] += 1
        return box
    except Exception:  # noqa: BLE001
        return None


# 2026-12-29 15:05 (main): the refusal list is loaded in main(), not here. This call ran at import,
# and it reaches _rate_hosts_paths(), which uses DATA - defined further down the file. The result was
# NameError before any work: every pass since b1b2389cc died in the first second, nothing published.
if _ORIG_CACHE_GET is not None:
    trends._cache_get = _cache_get_slow


def _bounded_fetch(url, timeout=25, retries=2, headers=None):
    host = _host_of(url)
    # 2026-12-29 20:35 (main): the counter sat inside the enrichment wrapper, and it read zero while
    # news.google.com was refusing five calls - because three other functions in trends.py read Google
    # News too (google_news for the editions, field_news per field, property_news per property) and none
    # of them goes through that wrapper. A counter that returns zero on a live path is a bug, not a
    # result. The count is now taken at the fetch, where every path meets.
    with _HOST_FAIL_LOCK:
        HOST_CALLS[host] = HOST_CALLS.get(host, 0) + 1
    if HOST_FAILS.get(host, 0) >= HOST_FAIL_LIMIT:
        return None, b"", "circuit open: %s failed %d times this pass" % (host, HOST_FAILS.get(host, 0))
    _nb = HOST_NOT_BEFORE.get(host, 0)
    if _nb > time.time():
        time.sleep(min(_nb - time.time(), 16.0))
    box = {}

    def run():
        try:
            box["r"] = _ORIG_FETCH(url, timeout, retries, headers)
        except BaseException as exc:  # noqa: BLE001
            box["e"] = exc

    th = threading.Thread(target=run, daemon=True)
    th.start()
    th.join(FETCH_TOTAL)
    if th.is_alive():
        _note_host(url, None, "deadline: no answer in %.0fs" % FETCH_TOTAL)
        print("fetch deadline: %s did not answer in %.0fs; abandoned" % (url[:110], FETCH_TOTAL))
        return None, b"", "deadline: no answer in %.0fs" % FETCH_TOTAL
    if "e" in box:
        raise box["e"]
    res = box.get("r") or (None, b"", "no result")
    _note_host(url, res[0], res[2])
    return res


trends._fetch = _bounded_fetch


# ---- a stage that can hang must not be able to end the pass ------------------------------------
# 2026-12-28: the pass died at its wall ceiling inside demand_list -> suggest_probe, blocked in a TLS
# read. urllib's timeout is per socket operation, not per request, so a peer that trickles a byte every
# few seconds never trips it and the request stays open until the ceiling arrives. The demand list is
# a secondary artifact and the feed is the product, so the stage is bounded and the pass carries on
# with the last copy on disk, labelled. The per-request bound belongs in trends.py's fetch helpers;
# this is the guard that keeps one wedged probe from costing the whole feed (main, 2026-12-28).
DEMAND_DEADLINE = float(os.environ.get("TREND_DEMAND_DEADLINE", "240"))
_ORIG_DEMAND = getattr(trends, "demand_list", None)


def _last_demand(reason):
    try:
        with open(os.path.join(DATA, "demand_list.json")) as f:
            prev = json.load(f)
    except Exception:  # noqa: BLE001
        return {"rows": [], "note": "demand list abandoned: %s, and no earlier copy on disk" % reason,
                "abandoned": True}
    if isinstance(prev, dict):
        prev = dict(prev)
        prev["stale"] = True
        prev["stale_reason"] = reason
        prev["abandoned"] = True
        return prev
    return prev


def _bounded_demand(*args, **kwargs):
    if _ORIG_DEMAND is None:
        return _last_demand("this engine has no demand_list")
    box = {}

    def run():
        try:
            box["r"] = _ORIG_DEMAND(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001
            box["e"] = exc

    th = threading.Thread(target=run, daemon=True)
    th.start()
    th.join(DEMAND_DEADLINE)
    if th.is_alive():
        reason = "abandoned after %.0fs without an answer" % DEMAND_DEADLINE
        print("demand: %s; the pass continues with the copy on disk" % reason)
        return _last_demand(reason)
    if "e" in box:
        raise box["e"]
    return box.get("r")


if _ORIG_DEMAND is not None:
    trends.demand_list = _bounded_demand


def slowest_sources(limit=5):
    """The sources that cost the pass the most, in a shape that can be written anywhere."""
    with _SOURCE_LOCK:
        rows = [{"id": r["id"], "calls": r["calls"], "total_ms": r["total_ms"],
                 "last_ms": r["last_ms"], "status": r["status"]}
                for r in SOURCE_TIME.values()]
    rows.sort(key=lambda r: -(r["total_ms"] or 0))
    return {"news_cache_hits": NEWS_CACHE["hits"], "news_cache_misses": NEWS_CACHE["misses"],
            # Where the cache was actually read from and written to. On 2026-12-28 a cache that wrote
            # to a path nothing commits cost 126 misses and the only evidence was a log line; the
            # answer belongs in the published file, where the next pass can be read against it.
            "news_cache_read_from": NEWS_CACHE_STATE["read_from"],
            "news_cache_wrote": list(NEWS_CACHE_STATE["wrote"]),
            "news_cache_errors": list(NEWS_CACHE_STATE["errors"]),
            # The ban guard: how many news lookups this pass made, how many it dropped after the
            # host started answering 429, and how many 429s the host had returned when it stopped.
            # Two different numbers, named so neither can be read as the other: every Google News call
            # this pass made (all four paths), and the subset made by the enrichment wrapper.
            "news_google_calls": HOST_CALLS.get("news.google.com", 0),
            # main, 30 Dec 02:35: "٢٧ مدونة بتتسأل من عنوان واحد كل دورة. لو ده بيضرب الحد على مدوناتنا،
            # يبقى إحنا بنبطّئ فهرسة مدوناتنا بأنفسنا." The question needs a count of requests per host,
            # not a count of sources: one blog asked ten times and ten blogs asked once are the same
            # number of sources and ten times the rate. Counted at the fetch, so a cache hit is not a
            # request and a circuit-open refusal is not one either.
            "host_calls": dict(sorted(HOST_CALLS.items(), key=lambda kv: (-kv[1], kv[0]))[:15]),
            "host_calls_blogspot": sum(v for k, v in HOST_CALLS.items()
                                       if str(k).endswith("blogspot.com")),
            "hosts_blogspot": len([k for k in HOST_CALLS if str(k).endswith("blogspot.com")]),
            "news_enrich_calls": GNEWS_GUARD["calls"],
            "news_skipped_after_429": GNEWS_GUARD["skipped"],
            "gnews_429s": _gnews_429s(),
            "news_skipped_interval": GNEWS_SKIPPED["items"],
            "news_interval_hours": round(GNEWS_INTERVAL / 3600.0, 1),
            # Checked and deferred, together and by name: a count of what was looked at, next to the
            # list of what was not, so neither can be read as the other.
            "news_checked": NEWS_CHECKED["items"],
            "news_opened_by_backlog": GNEWS_OPENED["by_backlog"],
            "news_backlog_limit": NEWS_BACKLOG_OPEN,
            "news_deferred_cap": list(GNEWS_DEFERRED["names"]),
            "news_cap": NEWS_MAX_PER_PASS,
            # Sources that refused a rate in the last day are read from cache for four hours; this is
            # how many reads that saved, so the rule can be judged by a number and not by its story.
            "slow_cache_hits": SLOW_CACHE_HITS["hits"],
            "slow_cache_hosts": len(RATE_HOSTS),
            # What an eight-hour tolerance would have served instead of asking again, by host. Zero
            # means the longer cache buys nothing on this pass and cannot cost freshness either.
            "slow_cache_near_8h": {"count": SLOW_CACHE_NEAR["n"],
                                   "by_host": dict(SLOW_CACHE_NEAR["by_host"])},
            # What tolerance each host family is actually getting, in hours, so nobody has to read the
            # code to know whether the eight hours went in or not.
            "slow_cache_ttl_hours": dict(
                [(k, round(v / 3600.0, 1)) for k, v in SLOW_CACHE_TTL_BY_HOST.items()]
                + [["default", round(SLOW_CACHE_TTL / 3600.0, 1)]]),
            # The same lesson as the news cache, one layer up: a list that is written where nothing
            # commits it is no list. These three say where it was read, where it was written, and what
            # refused the write - in the published file, not in a log nobody keeps.
            "rate_hosts_read_from": RATE_HOSTS_STATE["read_from"],
            "rate_hosts_wrote": list(RATE_HOSTS_STATE["wrote"]),
            "rate_hosts_errors": list(RATE_HOSTS_STATE["errors"]),
            "source_calls_total": sum(int(r["calls"] or 0) for r in rows),
            "slowest_sources": rows[:limit],
            "source_wait_ms_total": round(sum(float(r["total_ms"] or 0) for r in rows), 1),
            "sources_counted": len(rows)}


STALE_AFTER_MIN = int(os.environ.get("TREND_STALE_AFTER_MIN", "120"))
STALE_STOPPED_MIN = int(os.environ.get("TREND_STALE_STOPPED_MIN", "360"))


def _stale_notice(payload, built_at=None):
    """The age of the numbers, said in the HTML itself and not only by the script.

    The script that already says this runs in a browser. A crawler reads the HTML, and a page that
    shows old numbers without saying they are old is indexed as a fact - and every number here
    carries its time (main, 2026-12-28). Both, not one instead of the other: this writes the state at
    build time, the script keeps it true afterwards.
    """
    try:
        gen = str(payload.get("generated_at") or "")
        t = datetime.datetime.fromisoformat(gen.replace("Z", "+00:00"))
        if t.tzinfo is None:
            t = t.replace(tzinfo=datetime.timezone.utc)
        age_min = (datetime.datetime.now(datetime.timezone.utc) - t).total_seconds() / 60.0
    except Exception:  # noqa: BLE001
        return None, None
    hours = round(age_min / 6) / 10
    built = (built_at or datetime.datetime.now(datetime.timezone.utc)).strftime("%Y-%m-%dT%H:%MZ")
    stamp = ' <span class="act">وقت البناء %s · عمر الأرقام %s ساعة.</span>' % (built, hours)
    if payload.get("incomplete"):
        return ("stale bad",
                "<b>الفيد ناقص النهاردة.</b> آخر دورة بقالها %s ساعة، والأرقام هنا مش اللحظة.%s"
                % (hours, stamp))
    if age_min >= STALE_STOPPED_MIN:
        return ("stale bad",
                "<b>الأرقام وقفت.</b> آخر دورة على الصفحة دي بقالها %s ساعة. "
                "معنى كده إن البناء ما اشتغلش من ساعتها، مش إن مفيش حاجة بتحصل في العالم.%s"
                % (hours, stamp))
    if age_min >= STALE_AFTER_MIN:
        return ("stale",
                "<b>الأرقام دي متأخرة.</b> آخر دورة بقالها %s ساعة، والدورة بتشتغل كل ساعة. "
                "اقراها على إنها آخر حاجة وصلت، مش اللحظة.%s" % (hours, stamp))
    return None, None


def _calls_note_html(html, payload):
    """How many source calls this pass made, in the page: a number nobody sees is not a check."""
    n = (payload.get("run") or {}).get("source_calls_total")
    if n is None:
        return html
    hits = (payload.get("run") or {}).get("news_cache_hits")
    misses = (payload.get("run") or {}).get("news_cache_misses")
    extra = ""
    if hits is not None and misses is not None and (hits + misses) > 0:
        extra = " · من الكاش: <b>%d</b> من %d" % (hits, hits + misses)
    note = '<div class="note" id="calls">نداءات المصادر في الدورة دي: <b>%s</b>%s</div>' % (n, extra)
    marker = '<div id="stale"'
    i = html.find(marker)
    if i < 0:
        return html
    return html[:i] + note + "\n" + html[i:]


def _stale_in_html(html, payload):
    cls, msg = _stale_notice(payload)
    if not msg:
        return html
    old = '<div id="stale" class="stale" hidden></div>'
    if old not in html:
        print("stale: the page has no #stale placeholder; the HTML notice was not written")
        return html
    print("stale: page built with the age notice in the HTML (%s)" % cls)
    return html.replace(old, '<div id="stale" class="%s">%s</div>' % (cls, msg), 1)


# ---- a six-hour cache for the Google News lookups ------------------------------------------------
# The pass asks news.google.com twice per item (English title, Arabic title) over ~63 items: 126 calls
# in one run. Cutting the items costs coverage - a cap of ten items on 2026-12-28 took the pass from 54
# topics to 11 - so the lever is the work, not the coverage: the same headline does not change in six
# hours, and a headline read in an earlier pass should cost zero calls now (main, 2026-12-28).
# The cache lives under the hub's data/trends/state/ because the runner throws the engine checkout
# away; DATA is the fallback for a run outside the hub.
NEWS_CACHE_TTL = int(os.environ.get("TREND_NEWS_CACHE_TTL", str(6 * 3600)))
# 2026-12-29 18:35 (main): Google News does not need reading every pass. It answered 10 of the 20
# refusals in the 15:58 pass on its own, and a headline does not change between two passes 45 minutes
# apart. The lookups run at most once every six hours now; a pass inside that window costs zero calls
# and every item still gets the links that were already fetched. The stamp rides in the news cache
# file, which is the one state file measured to persist across passes (news_cache_read_from proves it),
# so this needs no new mechanism.
GNEWS_INTERVAL = int(os.environ.get("TREND_GNEWS_INTERVAL", str(6 * 3600)))
GNEWS_SKIPPED = {"items": 0}
# 2026-12-29 19:33 (main): a cap is a count, not a clock. A time ceiling breaks itself at a size the
# owner never named, and a pass that ran out of seconds looks the same as a pass that ran out of work.
# Sixty records per pass is the cap; what did not fit is deferred BY NAME in the payload, so a deferral
# can never be read as coverage. Checked and deferred are printed together, always.
NEWS_MAX_PER_PASS = int(os.environ.get("TREND_NEWS_MAX_PER_PASS", "60"))
# 2026-12-29 21:33 (main): the window opened on the clock, and the problem was the demand. 34 items
# were waiting while the enrichment sat closed - not because of the time, because of the condition.
# A backlog above twenty opens the enrichment whatever the clock says: below that the wait is normal,
# above it the pass is losing topics to save calls. Measured on the 19:22:46Z pass: 145 inputs read,
# 26 verified (18%), 34 deferred, news_enrich_calls 0.
NEWS_BACKLOG_OPEN = int(os.environ.get("TREND_NEWS_BACKLOG_OPEN", "20"))
GNEWS_OPENED = {"by_backlog": 0}
GNEWS_DEFERRED = {"names": []}
NEWS_CHECKED = {"items": 0}
NEWS_CACHE = {"hits": 0, "misses": 0}
NEWS_CACHE_STATE = {"read_from": None, "wrote": [], "errors": []}
_ORIG_NEWS_ENRICH = getattr(trends, "news_enrich", None)


def _news_cache_paths():
    """Every place the cache may live, best first.

    Written to all of them and read from the first that has it: the runner's layout is the one thing
    this file cannot see from here, and on 2026-12-28 a single guessed path produced 126 misses and no
    file in the repository. A path that is written where nothing commits it is the same as no cache.
    """
    out = []
    # trends.CACHE_DIR is the fetch cache's own directory. It is first because it is the one path a
    # workflow can persist for this run without committing anything, and it is where the engine
    # already knows how to write. The hub's data/trends/state comes next: it is the only candidate a
    # run outside that mechanism gets into the repository. DATA is last, and the runner throws it away.
    cache_dir = getattr(trends, "CACHE_DIR", None)
    if cache_dir:
        out.append(os.path.join(cache_dir, "news-cache.json"))
    for rel in (os.path.join("data", "trends", "state"), os.path.join("data", "trends")):
        p = os.path.join(HERE, os.pardir, rel)
        if os.path.isdir(p):
            out.append(os.path.join(p, "news-cache.json"))
    out.append(os.path.join(DATA, "news-cache.json"))
    # Absolute, with the .. resolved. A relative path in this log read as "it wrote somewhere in the
    # repository" three times today when it had written into the checkout the runner deletes.
    return [os.path.abspath(x) for x in out]


def _news_cache_write_paths():
    """Where the cache is written: every read path would leave two copies in the repository.

    The cache dir, then the first hub directory that exists, then DATA. The second hub directory
    stays a read candidate only: a pass that writes both would commit the same file twice a pass.
    """
    out = []
    cache_dir = getattr(trends, "CACHE_DIR", None)
    if cache_dir:
        out.append(os.path.join(cache_dir, "news-cache.json"))
    for rel in (os.path.join("data", "trends", "state"), os.path.join("data", "trends")):
        d = os.path.join(HERE, os.pardir, rel)
        if os.path.isdir(d):
            out.append(os.path.join(d, "news-cache.json"))
            break
    out.append(os.path.join(DATA, "news-cache.json"))
    return [os.path.abspath(x) for x in out]


def _news_cache_path():
    paths = _news_cache_paths()
    return paths[0] if paths else os.path.join(DATA, "news-cache.json")


def _news_key(title, lang):
    return hashlib.sha1(("%s|%s" % (lang, (title or "").strip().lower())).encode("utf-8")).hexdigest()


def _load_news_cache():
    for p in _news_cache_paths():
        try:
            with open(p) as f:
                got = json.load(f)
            if isinstance(got, dict):
                print("news cache: read %d entries from %s" % (len(got), p))
                NEWS_CACHE_STATE["read_from"] = p
                return got
        except Exception:  # noqa: BLE001
            continue
    print("news cache: nothing to read at %s" % ", ".join(_news_cache_paths()))
    return {}


def _save_news_cache(cache, now):
    keep = {k: v for k, v in cache.items()
            if isinstance(v, dict) and (k.startswith("__") or (now - float(v.get("at") or 0)) < NEWS_CACHE_TTL)}
    wrote = []
    for p in _news_cache_write_paths():
        try:
            d = os.path.dirname(p)
            if d and not os.path.isdir(d):
                os.makedirs(d, exist_ok=True)
            with open(p, "w") as f:
                json.dump(keep, f, ensure_ascii=False)
            wrote.append(p)
            NEWS_CACHE_STATE["wrote"].append(p)
        except Exception as exc:  # noqa: BLE001
            print("news cache: could not write %s (%s)" % (p, exc))
            NEWS_CACHE_STATE["errors"].append("%s: %s" % (p, exc))
    print("news cache: %d entries kept of %d, written to %s"
          % (len(keep), len(cache), ", ".join(wrote) if wrote else "NOWHERE"))


# ---- Google News stops being asked once it starts saying 429 ----------------------------------
# Measured on the 2026-12-28T23:04:12Z pass: 326 source calls, 98 x HTTP 429, 64 of them from
# news.google.com, both gnews sources failed, and the pass spent its time in backoff sleeps. The
# host breaker in this file closes a host after four rate limits, but the news lookups are made by
# trends.gnews_search inside a four-worker pool, so a dozen are already in flight before the first
# close lands. Measured 2026-12-29 14:17Z: a stop of 8 produced 12 refusals from news.google.com,
# because four workers were in flight when the eighth landed. The stop is 4 now: the overshoot is one
# pool, so four plus four is the ceiling, and a call that would be refused returns nothing anyway. The lookups are wrapped here: once the host has said 429 this many times in a pass,
# the rest of the items are skipped, not retried, and the count goes into the payload. An item that
# was skipped is looked up next pass, and the cache makes a warm pass cost zero (main, 2026-12-28:
# 126 calls in one run is a ban risk, not a cost).
GNEWS_429_STOP = int(os.environ.get("TREND_GNEWS_429_STOP", "4"))
GNEWS_GUARD = {"calls": 0, "skipped": 0, "open": True}
_ORIG_GNEWS = getattr(trends, "gnews_search", None)


def _gnews_429s():
    try:
        return int(((getattr(trends, "HTTP_429", {}) or {}).get("by_host") or {}).get("news.google.com", 0))
    except Exception:  # noqa: BLE001
        return 0


def _guarded_gnews(*args, **kwargs):
    if _ORIG_GNEWS is None:
        return None
    if not GNEWS_GUARD["open"]:
        GNEWS_GUARD["skipped"] += 1
        return None
    if _gnews_429s() >= GNEWS_429_STOP:
        GNEWS_GUARD["open"] = False
        GNEWS_GUARD["skipped"] += 1
        print("gnews: news.google.com answered 429 %d times this pass; the rest of the lookups wait "
              "for the next pass" % _gnews_429s())
        return None
    GNEWS_GUARD["calls"] += 1
    return _ORIG_GNEWS(*args, **kwargs)


if _ORIG_GNEWS is not None:
    trends.gnews_search = _guarded_gnews


def _bounded_news_enrich(log, items, workers=4):
    """Every item still gets its news check; the ones already checked cost no call."""
    if _ORIG_NEWS_ENRICH is None:
        return {}
    items = list(items or [])
    cache = _load_news_cache()
    now = time.time()
    out, todo = {}, []
    for it in items:
        en_k = _news_key(it.get("title"), "en")
        ar_k = _news_key(it.get("title_ar") or it.get("title"), "ar")
        en, ar = cache.get(en_k), cache.get(ar_k)
        ok_en = bool(en) and (now - float(en.get("at") or 0)) < NEWS_CACHE_TTL
        ok_ar = bool(ar) and (now - float(ar.get("at") or 0)) < NEWS_CACHE_TTL
        NEWS_CACHE["hits"] += (1 if ok_en else 0) + (1 if ok_ar else 0)
        NEWS_CACHE["misses"] += (0 if ok_en else 1) + (0 if ok_ar else 1)
        if ok_en and ok_ar:
            out[it.get("key")] = {"en": en.get("v"), "ar": ar.get("v")}
        else:
            todo.append(it)
    last = cache.get("__last_pass__") or {}
    last_at = float(last.get("at") or 0) if isinstance(last, dict) else 0.0
    inside = (now - last_at) < GNEWS_INTERVAL if last_at else False
    backlog = len(todo) > NEWS_BACKLOG_OPEN
    if inside and backlog:
        GNEWS_OPENED["by_backlog"] = len(todo)
        print("news: %d items waiting, above the backlog limit of %d -> the enrichment opens whatever "
              "the clock says" % (len(todo), NEWS_BACKLOG_OPEN))
        inside = False
    if todo and inside:
        GNEWS_SKIPPED["items"] += len(todo)
        print("news: %d items wait for the next six-hour window (last lookup %d minutes ago)"
              % (len(todo), int((now - last_at) / 60)))
        todo = []
    if len(todo) > NEWS_MAX_PER_PASS:
        GNEWS_DEFERRED["names"] = [it.get("title") for it in todo[NEWS_MAX_PER_PASS:]]
        print("news: %d records checked, %d deferred to the next pass (cap %d)"
              % (NEWS_MAX_PER_PASS, len(todo) - NEWS_MAX_PER_PASS, NEWS_MAX_PER_PASS))
        todo = todo[:NEWS_MAX_PER_PASS]
    if todo:
        fresh = _ORIG_NEWS_ENRICH(log, todo, workers) or {}
        NEWS_CHECKED["items"] += len(todo)
        cache["__last_pass__"] = {"at": now}
        for it in todo:
            r = fresh.get(it.get("key")) or {}
            out[it.get("key")] = r
            for lang, title in (("en", it.get("title")), ("ar", it.get("title_ar") or it.get("title"))):
                if r.get(lang) is not None:
                    cache[_news_key(title, lang)] = {"at": now, "v": r.get(lang)}
    _save_news_cache(cache, now)
    print("news cache: hits %d, misses %d, calls this pass %d, checked %d, deferred %d"
          % (NEWS_CACHE["hits"], NEWS_CACHE["misses"], 2 * len(todo), len(todo),
             GNEWS_SKIPPED["items"] + len(GNEWS_DEFERRED["names"])))
    return out


if _ORIG_NEWS_ENRICH is not None:
    trends.news_enrich = _bounded_news_enrich


def _source_wait(payload):
    """Put the answer in the payload, not only in a log nobody keeps."""
    run = payload.setdefault("run", {})
    run.update(slowest_sources())
    return run

# The shim that stood here bound `_norm` to `norm` so the consumption pass would not fail. It is
# gone: the one call site that used `_norm` now calls `norm`, which is the name the module defines.
# A shim for a missing name hides the next missing name too, and this one was masking a real defect
# in a file the guard below now checks on every run (undef_check.py).

DATA = os.path.join(HERE, "data")
DOCS = os.path.join(HERE, "docs")


TRANSLATIONS = {}


def row(it):
    """Arabic for one feed row. English fields are left exactly as the engine wrote them."""
    if not isinstance(it, dict) or not it.get("title"):
        return it
    ta = arabic.title_ar(it.get("title"), it.get("title_ar"), it.get("field"))
    it["title_ar"] = ta["text"]
    it["title_ar_source"] = ta["source"]
    it["title_ar_coverage"] = ta["coverage"]
    tr = TRANSLATIONS.get(it.get("title"))
    if tr and tr.get("ar") and ta["source"] != "source":
        it["title_ar_glossary"] = ta["text"]
        it["title_ar_glossary_coverage"] = ta["coverage"]
        it["title_ar"] = tr["ar"]
        it["title_ar_source"] = "machine_translation:mymemory"
        it["title_ar_coverage"] = 1.0
        it["title_ar_checked"] = False
        it["title_ar_coverage_kind"] = "share of words rendered by the machine translator; says nothing about correctness"
        it["title_ar_note"] = "machine translation (MyMemory, match %s), not human-checked; coverage 1.0 means every word was rendered, not that it is correct" % tr.get("match")
    niche = it.get("niche")
    if not niche and it.get("target_blog"):
        niche = {"slug": it.get("target_blog")}
    if not niche and it.get("route_to") and it.get("route_to") != "needs a new property":
        # A properties row carries the routing without the niche object; without this the Arabic fit
        # line said "no match in the index" about a topic the same row routed to that property.
        hits = it.get("fit_hits") or {}
        niche = {"slug": it.get("route_to"), "seed_hits": hits.get("seed_hits") or [],
                 "lexicon_hits": hits.get("lexicon_hits") or [],
                 "subject_hits": hits.get("subject_hits") or [],
                 "field_hit": bool(hits.get("field_hit"))}
    it["fit_ar"] = arabic.fit_ar(niche, it.get("field"), it.get("niche_reason"))
    it["angle_ar"] = arabic.angle_ar_from_en(it.get("unused_angle") or it.get("angle"))
    if it.get("title_ar_source") in ("machine_translation:mymemory", "source") and it.get("title_ar"):
        it["angle_ar_generic"] = it["angle_ar"]
        it["angle_ar"] = "عن «%s»: %s" % (it["title_ar"], it["angle_ar"])
        it["angle_ar_kind"] = "engine template with the story's own Arabic title"
    return it


CAMPUS = ("جامعة", "الجامعة", "جامعات", "كلية", "طلاب", "طلبة", "طالبات", "الطلاب", "الطالبات", "مدرسة", "المدارس",
          "الثانوية", "امتحان", "الامتحانات", "university", "students", "campus", "school")


def reclass(it):
    """Campus and school news is education, not whatever topic word it mentions (AI, physics).
    The engine's own tag is kept in field_engine so the change is visible."""
    if not isinstance(it, dict) or not it.get("title"):
        return it
    f = it.get("field")
    if f in (None, "education", "kids"):
        return it
    t = str(it.get("title")).lower()
    if any(w in t for w in CAMPUS):
        it["field_engine"] = f
        it["field"] = "education"
        it["field_reclass"] = "title names a university, students or school; engine tag was %s" % f
    return it


# Properties in the sites index that can carry education news. The index has one school-lessons
# property (short maths and science lessons), which is not a news or campus property, so campus
# stories have no home today: the engine's seed-term match sent one to the AI blog because the
# title said "AI". A campus story is re-routed to needs_new_site unless it already sits on one of these.
EDU_PROPS = set()


def campus_guard(it):
    if not isinstance(it, dict) or not it.get("title"):
        return it
    t = str(it.get("title")).lower()
    if not any(w in t for w in CAMPUS):
        return it
    cur = it.get("target_blog") or it.get("property") or it.get("suggested_property")
    if cur in EDU_PROPS:
        return it
    it["route_engine"] = {"target_blog": it.get("target_blog"), "property": it.get("property"),
                          "suggested_property": it.get("suggested_property"), "niche": it.get("niche"),
                          "needs_new_site": it.get("needs_new_site")}
    it["field"] = "education"
    it["niche"] = None
    it["target_blog"] = None
    it["property"] = None
    it["suggested_property"] = None
    it["route_to"] = "needs a new property"
    it["route_confidence"] = "campus_guard"
    it["needs_new_site"] = True
    it["niche_reason"] = "campus or university story: the title matched %s on topic words only; no education-news property exists in the sites index" % (cur or "no blog")
    it["new_site_reason"] = "no education news property in the index"
    return it


# The feed is published from the hub repo (msalah3003-blip.github.io/data/trends/). trend-engine keeps
# the archive copy, which no longer moves on every run, so the payload states the published address and
# names the archive separately: a reader must not be sent to the copy that stops updating.
PUB_FEED = "https://msalah3003-blip.github.io/data/trends/latest.json"
PUB_HISTORY = "https://msalah3003-blip.github.io/data/trends/history.json"
# Retired on 2026-12-09. The archive copy at /trend-engine/data/latest.json is now a static notice:
# it was written only by a scheduled GitHub Action that stopped firing, and the publishing line read
# it as if it were current. One feed is the source of truth.
ARCHIVE_FEED = None
ARCHIVE_FEED_NOTE = ("retired 2026-12-09: the archive copy is a static notice, not a feed; read the "
                     "primary feed")


SLOT_HOURS = 2


def _plus_hours(stamp, hours):
    from datetime import datetime, timedelta, timezone
    try:
        d = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None
    return (d + timedelta(hours=hours)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _property_languages():
    """slug -> the property's language, the axis the no-repeat rule works on."""
    try:
        with open(os.path.join(DATA, "properties.json")) as f:
            props = json.load(f)
    except Exception:  # noqa: BLE001
        return {}
    rows = props if isinstance(props, list) else (props.get("properties") or props.get("rows") or [])
    out = {}
    for r in (rows if isinstance(rows, list) else []):
        slug, lang = r.get("slug"), (r.get("language") or "")
        if slug and lang:
            out[slug] = consume.lang_code(lang.split("·")[-1])
    return out


def open_slot(payload, ledger_path=os.path.join(DATA, "published.json")):
    """One slot per pass: the highest-scoring topic nobody has published inside the window.

    A pass that finds nothing worth publishing says so and hands production nothing. The slot carries
    its two-hour deadline and the score of the topic it beat, so the choice and the thing passed over
    are both visible. Identity is the story id, not the wording of a title.
    """
    try:
        with open(ledger_path) as f:
            ledger = json.load(f)
    except Exception:  # noqa: BLE001
        ledger = {}
    line = list((payload.get("handoff") or {}).get("publishing_line") or [])
    # A topic the duplicate guard could not clear is not evidence of a new subject: CHECK means it
    # resembles something the estate already published and nobody has read that post yet. The slot
    # therefore goes to the best cleared topic first. A pass where nothing cleared still moves: the
    # best CHECK takes the slot carrying verify_before_write and the post it resembles, so whoever
    # writes it compares the two before writing and drops it if it is the same story. A row with no
    # verdict at all counts as cleared: it was never compared, which is not the same as suspect.
    def _verdict(r):
        return ((r.get("dupcheck") or {}).get("verdict") or "CLEAR")
    review = [r for r in line if _verdict(r) != "CLEAR"]
    for r in review:
        r["verify_before_write"] = True
        r["verify_against"] = (r.get("dupcheck") or {}).get("match")
        r["verify_note"] = ("the duplicate guard could not clear this topic: compare it with the post in "
                            "verify_against before writing; if it is the same story, drop it and say so")
    # The CLEAR-first choice is made after the ledger check, not before it: narrowing the line to
    # the cleared rows here let one stale CLEAR that the ledger blocks take the pass's only slot
    # away from twelve eligible CHECK rows, and the 09:24 replay handed production nothing.
    # a word is name-like only if it is rare across everything the engine has seen, not just tonight:
    # fifteen titles are too few to tell a name from an adjective that happens to be unusual today
    titles = [it.get("title") for it in payload.get("items") or []]
    titles += [str(r.get("topic") or "") for k in ("taken", "picks", "skipped")
               for r in (ledger.get(k) or [])]
    try:
        with open(os.path.join(DATA, "topics.json")) as f:
            titles += [str(h.get("title") or "") for h in (json.load(f) or {}).values()]
    except Exception:  # noqa: BLE001
        pass
    # the handoff row does not carry the item's slug, so take the identity from the item with the
    # same title rather than inventing one from the wording here
    slug_by_title = {it.get("title"): it.get("slug") for it in payload.get("items") or []}
    for r in line:
        if not r.get("story_id"):
            r["story_id"] = slug_by_title.get(r.get("title")) or r.get("slug")
    cands = sorted(line, key=lambda r: -(r.get("score") or 0))
    considered = len(cands)
    prop_lang = _property_languages()
    eligible, skipped_now, second_angle = [], [], []
    for r in cands:
        sid = r.get("story_id") or r.get("slug")
        blk = consume.ledger_block(ledger, r.get("title"), sid)
        if blk:
            skipped_now.append({"at": payload.get("generated_at"), "topic": r.get("title"),
                                "score": r.get("score"), "story_id": sid,
                                "blocked_by": {k: blk.get(k) for k in
                                               ("story_id", "url", "blog", "published", "age_days", "source")},
                                "reason": "already in the ledger inside the %d-day window" % consume.WINDOW_DAYS})
            continue
        lang = prop_lang.get(r.get("route_to") or r.get("target_blog")) or consume.lang_of(r)
        r["lang"] = lang
        cross = consume.ledger_story_block(ledger, r.get("title"), r.get("title_ar"), lang)
        if cross:
            angle, was = r.get("angle"), cross.get("angle")
            earns = bool(angle and was and angle != was and (cross.get("age_days") or 0) >= 1)
            if earns:
                second_angle.append({"at": payload.get("generated_at"), "topic": r.get("title"),
                                     "story_id": sid, "lang": lang, "angle": angle,
                                     "after": {"blog": cross.get("blog"), "angle": was,
                                               "age_days": cross.get("age_days")},
                                     "reason": "second angle on the same story, a day or more later"})
            else:
                skipped_now.append({"at": payload.get("generated_at"), "topic": r.get("title"),
                                    "score": r.get("score"), "story_id": sid, "lang": lang,
                                    "blocked_by": {k: cross.get(k) for k in
                                                   ("story_id", "url", "blog", "published", "age_days",
                                                    "source", "matched_words")},
                                    "reason": "same story already published in %s on %s"
                                              % (lang, cross.get("blog"))})
                continue
        ent = consume.ledger_entity_block(ledger, r.get("title"), lang, titles)
        if ent:
            skipped_now.append({"at": payload.get("generated_at"), "topic": r.get("title"),
                                "score": r.get("score"), "story_id": sid, "lang": lang,
                                "entity": ent.get("entity"),
                                "blocked_by": {k: ent.get(k) for k in
                                               ("story_id", "url", "blog", "published", "age_hours", "source")},
                                "reason": "same subject %r already published in %s on %s, %.1f hours ago"
                                          % (ent.get("entity"), lang, ent.get("blog"), ent.get("age_hours") or 0.0)})
            continue
        eligible.append(r)
    prod = payload.setdefault("production", {})
    prod["slot_rule"] = ("one slot per pass: the highest-scoring topic that is neither taken nor skipped "
                         "inside the %d-day window; nothing is handed over when none qualifies" % consume.WINDOW_DAYS)
    prod["slot_window_hours"] = SLOT_HOURS
    prod["slot_skipped"] = skipped_now
    prod["slot_mode"] = None  # decided below, once the topics that are free to run are known
    prod["slot_needs_review"] = [{"title": r.get("title"), "score": r.get("score"),
                                  "verdict": _verdict(r), "verify_against": r.get("verify_against")}
                                 for r in review]
    prod["slot_needs_review_note"] = ("topics the duplicate guard left at CHECK. The slot takes one of "
                                      "them only when nothing cleared, and it carries verify_before_write: "
                                      "compare it with verify_against before writing, and drop it if it is "
                                      "the same story.")
    prod["second_angle"] = second_angle
    # The radar's brief takes the slot before the old queue. See _radar_slot_brief for the rule
    # and for why a brief that still needs translation is skipped instead of published.
    _rb, _rb_note = _radar_slot_brief()
    if _rb:
        _at = payload.get("generated_at")
        prod["slot_mode"] = "radar"
        prod["slot"] = {"at": _at, "deadline": _plus_hours(_at, SLOT_HOURS),
                        "topic": _rb.get("topic"), "score": _rb.get("score"),
                        "route_to": _rb["channel"].get("name"), "blog": _rb.get("paired_blog"),
                        "story_id": None, "beat": None, "considered": considered,
                        "lang": "ar", "angle": _rb.get("angle_ar"),
                        "story_words": consume.story_words(_rb.get("topic"), _rb.get("topic_ar")),
                        "source": "radar"}
        _rb = dict(_rb)
        _rb["blog"] = _rb.get("paired_blog")          # the key the production line reads
        _rb["route_to"] = _rb["channel"].get("name")
        prod["briefs"] = [_rb]
        prod["briefs_considered"] = considered
        prod["briefs_all_count"] = 1
        prod["radar"] = {"injected": 1, "took_slot": True, "topic": _rb.get("topic"),
                         "channel": _rb["channel"].get("name"), "radar_taken_at": _rb.get("radar_taken_at"),
                         "note": _rb_note}
        payload.setdefault("run", {})["slot"] = {"picked": _rb.get("topic"), "score": _rb.get("score"),
                                                 "beat": None, "considered": considered,
                                                 "skipped": len(skipped_now),
                                                 "deadline": prod["slot"]["deadline"],
                                                 "source": "radar"}
        try:
            consume.record_pick(prod["slot"], os.path.dirname(ledger_path) or "data", skipped=skipped_now)
        except Exception as exc:  # noqa: BLE001
            payload.setdefault("failures", []).append({"source": "slot_record", "error": str(exc)[:120]})
        return payload
    prod["radar"] = {"injected": 0, "took_slot": False, "note": _rb_note}
    if not eligible:
        prod["slot"] = None
        prod["slot_note"] = "no topic qualified this pass; nothing handed to production"
        prod["slot_mode"] = "none"
        prod["briefs_considered"] = considered
        prod["briefs"] = []
        # The engine found nothing, but the radar may have a routable row: that is exactly the
        # case this injection exists for.
        _inject_radar(prod, payload)
        payload.setdefault("run", {})["slot"] = {"picked": None, "considered": considered,
                                                 "skipped": len(skipped_now)}
        try:
            if skipped_now:
                consume.record_pick(None, os.path.dirname(ledger_path) or "data", skipped=skipped_now)
        except Exception as exc:  # noqa: BLE001
            payload.setdefault("failures", []).append({"source": "slot_skip_record", "error": str(exc)[:120]})
        return payload
    cleared_now = [r for r in eligible if _verdict(r) == "CLEAR"]
    slot_mode = "cleared" if cleared_now else "best_check"
    prod["slot_mode"] = slot_mode
    pool = cleared_now or eligible
    pick, beat = pool[0], (pool[1] if len(pool) > 1 else None)
    at = payload.get("generated_at")
    slot = {"at": at, "deadline": _plus_hours(at, SLOT_HOURS), "topic": pick.get("title"),
            "score": pick.get("score"), "route_to": pick.get("route_to"),
            "blog": pick.get("target_blog"), "story_id": pick.get("story_id") or pick.get("slug"),
            "beat": ({"topic": beat.get("title"), "score": beat.get("score")} if beat else None),
            "considered": considered, "lang": pick.get("lang"), "angle": pick.get("angle"),
            "story_words": consume.story_words(pick.get("title"), pick.get("title_ar"))}
    prod["slot"] = slot
    bs = [b for b in (prod.get("briefs") or []) if b.get("topic") == pick.get("title")]
    prod["briefs_considered"] = considered
    prod["briefs_all_count"] = len(prod.get("briefs") or [])
    prod["briefs"] = bs
    _inject_radar(prod, payload, slot_topic=pick.get("title"))
    payload.setdefault("run", {})["slot"] = {"picked": pick.get("title"), "score": pick.get("score"),
                                             "beat": slot["beat"], "considered": considered,
                                             "skipped": len(skipped_now), "deadline": slot["deadline"]}
    try:
        consume.record_pick(slot, os.path.dirname(ledger_path) or "data", skipped=skipped_now)
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "slot_record", "error": str(exc)[:120]})
    return payload


RADAR_QUEUE = "https://msalah3003-blip.github.io/data/radar/production-queue.json"


def _radar_slot_brief():
    """The radar's best brief that can actually be published, or None.

    The owner's rule (2026-12-18): the radar's brief takes the slot before anything in the old
    queue, because a brief that is hours old is still the trend and a queue topic from a week ago
    has already missed. A brief that needs translation with no Arabic variant is skipped rather
    than published in English on an Arabic channel, and the next one is tried.
    """
    try:
        req = urllib.request.Request(RADAR_QUEUE, headers={"User-Agent": "trend-engine/1.0"})
        with urllib.request.urlopen(req, timeout=20) as f:
            q = json.load(f)
    except Exception:  # noqa: BLE001
        return None, "queue unreadable"
    briefs = [b for b in (q.get("briefs") or []) if (b.get("channel") or {}).get("name")]
    briefs.sort(key=lambda b: b.get("score") or 0, reverse=True)
    skipped = []
    for b in briefs:
        if b.get("needs_review"):
            skipped.append({"topic": b.get("topic"),
                            "reason": "verification failed: %s" % ((b.get("verification") or {}).get("status"))})
            continue
        if b.get("needs_translation") or not b.get("topic_ar"):
            skipped.append({"topic": b.get("topic"), "reason": "needs translation, no Arabic variant"})
            continue
        return b, {"skipped": skipped}
    return None, {"skipped": skipped, "reason": "no publishable radar brief"}


def _inject_radar(prod, payload, slot_topic=None):
    """Put the radar's routable brief in front of production, after the routable filter, never before.

    Why here and not in the production line: the line already reads production.briefs from this
    payload, so one injection point serves it without a second consumer learning a second format.
    Why after the filter: a brief on the wrong channel is worse than no brief. If the radar has no
    routable row the queue is empty and nothing is added - an unclassified row is not a brief.
    A failure to read the queue is recorded in failures and never fails the pass.
    """
    try:
        req = urllib.request.Request(RADAR_QUEUE, headers={"User-Agent": "trend-engine/1.0"})
        with urllib.request.urlopen(req, timeout=20) as f:
            q = json.load(f)
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append(
            {"source": "radar_queue", "error": "%s: %s" % (type(exc).__name__, exc)})
        prod["radar"] = {"injected": 0, "reason": "queue unreadable"}
        return
    briefs = q.get("briefs") or []
    if not briefs:
        prod["radar"] = {"injected": 0,
                         "reason": q.get("no_routable_row") and "no routable row this pass"
                                   or "queue empty"}
        return
    b = briefs[0]
    # The same two guards as the slot: a brief that still needs translation, or one the radar could
    # not verify, is not handed to production by the back door either.
    if b.get("needs_review"):
        prod["radar"] = {"injected": 0, "reason": "verification failed: %s"
                         % ((b.get("verification") or {}).get("status"))}
        return
    if b.get("needs_translation") or not b.get("topic_ar"):
        prod["radar"] = {"injected": 0, "reason": "needs translation, no Arabic variant"}
        return
    if slot_topic and b.get("topic") == slot_topic:
        prod["radar"] = {"injected": 0, "reason": "the slot already picked this topic"}
        return
    if not (b.get("channel") or {}).get("name"):
        prod["radar"] = {"injected": 0, "reason": "brief has no channel; not routed"}
        return
    b = dict(b)
    b["blog"] = b.get("paired_blog")                  # the key the production line reads
    b["route_to"] = b["channel"].get("name")
    b["source"] = "radar"
    b["radar_taken_at"] = q.get("taken_at")
    prod.setdefault("briefs", []).append(b)
    prod["radar"] = {"injected": 1, "topic": b.get("topic"), "channel": b["channel"].get("name"),
                     "radar_taken_at": q.get("taken_at"), "first_seen": b.get("first_seen"),
                     "priority": (q.get("briefs") or [{}])[0].get("score")}


def published_address(payload):
    e = payload.setdefault("engine", {})
    e["feed"] = PUB_FEED
    e["feed_history"] = PUB_HISTORY
    e["archive_feed"] = ARCHIVE_FEED
    e["archive_feed_note"] = ARCHIVE_FEED_NOTE
    e["dashboard_note"] = ("the dashboard at /trend-engine/ reads the published feed; the archive copy "
                           "that used to live inside trend-engine was retired on 2026-12-09")
    return payload


def enrich(payload):
    for k in ("items", "niche_first", "watchlist"):
        for it in payload.get(k) or []:
            reclass(it)
            campus_guard(it)
    ho = payload.get("handoff") or {}
    for key in ("publishing_line", "needs_new_property", "new_sites_line"):
        for it in ho.get(key) or []:
            reclass(it)
            campus_guard(it)
    moved = [it for it in ho.get("publishing_line") or [] if it.get("needs_new_site")]
    if moved:
        ho["publishing_line"] = [it for it in ho["publishing_line"] if not it.get("needs_new_site")]
        have = {x.get("title") for x in ho.get("needs_new_property") or []}
        ho.setdefault("needs_new_property", []).extend(it for it in moved if it.get("title") not in have)
        ho.setdefault("new_sites_line", []).extend(
            dict(it, new_site="education and campus news (Arabic)") for it in moved if it.get("title") not in {x.get("title") for x in ho.get("new_sites_line") or []})
    for it in payload.get("items") or []:
        row(it)
    for it in payload.get("niche_first") or []:
        row(it)
    for it in payload.get("watchlist") or []:
        row(it)
    for r in (payload.get("properties") or {}).get("rows") or []:
        for t in r.get("topics") or []:
            row(t)
    for key in ("publishing_line", "needs_new_property", "new_sites_line"):
        for it in (payload.get("handoff") or {}).get(key) or []:
            row(it)
    return payload


def merge_stories(payload):
    """One event, one row.

    The feed is Arabic, but the free sources are not: the same event arrives as a French, Spanish and
    English headline, each scored on its own, and an Arabic reader ends up with three rows and a top
    two in languages he did not ask for. Rows whose title, or its machine Arabic rendering, shares two
    distinctive words are one story. The Arabic instance leads when one exists. When none exists the
    row stays - never dropped - and says that no Arabic outlet carried it, with the original headline
    kept beside the Arabic one.
    """
    items = payload.get("items") or []
    if len(items) < 2:
        return payload
    df = {}
    for r in items:
        for w in briefs._toks(r.get("title")) | briefs._toks(r.get("title_ar")):
            df[w] = df.get(w, 0) + 1
    groups = []
    for r in items:
        for g in groups:
            if briefs.same_story(r, g[0], df):
                g.append(r)
                break
        else:
            groups.append([r])
    merged = []
    for g in groups:
        g.sort(key=lambda r: -(r.get("score") or 0))
        ar = [r for r in g if arabic.is_arabic(r.get("title") or "")]
        lead = dict(ar[0]) if ar else dict(g[0])
        others = [r for r in g if r is not (ar[0] if ar else g[0])]
        if others:
            lead["story_sources"] = 1 + len(others)
            lead["story_instances"] = [{"title": o.get("title"), "title_ar": o.get("title_ar"),
                                        "language": (o.get("languages") or [None])[0],
                                        "score": o.get("score"),
                                        "outlets": (o.get("outlets") or [])[:6]} for o in others]
            lead["story_rule"] = ("one event, one row: the titles, or their Arabic renderings, shared two "
                                  "distinctive words; the Arabic instance leads when there is one")
            # The taken flag is keyed on story identity, not on the wording of one row, so the
            # surviving row inherits it from every instance folded into it. A merge renames rows by
            # design; a guard that only knows titles loses that race and hands out a story the blog
            # has already published.
            taken_rows = [x for x in g if x.get("taken")]
            if taken_rows:
                base = dict(lead.get("taken") or taken_rows[0]["taken"])
                folded = []
                for x in taken_rows:
                    iid = (x.get("taken") or {}).get("instance_id") or x.get("title")
                    if iid not in folded:
                        folded.append(iid)
                base["instance_id"] = lead.get("slug") or lead.get("title")
                base["folded_instances"] = folded
                lead["taken"] = base
            outs = list(lead.get("outlets") or [])
            for o in others:
                for x in (o.get("outlets") or []):
                    if x not in outs:
                        outs.append(x)
            lead["outlets"] = outs
        merged.append(lead)
    foreign = 0
    for r in merged:
        if not arabic.is_arabic(r.get("title") or ""):
            # the languages list can lead with "ar" on a mixed row, so name the non-Arabic one, and if
            # the row names no other language say the headline is not Arabic rather than guess
            other = [x for x in (r.get("languages") or []) if x and x != "ar"]
            lang = other[0] if other else None
            r["foreign_language_source"] = True
            r["title_language"] = lang or "not Arabic"
            if r.get("title_ar") and r["title_ar"] != r.get("title"):
                r["title_original"] = r.get("title")
                r["title"] = r["title_ar"]
            r["foreign_note"] = ("no Arabic outlet carried this story in this run; the headline shown is a "
                                 "machine translation of the %s original, kept in title_original"
                                 % (lang or "non-Arabic"))
            foreign += 1
        else:
            r.pop("foreign_language_source", None)
    # The title gate, recorded and counted but not enforced yet (owner, 2026-12-11: he wants the price
    # of the rule before paying it). A row whose Arabic title is a fragment is marked here, so the next
    # payload says how many rows the gate would remove before it removes any.
    _incomplete = 0
    for _r in merged:
        _ok, _nwords, _why = trends.title_complete(_r.get("title"))
        _r["title_complete"] = _ok
        _r["title_content_words"] = _nwords
        if not _ok:
            _r["title_problem"] = _why
            _incomplete += 1
    payload["title_gate"] = {
        "floor_content_words": trends.TITLE_MIN_CONTENT_WORDS,
        "rows": len(merged), "incomplete": _incomplete,
        "would_drop": _incomplete,
        "enforced": False,
        "note": "a translated headline has to keep the name and what happened; a fragment is marked, "
                "counted and not yet removed - the owner asked for the price before the rule is switched on"}
    merged.sort(key=lambda r: -(r.get("score") or 0))
    for n, r in enumerate(merged, 1):
        r["rank"] = n
    payload["items"] = merged
    folded = {o.get("title") for g in groups for o in g if o is not (next((x for x in g if arabic.is_arabic(x.get("title") or "")), g[0]))}
    dropped = 0
    ho = payload.get("handoff") or {}
    for key in ("publishing_line", "needs_new_property", "new_sites_line", "production_line"):
        rows = ho.get(key)
        if isinstance(rows, list):
            keep = [x for x in rows if x.get("title") not in folded]
            dropped += len(rows) - len(keep)
            ho[key] = keep
    # the handoff rows are separate copies of the same topics: give them the same Arabic headline and
    # the same foreign-language marker, or the production line is handed the French title instead
    byorig = {r.get("title_original"): r for r in merged if r.get("title_original")}
    for key in ("publishing_line", "needs_new_property", "new_sites_line", "production_line"):
        for x in ho.get(key) or []:
            m = byorig.get(x.get("title"))
            if m:
                for f in ("title", "title_ar", "title_original", "title_language",
                          "foreign_language_source", "foreign_note", "story_sources",
                          "story_instances", "story_rule"):
                    if f in m:
                        x[f] = m[f]
    payload.setdefault("run", {})["story_merge"] = {
        "rule": "same event in different languages is one row; Arabic instance leads; no Arabic instance means a marked foreign-language row",
        "rows_before": len(items), "rows_after": len(merged),
        "groups_merged": sum(1 for g in groups if len(g) > 1),
        "foreign_language_rows": foreign,
        "handoff_rows_dropped": dropped,
    }
    return payload


def _utc(text):
    """Parse an ISO time with or without an offset into UTC, or None."""
    from datetime import datetime, timezone
    try:
        t = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t.astimezone(timezone.utc)


def _after(published, first_seen):
    """True when the post's UTC time is later than the topic's first_seen. A string compare on the
    date part was wrong: a post at 23:54 -08:00 is 07:54Z the next day."""
    a, b = _utc(published), _utc(first_seen)
    return bool(a and b and a > b)


def stamp_first_seen(payload, topics_path=os.path.join(DATA, "topics.json")):
    """When did this topic first enter our own list? The feed states the timing itself.

    A match says whether the post was published after the topic first appeared here. That needs a
    recorded first_seen, so every topic the feed hands out gets one the first time it is handed out.
    A topic that is already in the ledger but missing from the history keeps its silence rather than
    being stamped with today's date, which would be a wrong answer to a timing question.
    """
    try:
        with open(topics_path) as f:
            topics = json.load(f)
    except Exception:  # noqa: BLE001
        topics = {}
    norm = getattr(trends, "norm", None)
    if norm is None:
        return payload
    # data/topics.json is keyed with the engine's own normalisation, which folds ة/أ differently
    # from norm(); index both sides the same way or every lookup misses and first_seen is null.
    index = {norm(k): v for k, v in topics.items()}
    stamp = payload.get("generated_at")
    taken = {norm(m.get("topic") or "") for m in ((payload.get("consumption") or {}).get("recent") or [])}
    added = 0
    for row in (payload.get("handoff") or {}).get("publishing_line") or []:
        k = norm(row.get("title") or "")
        if not k or k in index or k in taken:
            continue
        entry = {"title": row.get("title"), "field": row.get("field"),
                 "first_seen": stamp, "points": []}
        topics[k] = entry
        index[k] = entry
        added += 1
    for m in ((payload.get("consumption") or {}).get("recent") or []):
        h = index.get(norm(m.get("topic") or "")) or {}
        first = h.get("first_seen")
        m["topic_first_seen"] = first
        m["after_first_seen"] = _after(m.get("published"), first)
        if not first:
            m["first_seen_note"] = "topic predates the recorded history; the feed will not guess a date"
    if added:
        try:
            with open(topics_path, "w") as f:
                json.dump(topics, f, ensure_ascii=False, indent=1)
        except Exception as exc:  # noqa: BLE001
            print("topics.json not updated:", exc)
    payload.setdefault("run", {})["first_seen_recorded"] = added
    return payload


def dashboard(payload):
    """The page the run reproduces.

    2026-12-22: this used to string-patch the old generated page to add an Arabic title line. The page
    now owns its own markup in templates/dashboard.html (see trends.render_dashboard), so there is
    nothing left to patch here - and nothing that a run can silently undo.
    """
    return trends.render_dashboard(payload)

def write(path, text):
    with open(path, "w") as f:
        f.write(text)


# The pass has a deadline of its own, shorter than the runner's 900s, so it can write what it has and
# leave cleanly instead of being killed with nothing on disk (owner, 2026-12-12: «أي عملية ليها سقف زمني
# إجباري، ولما توصل للسقف بتكتب اللي معاها وتخرج بـ0 مع تسجيل ناقص عند المرحلة X»).
# The ceiling is per stage now (the owner's order, 2026-12-12: two stages, each with its own 900s). It
# was 720 for the whole pass, and the split left it in place, so the engine stage was still cut at 720
# while the shell was willing to give it 900 - a ceiling nobody had raised.
PASS_DEADLINE = int(os.environ.get("TREND_PASS_DEADLINE", "720"))
STAGES = {"order": [], "seconds": {}}
_T0 = time.time()


def enter(name):
    """Record that a stage has STARTED.

    The owner's order, 2026-12-12: «ناقص عند المرحلة X» is useless when X is "start". On 2026-12-12 a
    pass hit its 720s deadline inside the engine stage and the record said `start`, because the stage
    was only marked when it ended - and it never ended. A stage is now marked on the way in as well, so
    a pass that dies in the middle names the stage it died in.
    """
    STAGES.setdefault("entered", []).append(name)
    STAGES.setdefault("entered_at", {})[name] = round(time.time() - _T0, 1)
    return name


def mark(name):
    """Record when a stage ended and how long it took, so a short pass says where its time went."""
    now = time.time()
    prev = STAGES["order"][-1] if STAGES["order"] else None
    since = STAGES["seconds"].get(prev, 0.0) if prev else 0.0
    STAGES["seconds"][name] = round(now - _T0, 1)
    STAGES["order"].append(name)
    STAGES["last_stage_seconds"] = round(STAGES["seconds"][name] - since, 1)
    return now


def _iso(ts):
    return datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _slow_warning(stage, limit=600, step=60):
    """Say a stage is near its ceiling without cutting it.

    The owner's order, 2026-12-12: he wants to see a stage approaching the ceiling, not learn about it
    after it hits. This line costs nothing and it is the difference between a warning and an obituary.
    """
    t0 = time.time()
    while time.time() - t0 < 900:
        time.sleep(step)
        el = time.time() - t0
        if el >= limit:
            print("WARNING: stage %s at %.0fs, past the %ds mark (its ceiling is 900s)" % (stage, el, limit))
            return


def _boot_id():
    """The container's boot id, so a restart under a pass is named as a restart, not as a hang."""
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            return f.read().strip()
    except Exception:  # noqa: BLE001
        return None


_BOOT_ID = _boot_id()


def _attempt_record(reason):
    """What this pass was doing when it stopped, in a shape that can be written anywhere.

    Kept as its own function because it is written to two places: the payload when the payload is
    this pass's, and a separate attempt file always. On 2026-12-28 a pass spent 1800 wall seconds on
    21 seconds of CPU, wrote nothing, and left one printed line as the only record of where it died.
    """
    _entered = STAGES.get("entered") or []
    rec = {
        "attempted_at": _START_ISO,
        "ended_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "reason": reason,
        "deadline_seconds": PASS_DEADLINE,
        "cpu_seconds": round(time.process_time(), 1),
        "wall_seconds": round(time.time() - _T0, 1),
        "incomplete_at_stage": (_entered[-1] if _entered
                                else (STAGES["order"][-1] if STAGES["order"] else "start")),
        "stage_entered_at": (STAGES.get("entered_at") or {}).get(_entered[-1]) if _entered else None,
        "last_stage_ended": STAGES["order"][-1] if STAGES["order"] else None,
        "stages": STAGES,
        "container": {"boot_id_at_start": _BOOT_ID, "boot_id_now": _boot_id(),
                      "restarted": bool(_BOOT_ID and _boot_id() and _BOOT_ID != _boot_id()),
                      "pid": os.getpid()},
    }
    # The whole point of the record: a pass that dies at its ceiling says which sources were eating
    # the wall clock, so the next run does not have to reproduce a 30-minute hang to learn it.
    rec.update(slowest_sources())
    return rec


def _attempt_paths():
    """Every place the attempt should land, the published one first.

    Inside the hub's run this file is a clone at `.engine`, and the runner throws the clone away, so
    an attempt written only under `.engine/data` is built and deleted in the same breath - the exact
    silent failure the file exists to stop. The published copy under the hub's `data/trends/` is the
    one that survives, and it needs no other agent's file to be changed (main, 2026-12-28).
    """
    out = []
    hub = os.path.join(HERE, os.pardir, "data", "trends")
    if os.path.isdir(hub):
        out.append(os.path.join(hub, "last-attempt.json"))
    out.append(os.path.join(DATA, "last-attempt.json"))
    return out


def _write_attempt(reason):
    """Always write the attempt, whatever the payload on disk belongs to.

    The owner's rule (2026-12-12): when a pass reaches its ceiling it writes what it has and records
    the stage it stopped in. A guard that dies without a trace is worse than no guard: on 2026-12-28
    the only evidence of a 30-minute death was one printed line, and the next reader had to reason
    from a log they could not open. This file is that trace, and it is written before anything else.
    """
    rec = _attempt_record(reason)
    wrote = []
    for p in _attempt_paths():
        try:
            json.dump(rec, open(p, "w"), ensure_ascii=False, indent=1)
            wrote.append(p)
        except Exception:  # noqa: BLE001
            continue
    if wrote:
        print("attempt: %s" % ", ".join(wrote))
    return bool(wrote)


def _write_what_we_have(path, reason):
    """Write what this pass has. Returns "written", "stale" or "none".

    The state decides the exit code: a pass that produced no payload of its own must not exit 0,
    because a green run with nothing published reads as working (main, 2026-12-28).
    """
    wrote_attempt = _write_attempt(reason)
    try:
        payload = json.load(open(path))
    except Exception:  # noqa: BLE001
        print("what-we-have: no readable payload at %s; attempt record %s"
              % (path, "written" if wrote_attempt else "FAILED"))
        return "none"
    # A payload this pass never wrote is not this pass's to mark as incomplete. 2026-12-12: the engine
    # stage was killed before it wrote anything, and this function stamped `incomplete: true` on the
    # payload already on disk, which belonged to an earlier pass - the file then read as "the last pass
    # was incomplete" when the truth was "this pass never produced a payload".
    # 2026-12-28: refusing to touch it was the other half of the same mistake. The refusal meant every
    # ceiling death left the file exactly as it was, so the feed froze and nothing said why. An older
    # payload is now written back stamped `stale` with the reason: a stale payload that says it is
    # stale is worth more than a page that reads 405 hours old with no explanation (main, 2026-12-28).
    _g = str(payload.get("generated_at") or "")
    if _g and _g < _START_ISO:
        # REVERTED 2026-12-28 20:22Z, on a live reading: stamping the older payload `stale` and writing
        # it back let a run that produced nothing hand that payload to the publisher, and the served
        # feed went backwards from 2026-12-28T20:02:53Z to 2026-12-25T15:39:42Z (commit 55314609,
        # "trends: publish 2026-12-28T20:13Z"). A payload this pass did not write is not this pass's
        # to publish, labelled or not. The attempt file already carries the reason, and the non-zero
        # exit already makes the run red, so nothing is lost by refusing again.
        print("what-we-have: not touching a payload written before this pass (%s); attempt record %s"
              % (_g, "written" if wrote_attempt else "FAILED"))
        return "none"
    run = payload.setdefault("run", {})
    run["last_attempt"] = _attempt_record(reason)
    payload["incomplete"] = True
    try:
        json.dump(payload, open(path, "w"), ensure_ascii=False)
        state = "stale" if payload.get("stale") else "written"
        print("what-we-have: payload %s stamped %s (attempt record %s)"
              % (_g or "unknown", "stale" if payload.get("stale") else "incomplete",
                 "written" if wrote_attempt else "FAILED"))
        return state
    except Exception:  # noqa: BLE001
        return "none"


def _watchdog(path):
    # The ceiling is CPU time, not wall clock. On 2026-12-12 a pass ran 900 wall seconds and spent 86
    # of them working: 813 seconds were the container paused. A wall-clock ceiling cannot tell a slow
    # pass from a frozen one, and it killed five passes in a row that had barely started. This loop
    # sleeps in small steps and stops at PASS_DEADLINE seconds of actual CPU.
    #
    # 2026-12-17: CPU alone cannot stop a pass that is stuck on the network either. Run 49881744698 spent
    # 2121.7 wall seconds inside the engine stage while barely touching the CPU - every source call was
    # blocking - so the CPU ceiling never arrived, the pass finished with an empty payload, and the hub
    # was the one that had to refuse it. There is a second, much larger ceiling on wall time now. It is
    # a runaway guard, not a speed limit: it only makes a stuck pass stop and say where it was.
    WALL_CEILING = int(os.environ.get("TREND_WALL_CEILING", "1800"))
    _step = 5.0
    while time.process_time() < PASS_DEADLINE and (time.time() - _T0) < WALL_CEILING:
        time.sleep(_step)
    cpu_hit = time.process_time() >= PASS_DEADLINE
    reason = ("pass deadline %ds of CPU" % PASS_DEADLINE if cpu_hit
              else "wall ceiling %ds (cpu %.0fs)" % (WALL_CEILING, time.process_time()))
    state = _write_what_we_have(path, reason)
    print("DEADLINE: %s (wall %.0fs), stage %s, payload %s"
          % (reason, time.time() - _T0,
             (STAGES.get("entered") or ["start"])[-1],
             {"written": "written", "stale": "stale (an earlier pass's)",
              "none": "could not be written"}.get(state, state)))
    # 2026-12-28 21:25: the ceiling named the STAGE and nothing else. "stage engine" is trends.main():
    # a dozen thread pools and the whole source list. The pass that hung spent 300 wall seconds on 84
    # seconds of CPU and the log could not name one request, because a call that never returns never
    # reaches the timing that would record it. A stack dump of every thread, taken while they are still
    # blocked, names the frame and the URL that never came back. stderr, so it survives the exit.
    try:
        print("STACKS: every thread at the ceiling, to stderr")
        faulthandler.dump_traceback(all_threads=True)
    except Exception:  # noqa: BLE001
        pass
    # os._exit skips the flush, so every line this process printed - including the 600s warning - was
    # lost when the deadline fired. A warning nobody can read is not a warning.
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except Exception:  # noqa: BLE001
        pass
    # Exit 3, not 0: a pass that produced no payload of its own has not done its job, and a green
    # run with a frozen feed is the failure mode this whole file is supposed to make impossible
    # (main, 2026-12-28). A stale payload written and labelled still counts as no payload.
    os._exit(0 if state == "written" else 3)


_START_ISO = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
STAGE = os.environ.get("TREND_STAGE", "all")   # engine | rest | all


def _on_term(signum, frame):
    """A kill from the shell's timeout is not a crash: it is the ceiling arriving from outside.

    On 2026-12-12 the engine stage was killed by `timeout 900` (exit 124) and left no record at all -
    stdout was buffered and the buffer died with the process, so the log could not say which stage it
    was in. Now a SIGTERM writes the same record the internal deadline writes, and flushes first.
    """
    path = os.path.join(DATA, "latest.json")
    state = _write_what_we_have(path, "killed by an external ceiling (SIGTERM)")
    print("SIGTERM: external ceiling, stage %s, elapsed %.0fs, payload %s"
          % ((STAGES.get("entered") or ["start"])[-1], time.time() - _T0, state))
    try:
        print("STACKS: every thread at the ceiling, to stderr")
        faulthandler.dump_traceback(all_threads=True)
    except Exception:  # noqa: BLE001
        pass
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except Exception:  # noqa: BLE001
        pass
    os._exit(0 if state == "written" else 3)


def main():
    # 2026-12-29 15:05 (main): the refusal list from the last pass is read here, where DATA exists.
    RATE_HOSTS.update(_load_rate_hosts())
    path = os.path.join(DATA, "latest.json")
    try:
        import signal
        signal.signal(signal.SIGTERM, _on_term)
    except Exception:  # noqa: BLE001
        pass
    _wd = threading.Thread(target=_watchdog, args=(path,), daemon=True)
    _wd.start()
    mark("start")
    print("pass start pid=%s boot=%s stage=%s at %s" % (
        os.getpid(), _BOOT_ID, STAGE,
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")))
    # The owner's order, 2026-12-12: the pass is two stages, each with its own ceiling. Stage one builds
    # the payload and the demand list and stops; stage two translates, enriches, merges and publishes.
    # A single 720s ceiling was being spent inside the engine stage, so nothing downstream ever ran.
    # `rc` was only assigned inside the engine branch, so the rest stage ran to the end, wrote the
    # payload and then died on its last line with UnboundLocalError - work done, reported as failure.
    # 2026-12-12: the first two-stage pass ended exactly like that, exit 1 after a complete run.
    rc = 0
    if STAGE == "rest":
        print("stage rest: reading the payload the engine stage wrote")
        if not os.path.exists(path):
            print("stage rest: no payload to read, nothing to do")
            return 3
    else:
        enter("engine")
        _warn = threading.Thread(target=_slow_warning, args=("engine",), daemon=True)
        _warn.start()
        _t_engine = time.time()
        rc = trends.main()
        mark("engine")
        print("stage engine: started_at %s finished_at %s duration_s %.1f" % (
            _iso(_t_engine), _iso(time.time()), time.time() - _t_engine))
        if STAGE == "engine":
            print("stage engine: done, the payload and the demand list are on disk; "
                  "translation and publishing are stage two")
            return rc
    enter("payload_read")
    if not os.path.exists(path):
        return rc
    payload = json.load(open(path))
    mark("payload_read")
    pool = list(payload.get("items") or []) + list((payload.get("handoff") or {}).get("publishing_line") or [])
    enter("translation")
    try:
        cache, rep = translate.run(pool, os.path.join(DATA, "translations.json"), is_arabic=arabic.is_arabic)
        TRANSLATIONS.update(cache)
        payload.setdefault("run", {})["translation"] = rep
        mark("translation")
        if rep.get("stopped"):
            payload.setdefault("failures", []).append({"source": "translation", "error": rep["stopped"]})
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "translation", "error": str(exc)[:120]})
    enter("enrich")
    payload = enrich(payload)
    mark("enrich")
    enter("merge")
    payload = merge_stories(payload)
    mark("merge")
    print("stage rest: started_at %s finished_at %s duration_s %.1f" % (
        _iso(_T0), _iso(time.time()), time.time() - _T0))
    # Retry, then drop. The owner's decision, 2026-12-11: a fragment is a translation failure, not a
    # bad story, so the row is re-translated before it is removed. The glossary builder had been winning
    # over the machine translator and handing back «جديد» for a NASA story: on the same twelve rows the
    # retry produced a full headline on eleven.
    _frag = [r for r in (payload.get("items") or [])
             if r.get("title_original") and not trends.title_complete(r.get("title"))[0]]
    if _frag:
        try:
            _pool = [{"title": r["title_original"], "languages": ["en"], "score": r.get("score") or 0}
                     for r in _frag]
            _c2, _r2 = translate.run(_pool, os.path.join(DATA, "translations.json"),
                                     limit=len(_pool), is_arabic=arabic.is_arabic)
            TRANSLATIONS.update(_c2)
            payload.setdefault("run", {})["translation_retry"] = _r2
            _fixed = 0
            for r in _frag:
                tr = (TRANSLATIONS.get(r.get("title_original")) or {}).get("ar")
                if tr and trends.title_complete(tr)[0]:
                    r["title_glossary_before_retry"] = r.get("title")
                    r["title"] = tr
                    r["title_ar"] = tr
                    r["title_ar_source"] = "machine_translation:mymemory:retry"
                    _fixed += 1
            payload.setdefault("title_gate", {})["retried"] = len(_frag)
            payload["title_gate"]["fixed_on_retry"] = _fixed
        except Exception as exc:  # noqa: BLE001
            payload.setdefault("failures", []).append({"source": "translation_retry",
                                                       "error": str(exc)[:120]})
    # A row that is still a fragment after the retry is not published: an empty headline takes the
    # place of a row somebody could have read.
    _keep, _dropped = [], []
    for r in (payload.get("items") or []):
        _ok, _n, _why = trends.title_complete(r.get("title"))
        r["title_complete"] = _ok
        r["title_content_words"] = _n
        if _ok:
            _keep.append(r)
        else:
            r["title_problem"] = _why
            _dropped.append({"title": r.get("title"), "title_original": r.get("title_original"),
                             "why": _why, "score": r.get("score")})
    if _dropped:
        payload["items"] = _keep
        for _n, _r in enumerate(_keep, 1):
            _r["rank"] = _n
    payload["title_gate"] = {
        "floor_content_words": trends.TITLE_MIN_CONTENT_WORDS,
        "rows": len(_keep) + len(_dropped), "incomplete": len(_dropped),
        "retried": (payload.get("title_gate") or {}).get("retried"),
        "fixed_on_retry": (payload.get("title_gate") or {}).get("fixed_on_retry"),
        "dropped": len(_dropped), "enforced": True,
        "dropped_rows": _dropped[:12],
        "note": "a translated headline keeps the name and what happened; a fragment is re-translated "
                "once and, if it is still a fragment, not published"}
    payload = published_address(payload)
    payload = stamp_first_seen(payload)
    try:
        payload = briefs.build(payload, os.path.join(DATA, "channels.json"))
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_briefs", "error": str(exc)})
    try:
        payload = open_slot(payload)
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_slot", "error": str(exc)[:160]})
    # Topics with no home are a demand signal, not a routing decision. Nothing is routed from here:
    # the weekly sites round reads this list. Each row says what the topic is and how it scored.
    try:
        homeless = [it for it in payload.get("items") or [] if not it.get("target_blog")]
        payload["demand_signals"] = {
            "note": ("topics that matched no property, recorded as demand evidence only; the engine "
                     "routes none of them"),
            "count": len(homeless),
            "rows": [{"title": it.get("title"), "field": it.get("field"), "score": it.get("score"),
                      "lang": it.get("lang") or (it.get("languages") or [None])[0],
                      "reason": it.get("niche_reason") or it.get("route_to"),
                      # the page the headline came from, or the feed it arrived on
                      "source_url": it.get("source_url"),
                      "source_url_kind": it.get("source_url_kind"),
                      # demand evidence stays complete; this says whether the row stands as a
                      # subject or is a bulletin about one day
                      "standing_ok": (it.get("standing") or {}).get("ok"),
                      "standing_basis": (it.get("standing") or {}).get("basis")} for it in homeless]}
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "demand_signals", "error": str(exc)[:120]})
    # The measured cost of every source, in the payload the publisher and the dashboard read: a
    # pass that took thirty minutes says which sources took them (owner, 2026-12-28).
    _source_wait(payload)
    body = json.dumps(payload, ensure_ascii=False, indent=1)
    # The archive copy under docs/ was retired on 2026-12-09: the served path holds a static notice
    # now, and writing it here would overwrite that notice on every run. The repo feed and its
    # history are still written.
    for p in (path,
              os.path.join(DATA, "history", str(payload.get("generated_at", ""))[:10] + ".json")):
        if os.path.dirname(p) and os.path.isdir(os.path.dirname(p)):
            write(p, body)
    try:
        _page = _stale_in_html(dashboard(payload), payload)
        write(os.path.join(DOCS, "index.html"), _calls_note_html(_page, payload))
    except Exception as exc:  # the feed is already written; say the page failed, do not hide it
        print("dashboard not re-rendered:", exc)
    rows = (payload.get("items") or [])
    src = {}
    for it in rows:
        src[it.get("title_ar_source")] = src.get(it.get("title_ar_source"), 0) + 1
    # the two numbers the throttle change is judged by: how long the pass took, and how many 429s it
    # earned. A faster pass with 429s is not a fix, it is a different failure.
    try:
        _payload = json.load(open(path))
        _payload.setdefault("run", {})["http_429"] = (trends.HTTP_429 or {}).get("count", 0)
        _payload["run"]["http_429_by_host"] = (trends.HTTP_429 or {}).get("by_host", {})
        # ١/١ (main): الرقم اللي بيحكم على أي تعديل في الـthrottle — كام ثانية انتظار، وكام استدعاء
        # مشي من غير انتظار بعد ما الميزانية خلصت، وكام صف مرحلة الويكي سابته.
        _th = trends.throttle_report()
        _th["wiki_skipped"] = int((trends.WIKI_SKIPS or {}).get("deadline") or 0)
        _payload["run"]["throttle"] = _th
        json.dump(_payload, open(path, "w"), ensure_ascii=False)
    except Exception:  # noqa: BLE001
        pass
    print("arabic: %d rows, sources %s" % (len(rows), json.dumps(src, ensure_ascii=False)))
    print("http 429: %d" % ((trends.HTTP_429 or {}).get("count", 0)))
    _th = trends.throttle_report()
    print("throttle: calls=%d waited=%.1fs skipped=%d budget=%.0fs wiki_skipped=%d"
          % (_th["calls"], _th["waited_s"], _th["skipped"], _th["budget_s"],
             int((trends.WIKI_SKIPS or {}).get("deadline") or 0)))
    if not rows:
        # 2026-12-17: run 49881744698 spent 2121.7 wall seconds in the engine stage, wrote a payload with
        # no items, and exited 0. The hub refused to publish it - correctly - but the red run pointed at
        # the publisher while the fault was here, and an empty latest.json sat on disk looking like a
        # feed. A pass that produced nothing now says so in this step, with where its time went.
        print("::error::the pass produced no items: every source returned nothing. stages: %s, "
              "elapsed %.0fs" % (json.dumps(STAGES.get("seconds") or {}, ensure_ascii=False),
                                 time.time() - _T0))
        try:
            _p = json.load(open(path))
            _p["incomplete"] = True
            _p.setdefault("run", {})["empty_payload"] = True
            json.dump(_p, open(path, "w"), ensure_ascii=False)
        except Exception:  # noqa: BLE001
            pass
        return 1
    try:
        _p = json.load(open(path))
        _p.setdefault("run", {})["stages"] = STAGES
        _p.setdefault("run", {})["elapsed_seconds"] = round(time.time() - _T0, 1)
        json.dump(_p, open(path, "w"), ensure_ascii=False)
        print("stages: %s" % json.dumps(STAGES["seconds"], ensure_ascii=False))
    except Exception:  # noqa: BLE001
        pass
    return rc


if __name__ == "__main__":
    raise SystemExit(main())

