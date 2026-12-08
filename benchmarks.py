"""Benchmark sites: the largest sites per field, ranked by a free public list.

Rank source: Tranco (https://tranco-list.eu), a research ranking that combines several public
traffic lists. Read per domain from https://tranco-list.eu/api/ranks/domain/<domain>, newest day.
It is a rank of the domain, not a visitor count, and it ranks only registrable domains: a blog on
blogspot.com or github.io has no rank of its own, so our own sites get none rather than a guess.

The CANDIDATE lists below are written by hand (which well-known sites cover a field). The engine
does not discover them. Ranks come from the fetch; a domain that did not answer has rank null and
is listed in `failed`. YouTube channels and other platform accounts have no keyless public
ranking, so they are not benchmarked here.
"""
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

CANDIDATES = {
 "science": ["nasa.gov", "nature.com", "sciencedaily.com", "scientificamerican.com", "livescience.com", "space.com"],
 "ai": ["openai.com", "huggingface.co", "anthropic.com", "techcrunch.com", "theverge.com", "wired.com"],
 "history": ["history.com", "britannica.com", "worldhistory.org", "smithsonianmag.com"],
 "kids": ["pbskids.org", "natgeokids.com", "funbrain.com", "abcmouse.com"],
 "education": ["khanacademy.org", "coursera.org", "edx.org", "udemy.com", "duolingo.com"],
 "health": ["who.int", "nih.gov", "webmd.com", "healthline.com", "mayoclinic.org"],
 "money": ["investopedia.com", "bloomberg.com", "forbes.com", "cnbc.com", "nerdwallet.com"],
 "business": ["bloomberg.com", "forbes.com", "reuters.com", "businessinsider.com", "ft.com"],
 "cars": ["caranddriver.com", "motortrend.com", "autotrader.com", "edmunds.com"],
 "travel": ["booking.com", "tripadvisor.com", "lonelyplanet.com", "expedia.com"],
 "politics": ["bbc.com", "cnn.com", "aljazeera.net", "reuters.com", "nytimes.com"],
 "religion": ["islamweb.net", "aboutislam.net", "vaticannews.va"],
 "news_ar": ["aljazeera.net", "alarabiya.net", "youm7.com", "almasryalyoum.com", "elwatannews.com"],
}
API = "https://tranco-list.eu/api/ranks/domain/%s"


def _get(domain, tries=3):
    url = API % domain
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "trend-engine/1.0"})
            with urllib.request.urlopen(req, timeout=15) as r:
                body = json.loads(r.read().decode("utf-8"))
            return url, body, None
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < tries - 1:
                wait = e.headers.get("Retry-After")
                time.sleep(float(wait) if wait and wait.isdigit() else 2.5)
                continue
            return url, None, "HTTP %s" % e.code
        except Exception as e:  # noqa: BLE001
            return url, None, str(e)[:80]
    return url, None, "gave up"


def build(fields):
    cache = {}
    out = {}
    for f in fields:
        sites, failed = [], []
        for d in CANDIDATES.get(f, []):
            if d not in cache:
                time.sleep(1.1)
                cache[d] = _get(d)
            url, body, err = cache[d]
            fetched = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            ranks = (body or {}).get("ranks") or []
            if ranks:
                sites.append({"domain": d, "rank": ranks[0].get("rank"), "rank_date": ranks[0].get("date"),
                              "endpoint": url, "fetched_at": fetched})
            else:
                failed.append({"domain": d, "endpoint": url, "error": err or "not in the ranking list"})
        sites.sort(key=lambda s: s["rank"] if s["rank"] is not None else 10**9)
        out[f] = {"sites": sites, "failed": failed,
                  "basis": "rank from Tranco (a combined public traffic ranking; lower is bigger), not a visitor count; "
                           "candidate list chosen by hand, not discovered; our own sites are subdomains with no rank"}
    return out
