"""What the blogs have already published, matched strictly enough to be trusted.

The publishing line takes the first topic in handoff.publishing_line whose property matches the
blog it is about to publish. That only stays honest if the feed knows what has already gone out.
This reads each blog's own feed and marks a topic taken only when a post shares something that
names the story: a two-word phrase from the topic, two words rare in this run's own list, or a
proper name. Two ordinary words about children are not a story.

Borderline evidence leaves the topic in the handoff. Publishing a topic twice is cheaper than
silently dropping one that was never written.
"""
import json
import os
import re
import urllib.parse
import urllib.request

COVERAGE_FLOOR = 0.30

_STOP = (
    "the and for with from that this what when where which how why who its his her their our your"
    " new news report reports said says after before over under more most about into than then"
    " في من على عن الى إلى مع هذا هذه ذلك التي الذي كشف تكشف تطور تطورت اعلن أعلن تعلن قالت قال"
    " بعد قبل بين حول خلال ضد عند لكن كما وهو وهي يوم عام سنة شهر اليوم الان الآن اول أول"
    " صور صورة بالفيديو فيديو تفاصيل تعرف اعرف كيف لماذا ماذا هل ما هو هي"
)
_GENERIC = (
    "الذكاء الاصطناعي artificial intelligence ai الذكاء الاصطناعى الحكومة الحكومه الأمريكية"
    " الامريكيه امريكا أمريكا واشنطن شركات شركة ادوات اداة أداة تطبيق تطبيقات"
    " government companies report photos new tool tools app"
    " الاطفال الطفل أطفال طفل بناء رياض معلمات معلمين تعليم تكريم جهود شخصية وقت النوم روتين"
    " حياة بيت البيت مدرسة طلاب جامعة دراسة تقرير الاف آلاف ملايين مليون عام سنوات سنة قرن"
    " تاريخ أرشيف معرض متحف children child kids school study time home life years thousand"
    " thousands million history archive museum exhibition"
)
_AR_DIACRITICS = re.compile(r"[\u064B-\u0652\u0670\u0640]")
_AR_ALEF = re.compile(r"[إأآا]")
_NONWORD = re.compile(r"[^\w\u0600-\u06FF ]+")
_WS = re.compile(r"\s+")
_CAPS = re.compile(r"\b[A-Z][A-Za-z\-]{2,}\b")


def norm(text):
    t = (text or "").lower()
    t = _AR_DIACRITICS.sub("", t)
    t = _AR_ALEF.sub("ا", t)
    t = _NONWORD.sub(" ", t)
    return _WS.sub(" ", t).strip()


STOP = frozenset(norm(w) for w in _STOP.split())
GENERIC = frozenset(norm(w) for w in _GENERIC.split())


def tokens(text):
    return {w for w in norm(text).split() if len(w) > 3 and w not in STOP}


def bigrams(text):
    words = [w for w in norm(text).split() if w not in STOP]
    return {" ".join(words[i:i + 2]) for i in range(len(words) - 1)}


def proper_names(text):
    """Capitalised Latin words are names; Arabic has no case, so a phrase carries it instead."""
    return {norm(w) for w in _CAPS.findall(text or "") if norm(w) not in STOP}


def blogmap(path="data/blogmap.json"):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def fetch_json(url, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": "trend-engine/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def feed_posts(host, limit=40):
    url = "https://%s/feeds/posts/default?alt=json&max-results=%d" % (host, limit)
    try:
        data = fetch_json(url)
    except Exception as exc:  # noqa: BLE001
        return [], url, str(exc)[:160]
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
                        "body": _WS.sub(" ", body)[:3000]})
    return out, url, None


def match(topic_title, topic_ar, posts, rare=None):
    tt = tokens(topic_title) | tokens(topic_ar)
    core = tt - GENERIC
    if not core:
        return None
    rare = rare or set()
    tb = bigrams(topic_title) | bigrams(topic_ar)
    proper = proper_names(topic_title) | proper_names(topic_ar)
    best = None
    for p in posts:
        pt = tokens(p["title"]) | tokens(p.get("body"))
        shared = (tt & pt) - GENERIC
        if not shared:
            continue
        distinctive = shared & rare
        phrase = {x for x in (tb & bigrams(p["title"]))
                  if x not in GENERIC and not all(w in GENERIC for w in x.split())}
        named = shared & proper
        coverage = len(shared) / float(len(core))
        if coverage < COVERAGE_FLOOR:
            continue
        if not (phrase or named or len(distinctive) >= 2):
            continue
        score = 3 * len(distinctive) + len(shared) + 2 * len(phrase) + 3 * len(named)
        if best is None or score > best[0]:
            best = (score, p, sorted(shared)[:5], sorted(distinctive)[:3], sorted(phrase)[:2],
                    round(coverage, 2))
    if not best:
        return None
    return {"post": best[1], "shared_words": best[2], "distinctive": best[3],
            "shared_phrases": best[4], "coverage": best[5], "score": best[0]}


def taken(built, log=None, limit=40, now=None):
    from datetime import datetime, timezone
    stamp = now or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    bmap = blogmap()
    wanted = sorted({b.get("target_blog") for b in built if b.get("target_blog")})
    posts, checked, seen, failed = {}, 0, 0, 0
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
    freq = {}
    for b in built:
        for w in tokens(b["title"]) | tokens(b.get("title_ar")):
            freq[w] = freq.get(w, 0) + 1
    rare = {w for w, n in freq.items() if n <= 2}
    pairs = []
    for idx, b in enumerate(built):
        slug = b.get("target_blog")
        if slug not in posts:
            continue
        m = match(b["title"], b.get("title_ar"), posts[slug], rare)
        if m:
            pairs.append((m["score"], idx, m))
    pairs.sort(key=lambda x: -x[0])
    chosen, claimed = {}, set()
    for score, idx, m in pairs:
        url = m["post"]["url"]
        if idx in chosen or url in claimed:
            continue
        chosen[idx] = m
        claimed.add(url)
    matches = []
    for idx, b in enumerate(built):
        m = chosen.get(idx)
        if not m:
            continue
        slug = b.get("target_blog")
        on = m["distinctive"] + [w for w in m["shared_words"] if w not in m["distinctive"]][:2]
        b["taken"] = {"blog": slug, "url": m["post"]["url"], "published": m["post"]["published"],
                      "post_title": m["post"]["title"], "matched_on": on, "matched_at": stamp}
        matches.append({"topic": b["title"], "score": b["score"], "blog": slug,
                        "post": m["post"]["title"], "url": m["post"]["url"],
                        "published": m["post"]["published"], "matched_on": on,
                        "coverage": m["coverage"],
                        "evidence": {"shared_phrases": m["shared_phrases"],
                                     "distinctive_words": m["distinctive"]}})
    return {"checked_at": stamp, "blogs_checked": checked, "blogs_failed": failed,
            "posts_seen": seen, "matched": len(matches), "matches": matches,
            "rule": "a post is taken only on a shared two-word phrase, a proper name, or two words "
                    "rare in this run; coverage floor %.2f; borderline stays in the handoff"
                    % COVERAGE_FLOOR}


def update_ledger(result, data_dir="data", keep=400):
    path = os.path.join(data_dir, "published.json")
    try:
        with open(path) as f:
            old = json.load(f)
    except Exception:  # noqa: BLE001
        old = {"taken": []}
    known = {_WS.sub(" ", (t.get("topic") or "")).strip() for t in old.get("taken", [])}
    fresh = [m for m in result["matches"] if _WS.sub(" ", m["topic"]).strip() not in known]
    merged = (fresh + old.get("taken", []))[:keep]
    out = {"updated_at": result["checked_at"], "count": len(merged), "taken": merged}
    with open(path, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    return out
