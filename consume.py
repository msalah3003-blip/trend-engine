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
WINDOW_DAYS = 30   # a story published inside this window blocks the topic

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




def published_age_days(text, now=None):
    """Days between a post's published date and now, or None when the date cannot be read."""
    from datetime import datetime, timezone
    try:
        d = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    ref = now or datetime.now(timezone.utc)
    return round((ref - d).total_seconds() / 86400.0, 2)




_LANGS = {"العربية": "ar", "arabic": "ar", "english": "en", "français": "fr", "francais": "fr",
          "español": "es", "espanol": "es", "português": "pt", "portugues": "pt"}


def lang_code(name):
    """One token per language, so a property's label and a row's guess compare."""
    n = (name or "").strip().lower()
    return _LANGS.get(n, n or "")


def lang_of(row):
    """The property's language when the row knows it, otherwise the language of its headline.

    A ledger row keeps its wording under topic or post_title rather than title, so read whichever
    of them carries it.
    """
    if row.get("lang"):
        return lang_code(row["lang"])
    import re as _re
    text = " ".join(str(row.get(k) or "") for k in ("title", "topic", "post_title"))
    return "ar" if _re.search(r"[\u0600-\u06FF]", text) else "other"


def story_words(title, title_ar=None, rare=None, limit=8):
    """The story's own distinctive words, which is what identity means here.

    A slug and a post url both name a file; the words name the event. Two rows are the same story
    when their words overlap, whatever language each property wrote it in.
    """
    words = (tokens(title) | tokens(title_ar)) - GENERIC
    if rare:
        sel = words & rare
        if len(sel) >= 2:
            words = sel
    return sorted(words)[:limit]


def same_story_words(a, b, need=2):
    return len(set(a or []) & set(b or [])) >= need


ENTITY_WINDOW_HOURS = 48


def entity_words(text):
    """Words that could name something: three characters or more, and not a word every title uses."""
    return {w for w in norm(text or "").split()
            if len(w) >= 3 and w not in STOP and w not in GENERIC}


def run_df(titles):
    """How many of this run's own titles carry each word."""
    df = {}
    for t in titles or []:
        for w in entity_words(t):
            df[w] = df.get(w, 0) + 1
    return df


def shared_entity(title_a, title_b, df=None, common=5):
    """The name-like word two titles share, or None.

    Arabic does not capitalise a name, so a name is read from the run's own list instead: a word
    only a few titles use. A word that runs through the whole list is the subject everyone is
    writing about, not an entity.
    """
    shared = entity_words(title_a) & entity_words(title_b)
    if df is not None:
        shared = {w for w in shared if df.get(w, 0) <= common}
    return sorted(shared)[0] if shared else None


def age_hours(text, now=None):
    d = published_age_days(text, now)
    return None if d is None else round(d * 24.0, 1)


def ledger_entity_block(ledger, title, lang, titles, now=None, hours=ENTITY_WINDOW_HOURS, common=5):
    """A row in the same language naming the same subject inside the last 48 hours, or None.

    The story rule asks whether this is the same event. This asks whether it is the same subject,
    which is the repeat the operator named, and it records the name it matched so an over-block can
    be counted instead of argued about.
    """
    df = run_df(titles)
    for key in ("taken", "picks"):
        for row in (ledger or {}).get(key) or []:
            if lang_code(lang_of(row)) != lang_code(lang):
                continue
            age = age_hours(row.get("published") or row.get("at"), now)
            if age is None or age > hours:
                continue
            name = shared_entity(title, row.get("topic") or row.get("post_title") or "", df, common)
            if name:
                return dict(row, source=key, entity=name, age_hours=age)
    return None


def ledger_story_block(ledger, title, title_ar, lang, now=None, need=2):
    """A row already published in the same language on any property, or None.

    One story, one property, per language: the same story in a second language is the same news
    reaching an audience that could not read the first, and is allowed. The same story in the same
    language on a second property is a repeat.
    """
    words = story_words(title, title_ar)
    if not words or not lang:
        return None
    for key in ("taken", "picks"):
        for row in (ledger or {}).get(key) or []:
            if lang_code(lang_of(row)) != lang_code(lang):
                continue
            theirs = row.get("story_words") or story_words(row.get("topic") or row.get("post_title"))
            shared = sorted(set(words) & set(theirs))
            if len(shared) < need:
                continue
            age = row.get("age_days")
            if age is None:
                age = published_age_days(row.get("published") or row.get("at"), now)
            if age is not None and age > WINDOW_DAYS:
                continue
            return dict(row, source=key, age_days=age, matched_words=shared)
    return None


def same_story(a, b, rare=None):
    """Two rows of the same event, by their own words rather than by a post.

    The one-post-one-topic rule exists so a single AI article cannot mark every AI topic on a blog.
    It also marked only one of two rows describing the same event, and the unmarked row went out in
    the handoff. Two rows are one story when their titles share at least two non-generic words and at
    least one of those words is rare in this run or is a proper name; two unrelated AI stories share
    only words that run through the whole list, so they stay separate.
    """
    ra = (tokens(a.get("title")) | tokens(a.get("title_ar"))) - GENERIC
    rb = (tokens(b.get("title")) | tokens(b.get("title_ar"))) - GENERIC
    shared = ra & rb
    if len(shared) < 2:
        return False
    rare = rare or set()
    names = proper_names(a.get("title")) | proper_names(b.get("title"))
    return bool(shared & rare) or bool(shared & names)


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


def fetch_text(url, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": "trend-engine/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


# Two feed shapes, chosen per host. Blogger answers a JSON endpoint; WordPress answers RSS at /feed/.
# A blogmap entry can force the kind with {"blog": "host", "feed_kind": "wordpress"}.
FEED_KINDS = ("blogger", "wordpress")


def feed_kind(host, kind=None):
    if kind in FEED_KINDS:
        return kind
    return "blogger" if (host or "").endswith(".blogspot.com") else "wordpress"


def _rss_posts(raw, limit):
    import xml.etree.ElementTree as ET
    try:
        root = ET.fromstring(raw)
    except Exception:  # noqa: BLE001
        return []
    out = []
    for it in root.iter("item"):
        title = (it.findtext("title") or "").strip()
        if not title:
            continue
        body = re.sub(r"<[^>]+>", " ", it.findtext("description") or "")
        out.append({"title": title, "url": (it.findtext("link") or "").strip(),
                    "published": (it.findtext("pubDate") or "").strip(),
                    "body": _WS.sub(" ", body)[:3000]})
        if len(out) >= limit:
            break
    return out


def feed_posts(host, limit=40, kind=None):
    kind = feed_kind(host, kind)
    if kind == "wordpress":
        url = "https://%s/feed/" % host
        try:
            raw = fetch_text(url)
        except Exception as exc:  # noqa: BLE001
            return [], url, str(exc)[:160]
        return _rss_posts(raw, limit), url, None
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


_POST_TOKENS = {}


def _post_tokens(post):
    """A published post's tokens, computed once per run.

    match() is called for every built item and walks every post, and each pass re-tokenised every
    post's full body: the published-pass guard was the slowest thing in the run and on 2026-12-11 it
    pushed a pass past its 900s limit with the traceback sitting in this loop. The body of a post does
    not change inside one run, so it is tokenised once.
    """
    key = post.get("url") or (post.get("title") or "")
    hit = _POST_TOKENS.get(key)
    if hit is None:
        hit = tokens(post["title"]) | tokens(post.get("body"))
        _POST_TOKENS[key] = hit
    return hit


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
        pt = _post_tokens(p)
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
        entry = bmap.get(slug) or {}
        host = entry.get("blog") if isinstance(entry, dict) else entry
        kind = entry.get("feed_kind") if isinstance(entry, dict) else None
        if not host:
            continue
        items, url, err = feed_posts(host, limit, kind)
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
    chosen, claimed = {}, {}
    for score, idx, m in pairs:
        url = m["post"]["url"]
        if idx in chosen:
            continue
        owner = claimed.get(url)
        if owner is not None and not same_story(built[idx], built[owner], rare):
            continue
        chosen[idx] = m
        claimed[url] = idx
    from datetime import datetime, timezone
    ref = datetime.now(timezone.utc)
    matches, blocked, fresh_angles = [], [], []
    for idx, b in enumerate(built):
        m = chosen.get(idx)
        if not m:
            continue
        slug = b.get("target_blog")
        on = m["distinctive"] + [w for w in m["shared_words"] if w not in m["distinctive"]][:2]
        story_id = m["post"]["url"]
        age = published_age_days(m["post"]["published"], ref)
        # 2026-12-22: the field the engine routed this topic under. It used to die here, and every
        # consumer downstream (the blogs' category filters, for one) had to guess it from the title.
        row = {"topic": b["title"], "field": b.get("field"), "fields": b.get("fields"),
               "score": b["score"], "blog": slug, "story_id": story_id,
               "story_words": story_words(b["title"], b.get("title_ar"), rare),
               "lang": b.get("lang") or lang_of(b),
               "post": m["post"]["title"], "url": story_id,
               "published": m["post"]["published"], "age_days": age, "matched_on": on,
               "coverage": m["coverage"],
               "evidence": {"shared_phrases": m["shared_phrases"],
                            "distinctive_words": m["distinctive"]}}
        matches.append(row)
        if age is not None and age > WINDOW_DAYS:
            # The blog covered this story more than a month ago. That is a fresh angle, not a repeat:
            # the row stays in the handoff and says what it was published as before.
            b["previously_published"] = {"story_id": story_id, "url": story_id, "blog": slug,
                                         "published": m["post"]["published"], "age_days": age,
                                         "post_title": m["post"]["title"]}
            fresh_angles.append(row)
            continue
        b["taken"] = {"blog": slug, "url": story_id, "published": m["post"]["published"],
                      "post_title": m["post"]["title"], "matched_on": on, "matched_at": stamp,
                      "story_id": story_id, "instance_id": b.get("slug") or b.get("title"),
                      "story_words": story_words(b["title"], b.get("title_ar"), rare),
                      "lang": b.get("lang") or lang_of(b)}
        blocked.append(dict(row, reason=("published on %s %s days ago, inside the %d-day no-repeat "
                                         "window" % (slug, age if age is not None else "an unknown "
                                                     "number of", WINDOW_DAYS)),
                            at=stamp))
    return {"checked_at": stamp, "blogs_checked": checked, "blogs_failed": failed,
            "posts_seen": seen, "matched": len(blocked), "matches": matches,
            "blocked": blocked, "skipped": blocked, "fresh_angles": fresh_angles,
            "window_days": WINDOW_DAYS,
            "rule": "a post is taken only on a shared two-word phrase, a proper name, or two words "
                    "rare in this run; coverage floor %.2f; borderline stays in the handoff"
                    % COVERAGE_FLOOR}


def record_slot(slot, state="assigned", data_dir="data", keep=400):
    """The pipeline says a slot was taken, so the next pass cannot hand out the same story.

    The record carries the story id and the post url, the same identity the taken guard keys on, so
    the ledger and the pipeline cannot drift apart. A slot that was taken and never published is
    still recorded, with its state, so a story that was assigned and dropped does not become
    invisible to the next pass.
    """
    path = os.path.join(data_dir, "published.json")
    try:
        with open(path) as f:
            led = json.load(f)
    except Exception:  # noqa: BLE001
        led = {}
    row = {"topic": slot.get("topic"), "story_id": slot.get("story_id") or slot.get("url"),
           "url": slot.get("url") or slot.get("story_id"),
           "blog": slot.get("blog") or slot.get("route_to"),
           "published": slot.get("published"), "state": state,
           "slot_at": slot.get("at"), "recorded_at": slot.get("recorded_at") or slot.get("at"),
           "source": "pipeline", "score": slot.get("score"),
           "instance_id": slot.get("story_id") or slot.get("url")}
    if not row["story_id"]:
        raise ValueError("a slot record needs a story_id or a url")
    # the pipeline's record wins a clash: it is the actor that knows the slot was used, so its state
    # and its url replace an older entry for the same story rather than being dropped behind it
    led["taken"] = _merge_rows(led.get("taken") or [], [row], keep,
                               lambda r: (r.get("story_id") or r.get("url"),
                                          _WS.sub(" ", r.get("topic") or "")))
    led.setdefault("skipped", [])
    led.setdefault("picks", [])
    with open(path, "w") as f:
        json.dump(led, f, ensure_ascii=False, indent=1)
    return row


def _cli(argv):
    """python3 consume.py record-slot '<json>' [--state published|assigned|dropped] [--data DIR]"""
    import argparse
    ap = argparse.ArgumentParser(description="Write a slot record into the trend ledger.")
    ap.add_argument("command", choices=["record-slot"])
    ap.add_argument("payload", help="JSON with topic, story_id or url, and optionally blog, published, score")
    ap.add_argument("--state", default="assigned", choices=["assigned", "published", "dropped"])
    ap.add_argument("--data", default="data")
    a = ap.parse_args(argv)
    slot = json.loads(a.payload)
    row = record_slot(slot, state=a.state, data_dir=a.data)
    print(json.dumps(row, ensure_ascii=False))
    return 0


def _merge_rows(old_rows, new_rows, keep, keyfn):
    """New rows first, then the old ones, one row per key. Nothing is ever overwritten."""
    seen, out = set(), []
    for r in list(new_rows or []) + list(old_rows or []):
        if not isinstance(r, dict):
            continue
        k = keyfn(r)
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out[:keep]


def update_ledger(result, data_dir="data", keep=400):
    """Keep what was taken, skipped and picked across runs.

    taken is what blocks a topic; skipped is the audit trail of every block, naming the story id
    that caused it and how old it was; picks are the passes' choices, kept so the next pass cannot
    hand out the same topic again before it is published.
    """
    path = os.path.join(data_dir, "published.json")
    try:
        with open(path) as f:
            old = json.load(f)
    except Exception:  # noqa: BLE001
        old = {}
    known = {_WS.sub(" ", (t.get("topic") or "")).strip() for t in old.get("taken", [])}
    fresh = [m for m in result.get("blocked") or []
             if _WS.sub(" ", m["topic"]).strip() not in known]
    merged = (fresh + old.get("taken", []))[:keep]
    skipped = _merge_rows(old.get("skipped"), result.get("skipped") or [], keep,
                          lambda r: (r.get("story_id"), _WS.sub(" ", r.get("topic") or "")))
    picks = _merge_rows(old.get("picks"), result.get("picks") or [], keep,
                        lambda r: (r.get("at"), r.get("story_id"), _WS.sub(" ", r.get("topic") or "")))
    out = {"updated_at": result["checked_at"], "count": len(merged), "taken": merged,
           "skipped": skipped, "picks": picks}
    with open(path, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    return out


def record_pick(pick, data_dir="data", keep=400, skipped=None):
    """Append one pass's pick, and any topics that pass skipped, to the ledger."""
    path = os.path.join(data_dir, "published.json")
    try:
        with open(path) as f:
            led = json.load(f)
    except Exception:  # noqa: BLE001
        led = {}
    led["picks"] = _merge_rows(led.get("picks"), [pick], keep,
                               lambda r: (r.get("at"), r.get("story_id"),
                                          _WS.sub(" ", r.get("topic") or "")))
    if skipped:
        led["skipped"] = _merge_rows(led.get("skipped"), skipped, keep,
                                     lambda r: (r.get("story_id"), _WS.sub(" ", r.get("topic") or "")))
    led.setdefault("taken", [])
    led.setdefault("skipped", [])
    with open(path, "w") as f:
        json.dump(led, f, ensure_ascii=False, indent=1)
    return led


def ledger_block(ledger, topic, story_id=None, now=None):
    """The ledger row that blocks this topic inside the no-repeat window, or None.

    Identity is the story id, never the wording of a title: a merge can rename a row, an id it
    cannot rewrite. A story published more than WINDOW_DAYS ago does not block.
    """
    norm_topic = _WS.sub(" ", (topic or "")).strip()
    for key in ("taken", "picks"):
        for row in (ledger or {}).get(key) or []:
            same = bool(story_id) and story_id in (row.get("story_id"), row.get("url"))
            if not same and _WS.sub(" ", (row.get("topic") or "")).strip() != norm_topic:
                continue
            age = row.get("age_days")
            if age is None:
                age = published_age_days(row.get("published") or row.get("at"), now)
            if age is not None and age > WINDOW_DAYS:
                continue
            return dict(row, source=key, age_days=age)
    return None


if __name__ == "__main__":
    import sys as _sys
    raise SystemExit(_cli(_sys.argv[1:]))
