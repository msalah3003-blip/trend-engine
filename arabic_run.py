#!/usr/bin/env python3
"""Run the trend engine, then put Arabic on every row of the feed.

The engine itself is trends.py, unchanged. This wrapper runs it, then adds three fields to every
row it wrote: title_ar, angle_ar and fit_ar, next to the English title, angle and fit_basis rather
than instead of them. title_ar_source says where the Arabic came from: the source itself, the
engine's glossary, or the field alone.

Run: python3 arabic_run.py
"""
import json
import os
import sys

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

# The engine's consumption pass calls a module-level helper that the single-file build drops; bind
# it before the run so the pass can check the blogs instead of failing into a zero.
for _name in ("_norm",):
    if not hasattr(trends, _name):
        setattr(trends, _name, getattr(trends, "norm", None))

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
ARCHIVE_FEED = "https://msalah3003-blip.github.io/trend-engine/data/latest.json"


def published_address(payload):
    e = payload.setdefault("engine", {})
    e["feed"] = PUB_FEED
    e["feed_history"] = PUB_HISTORY
    e["archive_feed"] = ARCHIVE_FEED
    e["dashboard_note"] = ("the dashboard at /trend-engine/ renders the archive copy inside trend-engine; "
                           "the published feed is the one that moves")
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
    """The engine's own page, with the Arabic line added to each card."""
    html = trends.render_dashboard(payload)
    html = html.replace(".t{font-weight:600;font-size:16px}",
                        ".t{font-weight:600;font-size:16px}\n.tar{font-size:15px;line-height:1.8;"
                        "margin-top:3px;color:#dbe6f2}")
    old = "esc(it.title)+'</div>'"
    new = (old + "+(it.title_ar&&it.title_ar!==it.title?'<div class=\"tar\" dir=\"rtl\">'"
                  "+esc(it.title_ar)+'</div>':'')")
    html = html.replace(old, new, 1)
    old2 = "+'<p class=\"note\"><b>Angle not taken:</b> '+esc(it.unused_angle||'n/a')+'</p>'"
    new2 = (old2 + "+'<p class=\"note\" dir=\"rtl\"><b>الزاوية غير المطروحة:</b> '+esc(it.angle_ar||'')+'</p>'"
                   "+'<p class=\"note\" dir=\"rtl\"><b>لماذا يناسب:</b> '+esc(it.fit_ar||'')+'</p>'")
    html = html.replace(old2, new2)
    html = html.replace("fetch('./data/latest.json')",
                        "fetch('" + PUB_FEED + "',{cache:'no-store'})"
                        ".catch(function(){return fetch('./data/latest.json')})", 1)
    return html


def write(path, text):
    with open(path, "w") as f:
        f.write(text)


def main():
    rc = trends.main()
    path = os.path.join(DATA, "latest.json")
    if not os.path.exists(path):
        return rc
    payload = json.load(open(path))
    pool = list(payload.get("items") or []) + list((payload.get("handoff") or {}).get("publishing_line") or [])
    try:
        cache, rep = translate.run(pool, os.path.join(DATA, "translations.json"), is_arabic=arabic.is_arabic)
        TRANSLATIONS.update(cache)
        payload.setdefault("run", {})["translation"] = rep
        if rep.get("stopped"):
            payload.setdefault("failures", []).append({"source": "translation", "error": rep["stopped"]})
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "translation", "error": str(exc)[:120]})
    payload = enrich(payload)
    payload = published_address(payload)
    payload = stamp_first_seen(payload)
    try:
        payload = briefs.build(payload, os.path.join(DATA, "channels.json"))
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_briefs", "error": str(exc)})
    body = json.dumps(payload, ensure_ascii=False, indent=1)
    for p in (path,
              os.path.join(DATA, "history", str(payload.get("generated_at", ""))[:10] + ".json"),
              os.path.join(DOCS, "data", "latest.json")):
        if os.path.dirname(p) and os.path.isdir(os.path.dirname(p)):
            write(p, body)
    try:
        write(os.path.join(DOCS, "index.html"), dashboard(payload))
    except Exception as exc:  # the feed is already written; say the page failed, do not hide it
        print("dashboard not re-rendered:", exc)
    rows = (payload.get("items") or [])
    src = {}
    for it in rows:
        src[it.get("title_ar_source")] = src.get(it.get("title_ar_source"), 0) + 1
    print("arabic: %d rows, sources %s" % (len(rows), json.dumps(src, ensure_ascii=False)))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
