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
import consume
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


def row(it):
    """Arabic for one feed row. English fields are left exactly as the engine wrote them."""
    if not isinstance(it, dict) or not it.get("title"):
        return it
    ta = arabic.title_ar(it.get("title"), it.get("title_ar"), it.get("field"))
    it["title_ar"] = ta["text"]
    it["title_ar_source"] = ta["source"]
    it["title_ar_coverage"] = ta["coverage"]
    niche = it.get("niche")
    if not niche and it.get("target_blog"):
        niche = {"slug": it.get("target_blog")}
    it["fit_ar"] = arabic.fit_ar(niche, it.get("field"), it.get("niche_reason"))
    it["angle_ar"] = arabic.angle_ar_from_en(it.get("unused_angle") or it.get("angle"))
    return it


def enrich(payload):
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


def dashboard(payload):
    """The engine's own page, with the Arabic line added to each card."""
    html = trends.render_dashboard(payload)
    html = html.replace(".t{font-weight:600;font-size:16px}",
                        ".t{font-weight:600;font-size:16px}\n.tar{font-size:15px;line-height:1.8;"
                        "margin-top:3px;color:#dbe6f2}")
    old = "+'<div class=\"t\" dir=\"auto\">'+esc(it.title)+'</div>'"
    new = (old + "+(it.title_ar&&it.title_ar!==it.title?'<div class=\"tar\" dir=\"rtl\">'"
                  "+esc(it.title_ar)+'</div>':'')")
    html = html.replace(old, new)
    old2 = "+'<p class=\"note\"><b>Angle not taken:</b> '+esc(it.unused_angle||'n/a')+'</p>'"
    new2 = (old2 + "+'<p class=\"note\" dir=\"rtl\"><b>الزاوية غير المطروحة:</b> '+esc(it.angle_ar||'')+'</p>'"
                   "+'<p class=\"note\" dir=\"rtl\"><b>لماذا يناسب:</b> '+esc(it.fit_ar||'')+'</p>'")
    html = html.replace(old2, new2)
    return html


def write(path, text):
    with open(path, "w") as f:
        f.write(text)


def main():
    rc = trends.main()
    path = os.path.join(DATA, "latest.json")
    if not os.path.exists(path):
        return rc
    payload = enrich(json.load(open(path)))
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
