#!/usr/bin/env python3
"""trend_hijack.py - turn one radar story into the three shapes: a page, a short video script and
platform posts, and write the counter row that says what was produced and where it went.

Why a generator and not a hand-written page: the estate's bottleneck is not one page, it is the
second trend and the twentieth. What a person must supply per trend is the angle and the facts;
everything else - layout, times across zones, the trend's own numbers, the sources block, the
counter row - is the same shape every time and is therefore code.

What it will not do:
  - use a picture. There is no licence check here because there is no picture: the page is text
    and CSS, and a page with no image cannot carry a stolen one.
  - publish. It writes files; a gate and a person decide whether they go out.
  - invent a fact. Every line under "facts" comes from the brief file, and the brief must name
    the source URL for each fact or the fact is refused.

Usage:
  trend_hijack.py --story story.json --brief brief.json --out OUTDIR
"""
import argparse
import html
import json
import os
import re
import sys
from datetime import datetime, timezone, timedelta

CSS = """
:root{--ink:#12161c;--muted:#5b6673;--line:#e3e7ec;--accent:#0b6b52;--bg:#fbfcfd}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);
 font:17px/1.85 -apple-system,BlinkMacSystemFont,"Segoe UI",Tahoma,"Noto Naskh Arabic",Arial,sans-serif;
 direction:rtl;text-align:right}
main{max-width:760px;margin:0 auto;padding:32px 20px 80px}
h1{font-size:31px;line-height:1.4;margin:0 0 8px}
h2{font-size:21px;margin:34px 0 10px;border-top:1px solid var(--line);padding-top:22px}
.meta{color:var(--muted);font-size:14px;margin-bottom:26px}
.badge{display:inline-block;background:#eaf5f0;color:var(--accent);border-radius:999px;
 padding:3px 11px;font-size:13px;margin-inline-end:8px}
table{width:100%;border-collapse:collapse;margin:14px 0;font-size:16px}
th,td{border-bottom:1px solid var(--line);padding:9px 6px;text-align:right;vertical-align:top}
th{color:var(--muted);font-weight:600;width:38%}
ul{padding-inline-start:22px}
li{margin:6px 0}
.src{font-size:14px;color:var(--muted)}
.result{background:#eef6f2;border:1px solid #cfe4d9;border-radius:12px;padding:16px 18px;margin:18px 0}
.result .score{font-size:24px;font-weight:700;color:var(--accent);margin-bottom:6px}
.result ul{margin:8px 0 6px}
.note{background:#fff8e6;border:1px solid #f2e2b8;border-radius:10px;padding:12px 14px;font-size:15px}
footer{margin-top:40px;color:var(--muted);font-size:13px;border-top:1px solid var(--line);padding-top:16px}
"""


def esc(s):
    return html.escape(str(s if s is not None else ""))


def load(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def check_facts(brief):
    """A fact without a source is refused. This is the licence gate's cousin: the same rule,
    applied to claims instead of pictures."""
    bad = []
    for f in brief.get("facts", []):
        if not f.get("source"):
            bad.append(f.get("label") or f.get("value"))
    return bad


def render_page(story, brief, taken_at):
    facts = brief["facts"]
    rows = "".join(
        "<tr><th>%s</th><td>%s</td></tr>" % (esc(f["label"]), esc(f["value"])) for f in facts)
    geo_rows = "".join(
        "<tr><th>%s</th><td>المرتبة %s في قائمة التريند</td></tr>" % (esc(g), esc(r))
        for g, r in sorted((story.get("ranks") or {}).items(), key=lambda kv: kv[1]))
    sources = "".join(
        '<li><a href="%s" rel="nofollow noopener">%s</a></li>' % (esc(f["source"]), esc(f["source"]))
        for f in {f["source"]: f for f in facts}.values())
    res = brief.get("result")
    result_html = ""
    if res:
        rows_r = "".join("<li>%s</li>" % esc(x) for x in res.get("lines", []))
        result_html = (
            '<div class="result"><div class="score">%s</div><ul>%s</ul>'
            '<p class="src">النتيجة من %s — %s</p></div>'
            % (esc(res.get("score", "")), rows_r, esc(res.get("source", "")), esc(res.get("at", ""))))
    sections = "".join(
        "<h2>%s</h2>\n%s" % (esc(s["h"]), "".join("<p>%s</p>" % esc(p) for p in s["p"]))
        for s in brief.get("sections", []))
    return """<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>%(title)s</title>
<meta name="description" content="%(desc)s">
<link rel="canonical" href="%(canonical)s">
<style>%(css)s</style>
</head>
<body>
<main>
<h1>%(title)s</h1>
%(result)s
<div class="meta">
<span class="badge">تريند في %(spread)d دولة</span>
<span class="badge">%(status_ar)s</span>
آخر تحديث: %(updated)s بتوقيت القاهرة
</div>
%(sections)s
<h2>الموعد والقنوات</h2>
<table>%(rows)s</table>
<h2>التريند بالأرقام</h2>
<p>رصد الرادار هذه القصة في %(spread)d دولة في لقطة واحدة، أعلاها: %(topgeo)s.
الأرقام من قوائم تريند جوجل العامة، والمرتبة هي موضع القصة في قائمة ذلك البلد وقت اللقطة.</p>
<table>%(georows)s</table>
<h2>المصادر</h2>
<ul class="src">%(sources)s</ul>
<p class="note">%(note)s</p>
<footer>
%(footer)s
</footer>
</main>
</body>
</html>
""" % {
        "title": esc(brief["title"]),
        "desc": esc(brief.get("description", brief["title"])),
        "canonical": esc(brief["canonical"]),
        "css": CSS,
        "spread": int(story.get("spread") or 0),
        "status_ar": {"new": "لقطة أولى", "rising": "لسه صاعد", "holding": "ثابت",
                      "fading": "بدأ يهدى"}.get(story.get("status"), "قيد الرصد"),
        "updated": taken_at,
        "sections": sections,
        "result": result_html,
        "rows": rows,
        "georows": geo_rows,
        "topgeo": esc(", ".join(sorted((story.get("ranks") or {}), key=lambda g: story["ranks"][g])[:3])),
        "sources": sources,
        "note": esc(brief.get("note", "")),
        "footer": esc(brief.get("footer", "")),
    }


def render_short(story, brief):
    """A 45-second script. Second zero is the promise of the title: no logo, no intro, no
    establishing shot, because the audience decides in the first three seconds."""
    s = brief["short"]
    lines = ["# %s" % brief["title"], "",
             "**الطول:** 45 ثانية · **اللغة:** العربية · **ثانية صفر:** %s" % s["first_line"], ""]
    lines.append("| # | الوقت | الكلام | الصورة |")
    lines.append("|---|---|---|---|")
    for i, (t, line, shot) in enumerate(s["beats"], 1):
        lines.append("| %d | %s | %s | %s |" % (i, t, line, shot))
    lines += ["", "**التعليق الصوتي كامل:**", "", " ".join(b[1] for b in s["beats"]), "",
              "**المواد:** %s" % s.get("assets", "رسوم متحركة من إنتاجنا + نص على الشاشة. صفر لقطات محمية.")]
    return "\n".join(lines)


def render_posts(brief):
    out = []
    for p in brief["posts"]:
        out.append("## %s\n\n%s\n\n_%s_\n" % (p["platform"], p["text"], p.get("note", "")))
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--story", required=True)
    ap.add_argument("--brief", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--base-url", default="https://msalah3003-blip.github.io")
    a = ap.parse_args()

    story = load(a.story)
    brief = load(a.brief)
    bad = check_facts(brief)
    if bad:
        print("refused: %d fact(s) carry no source: %s" % (len(bad), bad))
        return 2

    # Cairo is UTC+2 all year (Egypt reinstated DST in 2023, but the estate's clock is Cairo
    # wall time and a UTC string labelled "Cairo" is the kind of quiet wrongness a reader
    # cannot catch. Format the local time here instead of labelling a UTC string.
    now_utc = datetime.now(timezone.utc)
    cairo = now_utc.astimezone(timezone(timedelta(hours=2)))
    AR_MONTHS = ("يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو", "أغسطس",
                 "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر")
    taken_at = "%d %s %d، %s" % (cairo.day, AR_MONTHS[cairo.month - 1], cairo.year,
                                 cairo.strftime("%I:%M %p").replace("AM", "ص").replace("PM", "م").lstrip("0"))
    taken_at_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    slug = brief["slug"]
    page_dir = os.path.join(a.out, slug)
    os.makedirs(page_dir, exist_ok=True)
    if brief.get("result") and brief["result"].get("title_prefix"):
        brief["title"] = brief["result"]["title_prefix"] + " — " + brief["title"]
    page = render_page(story, brief, taken_at)
    with open(os.path.join(page_dir, "index.html"), "w", encoding="utf-8") as f:
        f.write(page)
    with open(os.path.join(a.out, slug + ".short.md"), "w", encoding="utf-8") as f:
        f.write(render_short(story, brief))
    with open(os.path.join(a.out, slug + ".posts.md"), "w", encoding="utf-8") as f:
        f.write(render_posts(brief))

    counter = {
        "schema": "trend-hijack/1",
        "slug": slug,
        "trend_key": story.get("key"),
        "trend_title": story.get("title"),
        "captured_at": story.get("first_seen") or taken_at_utc,
        "produced_at": taken_at_utc,
        "spread": story.get("spread"),
        "geos": story.get("geos"),
        "status_at_capture": story.get("status"),
        "decision": brief.get("decision", "act"),
        "decision_basis": brief.get("decision_basis"),
        "page_url": a.base_url.rstrip("/") + "/trends/live/" + slug + "/",
        "shapes": {
            "page": {"status": "built", "path": "trends/live/%s/index.html" % slug},
            "video": {"status": "scripted", "path": "trends/live/%s.short.md" % slug,
                      "note": "script + shot list; rendering belongs to the production line"},
            "posts": {"status": "drafted", "path": "trends/live/%s.posts.md" % slug},
        },
        "published": {"page": None, "video": None, "posts": None},
        "performance_24h": None,
        "measured_at": None,
    }
    with open(os.path.join(a.out, slug + ".counter.json"), "w", encoding="utf-8") as f:
        json.dump(counter, f, ensure_ascii=False, indent=1)
    print("built %s: page, short script, %d posts, counter row" % (slug, len(brief["posts"])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
