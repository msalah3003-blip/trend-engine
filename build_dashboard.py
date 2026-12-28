# -*- coding: utf-8 -*-
"""build_dashboard.py - prerender the Trend Engine dashboard from the run payload.

The served page used to fetch data/trends/latest.json (2.7 MB) and render everything in the
browser. This module does that work once, at build time, and writes static HTML: the page you
see is the page that was computed, and the browser parses no feed.

What it changes (display only, no scoring touched):
  * within-run dedupe on the rendered list (two outlets, one story, one row)
  * rows the title gate dropped are hidden, and no reason cell is ever empty
  * a row with no Arabic headline is marked as untranslated instead of posing as Arabic
  * a review panel for suspected field misclassifications, with the keyword that decided it
  * the third-party ad script is gone, and the heavy detail tables load per topic on demand

Drop-in: trends.render_dashboard() -> return build_dashboard.render_dashboard(payload)
CLI:     python3 build_dashboard.py --latest data/latest.json --history data/trends/history.json
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone

FEED = "https://msalah3003-blip.github.io/data/trends/latest.json"
HIST = "https://msalah3003-blip.github.io/data/trends/history.json"
DETAIL_PATH = "data/trends/topics-detail.json"

AR_START, AR_END = chr(0x0600), chr(0x06FF)
COMP_ORDER = ["reach", "sustained", "velocity", "volume", "competition", "angle", "fit", "language"]
COMP_AR = {"reach": "الوصول", "sustained": "الاستمرار", "velocity": "السرعة", "volume": "الحجم",
           "competition": "المنافسة", "angle": "الزاوية", "fit": "الملاءمة", "language": "اللغة"}
MONTHS_AR = ["يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو",
             "أغسطس", "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر"]


def has_ar(s):
    return any(AR_START <= ch <= AR_END for ch in (s or ""))


def esc(s):
    s = "" if s is None else str(s)
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
             .replace('"', "&quot;"))


def num(n):
    try:
        return "{:,}".format(int(n))
    except (TypeError, ValueError):
        return "—"


def one(n):
    if n is None:
        return "—"
    try:
        v = round(float(n) * 10) / 10
    except (TypeError, ValueError):
        return "—"
    return ("%d" % v) if v == int(v) else ("%.1f" % v)


def pct(a, b):
    if not b:
        return "—"
    return "%d%%" % round(100.0 * (a or 0) / b)


def score_cls(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return "low"
    return "" if v >= 60 else ("mid" if v >= 40 else "low")


def parse_iso(iso):
    if not iso:
        return None
    try:
        return datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except ValueError:
        return None


def ago(iso, now=None):
    dt = parse_iso(iso)
    if not dt:
        return "—"
    now = now or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    mins = int(round((now - dt).total_seconds() / 60.0))
    if mins < 1:
        return "الآن"
    if mins < 60:
        return "قبل %d دقيقة" % mins
    hours = int(round(mins / 60.0))
    if hours < 48:
        return "قبل %d ساعة" % hours
    return "قبل %d يوم" % int(round(hours / 24.0))


def fmt_dt(iso):
    """Cairo wall clock, the timezone the operator reads the page in."""
    dt = parse_iso(iso)
    if not dt:
        return "—"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        dt = dt.astimezone(ZoneInfo("Africa/Cairo"))
        suffix = " (القاهرة)"
    except Exception:  # noqa: BLE001 - no tzdata: say UTC rather than guess
        suffix = " UTC"
    return "%02d %s %02d:%02d%s" % (dt.day, MONTHS_AR[dt.month - 1], dt.hour, dt.minute, suffix)


def tag(txt, cls=""):
    return '<span class="tag %s">%s</span>' % (cls, esc(txt))


def kpi(value, label, cls="", icon=None):
    ic = ('<svg><use href="#%s"/></svg>' % icon) if icon else ""
    return ('<div class="kpi %s"><div class="v">%s</div><div class="l">%s%s</div></div>'
            % (cls, value, ic, esc(label)))


def head_or_marked(text_ar, text_original, reason="بلا ترجمة"):
    """A headline the page shows in Arabic, or honestly marked when it is not Arabic.

    A 429 from the translation endpoint used to leave the English headline sitting in the
    Arabic row as if it were Arabic. Now the row keeps its original, marked, in ltr.

    A story that was Arabic to begin with has no title_ar at all in some runs, and that is not a
    missing translation: its own headline is the Arabic one.
    """
    ar = (text_ar or "").strip()
    orig = (text_original or "").strip()
    if ar and has_ar(ar):
        return '<span dir="rtl">%s</span>' % esc(ar)
    if orig and has_ar(orig):
        return '<span dir="rtl">%s</span>' % esc(orig)
    shown = ar or orig or "—"
    return ('<span class="untr" dir="ltr">%s</span><span class="tag new">%s</span>'
            % (esc(shown), esc(reason)))


def pick_title(it):
    """Arabic title when there is one, else the original with a marker."""
    return head_or_marked(it.get("title_ar"), it.get("title"))


def source_link(row):
    """The row's source as a link only when it is the story itself.

    2026-12-25: a row whose source_url_kind is "feed" carries the address of the feed its headline
    came from, not the article. The tables drew it as an article link anyway, so a reader who
    clicked it landed on an RSS document and had no way to tell that from the story. It is a tag
    now, and the row still says where it came from without pretending to be a citation.
    """
    u = row.get("source_url")
    if not u:
        if row.get("source_redirect"):
            return ' <span class="tag" title="%s">مصدر: تحويل جوجل</span>' % esc(row["source_redirect"])
        return ""
    if (row.get("source_url_kind") or "") == "feed":
        return ' <span class="tag" title="%s">مصدر: خلاصة</span>' % esc(u)
    return ' <a href="%s" target="_blank" rel="noopener nofollow">↗</a>' % esc(u)


def plain_title(it):
    """Plain text title for attributes and search haystacks."""
    ar = (it.get("title_ar") or "").strip()
    if has_ar(ar):
        return ar
    return it.get("title") or ""


def is_untranslated(it):
    """No Arabic headline anywhere on the row: the translation never arrived."""
    return not has_ar(it.get("title_ar")) and not has_ar(it.get("title"))
# ==================== view model: the fixes that belong to the page ====================

STOP_WORDS = set("""
the and for with from that this what how why who when where are was were has have had not
but its his her their our your they them there here about into over under after before
من في على عن إلى الى التي الذي التى مع بعد قبل بين هذا هذه ذلك تلك هو هي هم كان كانت
ما لا لم لن قد كل بعض غير حتى عند لدى حيث كما أو او ثم إن ان أن
""".split())


def tokens(s):
    s = (s or "").lower()
    out = []
    for ch in s:
        if AR_START <= ch <= AR_END or ch.isalnum():
            out.append(ch)
        else:
            out.append(" ")
    words = [w for w in "".join(out).split() if len(w) >= 3 and w not in STOP_WORDS]
    return set(words)


def jaccard(a, b):
    if not a or not b:
        return 0.0
    return len(a & b) / float(len(a | b))


def lead_link(it):
    ls = it.get("lead_source") or {}
    return (ls.get("link") or "").strip() if isinstance(ls, dict) else ""


def outlets_of(it):
    out = []
    for o in (it.get("outlets") or []):
        if isinstance(o, str):
            out.append(o.strip())
    return [o for o in out if o]


def lead_fingerprint(it):
    s = it.get("lead") or ""
    out = []
    for ch in s.lower():
        out.append(ch if (AR_START <= ch <= AR_END or ch.isalnum()) else " ")
    return " ".join("".join(out).split())[:160]


def story_groups(items):
    """One story, one row.

    The estate-wide dedupe asks whether one of *our* properties already published a topic. It
    cannot see two outlets covering the same story inside one run, which is how one story reached
    the list twice.

    Two rows are the same story only on evidence that cannot be boilerplate: the same resolved
    article link, or headlines that substantially overlap. A lead paragraph is used only when it
    is unique to one row in the run: two outlets whose lead is the same site chrome (a nav strip, a
    cookie notice) are not the same story, and merging them would hide a real one.
    """
    counts = {}
    for it in items:
        fp = lead_fingerprint(it)
        if len(fp) >= 60:
            counts[fp] = counts.get(fp, 0) + 1

    def usable_lead(it):
        fp = lead_fingerprint(it)
        return tokens(it.get("lead")) if len(fp) >= 60 and counts.get(fp) == 1 else set()

    rows = []
    tok = {}
    for it in items:
        tok[id(it)] = tokens(plain_title(it))
    for it in items:
        placed = False
        tb = tok[id(it)]
        for row in rows:
            a = row["item"]
            same = False
            la, lb = lead_link(a), lead_link(it)
            if la and la == lb:
                same = True
            else:
                ta = tok[id(a)]
                if len(ta) >= 2 and len(tb) >= 2:
                    tj = jaccard(ta, tb)
                    shared_outlet = bool(set(outlets_of(a)) & set(outlets_of(it)))
                    if tj >= 0.55:
                        same = True
                    elif tj >= 0.35 and shared_outlet:
                        same = jaccard(usable_lead(a), usable_lead(it)) >= 0.5
            if same:
                row["also"].append(it)
                placed = True
                break
        if not placed:
            rows.append({"item": it, "also": []})
    return rows


# Words that decide a field by themselves at the engine's lowest confidence, with the idiom that
# makes them wrong. Each entry was read off the live page: a phone drop test filed as history
# because the headline said «في التاريخ», an accountants-and-AI roadmap filed as geography because
# it said «خريطة طريق». The idiom list is what keeps this a review list and not noise: «شاهد على
# تاريخ ديني» is a real history story and stays unmarked.
AMBIGUOUS = {
    "خريطة": ("geography", "الخريطة هنا جدول أسعار أو خطة، مش جغرافيا",
               ["خريطة طريق", "خريطة الأسعار", "خريطة تنموية", "خريطة الاقتصاد", "خريطة الاستثمار"]),
    "خريطه": ("geography", "الخريطة هنا جدول أسعار أو خطة، مش جغرافيا",
               ["خريطه طريق", "خريطه الاسعار", "خريطه تنمويه"]),
    "تاريخ": ("history", "«في التاريخ» صيغة تفضيل، مش موضوع تاريخي",
               ["في التاريخ", "تاريخ التنس", "تاريخ الكينج", "صنعت تاريخ", "على مر التاريخ"]),
    "هندسة": ("engineering", "«هندسة الوعي» أو «إعادة هندسة»: مجاز، مش هندسة",
               ["هندسة الوعي", "إعادة هندسة", "هندسة التحفيز", "هندسة توازنات"]),
    "المنزل": ("home", "المكان هنا مكان الحادث أو بند سياسات، مش موضوع بيت وأسرة",
               ["في المنزل", "منزلهم", "داخل منزل", "المنزل |", "في المنزل |"]),
    "جامعة": ("education", "خبر جامعي إداري (زيارة أو امتحانات)، مش موضوع تعليمي",
               ["يتفقد", "يزور", "وفد أكاديمي", "امتحانات", "حفل تخرج"]),
    "صحة": ("health", "الصحة هنا بند ميزانية أو قطاع، مش نصيحة صحية",
             ["ميزانية الأسرة", "التعليم والصحة", "قطاع الصحة", "منظومة الصحة"]),
}


def hits_of(it):
    cl = it.get("classification") or {}
    words = []
    basis = (cl.get("basis") or "")
    if basis.startswith("keywords:"):
        words = [w.strip() for w in basis[len("keywords:"):].split(",") if w.strip()]
    if not words:
        for entry in cl.get("all") or []:
            if entry.get("field") == it.get("field"):
                words = [w for w in (entry.get("hits") or []) if w]
    return words


def classification_review(items):
    """Rows whose field looks wrong, with the keyword that decided it. For the operator to fix."""
    flagged = []
    for it in items:
        cl = it.get("classification") or {}
        conf = cl.get("confidence")
        try:
            conf = float(conf)
        except (TypeError, ValueError):
            conf = None
        basis = cl.get("basis") or ""
        if not basis.startswith("keywords:") or conf is None or conf > 0.6:
            continue
        words = hits_of(it)
        title = (it.get("title_ar") or "") + " " + (it.get("title") or "")
        hit = None
        idiom = None
        for w in words:
            key = w.strip("*").strip()
            entry = AMBIGUOUS.get(key)
            if not entry:
                continue
            found = [x for x in entry[2] if x in title]
            if found:
                hit, idiom = key, found[0]
                break
        if not hit:
            continue
        field_now, why, _ = AMBIGUOUS[hit]
        if field_now != it.get("field"):
            continue
        alts = []
        for entry in cl.get("all") or []:
            if entry.get("field") == it.get("field"):
                continue
            if (entry.get("points") or 0) >= 2:
                alts.append(entry.get("field"))
        for f in (it.get("fields") or []):
            if f != it.get("field") and f not in alts:
                alts.append(f)
        flagged.append({"item": it, "hit": hit, "idiom": idiom, "why": why, "conf": conf, "alts": alts[:3]})
    return flagged


CONDITION_AR = {
    "no_home": "مفيش موقع في الفهرس بيغطي الموضوع ده",
    "no_target": "مفيش موقع مناسب للتوجيه",
    "taken": "الموضوع مأخوذ: حد على المواقع نشر عنه",
    "excluded_political": "مستبعد سياسيًا",
    "below_the_line": "تحت خط العشرين",
    "overflow": "موقع الموضوع وصل سقفه في الدورة دي، فمستني دورة تانية",
}

ROUTE_CONF_AR = {
    "campus_guard": "خبر جامعي إداري: مطابقة كلمات بس، ومفيش موقع تعليمي في الفهرس",
    "seed_terms": "مطابقة كلمات مفتاحية من الفهرس",
    "engine_lexicon": "مطابقة من قاموس المحرك",
    "subject": "مطابقة من موضوع الموقع",
}


def reason_ar(row):
    """Never an empty reason cell, and never a claim the run does not support.

    Two shapes of handoff.needs_new_property exist in the feed: older runs carry niche_reason and
    condition, newer ones carry angle_ar and fit_ar and nothing else. The page used to print the
    one field that was sometimes missing, so the cell went blank.
    """
    reason = (row.get("niche_reason") or "").strip()
    cond = (row.get("condition") or "").strip()
    conf = (row.get("route_confidence") or "").strip()
    parts = []
    if cond in CONDITION_AR:
        parts.append(CONDITION_AR[cond])
    if conf in ROUTE_CONF_AR:
        parts.append(ROUTE_CONF_AR[conf])
    if not parts and (row.get("fit_ar") or "").strip():
        parts.append(str(row["fit_ar"]).strip())
    if not parts and reason:
        parts.append(reason_in_arabic(reason))
    if not parts:
        parts.append("الصف دخل قايمة «بلا بيت» من غير حقل سبب، ومفيش زاوية مسجّلة")
    ar = parts[0]
    extra = ""
    if reason and not ar.startswith(reason[:40]):
        extra = '<span class="ev en" dir="ltr">%s</span>' % esc(reason[:180])
    return ar, extra


def reason_in_arabic(reason):
    """The engine writes its reason in English. Say what it means, and keep its words below."""
    r = reason.lower()
    if "have no home:" in r:
        tail = reason.split("have no home:", 1)[1].strip()
        if tail and tail != reason:
            return reason_in_arabic(tail)
    if r.startswith("campus or university"):
        return "خبر جامعي: مطابقة كلمات بس، ومفيش موقع تعليمي في الفهرس"
    if "at its cap of" in r:
        m = re.match(r"(\d+)", reason)
        return "الموقع وصل سقفه في الدورة دي%s" % ((": %s موضوع مستني" % m.group(1)) if m else "")
    if "no blog in the index matched" in r:
        return "مفيش موقع في الفهرس طابق الموضوع ده"
    if "no blog in the index covers" in r:
        return "مفيش موقع بيغطي كلمات الموضوع أو مجاله"
    if r.startswith("subject words"):
        return "مطابقة من كلمات الموضوع مع موضوع الموقع"
    if r.startswith("seed terms") or "seed terms:" in r:
        return "مطابقة من كلمات مفتاحية في الفهرس"
    return "السبب مسجّل عند المحرك بالإنجليزي — تحت"


def needs_new_rows(payload):
    """Rows for the «بلا بيت» table: gate-dropped rows hidden, every row with a reason."""
    ho = payload.get("handoff") or {}
    gate = payload.get("title_gate") or {}
    dropped = set()
    for r in (gate.get("dropped_rows") or []):
        for k in ("title", "title_original"):
            v = (r.get(k) or "").strip()
            if v:
                dropped.add(v)
    rows = []
    hidden = 0
    for r in (ho.get("needs_new_property") or []):
        t = (r.get("title") or "").strip()
        if t and t in dropped:
            hidden += 1
            continue
        rows.append(r)
    return rows, hidden, len(dropped)


def alerts_view(payload):
    """Alerts with the story named in Arabic when the run has an Arabic headline for it."""
    items = payload.get("items") or []
    by_rank = {}
    for it in items:
        try:
            by_rank[int(it.get("rank"))] = it
        except (TypeError, ValueError):
            pass
    out = []
    for a in (payload.get("alerts") or []):
        kind = a.get("kind") or ""
        msg = a.get("message") or ""
        level = a.get("level") or "info"
        if kind == "new_entry":
            m = re.search(r"at #(\d+)", msg)
            it = by_rank.get(int(m.group(1))) if m else None
            if it is not None:
                msg = "دخل الترتيب في المركز #%s (%s): %s" % (
                    it.get("rank"), it.get("field") or "—", plain_title(it) or it.get("title") or "")
                if not has_ar(it.get("title_ar")):
                    msg += " · العنوان الأصلي مش مترجم"
        elif kind == "source_down" and msg.startswith("Property without seeds:"):
            slug = msg.split(":", 1)[1].strip()
            msg = "موقع من غير كلمات مفتاحية في data/properties.json: %s" % slug
        elif kind == "property_change":
            msg = msg.replace("sitemap +", "خريطة الموقع زادت ").replace(" urls", " رابط")
        out.append({"level": level, "kind": kind, "message": msg,
                    "evidence": a.get("evidence")})
    return out


def published_label(it):
    """Which date the feed is carrying, in words the operator can act on."""
    src = (it.get("published_at_source") or "").strip()
    checked = it.get("published_at_checked")
    if src == "article_page":
        return "صفحة الخبر (متحقَّق منها)"
    if src == "feed_pubdate":
        return "تاريخ الخلاصة" + ("" if checked else " (الصفحة ما اتقريتش)")
    if src == "page":
        return "صفحة الخبر"
    if src == "url":
        return "التاريخ من العنوان"
    if not src and not it.get("published_at"):
        return "مفيش تاريخ منشور"
    return src or "—"


def detail_payload(rows):
    """The per-topic tables the page loads only when a row is opened."""
    out = {}
    for row in rows:
        it = row["item"]
        c = it.get("components") or {}
        comps = []
        for k in COMP_ORDER:
            x = c.get(k) or {}
            comps.append({"k": k, "score": x.get("score"), "basis": x.get("basis") or ""})
        ev = []
        for k in COMP_ORDER:
            for e in ((c.get(k) or {}).get("evidence") or []):
                if isinstance(e, dict) and e.get("endpoint"):
                    ev.append({"metric": e.get("metric") or "", "value": e.get("value"),
                               "endpoint": e.get("endpoint"), "fetched_at": e.get("fetched_at") or ""})
        out[it.get("slug") or ("rank-%s" % it.get("rank"))] = {
            "comps": comps,
            "evidence": ev[:10],
            "explain": it.get("explain") or [],
            "lead": (it.get("lead") or "")[:400],
            "outlets": outlets_of(it)[:12],
            "route": {"blog": it.get("target_blog") or "", "to": it.get("route_to") or "",
                      "conf": it.get("route_confidence") or "",
                      "why": it.get("niche_reason") or "",
                      "angle": it.get("unused_angle") or "",
                      "first_seen": ((it.get("history") or {}).get("first_seen") or ""),
                      # the date the site ages this row by, and whether a page was read to get it
                      "published": it.get("published_at") or "",
                      "published_from": published_label(it)},
            "also": [plain_title(x) for x in row["also"]],
        }
    return out
# ==================== sections: summary, history, alerts, topics, quality ====================

def sec_summary(payload, rows, alerts, now):
    r = payload.get("run") or {}
    cov = payload.get("coverage") or {}
    est = payload.get("estate") or []
    items = [x["item"] for x in rows]
    est_live = sum(1 for x in est if x.get("live"))
    est_thr = sum(1 for x in est if not x.get("live") and x.get("http_status") == 429)
    home = sum(1 for x in items if x.get("target_blog") and not x.get("needs_new_site"))
    homeless = sum(1 for x in items if x.get("needs_new_site"))
    taken = (payload.get("consumption") or {}).get("taken_total")
    tr = r.get("translation") or {}
    top = items[:3]

    lines = []
    if top:
        bits = []
        for i, t in enumerate(top, 1):
            bits.append("%d. %s <b>%s</b> %s" % (i, pick_title(t), one(t.get("score")),
                                                 tag(t.get("field") or "—")))
        lines.append("<p><b>اللي طالع دلوقتي:</b> %s</p>" % " &nbsp;·&nbsp; ".join(bits))
    else:
        lines.append("<p>مفيش صفوف في آخر دورة.</p>")
    lines.append("<p><b>رايح فين:</b> %s موضوع ليه بيت على موقع من مواقعنا، و%s ليهمش. %s</p>" % (
        num(home), num(homeless),
        ("و%s موضوع اتأكدنا إنه اتنشر فعلًا على مدونة." % num(taken)) if taken is not None else ""))
    lines.append("<p><b>إيه اللي اتكسر:</b> %s مصدر من %s مش رادّ، %s طلب اترفض بـ 429، و%s موقع مش رادّ "
                 "(%s منهم مقيَّد مش ميت). الدورة خدت %s ثانية وقرأت %s مرشح.</p>" % (
                     num(cov.get("sources_failed")),
                     num((cov.get("sources_ok") or 0) + (cov.get("sources_failed") or 0)),
                     num(r.get("http_429")), num(len(est) - est_live - est_thr), num(est_thr),
                     num(round(r.get("duration_seconds") or 0)), num(r.get("candidates_seen"))))
    if tr.get("requested"):
        lines.append("<p><b>الترجمة:</b> %s طلب، %s اترجم، %s من الكاش. الصفوف اللي من غير عنوان عربي "
                     "ظاهرة في القائمة معلّمة «بلا ترجمة» — مش مدسوسة على إنها عربية.</p>" % (
                         num(tr.get("requested")), num(tr.get("translated")),
                         num(tr.get("from_cache"))))

    kpis = "".join([
        kpi(num(r.get("topics_measured")), "موضوع متقاس", "blue", "i-list"),
        kpi(num(r.get("candidates_seen")), "مرشح اتقرا", "", "i-grid"),
        kpi(num(r.get("raw_items")), "خبر خام", "", "i-server"),
        kpi('%s<span class="sub">/%s</span>' % (num(cov.get("sources_ok")),
                                                num((cov.get("sources_ok") or 0) + (cov.get("sources_failed") or 0))),
            "مصدر شغال", "ok", "i-server"),
        kpi(num(r.get("http_429")), "طلب مرفوض 429", "warn", "i-clock"),
        kpi('%s<span class="sub">/%s</span>' % (num(est_live), num(len(est))),
            "موقع شغال", "ok" if est_live == len(est) else "warn", "i-globe"),
        kpi(num(taken), "موضوع اتنشر", "ok", "i-check"),
        kpi('%s<span class="sub"> ث</span>' % num(round(r.get("duration_seconds") or 0)),
            "مدة الدورة", "", "i-clock"),
    ])
    return ('<section class="sec" id="s-summary" style="margin-top:14px">'
            '<div class="sechead"><h2><svg><use href="#i-grid"/></svg>الخلاصة في ٣ سطور</h2>'
            '<span class="src">من <a href="%s">latest.json</a></span></div>'
            '<div class="summary">%s</div><div class="kpis">%s</div></section>'
            % (FEED, "".join(lines), kpis))


def sec_history(history, now):
    runs = sorted((history or {}).get("runs") or [], key=lambda x: x.get("generated_at") or "")
    if not runs:
        return ('<section class="sec" id="s-history"><div class="sechead"><h2>'
                '<svg><use href="#i-chart"/></svg>التاريخ: كل دورة اتسجلت</h2></div>'
                '<p class="note">مفيش سجل دورات لسه.</p></section>')
    last = runs[-60:]
    max_i = max([x.get("items") or 0 for x in last] + [1])
    w, h, pad = 720, 110, 4
    pts = []
    for i, x in enumerate(last):
        px = pad + i * (w - 2 * pad) / float(max(1, len(last) - 1))
        py = h - 14 - (h - 28) * ((x.get("items") or 0) / float(max_i))
        pts.append((px, py))
    path = " ".join(("%s%.1f %.1f" % ("L" if i else "M", p[0], p[1])) for i, p in enumerate(pts))
    area = "%s L%.1f %d L%.1f %d Z" % (path, pts[-1][0], h - 12, pts[0][0], h - 12)
    by_day = {}
    for x in runs:
        k = (x.get("generated_at") or "")[:10]
        by_day[k] = by_day.get(k, 0) + 1
    days = sorted(by_day)[-10:]
    today = runs[-1]
    gap = ""
    if len(runs) >= 2:
        prev = parse_iso(runs[-2].get("generated_at"))
        cur = parse_iso(today.get("generated_at"))
        if prev and cur:
            hours = (cur - prev).total_seconds() / 3600.0
            if hours >= 6:
                gap = ('<span class="chip static" style="color:var(--warn)">فاصل قبل آخر دورة <b>%s</b> ساعة</span>'
                       % num(round(hours)))
    line = ('السجل فيه <b>%s</b> دورة من %s لِـ %s. آخر دورة: <b>%s</b> وفيها <b>%s</b> موضوع.' % (
        num(len(runs)), esc((runs[0].get("generated_at") or "")[:10]),
        esc((today.get("generated_at") or "")[:10]), fmt_dt(today.get("generated_at")),
        num(today.get("items"))))
    bars = ('<span class="chip static">أعلى عدد مواضيع في دورة <b>%d</b></span>'
            '<span class="chip static">آخر دورة <b>%s</b></span>%s%s' % (
                max_i, esc((today.get("generated_at") or "")[5:16].replace("T", " ") + " UTC"), gap,
                "".join('<span class="chip static">%s <b>%d</b> دورة</span>' % (esc(k[5:]), by_day[k])
                        for k in days)))
    return ('<section class="sec" id="s-history"><div class="sechead"><h2><svg><use href="#i-chart"/>'
            '</svg>التاريخ: كل دورة اتسجلت</h2><span class="src">من <a href="%s">history.json</a></span></div>'
            '<p class="lede">%s</p>'
            '<svg class="spark" viewBox="0 0 720 110" preserveAspectRatio="none" role="img" aria-label="عدد المواضيع في كل دورة">'
            '<defs><linearGradient id="g1" x1="0" y1="0" x2="0" y2="1">'
            '<stop offset="0" stop-color="#58a6ff" stop-opacity=".35"/>'
            '<stop offset="1" stop-color="#58a6ff" stop-opacity="0"/></linearGradient></defs>'
            '<path d="%s" fill="url(#g1)"/><path d="%s" fill="none" stroke="#58a6ff" stroke-width="1.8"/></svg>'
            '<div class="chips" style="margin-top:8px">%s</div></section>'
            % (HIST, line, area, path, bars))


def sec_alerts(alerts):
    levels = {"all": len(alerts), "warn": 0, "info": 0}
    for a in alerts:
        if a["level"] in levels:
            levels[a["level"]] += 1
    chips = "".join(
        '<span class="chip%s" data-lv="%s" role="button" tabindex="0">%s <b>%d</b></span>' % (
            " on" if k == "all" else "", k,
            {"all": "الكل", "warn": "تحذير", "info": "معلومة"}[k], levels[k])
        for k in ("all", "warn", "info"))
    body = []
    for a in alerts:
        ev = ""
        if a.get("evidence"):
            ev = '<span class="ev">الدليل: %s</span>' % esc(str(a["evidence"])[:220])
        body.append('<div class="alert %s" data-lv="%s">'
                    '<svg class="ic"><use href="#%s"/></svg><div><span>%s</span>%s'
                    '<span class="ev">نوع: %s</span></div></div>' % (
                        "warn" if a["level"] == "warn" else "info", a["level"],
                        "i-alert" if a["level"] == "warn" else "i-info",
                        esc(a["message"]), ev, esc(a["kind"])))
    if not body:
        body = ['<p class="note">مفيش تنبيهات في آخر دورة.</p>']
    return ('<section class="sec" id="s-alerts"><div class="sechead"><h2><svg><use href="#i-bell"/></svg>'
            'التنبيهات</h2><span class="src">من <a href="%s">latest.json → alerts</a></span></div>'
            '<div class="chips" id="alert-filters" style="margin-bottom:6px">%s</div>'
            '<div id="alerts">%s</div></section>' % (FEED, chips, "".join(body)))


def mini_bars(it):
    c = it.get("components") or {}
    out = []
    for k in COMP_ORDER:
        x = c.get(k) or {}
        v = x.get("score")
        try:
            width = max(0.0, min(100.0, float(v)))
        except (TypeError, ValueError):
            width = 0.0
        out.append('<i title="%s %s"><b style="width:%.0f%%"></b></i>' % (
            COMP_AR[k], "غير مقيس" if v is None else one(v), width))
    return '<div class="mini">%s</div>' % "".join(out)


def topic_row(row, dup_note):
    it = row["item"]
    tags = [tag(it.get("field") or "—", "b")]
    if it.get("target_blog"):
        tags.append(tag("→ " + str(it["target_blog"]), "own"))
    if it.get("needs_new_site"):
        tags.append(tag("بلا بيت", "new"))
    if it.get("taken"):
        t = it.get("taken") or {}
        tags.append(tag("مأخوذ · %s" % (t.get("blog") or ""), "bad"))
    if it.get("route_confidence"):
        tags.append(tag(str(it["route_confidence"])))
    if it.get("pattern") and it.get("pattern") != "unknown":
        tags.append(tag(str(it["pattern"])))
    dc = it.get("dupcheck") or {}
    if dc.get("verdict"):
        tags.append(tag("تكرار: " + str(dc["verdict"]), "own" if dc["verdict"] == "CLEAR" else "new"))
    if row["also"]:
        tags.append(tag("نفس الخبر من %d مصادر" % (len(row["also"]) + 1), "new"))
    for g in (it.get("geographies") or [])[:4]:        tags.append(tag(str(g)))
    for l in (it.get("languages") or [])[:3]:
        tags.append(tag(str(l)))
    slug = it.get("slug") or ("rank-%s" % it.get("rank"))
    title = pick_title(it)
    original = (it.get("title") or "").strip()
    ar = (it.get("title_ar") or "").strip()
    sub = ""
    if original and has_ar(ar) and original != ar:
        sub = '<div class="tar en" dir="ltr">%s</div>' % esc(original)
    fields = " ".join([str(it.get("field") or "")] + [str(f) for f in (it.get("fields") or [])])
    return ('<div class="item" data-slug="%s" data-f="%s" data-blog="%s" data-new="%d" data-taken="%d">'
            '<div class="row" role="button" tabindex="0" aria-expanded="false">'
            '<div class="rank">#%s</div><div class="score %s">%s</div>'
            '<div><div class="t">%s</div>%s<div class="meta">%s</div>%s</div></div>'
            '<div class="detail" data-slug="%s"><p class="note lazy">بيقرا التفاصيل…</p></div></div>'
            % (esc(slug), esc(fields), esc(str(it.get("target_blog") or "")),
               1 if it.get("needs_new_site") else 0, 1 if it.get("taken") else 0,
               esc(str(it.get("rank"))), score_cls(it.get("score")), one(it.get("score")),
               title, sub, "".join(tags), mini_bars(it), esc(slug)))


def sec_topics(payload, rows):
    items = [x["item"] for x in rows]
    cov = payload.get("coverage") or {}
    fields = sorted(((cov.get("fields") or {}).items()), key=lambda kv: -kv[1])
    chips = ('<span class="chip on" data-f="" role="button" tabindex="0">كل المجالات <b>%d</b></span>' % len(items)
             + "".join('<span class="chip" data-f="%s" role="button" tabindex="0">%s <b>%d</b></span>'
                       % (esc(f), esc(f), n) for f, n in fields))
    props = {}
    for it in items:
        b = it.get("target_blog")
        if b:
            props[b] = props.get(b, 0) + 1
    for r in ((payload.get("properties") or {}).get("rows") or []):
        if r.get("topic_count"):
            props[r.get("slug")] = max(props.get(r.get("slug"), 0), r["topic_count"])
    opts = "".join('<option value="%s">%s (%d)</option>' % (esc(p), esc(p), props[p])
                   for p in sorted(props, key=lambda k: -props[k]))
    body = "".join(topic_row(r, None) for r in rows)
    if not rows:
        body = '<p class="note">مفيش صفوف في آخر دورة.</p>'
    return ('<section class="sec" id="s-topics"><div class="sechead"><h2><svg><use href="#i-list"/></svg>'
            'المواضيع المرتّبة</h2><span class="src">من <a href="%s">latest.json → items</a></span></div>'
            '<div class="bar"><input type="search" id="q" placeholder="دوّر على موضوع… (عربي أو إنجليزي)" '
            'aria-label="بحث">'
            '<select id="prop" aria-label="كل المواقع"><option value="">كل المواقع</option>%s</select>'
            '<label class="tg"><input type="checkbox" id="f-new"> بلا بيت</label>'
            '<label class="tg"><input type="checkbox" id="f-taken"> مأخوذ</label></div>'
            '<div class="chips" id="fields">%s</div>'
            '<div class="note" id="count">%d من %d موضوع · افتح أي صف تشوف الدرجة من إيه</div>'
            '<div id="stage">%s</div></section>'
            % (FEED, opts, chips, len(rows), len(items), body))
# ==================== sections: quality review, routing, published ====================

def sec_quality(payload, rows, flagged, hidden_rows, gate_dropped):
    items = [x["item"] for x in rows]
    untranslated = [it for it in items if is_untranslated(it)]
    merged = sum(len(x["also"]) for x in rows)
    rules = {}
    for f in flagged:
        key = (f["hit"], f["item"].get("field") or "—")
        rules.setdefault(key, []).append(f)
    rule_rows = "".join(
        '<tr><td>«%s»</td><td>%s</td><td class="num">%d</td><td>%s</td></tr>' % (
            esc(w), esc(fld), len(v),
            esc("، ".join(str(x["item"].get("rank")) for x in v[:6])))
        for (w, fld), v in sorted(rules.items(), key=lambda kv: -len(kv[1])))
    row_rows = "".join(
        '<tr><td class="num">#%s</td><td>%s</td><td>%s</td><td>«%s»%s</td><td class="num">%s</td>'
        '<td>%s</td><td>%s</td></tr>' % (
            esc(str(f["item"].get("rank"))), pick_title(f["item"]), tag(str(f["item"].get("field") or "—")),
            esc(f["hit"]),
            (' <span class="ev">%s</span>' % esc(f["idiom"])) if f.get("idiom") else "",
            one(f["conf"]),
            esc("، ".join(f["alts"]) if f["alts"] else "—"), esc(f["why"]))
        for f in flagged)
    h = ['<section class="sec" id="s-quality"><div class="sechead"><h2>'
         '<svg><use href="#i-alert"/></svg>مراجعة التصنيف والترجمة</h2>'
         '<span class="src">من <a href="%s">latest.json → classification / title_gate</a></span></div>' % FEED,
         '<p class="lede">دي قراية الصفحة، مش تصحيح: التوجيه في الجداول فوق زي ما المحرك حسبه بالحرف. '
         'اللي هنا بيقولك أي صف شكله في المجال الغلط، وإيه الكلمة اللي حكمت عليه، عشان تتصلّح في القاعدة نفسها.</p>']
    h.append('<div class="chips" style="margin:6px 0 4px">'
             '<span class="chip static" style="color:var(--warn)">صفوف مشكوك في مجالها <b>%d</b></span>'
             '<span class="chip static">صفوف بلا ترجمة <b>%d</b></span>'
             '<span class="chip static">صفوف مدمجة (نفس الخبر) <b>%d</b></span>'
             '<span class="chip static">صفوف شالها فلتر العنوان واتخفت <b>%d</b></span></div>'
             % (len(flagged), len(untranslated), merged, hidden_rows))
    if rule_rows:
        h.append('<h3>القواعد اللي محتاجة تتصلّح في المحرك</h3>'
                 '<table class="q-rules"><tr><th>الكلمة</th><th>بتحوّل لـ</th><th>عدد الصفوف</th><th>الصفوف</th></tr>%s</table>' % rule_rows)
    if row_rows:
        h.append('<h3>الصفوف واحد واحد</h3>'
                 '<table class="q-rows"><tr><th>#</th><th>الموضوع</th><th>المجال الحالي</th><th>الكلمة اللي حكمت</th>'
                 '<th>الثقة</th><th>بدائل من المحرك</th><th>ليه مشكوك فيه</th></tr>%s</table>' % row_rows)
    if not flagged:
        h.append('<p class="note">مفيش صف في الدورة دي اتوقّع إن مجاله غلط بالقاعدة دي.</p>')
    if untranslated:
        h.append('<h3>صفوف بلا ترجمة</h3><p class="note">%d صف العنوان الأصلي بتاعهم مش عربي والترجمة مرجعتش. '
                 'ظاهرين في القائمة بالعنوان الأصلي معلّمين «بلا ترجمة»، مش مكتوبين كأنهم عربي.</p>' % len(untranslated))
    h.append('<p class="note">فلتر العنوان شال %s صف في الدورة دي. الصفوف دي مش ظاهرة في «مواضيع بلا بيت»، '
             'وكل صف ظاهر هناك ليه سبب مكتوب — مفيش خانة سبب فاضية.</p>' % num(gate_dropped))
    h.append('</section>')
    return "".join(h)


def sec_routing(payload, rows):
    ho = payload.get("handoff") or {}
    line = ho.get("publishing_line") or []
    if line:
        body = '<table><tr><th>#</th><th>الموضوع</th><th>المدونة</th><th>السبب</th></tr>'
        for r in line:
            body += ('<tr><td class="num">%s</td><td>%s%s</td><td>%s</td><td>%s</td></tr>' % (
                esc(str(r.get("rank") or "")),
                pick_title({"title_ar": r.get("title_ar"), "title": r.get("title")}),
                source_link(r),
                esc(str(r.get("target_blog") or r.get("property") or "—")),
                esc(str(r.get("niche_reason") or r.get("route_confidence") or ""))))
        body += "</table>"
    else:
        body = '<p class="note">مفيش صفوف في خط النشر.</p>'

    prows = ((payload.get("properties") or {}).get("rows") or [])
    with_t = sorted([r for r in prows if r.get("topic_count")], key=lambda r: -r["topic_count"])
    without = [r for r in prows if not r.get("topic_count")]
    ptable = ('<table><tr><th>الموقع</th><th>الموضوع</th><th>مواضيع</th><th>أعلى موضوع</th></tr>'
              + "".join('<tr><td>%s</td><td>%s</td><td class="num">%s</td><td>%s</td></tr>' % (
                  esc(r.get("slug") or ""), esc((r.get("subject") or "")[:70]),
                  esc(str(r.get("topic_count"))),
                  (esc(str((r["topics"][0].get("title_ar") or r["topics"][0].get("title") or ""))[:70])
                   + " (" + one(r["topics"][0].get("score")) + ")") if r.get("topics") else "—")
                  for r in (with_t + without)[:26])
              + '</table><p class="note">%d موقع من %d عليه مواضيع في آخر دورة. الفاضي مش عطل: '
                'معناه مفيش حاجة في الدورة دي طلعت من مجاله.</p>' % (len(with_t), len(prows)))

    rec = ho.get("reconciliation") or {}
    drop = ho.get("dropped") or []
    cnt = {}
    for x in drop:
        cnt[x.get("reason") or "—"] = cnt.get(x.get("reason") or "—", 0) + 1
    dcounts = ('<span class="chip static">مرتّب <b>%s</b></span>'
               '<span class="chip static" style="color:var(--acc)">في الطابور <b>%s</b></span>'
               '<span class="chip static" style="color:var(--dim)">مش في الطابور <b>%s</b></span>'
               % (num(rec.get("ranked")), num(rec.get("on_the_line")), num(len(drop))))
    dcounts += "".join('<span class="chip static">%s <b>%d</b></span>' % (
        esc(CONDITION_AR.get(k, k)), v) for k, v in sorted(cnt.items(), key=lambda kv: -kv[1]))
    dtable = ""
    if drop:
        dtable = ('<table><tr><th>#</th><th>الموضوع</th><th>المجال</th><th>الدرجة</th><th>السبب</th></tr>'
                  + "".join('<tr><td class="num">%s</td><td>%s%s</td><td>%s</td><td class="num">%s</td>'
                            '<td><span class="tag">%s</span>%s</td></tr>' % (
                                esc(str(x.get("rank") or "")),
                                pick_title({"title_ar": x.get("title_ar"), "title": x.get("title")}),
                                source_link(x),
                                esc(str(x.get("field") or "")), one(x.get("score")),
                                esc(CONDITION_AR.get(x.get("reason"), x.get("reason") or "—")),
                                ('<span class="ev en" dir="ltr">%s</span>' % esc(str(x.get("detail") or "")[:80])) if x.get("detail") else "")
                            for x in drop)
                  + '</table><p class="note">القاعدة: كل صف مرتّب موجود في قايمة واحدة بس — الطابور أو اللي هنا. '
                    'لو صف اختفى من الاتنين، ده باج مش اختيار.</p>')
    else:
        dtable = '<p class="note">كل الصفوف المرتّبة دخلت الطابور في الدورة دي.</p>'

    return ('<section class="sec" id="s-routing"><div class="sechead"><h2><svg><use href="#i-route"/></svg>'
            'إلى أين يذهب كل موضوع</h2><span class="src">من <a href="%s">latest.json → handoff</a></span></div>'
            '<div class="split"><div><h3>خط النشر: موضوع ← مدونة ← سبب التوجيه</h3>%s</div>'
            '<div><h3>المواقع وتوزيع المواضيع عليها</h3>%s</div></div>'
            '<h3>كل صف وين راح: الطابور ولا مسجّل بره</h3>'
            '<div class="chips" style="margin-bottom:8px">%s</div>%s</section>'
            % (FEED, body, ptable, dcounts, dtable))


def sec_published(payload):
    c = payload.get("consumption") or {}
    kpis = "".join([
        kpi(num(c.get("taken_total")), "موضوع اتأكد إنه اتنشر", "ok", "i-check"),
        kpi(num(c.get("matched_this_run")), "اتطابق في آخر دورة", "", "i-list"),
        kpi(num(c.get("posts_seen")), "بوست اتقرا", "", "i-server"),
        kpi(num(c.get("blogs_checked")) + ((' <span class="sub bad">(%s فشل)</span>' % num(c.get("blogs_failed")))
                                           if c.get("blogs_failed") else ""),
            "مدونة اتفحصت", "warn" if c.get("blogs_failed") else "ok", "i-globe"),
    ])
    rows = c.get("recent") or []
    if rows:
        show = rows[:40]
        table = ('<table><tr><th>الموضوع اللي بعتناه</th><th>المجال</th><th>المدونة</th>'
                 '<th>البوست المنشور</th><th>نُشر</th><th>اتطابق على</th></tr>'
                 + "".join('<tr><td>%s</td><td>%s</td><td>%s</td><td><a href="%s" target="_blank" rel="noopener">%s</a></td>'
                           '<td class="num">%s</td><td>%s</td></tr>' % (
                               esc(str(r.get("topic") or "")[:80]),
                               tag(str(r.get("field") or "—"), "own" if r.get("field_source") == "engine" else ""),
                               esc(str(r.get("blog") or "")), esc(str(r.get("url") or "")),
                               esc(str(r.get("post") or "")[:55]),
                               esc(str(r.get("published") or "")[:10]),
                               esc("، ".join(r.get("matched_on") or [])))
                           for r in show)
                 + '</table><p class="note">السجل بيحمل %s موضوع مأخوذ، والمعروض هنا أول %d. '
                   'اللي جنبه علامة خضرا مجال جاي من المحرك نفسه وقت التوجيه، والباقي اتصنّف وقت التسليم.</p>'
                 % (num(len(rows)), len(show)))
    else:
        table = '<p class="note">مفيش مطابقات في آخر دورة.</p>'
    return ('<section class="sec" id="s-published"><div class="sechead"><h2><svg><use href="#i-check"/></svg>'
            'اللي اتنشر فعلًا</h2><span class="src">من <a href="%s">latest.json → consumption</a></span></div>'
            '<div class="kpis" style="margin-bottom:10px">%s</div>%s</section>' % (FEED, kpis, table))


def sec_estate(payload):
    rows = payload.get("estate") or []

    def thr_of(r):
        return r.get("throttled") is True or r.get("http_status") == 429 or "429" in str(r.get("error") or "")
    live = sum(1 for r in rows if r.get("live"))
    thr = sum(1 for r in rows if thr_of(r))
    down = sum(1 for r in rows if not r.get("live") and not thr_of(r))
    chips = ('<span class="chip static" style="color:var(--acc)">شغال <b>%d</b></span>'
             '<span class="chip static" style="color:var(--warn)">ردّوا 429 <b>%d</b> (منهم %d حي)</span>'
             '<span class="chip static" style="color:var(--bad)">مش رادّ <b>%d</b></span>'
             '<span class="chip static">الإجمالي <b>%d</b></span>'
             % (live, thr, sum(1 for r in rows if r.get("live") and thr_of(r)), down, len(rows)))
    cards = []
    for r in rows:
        t = thr_of(r)
        cls = "thr" if t else ("" if r.get("live") else "bad")
        pill = ('<span class="pill ok">شغال · 429</span>' if r.get("live") and t else
                '<span class="pill ok">شغال</span>' if r.get("live") else
                '<span class="pill thr">مقيَّد 429</span>' if t else '<span class="pill bad">مش رادّ</span>')
        extra = ""
        if r.get("changed"):
            extra = '<span style="color:var(--warn)">%s</span>' % esc(str(r["changed"]))
        err = ""
        if r.get("error") and not t:
            err = '<div class="pd" style="color:var(--bad)">%s</div>' % esc(str(r["error"]))
        cards.append('<div class="prop %s"><div class="pn"><a href="%s" target="_blank" rel="noopener">%s</a>%s</div>'
                     '<div class="pd"><span>الصفحة: <b>%s</b></span>'
                     '<span>خريطة الموقع: <b>%s</b>%s</span>%s</div>%s</div>' % (
                         cls, esc(str(r.get("url") or "")), esc(str(r.get("property") or "")), pill,
                         esc(str(r.get("http_status") or "—")), esc(str(r.get("sitemap_status") or "—")),
                         (" ✓ " + num(r.get("sitemap_urls")) + " رابط") if r.get("sitemap_ok") else "",
                         extra, err))
    return ('<section class="sec" id="s-estate"><div class="sechead"><h2><svg><use href="#i-globe"/></svg>'
            'صحة المواقع</h2><span class="src">من <a href="%s">latest.json → estate</a></span></div>'
            '<div class="chips" style="margin-bottom:8px">%s</div>'
            '<div class="estate">%s</div></section>' % (FEED, chips, "".join(cards)))
# ==================== sections: sources, production, new sites, method ====================

def sec_sources(payload):
    fails = payload.get("failures") or []
    if fails:
        ftable = ('<table><tr><th>المصدر</th><th>الخطأ</th><th>اتجرّب</th></tr>'
                  + "".join('<tr><td><a href="%s" target="_blank" rel="noopener nofollow">%s</a></td>'
                            '<td>%s</td><td class="num">%s</td></tr>' % (
                                esc(str(f.get("endpoint") or "")), esc(str(f.get("name") or "")),
                                esc(str(f.get("error") or "")), esc(str(f.get("attempted_at") or "")[11:16] + " UTC"))
                            for f in fails)
                  + "</table>")
    else:
        ftable = '<p class="note">كل المصادر ردّت في آخر دورة.</p>'
    h429 = (payload.get("run") or {}).get("http_429_by_host") or {}
    keys = sorted(h429, key=lambda k: -h429[k])
    t429 = ('<table><tr><th>الموقع</th><th>مرات الرفض</th></tr>'
            + "".join('<tr><td class="en">%s</td><td class="num">%s</td></tr>' % (esc(k), num(h429[k])) for k in keys)
            + '</table><p class="note">429 معناها «ابطّأ» مش «مات». إحنا بنحسبها في الصحة، وبنفصلها عن الفشل الحقيقي.</p>'
            ) if keys else '<p class="note">مفيش رفض 429 في آخر دورة.</p>'
    src = payload.get("sources") or []
    chips = "".join('<span class="%s" title="%s">%s</span>' % (
        "" if s.get("status") == "ok" else "f",
        esc("%s · %s" % (s.get("name") or "", ("%s خبر" % s.get("items")) if s.get("status") == "ok" else (s.get("error") or "فشل"))),
        esc(str(s.get("name") or ""))) for s in src)
    return ('<section class="sec" id="s-sources"><div class="sechead"><h2><svg><use href="#i-server"/></svg>'
            'صحة المصادر</h2><span class="src">من <a href="%s">latest.json → sources / failures</a></span></div>'
            '<div class="split"><div><h3>اللي فشل في آخر دورة</h3>%s</div>'
            '<div><h3>الطلبات المرفوضة (429) بحسب الموقع</h3>%s</div></div>'
            '<h3>كل المصادر</h3><div class="srclist">%s</div></section>'
            % (FEED, ftable, t429, chips))


def sec_production(payload):
    p = payload.get("production") or {}
    slot = p.get("slot") or {}
    briefs = p.get("briefs") or []
    capped = p.get("capped_stories") or []
    tg = payload.get("title_gate") or {}
    td = payload.get("title_dedupe") or {}
    kpis = "".join([
        kpi(num(len(briefs)), "بريف جاهز", "ok" if briefs else "", "i-clap"),
        kpi(num(len(capped)), "موضوع مستني مكان", "warn" if capped else "", "i-list"),
        kpi(num(td.get("blocked")), "عنوان متكرر اتمنع", "", "i-bell"),
        kpi(num(tg.get("dropped")), "عنوان ناقص اتشال", "", "i-alert"),
    ])
    h = ['<section class="sec" id="s-production"><div class="sechead"><h2><svg><use href="#i-clap"/></svg>'
         'خط الإنتاج</h2><span class="src">من <a href="%s">latest.json → production</a></span></div>'
         '<div class="kpis">%s</div>' % (FEED, kpis)]
    if slot.get("topic"):
        h.append('<h3>الاختيار الآلي للدورة</h3><div class="prop"><div class="pn">%s'
                 '<span class="pill ok">%s</span></div><div class="pd">'
                 '<span>المدونة: <b>%s</b></span><span>اتشاف: %s</span><span>اتخطّى: %s</span>'
                 '<span>آخر ميعاد: %s</span></div></div>' % (
                     esc(str(slot["topic"])), one(slot.get("score")), esc(str(slot.get("blog") or "—")),
                     num(slot.get("considered")), num(slot.get("skipped")),
                     esc(str(slot.get("deadline") or "")[11:16] + " UTC")))
    if briefs:
        items = []
        for b in briefs:
            title = head_or_marked(b.get("topic_ar"), b.get("topic"))
            src = ""
            if b.get("source_url"):
                src = '<div class="pd"><a href="%s" target="_blank" rel="noopener nofollow">المصدر</a></div>' % esc(b["source_url"])
            items.append('<div class="prop" style="margin-bottom:8px"><div class="pn">%s'
                         '<span class="pill">%s</span></div><div class="pd">'
                         '<span>المدونة: <b>%s</b></span><span>المجال: %s</span><span>الدرجة: %s</span></div>'
                         '<div class="pd"><span>الزاوية: %s</span></div>%s</div>' % (
                             title, esc(str(b.get("format") or "")),
                             esc(str(b.get("blog") or b.get("paired_blog") or "—")),
                             esc(str(b.get("field") or "")), one(b.get("score")),
                             esc(str(b.get("angle_ar") or b.get("angle") or "")), src))
        h.append('<h3>البريفات</h3>' + "".join(items))
    if capped:
        h.append('<h3>مواضيع جاهزة ومدونتها وصلت سقفها</h3>'
                 '<table><tr><th>الموضوع</th><th>المجال</th><th>الموقع</th><th>الدرجة</th></tr>'
                 + "".join('<tr><td>%s</td><td>%s</td><td>%s</td><td class="num">%s</td></tr>' % (
                     head_or_marked(c.get("title_ar"), c.get("title")),
                     esc(str(c.get("field") or "")),
                     esc(str(c.get("home_blog") or c.get("route_to") or "—")), one(c.get("score")))
                     for c in capped[:10])
                 + '</table><p class="note">السقف مش رفض للموضوع: معناه المدونة استلمت نصيبها في الدورة دي، '
                   'والموضوع مستني دورة تانية أو موقع تاني.</p>')
    h.append("</section>")
    return "".join(h)


def sec_newsites(payload, rows, hidden, gate_dropped):
    ho = payload.get("handoff") or {}
    sl = payload.get("signal_layer") or {}
    npf = payload.get("new_property_filter") or {}
    h = ['<section class="sec" id="s-newsites"><div class="sechead"><h2><svg><use href="#i-plus"/></svg>'
         'مواضيع بلا بيت</h2><span class="src">من <a href="%s">latest.json → handoff.needs_new_property</a>'
         '</span></div>' % FEED]
    if sl.get("coverage"):
        h.append('<p class="note">%s</p>' % esc(str(sl["coverage"])))
    no_home = sl.get("topic_without_home") or []
    if no_home:
        h.append('<h3>موضوع حقيقي ومفيش موقع بيغطيه</h3>'
                 '<table><tr><th>الموضوع</th><th>المجال</th><th>السؤال اللي بيتفتح</th></tr>'
                 + "".join('<tr><td>%s</td><td>%s</td><td>%s</td></tr>' % (
                     head_or_marked(r.get("title_ar"), r.get("title")),
                     esc(str(r.get("field") or "")), esc(str(r.get("question") or "")))
                     for r in no_home) + '</table>')
    if rows:
        body = ('<table><tr><th>#</th><th>الموضوع</th><th>المجال</th><th>الدرجة</th><th>السبب</th></tr>')
        for r in rows[:14]:
            why, extra = reason_ar(r)
            body += ('<tr><td class="num">%s</td><td>%s</td><td>%s</td><td class="num">%s</td>'
                     '<td>%s%s</td></tr>' % (
                         esc(str(r.get("rank") or "")),
                         head_or_marked(r.get("title_ar"), r.get("title")),
                         esc(str(r.get("field") or "—")), one(r.get("score")),
                         esc(why), extra))
        body += "</table>"
        h.append('<h3>مرشحين لموقع جديد (من نفس الدورة)</h3>' + body)
    else:
        h.append('<p class="note">مفيش مواضيع بلا بيت في آخر دورة.</p>')
    note = ('فلتر الموقع الجديد بيشيل الخبر اليومي: %s موضوع في آخر دورة اتشال من اقتراح موقع جديد لأنه '
            'خبر يوم واحد مش موضوع يتكتب عنه باستمرار.' % num(npf.get("count")))
    if hidden:
        note += (' و%s صف شالهم فلتر العنوان مش ظاهرين هنا خالص.' % num(hidden))
    h.append('<p class="note">%s</p></section>' % note)
    return "".join(h)


def sec_method(payload):
    cfg = payload.get("config") or {}
    w = cfg.get("weights") or {}
    rows = "".join('<tr><td>%s</td><td class="num">%s</td></tr>' % (COMP_AR[k], w[k])
                   for k in COMP_ORDER if w.get(k) is not None)
    r = payload.get("run") or {}
    tr = r.get("translation") or {}
    sm = r.get("story_merge") or {}
    rows2 = [
        ("الدورة السابقة", esc(str(r.get("previous_run") or "—"))),
        ("مدة الدورة", num(round(r.get("duration_seconds") or 0)) + " ث"),
        ("مرشحين اتقروا", num(r.get("candidates_seen"))),
        ("خبر خام", num(r.get("raw_items"))),
        ("مواضيع بعد الدمج", num(r.get("topics_measured"))),
    ]
    if sm:
        rows2.append(("دمج نفس الخبر بين اللغات",
                      "%s مجموعة (%s → %s)" % (num(sm.get("groups_merged")), num(sm.get("rows_before")),
                                                num(sm.get("rows_after")))))
    if tr:
        rows2.append(("ترجمة", "%s من %s (%s من الكاش)" % (num(tr.get("translated")), num(tr.get("requested")),
                                                          num(tr.get("from_cache")))))
    rows2.append(("طلبات 429", num(r.get("http_429"))))
    detail = "".join('<tr><td>%s</td><td class="num">%s</td></tr>' % (esc(a), b) for a, b in rows2)
    return ('<section class="sec" id="s-method"><div class="sechead"><h2><svg><use href="#i-book"/></svg>'
            'إزاي تُقرأ الأرقام</h2><span class="src">من <a href="%s">latest.json → config</a></span></div>'
            '<div class="split"><div><h3>الأوزان</h3><table><tr><th>المكوّن</th><th>الوزن</th></tr>%s</table>'
            '<p class="note">%s</p></div><div><h3>آخر دورة بالتفصيل</h3>'
            '<table><tr><th>البند</th><th>القيمة</th></tr>%s</table>'
            '<p class="note">كل رقم في الصفحة دي بيجي من ملف التشغيل مباشرة، وبجانب كل موضوع في التفاصيل '
            'فيه جدول «مصادر الأرقام» بنهاية كل مكوّن ووقت قراءته.</p></div></div></section>'
            % (FEED, rows, esc(str(cfg.get("formula") or "")), detail))
# ==================== assembly ====================

PLACEHOLDERS = ["SUMMARY", "HISTORY", "ALERTS", "TOPICS", "QUALITY", "ROUTING", "PUBLISHED",
                "ESTATE", "SOURCES", "PRODUCTION", "NEWSITES", "METHOD"]

# Rendered into the document: the operator reads these before scrolling. Everything else is a
# fragment fetched when its section comes near the viewport, so the first document stays small.
INLINE = ["SUMMARY", "HISTORY", "ALERTS", "TOPICS"]
LAZY = ["QUALITY", "ROUTING", "PUBLISHED", "ESTATE", "SOURCES", "PRODUCTION", "NEWSITES", "METHOD"]
SECTION_ID = {"QUALITY": "s-quality", "ROUTING": "s-routing", "PUBLISHED": "s-published",
              "ESTATE": "s-estate", "SOURCES": "s-sources", "PRODUCTION": "s-production",
              "NEWSITES": "s-newsites", "METHOD": "s-method"}


def placeholder_html(key, section_html):
    """A section that is already rendered, waiting to be fetched: keeps its id and its title."""
    m = re.search(r'<div class="sechead">.*?</div>', section_html, re.S)
    head = m.group(0) if m else ""
    return ('<section class="sec lazy-sec" id="%s" data-src="%s">%s'
            '<p class="note">القسم ده بيتحمّل لما تقرب منه — الصفحة بتفتح من غير ما تستناه.</p></section>'
            % (SECTION_ID[key], "data/trends/sections/%s.html" % key.lower(), head))


def render_page(payload, history, template):
    now = datetime.now(timezone.utc)
    rows = story_groups(payload.get("items") or [])
    flagged = classification_review([r["item"] for r in rows])
    needs, hidden, gate_dropped = needs_new_rows(payload)
    alerts = alerts_view(payload)

    sections = {
        "SUMMARY": sec_summary(payload, rows, alerts, now),
        "HISTORY": sec_history(history, now),
        "ALERTS": sec_alerts(alerts),
        "TOPICS": sec_topics(payload, rows),
        "QUALITY": sec_quality(payload, rows, flagged, hidden, gate_dropped),
        "ROUTING": sec_routing(payload, rows),
        "PUBLISHED": sec_published(payload),
        "ESTATE": sec_estate(payload),
        "SOURCES": sec_sources(payload),
        "PRODUCTION": sec_production(payload),
        "NEWSITES": sec_newsites(payload, needs, hidden, gate_dropped),
        "METHOD": sec_method(payload),
    }
    html = template
    fragments = {}
    for key in PLACEHOLDERS:
        ph = "<!--TE:%s-->" % key
        if ph not in html:
            raise RuntimeError("template has no placeholder for %s" % key)
        if key in LAZY:
            fragments[key.lower()] = sections[key]
            html = html.replace(ph, placeholder_html(key, sections[key]))
        else:
            html = html.replace(ph, sections[key])

    gen = payload.get("generated_at") or ""
    # the page carries the run it was built from; the header chip and the stale banner read it.
    # A thin run also carries what the page is really showing (data-shown) and why it is thin.
    _inc = payload.get("incomplete") or None
    _extra = ""
    if _inc:
        _extra = (' data-incomplete="1" data-thin-reason="%s" data-shown="%s"'
                  % (esc(_inc.get("reason") or ""), esc(payload.get("shown_generated_at") or "")))
    html = re.sub(r'<main class="wrap" id="page"[^>]*>',
                  '<main class="wrap" id="page" data-built="1" data-gen="%s"%s data-detail="%s">'
                  % (esc(gen), _extra, DETAIL_PATH),
                  html, count=1)
    html = html.replace('<span class="chip static" id="age" data-gen="%s">—</span>' % esc(gen),
                        '<span class="chip static" id="age" data-gen="%s">عمر الأرقام %s</span>'
                        % (esc(gen), esc(ago(gen, now))), 1)
    html = html.replace('<span class="chip static" id="age" data-gen="">—</span>',
                        '<span class="chip static" id="age" data-gen="%s">عمر الأرقام %s</span>'
                        % (esc(gen), esc(ago(gen, now))), 1)
    html = html.replace('<span class="chip static" id="gen">—</span>',
                        '<span class="chip static" id="gen">دورة %s</span>' % esc(fmt_dt(gen)), 1)
    html = html.replace('<b id="n-alerts"></b>', '<b id="n-alerts">%d</b>' % len(alerts), 1)
    html = html.replace('<b id="n-topics"></b>', '<b id="n-topics">%d</b>' % len(rows), 1)
    html = html.replace('<div id="notice" class="note"></div>',
                        '<div id="notice" class="note">متولدة من دورة <b>%s</b> — الصفحة كلها HTML '
                        'جاهز: مفيش ملف تشغيل بيتقري في المتصفح، والتفاصيل بتتحمّل لما تفتح صف.</div>'
                        % esc(fmt_dt(gen)), 1)
    return html, fragments


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (IOError, OSError, ValueError):
        return default


def load_remote(url):
    # 28 Dec: the feed is served through a CDN with max-age=600, so a build that runs inside that
    # window can read the previous cycle and write a byte-identical page (measured: run 52206656514
    # read generated_at 00:16:32Z at 02:03Z while the page already showed 00:16:32Z, so the commit
    # step printed "no change" and the page looked stuck). A per-call cache key means a build never
    # reads a copy older than the deployment it asks for. It cannot make a stalled feed fresher.
    import urllib.request
    import time
    sep = "&" if "?" in url else "?"
    req = urllib.request.Request(
        url + "%scb=%d" % (sep, int(time.time() * 1000)),
        headers={"User-Agent": "trend-engine-build/1.0",
                 "Cache-Control": "no-cache", "Pragma": "no-cache"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))


def history_from_snapshots(folder):
    """Rebuild a run history from the per-run snapshots when history.json is not at hand."""
    import glob
    runs = []
    for path in sorted(glob.glob(os.path.join(folder, "*.json"))):
        snap = load_json(path)
        if not isinstance(snap, dict) or not snap.get("generated_at"):
            continue
        top = []
        for it in (snap.get("items") or [])[:5]:
            top.append({"title": it.get("title_ar") or it.get("title"), "score": it.get("score")})
        runs.append({"generated_at": snap["generated_at"], "items": len(snap.get("items") or []),
                     "snapshot": os.path.basename(path), "top": top})
    return {"runs": runs}


# 28 Dec, main: a thin cycle must not read as a quiet day. If a run comes back with more than
# twenty sources failed or fewer than ten items, the page keeps the last healthy snapshot and says
# so at the top. The thin run's own numbers never become the snapshot.
THIN_MAX_FAILED = 20
THIN_MIN_ITEMS = 10


def feed_is_thin(payload):
    fh = payload.get("feed_health") or {}
    failed = int(fh.get("sources_failed") or 0)
    items = len(payload.get("items") or [])
    return (failed > THIN_MAX_FAILED or items < THIN_MIN_ITEMS), failed, items


def last_good_path(root):
    return os.path.join(root or ".", "data", "last-good.json")


def apply_thin_guard(payload, root):
    """Keep the last healthy snapshot on a thin run, and mark the page incomplete.

    On a healthy run it saves the snapshot and returns the payload unchanged. On a thin run it
    swaps in the snapshot's items and sets `incomplete`, but keeps the thin run's own
    `generated_at` as the page stamp: the workflow refuses a build whose stamp is older than the
    page already served, and a snapshot is always older. The snapshot's own time travels as
    `shown_generated_at`, which the page's banner and age chip read.
    """
    thin, failed, items = feed_is_thin(payload)
    path = last_good_path(root)
    if not thin:
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"generated_at": payload.get("generated_at"),
                           "feed_health": payload.get("feed_health") or {},
                           "items": payload.get("items") or []}, f, ensure_ascii=False)
        except Exception as e:  # noqa: BLE001 - the page still renders without a snapshot
            print("warn: could not save the last healthy snapshot (%s)" % e)
        return payload

    snap = None
    if os.path.exists(path):
        try:
            snap = load_json(path)
        except Exception as e:  # noqa: BLE001
            print("warn: last healthy snapshot unreadable (%s)" % e)
    out = dict(payload)
    out["incomplete"] = {
        "sources_failed": failed,
        "items": items,
        "reason": "مصادر الأخبار ما ردّتش" if failed > THIN_MAX_FAILED else "أخبار اليوم أقل من المعتاد",
    }
    if isinstance(snap, dict) and snap.get("items"):
        out["shown_generated_at"] = snap.get("generated_at")
        out["items"] = snap.get("items")
    return out


def build(latest=None, history=None, template_path=None, out=None, detail_out=None,
          feed_url=None, history_url=None, root=None, payload=None, hist=None):
    root = root or os.getcwd()
    if payload is None:
        if latest and os.path.exists(latest):
            payload = load_json(latest)
        elif feed_url:
            payload = load_remote(feed_url)
        else:
            raise RuntimeError("no payload: pass --latest or --feed-url")
    if payload is None:
        raise RuntimeError("payload could not be read")

    # 2026-12-25: the feed became thin. The hub serves latest.json with a reduced payload and keeps
    # the rest - the full handoff, dupcheck, sources, estate, coverage, consumption and the untrimmed
    # rows - in latest-full.json, because the site line wanted a small file. This page reads the
    # payload for all of those, so on the thin file every section below the topics loses its
    # substance: the publishing line renders "no rows" and the detail panels lose their evidence.
    #
    # The full payload is the one this page was always built from, so it is preferred whenever it can
    # be read, and the URL given to the build is only the fallback. The first version of this looked
    # for a missing "properties" block, and the thin feed grew one the next day - a slim table with no
    # topics in it - so the swap stopped happening and the page quietly went back to rendering from
    # thin data while its stamp stayed correct. A condition on the shape of a payload another agent
    # owns will rot; preferring the full file and falling back does not.
    if feed_url:
        full_url = feed_url.replace("latest.json", "latest-full.json")
        if full_url != feed_url:
            try:
                full = load_remote(full_url)
            except Exception as e:  # noqa: BLE001 - a thin page is better than no page
                print("warn: full payload unreadable (%s); rendering from the feed given" % e)
                full = None
            if isinstance(full, dict) and full.get("items"):
                payload = full

    payload = apply_thin_guard(payload, root)

    if hist is None:
        hist = history
        if isinstance(hist, str) and os.path.exists(hist):
            hist = load_json(hist)
        if not isinstance(hist, dict):
            snap = os.path.join(root, "data", "history")
            hist = history_from_snapshots(snap) if os.path.isdir(snap) else {"runs": []}
        if history_url and not (hist or {}).get("runs"):
            try:
                hist = load_remote(history_url)
            except Exception:  # noqa: BLE001 - the page still renders without the sparkline
                hist = {"runs": []}

    template_path = template_path or os.path.join(root, "templates", "dashboard.html")
    with open(template_path, encoding="utf-8") as f:
        template = f.read()
    if "<!--TE:TOPICS-->" not in template:
        raise RuntimeError("%s is not the dashboard template (its TE:TOPICS placeholder is missing)"
                           % template_path)

    html, fragments = render_page(payload, hist, template)
    out = out or os.path.join(root, "docs", "index.html")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        f.write(html)

    rows = story_groups(payload.get("items") or [])
    detail_out = detail_out or os.path.join(root, "docs", "data", "trends", "topics-detail.json")
    os.makedirs(os.path.dirname(detail_out), exist_ok=True)
    with open(detail_out, "w", encoding="utf-8") as f:
        json.dump(detail_payload(rows), f, ensure_ascii=False, separators=(",", ":"))

    sec_dir = os.path.join(os.path.dirname(out), "data", "trends", "sections")
    os.makedirs(sec_dir, exist_ok=True)
    for name, chunk in fragments.items():
        with open(os.path.join(sec_dir, name + ".html"), "w", encoding="utf-8") as f:
            f.write(chunk)
    return out, detail_out


def render_dashboard(payload=None, history=None, root=None):
    """Drop-in for trends.render_dashboard(): returns the built page instead of the raw template.

    It also writes the page's side files next to docs/index.html (the section fragments and the
    per-topic detail file). Those are part of the page now, not extras: a page without them shows
    its top sections and nothing below.
    """
    root = root or os.path.dirname(os.path.abspath(__file__))
    if payload is None:
        payload = load_json(os.path.join(root, "data", "latest.json"))
    if payload is None:
        raise RuntimeError("build_dashboard.render_dashboard got no payload")
    if history is None:
        history = load_json(os.path.join(root, "data", "trends", "history.json"))
    with open(os.path.join(root, "templates", "dashboard.html"), encoding="utf-8") as f:
        template = f.read()
    html, fragments = render_page(payload, history or {"runs": []}, template)
    docs = os.path.join(root, "docs")
    sec_dir = os.path.join(docs, "data", "trends", "sections")
    os.makedirs(sec_dir, exist_ok=True)
    for name, chunk in fragments.items():
        with open(os.path.join(sec_dir, name + ".html"), "w", encoding="utf-8") as f:
            f.write(chunk)
    detail_dir = os.path.join(docs, "data", "trends")
    with open(os.path.join(detail_dir, "topics-detail.json"), "w", encoding="utf-8") as f:
        json.dump(detail_payload(story_groups(payload.get("items") or [])), f,
                  ensure_ascii=False, separators=(",", ":"))
    return html


def main(argv=None):
    ap = argparse.ArgumentParser(description="Prerender the Trend Engine dashboard.")
    ap.add_argument("--latest", default=os.path.join("data", "latest.json"))
    ap.add_argument("--history", default=os.path.join("data", "trends", "history.json"))
    ap.add_argument("--template", default=os.path.join("templates", "dashboard.html"))
    ap.add_argument("--out", default=os.path.join("docs", "index.html"))
    ap.add_argument("--detail", default=os.path.join("docs", "data", "trends", "topics-detail.json"))
    ap.add_argument("--feed-url", default=None, help="read the run payload from the live feed")
    ap.add_argument("--history-url", default=None, help="read the run history from the live feed")
    args = ap.parse_args(argv)

    out, detail = build(latest=args.latest, history=args.history, template_path=args.template,
                        out=args.out, detail_out=args.detail,
                        feed_url=args.feed_url, history_url=args.history_url)
    print("wrote %s (%d bytes)" % (out, os.path.getsize(out)))
    print("wrote %s (%d bytes)" % (detail, os.path.getsize(detail)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
