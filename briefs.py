"""Production briefs: what video is needed, in which language, on which platform/channel.

One brief per top trend. Every brief says where its channel comes from: an entry in
data/channels.json, or a PROPOSED new channel with the evidence for it. Proposals are never
created by the engine; they are listed in payload["production"]["channel_proposals"] for a human.
Format, duration and language come from rules written below, stated in each brief's `basis`.
"""
import json
import os

LONG_FIELDS = {"science", "history", "nature", "technology", "health", "finance", "economy", "ai"}
NAMES = {"science": "science explainer", "history": "history explainer", "nature": "nature explainer",
         "technology": "tech explainer", "health": "health explainer", "finance": "finance explainer"}


def load_channels(path):
    try:
        return json.load(open(path)).get("channels") or []
    except Exception:  # noqa: BLE001
        return []


def _fit(field, platform_pref, chans):
    for c in chans:
        if c.get("platform") == platform_pref and (field in (c.get("fields") or []) or "*" in (c.get("fields") or [])):
            return c
    return None


def brief(it, chans):
    field = it.get("field") or "general"
    langs = it.get("languages") or []
    long_form = field in LONG_FIELDS and (it.get("score") or 0) >= 40
    fmt = ({"type": "long explainer + 2 shorts", "duration": "8-10 min long, 45-60 s shorts"}
           if long_form else {"type": "short", "duration": "45-60 s vertical"})
    platform = "youtube" if long_form else "tiktok"
    ch = _fit(field, platform, chans)
    b = {"topic": it.get("title"), "topic_ar": it.get("title_ar"), "field": field, "score": it.get("score"),
         "rank": it.get("rank"), "format": fmt["type"], "duration": fmt["duration"],
         "language": "ar", "angle": it.get("unused_angle") or it.get("angle"), "angle_ar": it.get("angle_ar"),
         "source_languages": langs, "paired_blog": it.get("target_blog"),
         "basis": "format: field %s and score %s %s 40 -> %s; language: Arabic because the operator's channels are Arabic and the row has title_ar; "
                  "source languages seen: %s" % (field, it.get("score"), ">=" if long_form else "<",
                                                  fmt["type"], ",".join(langs) or "none")}
    if ch:
        b["channel"] = {"status": "existing", "id": ch["id"], "platform": ch["platform"], "name": ch.get("name"),
                        "channel_status": ch.get("status"), "handle": ch.get("handle"), "channel_language": ch.get("language"), "subs": ch.get("subs"), "source": ch.get("source")}
    else:
        b["channel"] = {"status": "proposed_new", "platform": platform, "language": "ar",
                        "name_hint": "%s (Arabic)" % NAMES.get(field, field + " channel"),
                        "reason": "no registered %s channel lists field '%s'" % (platform, field)}
    return b


import re
import unicodedata

_STOP = set("ذكاء اصطناعي أداة تطور تقارير مخاوف عالمية الذكاء الاصطناعي الاصطناعى الذكاء_الاصطناعي مصر المصرية المصري رئيس الوزراء الحكومة اليوم بعد خلال تحت أمام التعليم الجامعة الجامعات with from this that have will after about their they been were into over than more your what when who how why the and for are but not has had new says said first now news video watch live".split())


def _toks(t):
    t = unicodedata.normalize("NFKD", str(t or "").lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return {w for w in re.findall(r"[a-z0-9\u0600-\u06ff]{4,}", t) if w not in _STOP}


def same_story(a, b, df=None):
    """Two rows are one story when their titles share two distinctive words, in any language."""
    ta = _toks(a.get("title")) | _toks(a.get("title_ar"))
    tb = _toks(b.get("title")) | _toks(b.get("title_ar"))
    shared = ta & tb
    if df is not None:
        shared = {w for w in shared if df.get(w, 0) <= 6}
    return len(shared) >= 2


def cluster(rows):
    df = {}
    for r in rows:
        for w in _toks(r.get("title")) | _toks(r.get("title_ar")):
            df[w] = df.get(w, 0) + 1
    out = []
    for r in rows:
        for g in out:
            if same_story(r, g[0], df):
                g.append(r)
                break
        else:
            out.append([r])
    return out


def build(payload, path):
    chans = load_channels(path)
    ho = payload.get("handoff") or {}
    rows = list(ho.get("publishing_line") or [])
    rows.sort(key=lambda r: -(r.get("score") or 0))
    seen = {r.get("title") for r in rows}
    for it in payload.get("items") or []:
        # A topic the duplicate guard marked taken stays off the production line as well. The
        # publishing line filters those rows, but this loop re-adds anything from items that is not
        # already on that line, which put a blocked topic back on the line one function later.
        if it.get("taken"):
            continue
        if it.get("title") not in seen and len(rows) < 40:
            rows.append(it); seen.add(it.get("title"))
    rows.sort(key=lambda r: -(r.get("score") or 0))
    groups = cluster(rows)[:12]
    briefs = []
    for g in groups:
        b = brief(g[0], chans)
        b["cluster_size"] = len(g)
        b["cluster_titles"] = [m.get("title") for m in g]
        b["cluster_rule"] = "rows sharing two distinctive title words (any language) are one story; the highest-scored row leads"
        briefs.append(b)
    props = {}
    for b in briefs:
        c = b["channel"]
        if c["status"] == "proposed_new":
            k = (c["platform"], c["name_hint"])
            p = props.setdefault(k, {"platform": c["platform"], "language": "ar", "name_hint": c["name_hint"],
                                     "reason": c["reason"], "topics": [], "scores": []})
            p["topics"].append(b["topic"]); p["scores"].append(b["score"])
    proposals = []
    for p in props.values():
        p["topic_count"] = len(p["topics"])
        p["best_score"] = max(s for s in p["scores"] if s is not None) if any(s is not None for s in p["scores"]) else None
        p["status"] = "PROPOSAL for the operator; the engine does not create channels"
        proposals.append(p)
    proposals.sort(key=lambda p: -(p["topic_count"]))
    payload["production"] = {"generated_at": payload.get("generated_at"), "channel_registry": "data/channels.json",
                             "briefs": briefs, "channel_proposals": proposals,
                             "note": "Rules are fixed thresholds written in briefs.py, not learned. Registry entries without a handle are unverified."}
    try:
        import plans as _plans
        pl = _plans.build(payload, briefs, proposals)
        payload["production"].update(pl)
        payload["production"]["summary"] = _plans.summary(payload, briefs, pl)
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_plans", "error": str(exc)})
    try:
        import benchmarks as _bm
        flds = []
        for b in briefs:
            if b["field"] not in flds and b["field"] in _bm.CANDIDATES:
                flds.append(b["field"])
        if any(b["source_languages"] and "ar" in b["source_languages"] for b in briefs):
            flds.append("news_ar")
        bm = _bm.build(flds)
        payload["production"]["benchmarks"] = bm
        for b in briefs:
            e = bm.get(b["field"]) or {}
            b["benchmark_sites"] = (e.get("sites") or [])[:3]
        for pl in (payload["production"].get("plans") or [])[:1]:
            for a in pl.get("next_24h") or []:
                e = bm.get(a.get("field") or "") or {}
            for a, b in zip(pl.get("next_24h") or [], briefs):
                a["benchmark_sites"] = b.get("benchmark_sites")
        for f, e in bm.items():
            if e["failed"]:
                payload.setdefault("failures", []).append({"source": "benchmark:" + f, "error": "%d of %d domains not ranked: %s" % (len(e["failed"]), len(e["failed"]) + len(e["sites"]), ", ".join(x["domain"] for x in e["failed"]))})
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_benchmarks", "error": str(exc)})
    try:
        import newsites as _ns
        ns = _ns.find(payload, cluster)
        payload["production"]["new_sites"] = ns
        _ns.apply(payload, ns)
    except Exception as exc:  # noqa: BLE001
        payload.setdefault("failures", []).append({"source": "production_new_sites", "error": str(exc)})
    ho["production_line"] = briefs
    payload["handoff"] = ho
    return payload
