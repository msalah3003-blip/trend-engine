"""When does a strong cluster have no home? The engine's own flag never fired: its lexicon always
finds some blog. This pass looks at what the niche pass could not place.

A site is PROPOSED for a field when either holds in this run:
  A. no_home    a ranked story has no niche at all (the engine's own "needs a new property").
  B. overflow   at least MIN_CLUSTERS distinct stories of one field, each scoring at least
                MIN_SCORE, were routed to a blog that is already at its per-run cap
                (niches.capped_topics). They have a home in theory and no room in practice.
The proposal carries a name hint, the field, the reason in numbers, shared sub-niche words, and the
stories behind it. If neither holds, the feed says so, with the counts it checked. Nothing here
creates a site: it is a proposal for the operator.
"""
import re
import unicodedata

MIN_SCORE = 38.0
MIN_CLUSTERS = 3
STOP = set("ذكاء اصطناعي الاصطناعي الذكاء أداة جديد جديدة بعد قبل حول مع على في من إلى عن هذا هذه التي الذي "
           "with from this that have will after about their they been into over than more your what when".split())


# Sub-niche decisions made by the operator. The engine proposes the field and the evidence; the
# name of the site and what it covers are his. Source: his message relayed 2026-12-08 12:09 Cairo.
DECIDED = {"ai": {"name_hint": "الذكاء الاصطناعي والصحة (AI and health explainers)",
                  "decided_by": "operator, relayed by main 2026-12-08 12:09 Cairo",
                  "scope_words": ["طب", "الطب", "قلب", "القلبية", "تشخيص", "تشخص", "أمراض", "الأمراض", "سرطان", "صحة", "الصحة",
                                  "طبيب", "الأطباء", "مرض", "diagnos", "health", "heart", "cancer", "medical", "disease"]}}


def _tokens(t):
    t = unicodedata.normalize("NFKD", str(t or "").lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return [w for w in re.findall(r"[a-z0-9\u0600-\u06ff]{4,}", t) if w not in STOP]


def find(payload, cluster):
    niches = payload.get("niches") or {}
    capped = [t for t in (niches.get("capped_topics") or []) if (t.get("score") or 0) >= MIN_SCORE]
    cap = niches.get("cap_per_blog")
    by_field = {}
    for t in capped:
        by_field.setdefault(t.get("field") or "general", []).append(t)
    proposals = []
    for f, rows in by_field.items():
        groups = cluster(sorted(rows, key=lambda r: -(r.get("score") or 0)))
        if len(groups) < MIN_CLUSTERS:
            continue
        freq = {}
        for g in groups:
            for w in set(_tokens(g[0].get("title"))):
                freq[w] = freq.get(w, 0) + 1
        terms = [w for w, n in sorted(freq.items(), key=lambda x: -x[1]) if n >= 2][:4]
        blogs = sorted({r.get("target_blog") for r in rows if r.get("target_blog")})
        dec = DECIDED.get(f)
        items = [{"title": g[0].get("title"), "score": g[0].get("score"), "cluster_size": len(g),
                  "source_url": g[0].get("source_url"), "source_url_kind": g[0].get("source_url_kind")}
                 for g in groups[:8]]
        if dec:
            for it in items:
                t = str(it["title"]).lower()
                it["in_decided_subniche"] = any(w in t for w in dec["scope_words"])
        proposals.append({
            "condition": "overflow", "field": f, "language": "ar",
            "name_hint": dec["name_hint"] if dec else "%s (Arabic), second site" % f,
            "name_decided_by": dec["decided_by"] if dec else None,
            "niche_reason": "%d distinct stories in %s scored %.1f or more and %s is at its cap of %s per run, so they have no room"
                            % (len(groups), f, MIN_SCORE, ", ".join(blogs) or "their blog", cap),
            "shared_terms": terms,
            "best_score": max(g[0].get("score") or 0 for g in groups),
            "items": items,
            "status": "PROPOSAL for the operator; the engine creates no site"})
    nohome = [i for i in (payload.get("items") or []) if not i.get("niche") and (i.get("score") or 0) >= MIN_SCORE]
    # A site is proposed only for a topic that can be explained continuously. The test lives on the
    # item (trends.standing_subject) so the handoff lists and this one cannot drift apart.
    bulletins = [i for i in nohome if not (i.get("standing") or {}).get("ok", True)]
    nohome = [i for i in nohome if (i.get("standing") or {}).get("ok", True)]
    nh = {}
    for i in nohome:
        nh.setdefault(i.get("field") or "general", []).append(i)
    for f, rows in nh.items():
        reason = rows[0].get("niche_reason") or "no blog in the index matched this story"
        proposals.append({"condition": "no_home", "field": f, "language": "ar",
                          "name_hint": ("education and campus news (Arabic)" if f == "education" else "%s (Arabic)" % f),
                          "niche_reason": "%d stories scoring %.1f or more have no home: %s" % (len(rows), MIN_SCORE, reason),
                          "items": [{"title": i.get("title"), "score": i.get("score"), "cluster_size": 1,
                                     "source_url": i.get("source_url"),
                                     "source_url_kind": i.get("source_url_kind")} for i in rows[:8]],
                          "best_score": max(i.get("score") or 0 for i in rows),
                          "status": "PROPOSAL for the operator; the engine creates no site"})
    checked = {"capped_topics_at_or_above_%s" % MIN_SCORE: len(capped), "fields_with_capped_topics": {f: len(r) for f, r in by_field.items()},
               "stories_with_no_niche": len(nohome), "min_clusters": MIN_CLUSTERS, "cap_per_blog": cap,
               "stories_with_no_niche_filtered_as_bulletins": len(bulletins)}
    return {"fired": bool(proposals), "proposals": proposals, "checked": checked,
            "rule": "no_home: a story >= %s with no niche. overflow: >= %d distinct stories of one field >= %s routed to a blog at its cap."
                    % (MIN_SCORE, MIN_CLUSTERS, MIN_SCORE),
            "when_none": None if proposals else "no cluster qualified in this run; counts checked are in `checked`"}


def apply(payload, res):
    ho = payload.setdefault("handoff", {})
    # 2026-12-22: a site proposal is an idea for a subject with NO home. The proposal clusters are
    # built per field, so they also caught rows that already have a route (a deals story produced by
    # 9amazon's own beat feed) and a row the engine excluded as political. Those are not site ideas,
    # and carrying them here is how one row ended up marked "needs a new site" with a target blog in
    # the same payload. The row is the source of truth for whether it has a home.
    rows = {}
    for key in ("items", "niche_first", "watchlist"):
        for it in payload.get(key) or []:
            if isinstance(it, dict) and it.get("title"):
                rows.setdefault(it["title"], it)

    def routable(it):
        row = rows.get(it.get("title")) or {}
        if row.get("target_blog"):
            return False
        if row.get("route_to") in ("excluded_political", "excluded"):
            return False
        return True

    lines = []
    for p in res["proposals"]:
        for it in p["items"]:
            if not routable(it):
                continue
            lines.append({"title": it["title"], "score": it["score"], "field": p["field"], "new_site": p["name_hint"],
                          "condition": p["condition"], "niche_reason": p["niche_reason"], "shared_terms": p.get("shared_terms"),
                          # the page the story came from, so a new-site proposal can be checked
                          "source_url": it.get("source_url"), "source_url_kind": it.get("source_url_kind")})
    have = {x.get("title") for x in ho.get("new_sites_line") or []}
    ho["new_sites_line"] = list(ho.get("new_sites_line") or []) + [l for l in lines if l["title"] not in have]
    have2 = {x.get("title") for x in ho.get("needs_new_property") or []}
    ho["needs_new_property"] = list(ho.get("needs_new_property") or []) + [dict(l) for l in lines if l["title"] not in have2]
    ho["needs_new_site_note"] = ("items[].needs_new_site is true only for stories inside the ranked items list. Stories that overflowed a "
                                 "capped blog are not in that list: read production.capped_stories and handoff.new_sites_line, not the flag alone.")
    payload["production"]["capped_stories"] = [
        {"title": t.get("title"), "title_ar": t.get("title_ar"), "field": t.get("field"), "score": t.get("score"),
         "home_blog": t.get("target_blog"), "route_to": t.get("route_to"), "niche_reason": t.get("niche_reason")}
        for t in (payload.get("niches") or {}).get("capped_topics") or []]
    titles = {l["title"] for l in lines}
    for key in ("items", "niche_first"):
        for it in payload.get(key) or []:
            if it.get("title") in titles:
                it["needs_new_site_engine"] = it.get("needs_new_site")
                it["needs_new_site"] = True
                it["new_site_reason"] = "overflow: home blog is at its cap, see production.new_sites"
