"""Per-plan sections of the production brief. Everything here is derived from the ranked feed.

What is measured: the topic clusters, their scores, how many sources carried them, and the
field_signals (PubMed counts) where the engine fetched them. What is NOT measured: demand on
freelance marketplaces and affiliate conversion. Those two plans get a MAPPING from topic field to
niche/category (the tables below, written by hand), ranked by how much trend weight the field has
in this run. Each section says so in `basis`, and `measured_demand` is null, never a guess.
"""

FREELANCE = {
 "ai": ["AI automation and prompt workflows", "chatbot setup", "AI content editing"],
 "science": ["science and explainer writing", "infographic and diagram design"],
 "health": ["health content writing (non-medical-advice)", "wellness site copy"],
 "business": ["business plan and market-research summaries", "company/news briefs"],
 "money": ["personal-finance content", "spreadsheet and budget templates"],
 "education": ["study guides and worksheets", "online course material"],
 "kids": ["children's story and activity content", "educational video scripts"],
 "history": ["history script writing", "documentary-style voiceover scripts"],
 "cars": ["car review and comparison writing"],
 "travel": ["travel guides and itineraries"],
 "politics": [], "religion": [],
}
AFFILIATE = {
 "ai": ["AI tools and software subscriptions", "books on AI"],
 "science": ["telescopes and astronomy gear", "science books and kits"],
 "health": ["fitness trackers", "supplements are excluded unless the user approves"],
 "business": ["business books", "productivity software"],
 "money": ["budgeting apps", "finance books"],
 "education": ["study tools, stationery, online courses"],
 "kids": ["educational toys and books"],
 "history": ["history books and documentaries"],
 "cars": ["car accessories and care products"],
 "travel": ["luggage and travel gear"],
 "politics": [], "religion": [],
}


def _by_field(briefs):
    out = {}
    for b in briefs:
        f = b.get("field") or "general"
        e = out.setdefault(f, {"field": f, "clusters": 0, "score_sum": 0.0, "best_score": None, "topics": []})
        e["clusters"] += 1
        s = b.get("score") or 0
        e["score_sum"] = round(e["score_sum"] + s, 1)
        e["best_score"] = s if e["best_score"] is None else max(e["best_score"], s)
        e["topics"].append(b.get("topic"))
    return sorted(out.values(), key=lambda e: -e["score_sum"])


LEGEND = {
 "measured": ["story clusters and their scores (fetched sources, each with endpoint and time)",
              "benchmark ranks (Tranco, endpoint and date on each)",
              "field_signals paper counts (PubMed, endpoint and time)"],
 "estimated_or_mapped": ["format, duration and language (fixed rules in briefs.py)",
                         "services niches and affiliate categories (hand-written field mapping)",
                         "trend_weight (sum of feed scores per field; says what is trending, not what sells)",
                         "benchmark candidate lists (hand-picked, not discovered)"],
 "not_measured": ["freelance demand", "affiliate conversion or price", "audience or revenue for any channel",
                  "traffic of our own sites (subdomains have no rank)"],
}


def build(payload, briefs, proposals):
    fields = _by_field(briefs)
    sig = {}
    for s in payload.get("field_signals") or []:
        sig.setdefault(s.get("field"), []).append({k: s.get(k) for k in ("query", "papers_last_30d", "endpoint", "fetched_at")})
    p1 = {"plan": 1, "name": "content",
          "basis": "measured: ranked topic clusters from this run's fetched sources. Language and format are fixed rules in briefs.py.",
          "next_24h": [{"action": "produce", "topic": b["topic"], "topic_ar": b.get("topic_ar"), "format": b["format"],
                        "language": b["language"], "channel": (b["channel"].get("name") or b["channel"].get("name_hint")),
                        "paired_blog": b.get("paired_blog"), "score": b.get("score")} for b in briefs[:6]]}
    p2 = {"plan": 2, "name": "services",
          "basis": "NOT measured demand. Fields ranked by trend weight in this feed (sum of cluster scores), mapped by hand to freelance niches. measured_demand is null because no marketplace source is read.",
          "measured_demand": None,
          "next_24h": [{"action": "prepare gig offers for", "field": f["field"], "niches": FREELANCE.get(f["field"], []),
                        "trend_weight": f["score_sum"], "trend_weight_kind": "measured from feed scores; NOT demand", "demand": "not measured", "niches_kind": "estimated: hand mapping", "clusters": f["clusters"], "field_signal": sig.get(f["field"])}
                       for f in fields if FREELANCE.get(f["field"])][:4]}
    p3 = {"plan": 3, "name": "affiliate shelf",
          "basis": "NOT measured conversion or price. Fields ranked by trend weight, mapped by hand to product categories. No product, price or program is chosen here.",
          "measured_demand": None,
          "next_24h": [{"action": "add shelf category for", "field": f["field"], "categories": AFFILIATE.get(f["field"], []),
                        "trend_weight": f["score_sum"], "trend_weight_kind": "measured from feed scores; NOT demand", "demand": "not measured", "categories_kind": "estimated: hand mapping", "example_topic": f["topics"][0]}
                       for f in fields if AFFILIATE.get(f["field"])][:4]}
    by_ch = {}
    for b in briefs:
        c = b["channel"]
        k = c.get("name") or c.get("name_hint") or c.get("id")
        e = by_ch.setdefault(k, {"channel": k, "platform": c.get("platform"), "status": c.get("status"),
                                 "channel_status": c.get("channel_status"), "briefs": 0, "best_score": 0})
        e["briefs"] += 1
        e["best_score"] = max(e["best_score"], b.get("score") or 0)
    p5 = {"plan": 5, "name": "channels and platforms",
          "basis": "measured: where this run's briefs land in the channel registry (data/channels.json). Proposals are for a human; the engine opens nothing.",
          "load_by_channel": sorted(by_ch.values(), key=lambda e: -e["briefs"]),
          "channel_proposals": proposals,
          "next_24h": [{"action": "propose to the operator", "platform": p["platform"], "name_hint": p["name_hint"],
                        "reason": p["reason"], "topic_count": p["topic_count"], "best_score": p["best_score"]} for p in proposals[:3]]}
    note = ("plan 4 is not defined in the engine; no section is produced for it until its inputs are named.")
    return {"plans": [p1, p2, p3, p5], "plan_4": note, "legend": LEGEND}


def summary(payload, briefs, plans):
    top = ", ".join("%s (%s)" % ((b.get("topic") or "")[:48], b.get("score")) for b in briefs[:3])
    p2 = [x["field"] for x in plans["plans"][1]["next_24h"][:2]]
    p3 = [x["field"] for x in plans["plans"][2]["next_24h"][:2]]
    pr = plans["plans"][3]["channel_proposals"]
    return ("Run %s: %d story clusters. Top 3: %s. Services (mapped, demand unmeasured): %s. Shelf (mapped, unmeasured): %s. "
            "Channel proposals: %s." % (payload.get("generated_at"), len(briefs), top, ", ".join(p2) or "none",
                                         ", ".join(p3) or "none",
                                         "; ".join("%s %s" % (p["platform"], p["name_hint"]) for p in pr) or "none"))
