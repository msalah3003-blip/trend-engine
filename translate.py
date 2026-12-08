"""Machine translation of headlines into Arabic, with a committed cache.

Source: MyMemory (https://api.mymemory.translated.net/get), a free public translation API read
without a key. It is machine translation, not human-checked; every row it touches says so. Each
title is translated once and kept in data/translations.json, so a run only calls the API for
titles it has not seen. The anonymous quota is small, so the call stops at the first quota or
error answer and the remaining rows keep the engine's glossary rendering, labelled as such.
"""
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://api.mymemory.translated.net/get?q=%s&langpair=%s|ar"
LANGS = {"en": "en", "fr": "fr", "es": "es", "de": "de", "pt": "pt", "it": "it", "tr": "tr", "ru": "ru"}


def load(path):
    try:
        return json.load(open(path))
    except Exception:  # noqa: BLE001
        return {}


def run(rows, path, limit=20, is_arabic=lambda t: False):
    """rows: dicts with title, languages, score. Returns (cache, report)."""
    cache = load(path)
    report = {"endpoint": "https://api.mymemory.translated.net/get", "requested": 0, "from_cache": 0,
              "translated": 0, "stopped": None, "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    seen = set()
    todo = []
    for r in sorted(rows, key=lambda r: -(r.get("score") or 0)):
        t = r.get("title")
        if not t or t in seen or is_arabic(t):
            continue
        seen.add(t)
        todo.append(r)
        if len(todo) >= limit:
            break
    for r in todo:
        t = r["title"]
        if t in cache:
            report["from_cache"] += 1
            continue
        langs = r.get("languages") or []
        src = LANGS.get(str(langs[0])[:2]) if langs else None
        report["requested"] += 1
        try:
            u = API % (urllib.parse.quote(t[:450]), src or "autodetect")
            req = urllib.request.Request(u, headers={"User-Agent": "trend-engine/1.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                j = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            report["stopped"] = "error: %s" % str(exc)[:80]
            break
        txt = ((j.get("responseData") or {}).get("translatedText") or "").strip()
        if j.get("quotaFinished") or str(j.get("responseStatus")) != "200" or not txt or "MYMEMORY WARNING" in txt.upper():
            report["stopped"] = "quota or refusal: status %s" % j.get("responseStatus")
            break
        cache[t] = {"ar": txt, "src_lang": src or "autodetect", "match": (j.get("responseData") or {}).get("match"),
                    "endpoint": "https://api.mymemory.translated.net/get", "fetched_at": report["fetched_at"]}
        report["translated"] += 1
        time.sleep(0.7)
    if report["translated"]:
        try:
            json.dump(cache, open(path, "w"), ensure_ascii=False, indent=1)
        except Exception as exc:  # noqa: BLE001
            report["stopped"] = (report["stopped"] or "") + " cache not written: %s" % exc
    return cache, report
