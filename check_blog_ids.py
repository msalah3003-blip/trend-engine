#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""check_blog_ids.py - does every blog id in data/blog-ids.json belong to that blog?

A Blogger blog's own public feed carries tag:blogger.com,1999:blog-<blogId>. An id that does not
appear in that tag is not this blog's id, and a brief published to the wrong blog is worse than a
brief that was not published. On 2026-12-18 the file held 36 ids and 18 were marked verified; this
script checked all 36 against their feeds and all 36 matched, so the other 18 were only unchecked.

Usage:
  python3 check_blog_ids.py            # report only, exit 1 if any id is unconfirmed
  python3 check_blog_ids.py --update   # write verified/feed_id/verified_at back into the file
Exit: 0 every id confirmed, 1 at least one id unconfirmed or unreachable.
"""
import argparse
import datetime
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
IDS = os.path.join(HERE, "data", "blog-ids.json")
PROPS = os.path.join(HERE, "data", "properties.json")
UA = {"User-Agent": "Mozilla/5.0 (compatible; trend-engine blog-id check)"}


def now_utc():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def feed_identity(base):
    """(blog id from the feed, the feed's title, why not) for one blog address."""
    base = base.rstrip("/")
    last = "no feed url tried"
    for url in (base + "/feeds/posts/default?alt=json&max-results=1",
                base + "/feeds/posts/default?alt=json"):
        try:
            req = urllib.request.Request(urllib.parse.quote(url, safe=":/?#[]@!$&'()*+,;=%~"),
                                         headers=UA)
            with urllib.request.urlopen(req, timeout=25) as r:
                body = r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            last = "HTTP %s at %s" % (exc.code, url)
            continue
        except Exception as exc:
            last = "%s: %s" % (type(exc).__name__, exc)
            continue
        try:
            d = json.loads(body)
        except Exception:
            last = "feed at %s is not json" % url
            continue
        feed = d.get("feed") or {}
        fid = (feed.get("id") or {}).get("$t") or ""
        title = (feed.get("title") or {}).get("$t") or ""
        m = re.search(r"blog-(\d+)", fid)
        if not m:
            last = "feed at %s carries no blog id" % url
            continue
        return m.group(1), title, None
    return None, None, last


def blog_urls():
    """slug -> the address to ask, from properties.json when it names one."""
    try:
        props = json.load(open(PROPS, encoding="utf-8"))["properties"]
    except Exception:
        return {}
    out = {}
    for x in (props.values() if isinstance(props, dict) else props):
        if x.get("kind") == "blog" and x.get("slug") and x.get("url"):
            out[x["slug"]] = x["url"]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--update", action="store_true", help="write the result back into data/blog-ids.json")
    ap.add_argument("--pause", type=float, default=0.8, help="seconds between blogs")
    a = ap.parse_args()
    doc = json.load(open(IDS, encoding="utf-8"))
    urls = blog_urls()
    stamp = now_utc()
    bad = []

    # An id shared by two slugs is a failure on its own: only one of the two entries can be right,
    # and the other one will publish into the wrong blog. This is caught here rather than left to
    # the per-blog feed check, because a duplicate is wrong even when both feeds answer.
    seen = {}
    for slug, rec in sorted(doc["blogs"].items()):
        sid = str(rec.get("id") or "").strip()
        if not sid:
            continue
        if sid in seen:
            print("DUPLICATE id %s: %s and %s" % (sid, seen[sid], slug))
            bad.append({"slug": slug, "stored": sid, "feed_id": None,
                        "why": "this id is also stored for %s" % seen[sid]})
        else:
            seen[sid] = slug

    for slug, rec in sorted(doc["blogs"].items()):
        stored = str(rec.get("id") or "")
        if not stored:
            # A slug with no id is a property whose blog does not exist yet. That is a known state,
            # not a wrong id: it is reported, and it does not fail the run.
            print("%-28s no id  %s" % (slug, rec.get("status") or "unknown"))
            continue
        fid, title, why = feed_identity(urls.get(slug) or ("https://%s.blogspot.com/" % slug))
        ok = bool(fid) and fid == stored
        print("%-28s stored=%-20s feed=%-20s %s %s" % (slug, stored, fid or "-",
                                                       "OK" if ok else "MISMATCH",
                                                       title or why or ""))
        sys.stdout.flush()
        if a.update:
            rec["verified"] = ok
            if ok:
                rec["feed_id"] = fid
                rec["verified_at"] = stamp
                rec["blog_title"] = title
            else:
                rec.pop("feed_id", None)
                rec["verified_note"] = ("the blog's feed says %s, so this id is not this blog's"
                                        % (fid or "nothing readable")) if fid else (why or "unreachable")
        if not ok:
            bad.append({"slug": slug, "stored": stored, "feed_id": fid, "why": why})
        time.sleep(a.pause)
    if a.update:
        doc["checked_at"] = stamp
        doc["note"] = ("every id here was checked against the blog's own public feed, which carries "
                       "tag:blogger.com,1999:blog-<id>. Re-run check_blog_ids.py before trusting an "
                       "id that has not been re-verified since checked_at.")
        json.dump(doc, open(IDS, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("wrote %s (checked_at %s)" % (IDS, stamp))
    print("blog ids: %d checked, %d confirmed, %d not" %
          (len(doc["blogs"]), len(doc["blogs"]) - len(bad), len(bad)))
    if bad:
        print(json.dumps({"unconfirmed": bad}, ensure_ascii=False, indent=1))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
