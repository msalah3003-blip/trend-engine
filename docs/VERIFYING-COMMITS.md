# Verifying a commit

Rule: verify a push at its sha, never against raw.githubusercontent.com.

## Why

raw.githubusercontent serves a cached copy of the branch. On 2026-12-09 at
02:22:55Z the commit 607ad90 landed (data/properties.json, 39 rows, the
ai-sehha row added). Seven seconds later
raw.githubusercontent.com/msalah3003-blip/trend-engine/main/data/properties.json
still returned the previous file: 38 rows, no ai-sehha row. The contents API at
the same moment, ref=607ad90, returned 39 rows with the row present. Trusting
raw would have produced a second identical commit and a report saying the row
never landed.

## How to verify

- Commits: `GET https://api.github.com/repos/msalah3003-blip/trend-engine/commits?per_page=3`
  and read the sha, time and message.
- File at a commit: `GET https://api.github.com/repos/msalah3003-blip/trend-engine/contents/<path>?ref=<sha>`,
  base64-decode `.content`, compare with the local file byte for byte. That is
  how d10ef3e (trends.py), 75124ac (data/world_feeds.json) and 607ad90
  (data/properties.json) were checked on 2026-12-09.

## Two things that cost a run each

- The commit message only takes if it is typed into the dialog's message field
  with form-input and read back. Setting `.value` from a script is ignored by
  the page, and the default message then stands silently.
- The web editor read-back is shorter than the local file by exactly the number
  of lines, because the editor stores LF and the local files are CRLF: on
  2026-12-09 world_feeds.json read back 3143 against 3272 (129 lines) and
  properties.json 21035 against 21714 (679 lines), and both committed files
  were identical to the local copies at their sha. A shortfall that is not the
  line count is lost content: do not submit.

## What cannot be pushed this way

A push to trend-engine with the publishing token returns 403: that token writes
content, not configuration. Engine commits go through the signed-in browser web
editor, filling the whole file. The publishing token is used only for the
payload the runner publishes.

## What is not a source of truth

Any page on the hub that is generated from our own index is not evidence about the estate. The
`/properties/` page says "عدد المواقع في الفهرس: 36" and its numbers come from the published trend
file, so comparing it with `data/properties.json` compares the index with itself. That comparison is
what removed three live properties (Turkish, German, Italian) from the index on 2026-12-09, and it
took a check from outside to put them back.

The source of truth for whether a property exists is the property itself: fetch its blogspot feed
(`https://<name>.blogspot.com/feeds/posts/default?max-results=5`) and read the status code, the post
count and the newest post date. A live blog answers 200 with posts; a missing one answers 404 with
"Blog not found".
