# trend-engine

Finds what is rising across fields, ranks it by whether it is worth acting on, and publishes one JSON
feed plus a page. Free, keyless sources only. Every number carries its endpoint and the time it was read;
a source that does not answer is reported as failed and the list is shorter. Nothing is invented.

## Where the feed lives

- Published feed: https://msalah3003-blip.github.io/data/trends/latest.json
- History index: https://msalah3003-blip.github.io/data/trends/history.json (one snapshot per run, 168 kept)
- Rendered page: https://msalah3003-blip.github.io/trends/
- Archive copy inside this repo: data/latest.json and docs/index.html

The published copy lives in the hub repo (msalah3003-blip.github.io, path data/trends/) because that is
the address anyone reads. This repo keeps the code and the archive copy. The publishing token can write
here too: a real push to this repo succeeded on 2026-12-12 (see "Making an engine change" below).

`trend-run.sh` is the runner: it clones this repo, runs `arabic_run.py`, then publishes to the hub. The
archive push is best effort: the vault token carries contents write here (measured 2026-12-12), so it
succeeds, and the script prints only when a push is refused. The hub push is
the one that must succeed. It refuses to publish when `generated_at` did not move and will not overwrite
a hub copy that is already newer. History: the last 24 full payloads are kept, and `history.json` keeps
168 runs with the numbers and top five for the older ones, so the hub stays around 20MB.

## Files

- `trends.py`: the engine. Sources, scoring, niches, field classification, the dashboard template.
- `arabic_run.py`: the entry point the workflow and the runner both call. Runs the engine, then puts
  Arabic on every row, reclassifies fields, guards campus stories, merges stories, and sets the
  published address.
- `briefs.py`, `plans.py`, `benchmarks.py`, `newsites.py`, `translate.py`: the handoff builders
  (production briefs, the five plans, benchmark ranks, new-site proposals, machine translation).
- `.github/workflows/trends.yml`: the workflow file. Its cron fires, but hours late and not every hour. See below.

## The GitHub cron fires, but not on time and not every hour

An earlier version of this note said no GitHub schedule in this estate had ever fired. That was true on
8 December and is false now. Measured 2026-12-12 20:50Z on both repos with the authenticated API:

- `trend-engine` `trends.yml` (`17 * * * *`): 42 runs, **7 of them `schedule`** — 8 Dec 20:32, 9 Dec
  05:52, 9 Dec 21:14, 10 Dec 09:47 (cancelled), 11 Dec 03:35, 11 Dec 20:59, 12 Dec 11:12. None at :17,
  and the gaps run 9 to 20 hours. The scheduled runs do publish: the 12 Dec 11:12 run is followed by
  commit `trends: 2026-12-12T11:25Z`.
- the hub's `refresh-counts.yml` (`25 * * * *`): 6 `schedule` runs — 8 Dec 16:49 (failure), 9 Dec 21:27,
  10 Dec 10:33, 11 Dec 04:32, 11 Dec 22:10, 12 Dec 11:54. Once a day, never at the declared slot.
- the hub's `gapscan.yml` (`7 */3 * * *`): 0 `schedule` runs so far; every run has been a `push`.

So the cron is real, but it is not a clock: it arrives hours late and skips most of its slots. The hub
feed is still driven externally — `trend-run.sh` from a scheduler outside GitHub — and the GitHub
schedule is a supplement, not a replacement. A wake finds the feed stale, runs the script, and the
script refuses to publish if `generated_at` did not move. Do not build anything that needs a run at a
particular hour on a cron here.

Two limits worth knowing, both found the hard way:

- The publishing token can write content and, since 2026-12-12, workflow files: it carries Workflows:
  Read and write, and `.github/workflows/adsense-head.yml` in the hub was replaced through it (commit
  b9411a0). A contents-API write to a repo the token does not own is still refused.
- `Resource not accessible by personal access token` is an ambiguous 403: it comes both for a repository
  the token cannot reach and for a missing permission (workflow scope, before this change). Read the
  token's permissions before concluding the repo is not selected.
- GitHub Pages serves the published feed with `cache-control: max-age=600`, so a reader can get a copy up
  to ten minutes old. A consumer that must see the newest run should read the API contents endpoint.

## Making an engine change

A direct push works: on 2026-12-12 the vault publishing token (`tools vault write-file`, then `git push`)
created a throwaway branch here, and the branch was deleted afterwards. So a change can land the normal
way: clone, patch, commit, push to main.

The browser route below still works, and it is the fallback when a push is refused or no token is at
hand. These are the exact steps, used on 2026-12-08 for commit 56c4f59 (`trends.py`, 159,410 bytes) and
f87e178 (`data/properties.json`).

Before the browser:

1. Two clones. `/tmp/te2` is the tree you edit; a second clone `/tmp/te3` stays at HEAD and is the "before"
   for every comparison.
2. `git apply --check <patch>` then `git apply <patch>` in the edit clone. If it does not apply cleanly,
   stop and report the conflict. Do not hand-edit around it; the tested version is the one that lands.
3. Run the replay below and write down the before-and-after count before you open a browser.

In the browser (`tools cloud_browser guidance --url https://github.com/` first, then acquire a lease; no
`--save-cookies` is needed, because the config already carries the login and no new sign-in happens):

4. Open `https://github.com/msalah3003-blip/trend-engine/edit/main/<path>`, read the page, and fill the
   textbox whose accessible name starts `Editing <file> file contents` with the whole patched file. A
   159KB fill works. The editor then shows the end of the file, which is normal: CodeMirror only renders
   the visible lines, so the editor's text is not a way to check the fill.
5. Click Preview. It renders a unified diff against the blob on main, and that diff is the check: the `@@`
   hunk positions and the added and removed lines must be exactly the patch and nothing else. A truncated
   fill shows up here as a hunk that deletes the tail of the file.
6. Click "Commit changes...". The commit dialog is not in the accessibility tree, so find it:
   `tools cloud_browser find --query "commit message textbox"` and `--query "commit confirm button"`. The
   message field arrives pre-filled with a Copilot suggestion; replace it. Keep "Commit directly to the
   main branch" and click the dialog's "Commit changes" (two buttons carry that name; the dialog's is the
   one inside `dialog[open]`). Read the page afterwards for the commit link.

After the commit:

7. `git fetch` in the untouched clone and compare: `sha256sum` of each committed file against the tested
   copy must match, and for JSON compare the parsed objects too. A byte mismatch is a failed commit even
   when the site looks right.

Two things that waste time:

- The repo's "Upload files" page renames the file to `1-<name>` and offers no way to set the path, so a
  file dropped there lands at the root under the wrong name. Use the edit page.
- `form-input` on the editor answers `tag: div`. That is the CodeMirror content area and it is expected.

## The rule for routing changes

Any commit that touches routing - `LEXICON`, `UTILITY`, `TOOLS`, `veto` or `fit` in `trends.py`, or
`match_terms` and `not_for` in `data/properties.json` - carries a before-and-after replay over a real
published payload, and the report names every slug whose route changed and why that one was expected. A
routing change with no count is a change nobody can check.

```python
import sys, json, os
repo, payload = sys.argv[1], sys.argv[2]
os.chdir(repo); sys.path.insert(0, repo)
import trends
items = json.load(open(payload))["items"]
out = {}
for it in items:
    r = trends.fit(it.get("title"), it.get("title_ar"), it.get("field"))
    n = r.get("niche") or {}
    out[it["slug"]] = {"route": n.get("slug") or ("excluded" if r.get("excluded") else None),
                       "score": n.get("score")}
print(json.dumps(out, ensure_ascii=False))
```

Run it against both trees on the same payload (`https://raw.githubusercontent.com/msalah3003-blip/msalah3003-blip.github.io/main/data/trends/latest.json`)
and diff the two outputs on `route`. On 2026-12-08 the thikaa change moved exactly one slug out of 22, the
Oxford AI heart-attack tool, from `mostaqbal-alalam` to `thikaa`. After the commit a real run confirmed
the same shape on the live feed: thikaa took one row, and no other slug present in both payloads changed
route.

## Why the wrapper carries two things the module should own

`published_address()` and `merge_stories()` live in `arabic_run.py`, which runs after the engine has built
the payload, because they were written when the only write route could not take a 159KB paste. That is no
longer true: since 2026-12-08 the web editor takes the whole of `trends.py` (see the section above). They
stay in the wrapper until someone moves them on purpose.

- `published_address()`: sets `engine.feed`, `feed_history` and `archive_feed`, and points the dashboard's
  own fetch at the published copy with the archive as fallback. Without it the payload advertises the
  address that stops moving.
- `merge_stories()`: one event, one row. See below.

## The story merge

The sources are not Arabic, the feed is. The same event arrives as a French, a Spanish and an English
headline, each scored on its own, and an Arabic reader ends up with three rows and a top two in
languages he did not ask for.

Rows whose title, or its machine Arabic rendering, share two distinctive words (df cap 6, Arabic
stopwords removed) are one story. The Arabic instance leads when there is one. When there is none the
row stays, never dropped: it is marked `foreign_language_source`, the Arabic machine headline becomes
the display title, and the original is kept in `title_original` with a note saying no Arabic outlet
carried it. Counts land in `run.story_merge`: rows before, rows after, groups merged, foreign rows,
handoff rows dropped.

This is cross-language title matching, not event-ID clustering. GDELT event codes would allow the
latter when GDELT answers; in the run of 2026-12-08T11:05Z GDELT failed five times.

Known gaps: `niche_first`, `watchlist` and `production.capped_stories` are not merged, and neither are
capped stories in the handoff.

## «اتعرض» مش «اتعمل»: what the app log records

The app's `trends-log.json` writes an entry with `status: suggested` when a pick is published to the
page. That is a record of the offer, not of the work. The status becomes `executed` only on evidence
that a post with that topic exists: the factory's `trends-executed.json`, or the hub's published
ledger showing a URL for the same topic on the same blog. Nothing else writes `executed`, and the
queue's own "used" test (`already_published()`) reads the published ledger, never the suggestions.

The two-hour window is a repeat guard: the same row is not offered twice inside it. A suggestion that
is still unexecuted after three hours carries an alert ("offered for more than three cycles"), and
after forty-eight hours it becomes `not executed` and its slot goes to another row. So a row is never
consumed by being shown, and a row is never counted as produced when it was only suggested. A row
that sits unexecuted for three cycles is a delivery problem, not a suggestion problem.

---

**الموقع:** https://msalah3003-blip.github.io/trend-engine/
