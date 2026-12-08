# trend-engine

Finds what is rising across fields, ranks it by whether it is worth acting on, and publishes one JSON
feed plus a page. Free, keyless sources only. Every number carries its endpoint and the time it was read;
a source that does not answer is reported as failed and the list is shorter. Nothing is invented.

## Where the feed lives

- Published feed: https://msalah3003-blip.github.io/data/trends/latest.json
- History index: https://msalah3003-blip.github.io/data/trends/history.json (one snapshot per run, 168 kept)
- Rendered page: https://msalah3003-blip.github.io/trends/
- Archive copy inside this repo: data/latest.json and docs/index.html

The published copy lives in the hub repo (msalah3003-blip.github.io, path data/trends/) because the
publishing token can write there and cannot write here. This repo keeps the code and the archive copy;
it is no longer the address anyone reads.

`trend-run.sh` is the runner: it clones this repo, runs `arabic_run.py`, then publishes to the hub. The
archive push is best effort (it prints when the token is refused, which it always is); the hub push is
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
- `.github/workflows/trends.yml`: the workflow file. Its cron is declared and has never fired. See below.

## Nothing here refreshes on a clock

Stated plainly, because someone will assume otherwise: no GitHub schedule in this estate has ever fired.
Checked 2026-12-08 on both repos with the authenticated API, not from memory:

- `trend-engine` `trends.yml` (`17 * * * *`): every run in its history is `workflow_dispatch`.
- the hub's `refresh-counts.yml` (`17 5 * * *`): six runs, all `workflow_dispatch`, at 05:45, 05:54, 05:58
  and 08:38, 08:40, 08:48, none at the declared cron time.
- a throwaway `*/10` probe workflow added to the hub, never dispatched by hand, produced zero runs in
  twenty-seven minutes and wrote nothing.

So the refresh is driven externally: `trend-run.sh` runs from a scheduler outside GitHub and publishes
to the hub. A wake finds the feed stale, runs the script, and the script refuses to publish if
`generated_at` did not move. Do not build anything on the assumption that a cron here will run.

Two limits worth knowing, both found the hard way:

- The publishing token can write content, not configuration. Pushing a file under
  `.github/workflows/` is refused ("without `workflow` scope"), and so is a contents-API write to a repo
  the token does not own. Anything under `.github/` needs a browser session or a token with that scope.
- GitHub Pages serves the published feed with `cache-control: max-age=600`, so a reader can get a copy up
  to ten minutes old. A consumer that must see the newest run should read the API contents endpoint.

## Why the wrapper carries two things the module should own

`trends.py` is about 158KB. The GitHub web editor refuses a paste that size (the fill times out), so a
change that has to land now goes into `arabic_run.py`, which runs after the engine has built the
payload. Two such changes live there:

- `published_address()`: sets `engine.feed`, `feed_history` and `archive_feed`, and points the
  dashboard's own fetch at the published copy with the archive as fallback. Without it the payload
  advertises the address that stops moving.
- `merge_stories()`: one event, one row. See below.

If `trends.py` is ever edited by a route that can take the whole file, these two belong in the engine
itself.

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
