# The radar

`radar.py` is the clock. `trends.py` answers "which story is worth writing" and takes four to five
minutes; a trend lives hours, so a capture that runs on a push-triggered build is a capture that
arrives after the funeral.

## What it does

57 keyless sources, one pass, about 18 seconds:

| source | count | what it is |
|---|---|---|
| Google Trends RSS | 26 editions | what people are searching in that country right now, with a traffic bucket |
| Google News RSS | 16 editions | what the press in that country is leading with |
| YouTube channel feeds | 8 channels | new uploads from channels we watch |
| site feeds | 7 sites | newest items from fast publishers |

It writes four files into the hub's `data/radar/`:

- `latest.json` — this snapshot: every story, its countries, ranks, spread, velocity, status
- `state.json` — what the next pass diffs against
- `stories.json` — the registry, so `first_seen` survives across passes and age is a measurement
- `ledger.jsonl` — one line per pass; this is the counter
- `handoff.json` — the top twenty signals for a publisher to act on

## What the numbers mean

- **spread** — how many countries carried the story in the same snapshot. A story in six countries
  is a different animal from a story in one.
- **velocity** — the mean change in rank position per country against the previous snapshot.
  Positive is climbing. It needs two snapshots; the first pass says `new` and `null`, because one
  point is not a direction.
- **status** — `new` / `rising` / `holding` / `fading`, from velocity. `gone` is recorded for a
  story that was in the previous snapshot and is not in this one, with its last numbers.
- **age_minutes** — from `first_seen` in the registry, not from the newest headline about it.

## The clock

The workflow rides `push` because scheduled delivery in this repository is measured at about four
percent. Every push starts it; the pass itself refuses to run if the previous snapshot is younger
than `--min-interval` (8 minutes), so nineteen of twenty pushes cost a checkout and a python start
and no fetch at all. The cron line is a lottery ticket, not the schedule.

## What it will not do

- Invent a number. A source that does not answer is named in `failures`; zero rows exits 3 and zero
  stories exits 2, so a pass that produced nothing is a red run and not a quiet empty feed.
- Call a story rising without two snapshots.
- Merge an Arabic headline with its English twin. That is a translation problem, and a wrong merge
  puts one story's numbers on another. It is open work, and the honest fix is Wikidata
  interlanguage links, not a guess.

## Measured

- 2026-12-17T14:40:27Z, first production pass: 1152 rows, 57 sources, 0 failed, 18s, 1040 stories,
  70 rising / 403 new / 125 fading.
- Same day, three push-triggered runs (14:33:00, 14:33:40, 14:35:20) completed green and left the
  snapshot untouched: the floor held before any fetch.

## Verification: a headline is a claim (added 2026-12-18)

The brief that took the slot on 18 December read "الذهب يرتفع وعقوده الآجلة تقفز أكثر من 2%". The
article it came from says spot gold +0.3% and US futures **down** 0.3%. The headline was wrong and
the brief inherited it, because nothing had compared the two. Every brief is now checked against the
article body before it can reach production:

| check | rejects when |
|---|---|
| `number_not_in_source` | a percentage in the title does not appear in the body |
| `direction_contradicted` | the title says up and the body says down, or the reverse |
| `aggregator_only` | the link is a Google News redirect, which does not resolve without JS |
| `unreadable` | the body could not be fetched, so nothing can be confirmed |

The evidence travels with the brief: `verification = {status, url, resolved_url, checked_at,
body_chars, quote}`, where `quote` is the sentence the number was found in. A money, health or legal
brief is not published without a resolved primary source.

Rejected rows are listed with their reason and the queue moves on, so one bad headline does not
empty the hour. `arabic_run.py` refuses a `needs_review` brief even if one reaches it.

## Sources and the queue's floor

Verification cut the queue to zero on 18 December, which is honest and useless. Six direct publisher
feeds were added, each tested for a real XML body with dated items: BBC Arabic, DW Arabic, France 24
Arabic, ScienceDaily, Nature, Arab News. Eleven site feeds now run beside 26 Google Trends editions,
16 Google News editions and 8 YouTube channel feeds.

Each feed reports its language, field and item count in every pass (`feeds` in `latest.json`): a feed
that is technically alive and a week stale is not a source, and the count says so.

The queue holds up to three verified briefs and prefers, in order: a direct source, a title that
needs no translation, then priority. A title under three words is a search term, not a brief.

## Known weak point

Every item from a general news feed is filed under politics and routed to the news channel, because
the feed declares a field and the headline may not carry two keywords. A science story from a news
feed therefore lands on the news channel. It is not the wrong channel, but it is not precise, and the
fix is the engine's own field classifier rather than a longer word list.
