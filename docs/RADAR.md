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

## A source address with an Arabic path (added 2026-12-18)

Two science briefs were refused all morning as "no verified facts with quotes", and the sources were
blamed for blocking us. They were not blocking. The address was
`https://www.dw.com/ar/<arabic-slug>/a-80258833`, and `urllib` raises `UnicodeEncodeError` on a raw
non-ASCII URL, so the body came back empty, the title made no numeric claim, the check passed with no
facts, and the delivery step dropped the brief. Measured on the same address: 0 characters raw, 8,677
characters once quoted.

`_fetch()` now percent-encodes before the request, and a failed fetch records its reason in
`_FETCH_ERRORS`, which travels into `verification.fetch_error`. "Unreadable" is a claim about the
publisher and it has to be true.

When a source really cannot be read, the story's other addresses from the same snapshot are tried in
order (`verification.primary.read_via` names the one that answered). A captcha page is still never a
verification; a readable second publisher of the same story is.

## A field with no blog (added 2026-12-18)

`fields` in `data/properties.json` are derived from what a property publishes, so a field nobody
publishes under had no blog and every story in it stood: nature, health and sport in one snapshot,
with nature carrying the engine's highest topic weight (1.00). `field_fallbacks` in the same file
declares a routing for such a field, and `_topic_blogs()` applies it after the derived map:

| field | blog | why |
|---|---|---|
| nature | ulum-basita-science | climate, rainforest and flood pieces already live there |
| health | 3yadatmasr | a health blog with a verified id but no index entry yet |
| sport | none | arqam-el-match and efham-elkora answer 404; a new blog is the owner's decision |

A fallback is a routing decision, not a claim about the blog's subject, and it is recorded with the
date it was made. It does not widen `BLOG_RELEVANCE`: cairoontheline keeps its city guard.

## Committing to this repository (added 2026-12-18)

The GitHub publishing token is not mounted in the agent sandbox; the path named in older briefs
(`/home/sandbox/.vault/github-publishing-token-.../password`) does not exist there. Commits are made
through the signed-in GitHub session in the cloud browser: open
`https://github.com/msalah3003-blip/trend-engine/upload/<branch>`, upload the changed file, set the
commit summary, commit to `main`, then confirm the commit through the contents API
(`/repos/.../contents/<path>?ref=main`) because `raw.githubusercontent.com` can serve a copy minutes
old. Do not go looking for a token file that is not there.

## A target's identity is checked in the pass that uses it (added 2026-12-18)

A gold-price trend was published to `@Mostaqbal3alam`, a channel recorded here as "مستقبل العالم" with
`ai, technology, business, money`. By the time the video went out the channel had been renamed
"الإيمان والغيب". Nothing in the estate compared the name it recorded with the name the channel
carries now, so an economics video went onto a religious channel and the only detector was a person
noticing.

Two changes, one on each side of the map.

**The channel map.** `data/channels.json` now carries `live_name`, `identity`
(`unchanged` / `religious` / `changed` / `unknown`), `identity_checked_at` and, for a channel whose
name no longer matches, `retired_fields` with `fields: []`. A drifted channel keeps no field until a
person gives it one that matches its name. Read on 2026-12-18T14:24Z, eight of the handles had been
renamed: `@AlAamaqAR`, `@AtlasWaterAR`, `@UlumBasita`, `@HekayatAlNojoom`, `@LemazaNansa`,
`@AlamAlQuloob`, `@MapEvidenceFiles`, `@Mostaqbal3alam`. `briefs.py` therefore proposes a new channel
for money, business, ai, nature, kids and health instead of borrowing a channel that no longer suits
them.

**The blog map.** `target_identity()` reads a brief's target blog from its own feed in the pass that
is about to use it. A feed title that shares no word with the recorded name, or that carries a
religious name while the brief is not religion, means the brief is refused with `target_mismatch` and
listed in the queue's `rejected`, not published. An unreadable feed is not a mismatch: it is recorded
as unverified and the brief proceeds, because a network hiccup must not stop the line.

**Keeping the map honest.** Every entry in `field_fallbacks` carries `reviewed`. An entry older than
the last rename is not evidence. The check is one read per target per pass, and the queue says which
name it saw.

## A field with no channel is a work list, not a gap (added 2026-12-18)

The owner's order on 2026-12-18 is a wave of new channels: technology, culture, history, breaking
news, live, sport, engineering, education, devices and cars and planes, war, energy, trends. A field
that has no channel today is therefore the thing that wave exists for, and every pass hands the list
over rather than calling it a shortage.

`channel_demand` in `data/radar/capacity.json` carries, per field with no channel: how many stories
are waiting in it, the three highest-priority titles, the blog that keeps publishing it in the
meantime (`keeps_publishing_via_blog`), and why it has no channel. It sits in its own file because
the delivery file's shape is a contract with a consumer this engine does not control, and a shape
change reads on the other side as "no candidates".

`no_target` carries the stories that have neither a channel nor a blog, with their numbers and their
URL, up to twenty-five a pass. A story that cannot be published is still written down: "we had
nowhere to put it" is a fact about the estate, and a fact about the estate can be fixed. A story with
no field at all is labelled as unclassified rather than as a missing channel, because those are two
different jobs.

`channel_drift` lists every channel whose live name no longer matches the recorded one, with the
fields withheld from it. The check runs on every pass, cached for thirty minutes, so a channel created
or renamed this afternoon is picked up by the next pass without anyone issuing an order.

## A rename is sticky (added 2026-12-18)

The first production pass after the identity check read `@Mostaqbal3alam` as "مستقبل العالم" and put
its four fields back: the same handle had answered "الإيمان والغيب" from another vantage fifteen
minutes earlier. A single page read is served by whichever edge answers, and a cached edge can undo a
detection that was true.

So `channels-live.json` keeps `names_seen` per handle, and a channel stays drifted if any name seen
for it differs from the recorded one, or if the registry itself marks it `religious`/`changed`. A
later read can add a drift; it cannot clear one. Clearing it is a person editing `data/channels.json`,
which is the point: the registry is the decision, the read is only evidence.

## Where the delivery file actually is (added 2026-12-18)

The pass runs in the hub repository and writes its delivery file there:

    https://raw.githubusercontent.com/msalah3003-blip/msalah3003-blip.github.io/main/data/briefs-pubitems.json

`data/briefs-pubitems.json` inside trend-engine is not that file. It was committed once at
08:51:26Z on 2026-12-18 and never written again, because the pass runs with the hub as its working
directory, and a workflow token for the hub cannot push to this repository. A consumer pointed at the
trend-engine path therefore read `count=1` from a file five hours old while the live file carried
three briefs, and reported "no candidates left". The stale copy is deleted rather than left to be
mistaken for the feed: a 404 says "wrong address" and a five-hour-old file says "nothing new".

Same rule for the queue: `data/radar/production-queue.json` in the hub is the live one.
