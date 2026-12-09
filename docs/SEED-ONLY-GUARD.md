# Why a seed-only candidate is kept out

A candidate is dropped only when three things hold together, and any one of them resolving lets it
back in:

- `seed_only`: the route came from the property's own seed terms (`seed_terms` or `index_seed_terms`)
  rather than from the story matching the property's subject.
- `single_outlet`: at most one outlet stands behind the story.
- `no_angle`: no angle points at the story itself.

Each drop is recorded in the payload under `seed_guard.dropped` with the title, the route, which of
the three held (`missing`), the outlet count, the discovery source count, the score, and two
diagnostics: `angle_heads` (how many headlines were read) and `angle_words` (how many words the best
headline shared with the title). A week of that log answers the question the rule exists to answer:
whether the seeds are the problem or the filter is.

## Why "no angle" is defined the broad way

On 2026-12-09 the payload scored the angle component at 50.0 for
«المتفوقة نور الغائب: سأدرس علوم الفيزياء» while the only angle on record was
`cover it as why: no fetched headline does`, which is the field's default frame list written into a
field. The story had one outlet, `route_confidence` of `index_seed_terms`, and seventeen runs behind
it with nothing published.

A rule that counts a filled field as evidence of an angle measures the presence of text, not the
presence of meaning. So an angle counts only when a fetched headline shares a word with the title
that is not one of the generic words every post in the field uses (`GENERIC_WORDS`: الذكاء الاصطناعي,
الحكومة, شركة, تطبيق, تقرير, government, photos and the rest). Anything else is a placeholder.

## The weakness this definition still has

One shared word is a weak angle. A title containing «فيزياء» and a seed containing «فيزياء» share a
word and can still be about nothing. That is why `angle_words` is recorded: the first passes under
this rule show whether the one-word case is rare or is doing most of the work. If it is common, the
condition tightens to two shared words, or a shared word plus a shared entity, rather than being
accepted as it stands.

## The age limit that goes with it

A world-feed item older than 24 hours never becomes a candidate, and the payload reports per feed
how many items were read, kept, dropped as old, and left undated. An item with no timestamp is kept
and counted as undated, because a missing date is not evidence that the item is old. A feed whose
newest item is already older than the limit shows up with nothing kept instead of disappearing.
