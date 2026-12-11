# The field, as of 2026-12-11: stopped, and where to start again

**FIRST JOB when the field comes back: decide which text is the story, before touching any
vocabulary.** The engine classifies `title_original`; the row publishes `title`. Until that is settled
and recorded per row, every word list is being tuned against a text nobody reads.

The owner stopped the field rework on 2026-12-11 after the honest replay. This note is the starting
point for tomorrow, so nothing has to be rediscovered.

## The root cause, and it is bigger than the field

**The engine classifies `title_original`, not the title the reader sees.** For a story that came from
an English source, `classify()` runs on the English headline and the Arabic `title` is the
translation. For an Arabic-source story the two are the same string.

Everything downstream is therefore built on a different text from the one the row publishes. That is
not a bug in the field vocabulary; it is where the field's disagreements come from. Any future work
on the field starts here: decide, per row, which text is the story, record it, and only then judge
the vocabulary.

## What the honest replay showed (2026-12-11)

Instrument: `classify(title_original)` + `fit_for(title_original, title_ar, field, market)`, market
read from `items[].components.fit.raw.market`. It reproduces the published run on 40 of 43 rows; the
3 that differ all read `needs a new property` in the published run and a property in the replay
(طلاب هندسة قناة السويس، الفيزياء تربك طلبة الثانوية، حمامات المدارس), and are unexplained.

- Router change (aeb2995): 0 of 43 and 0 of 230 routes changed. Confirmed.
- Health and kids gate (a7c794c): 0 of 43 but **20 of 230** routes changed, including 8 rows from
  little-hearts-world-tv to `needs a new property` and 3 more to `needs a new property` from ashum,
  hekayat and tarikh. An earlier claim of "0 regressions in the 230" was made on the wrong
  instrument and is withdrawn.
- The field-from-the-story patch (not shipped, kept in /tmp/field-patch-not-shipped.diff): 11 of 43
  fields and 2 of 43 routes; 62 of 230 fields and 22 of 230 routes. It moves 5 UN/Black Sea rows to
  arabic-animal-world because «بحر» sits in the nature vocabulary, so it fixes one reading and
  breaks another.

## The two rules the owner gave for the next attempt

1. A word that says WHO is not a field: وزير، رئيس، منظمة. A word that says the FORM the news takes
   is not a field either: قانون، مشروع قانون. The word that says WHAT is the field.
2. A place name is not a field: بورصة، بحر، مضيق. A rule that cannot tell a place name from a subject
   is not a rule.

## Route exceptions

`data/route_exceptions.json` holds two rows the owner asked for by name on 2026-12-11. Both now route
correctly from the source under the patch above, but the patch is not shipped, so the exceptions stay
until it is. No exception line exists to make a row pass.
