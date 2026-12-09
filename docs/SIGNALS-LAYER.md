# The signal layer: what a feed headline is

A headline from an outlet's feed is not a candidate. It is evidence that something happened. The
payload now carries, for every candidate that has a feed headline behind it, a `signal_layer` record:
the verdict, the language, the field, the route, and a question. The question is a template built
from the headline, and it says so (`question_kind: template`), because a machine-built question is
not editorial judgment.

Three verdicts, and the middle one is the point:

- `topic`: the estate has a property that publishes this, so it can become a candidate.
- `topic_without_home`: a real subject that no property publishes. This is the verdict worth reading,
  because it names work we cannot do yet rather than work we chose not to do.
- `signal`: something happened and there is no article behind it for us. A statement, a protest, a
  fixture, a physical attack.

## The language map, measured on 54 real headlines (3 per feed, 18 feeds, 2026-12-09)

| language | headlines in the sample | property publishing in that language | seed shape | routed |
| --- | --- | --- | --- | --- |
| ar | 6 | 34 properties | explainer and news | 1 |
| en | 6 | oneworld-explained, preipo | explainer; business/IPO | 0 |
| fr | 6 | lemondeexplique | explainer | 0 |
| es | 6 | unmundoexplicado | explainer | 0 |
| pt | 6 | ummundoexplicado | explainer | 0 |
| de | 6 | none | none | no home |
| tr | 6 | none | none | no home |
| it | 6 | none | none | no home |
| id | 6 | none | none | no home |

Two things this table says out loud:

1. German, Turkish, Italian and Indonesian have no property at all. That is 24 of 54 headlines with
   nowhere to go, and it is an estate question, not an engine one.
2. The non-Arabic properties that do exist are explainer-shaped: `science, pourquoi, comment, ciel
   bleu` in French, the same four in Spanish and Portuguese, `how does, explained, why does, guide`
   in English. A real subject arriving in French or English (EDF's reactors, Nvidia chips diverted to
   China) is a `topic_without_home`, not a route. The estate speaks nine languages in its feeds and
   does explainers in the four languages where it has a home.

## Two lessons recorded from 2026-12-09

- The same event arrives in more than one language: the Riyadh tower attack came from BBC Arabic and
  from ANSA in Italian in the same pass. The title hash cannot catch that, and it is not meant to. In
  the signal layer it is harmless; in a routing layer it is a duplicate.
- The mechanical verdicts agree with a hand read on 9 of 10 headlines. The one disagreement was the
  European Commission removing Algeria from its high-risk list for money laundering: a real subject,
  classified as `general` because no field keyword covers financial-crime policy, so it came out
  `signal` where a person would say `topic_without_home`.
