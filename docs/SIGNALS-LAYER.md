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
| de | 6 | diewelterklaert.blogspot.com (Die Welt Erklärt) | explainer | 0 |
| tr | 6 | dunyaaciklandi.blogspot.com (Dünya Açıklandı) | explainer | 2 |
| it | 6 | ilmondospiegato.blogspot.com (Il Mondo Spiegato) | explainer | 0 |
| id | 6 | not confirmed | unknown | 0 |

What this table says, after the correction of 2026-12-09:

1. German, Turkish and Italian all have live properties. The first version of this table said they had
   no home, because it was built from properties.json and the index was missing those three rows. The
   sites were checked from outside: each blogspot feed returns four posts with the newest on
   2026-12-08 between 01:16 and 01:18. The rows are back in the index and the table is rebuilt.
2. Indonesian has no home, and that now comes from the list of 19 confirmed properties rather than
   from the index: the list has no Indonesian blog. Probes agree (`duniadijelaskan`, `dunia-dijelaskan`
   and `dunianyadijelaskan` all return 404; `duniamenjelaskan` redirects to a general how-to blog whose
   posts are in English, which is not a "one world" property). The Indonesian feed headlines therefore
   have nowhere to go until a property exists.
3. Every non-Arabic property is explainer-shaped: `warum, wie funktioniert, wissenschaft, himmel,
   weltall` in German, `neden, nasıl, bilim, gökyüzü, uzay, evren` in Turkish, `perché, come funziona,
   scienza, cielo, spazio` in Italian, and the same four in French, Spanish and Portuguese. A real
   subject arriving in those languages (EDF's reactors, Nvidia chips diverted to China) is a
   `topic_without_home`, not a route, because those properties are built for questions.
4. The index now holds 42 rows: 19 blogspot properties, which match the list of 19 confirmed
   properties exactly with nothing extra and nothing missing, and 23 GitHub Pages sites, all of which
   answer 200. Before the correction it held 39, and the three missing rows were the German, Turkish
   and Italian blogs.
5. Restoring the three rows moved two of the 54 headlines to a property: the Turkish earthquake
   science report (right) and a Turkish currency-crisis story that matched on `nasıl` (wrong).
6. After `nasıl` and the other question words became weak, 2 of 54 headlines route and both are real:
   the Arabic robot story, which routed before any of this, and the Turkish earthquake-science report,
   which routes only because the Turkish home was restored. The currency-crisis story no longer
   routes. One more headline is excluded as a sports fixture. So the honest number is 2 real routes
   out of 54, one of them from the Turkish home.
7. Question words (`why`, `how`, `nasıl`, `neden`, `wie`, `warum`, `comment`, `pourquoi`, `cómo`,
   `por qué`, `come`, `perché`, and the phrase forms) are weak in every language now, because they
   say a question is being asked, not what about. The cost is visible and belongs here: the French,
   Spanish and Portuguese properties carry almost nothing but question words in their seeds, so
   "Pourquoi le ciel est bleu", "¿Por qué el cielo es azul?" and "Por que o céu é azul?" stopped
   routing, and so did the German "Wie funktioniert ein Kernreaktor?". Those three properties need
   subject seeds of their own (`ciel`, `cielo`, `céu`, `espace`, `espacio`, `espaço`) before they can
   route on a subject rather than on a question mark.

## Two lessons recorded from 2026-12-09

- The same event arrives in more than one language: the Riyadh tower attack came from BBC Arabic and
  from ANSA in Italian in the same pass. The title hash cannot catch that, and it is not meant to. In
  the signal layer it is harmless; in a routing layer it is a duplicate.
- The mechanical verdicts agree with a hand read on 9 of 10 headlines. The one disagreement was the
  European Commission removing Algeria from its high-risk list for money laundering: a real subject,
  classified as `general` because no field keyword covers financial-crime policy, so it came out
  `signal` where a person would say `topic_without_home`.
