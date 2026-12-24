#!/usr/bin/env python3
"""Topic-level duplicate check for the estate.

A duplicate is the same event or the same question, whatever the headline says.
Word overlap on headlines is not enough: three posts on one NASA release can share
almost no words. So the check runs on three signals and flags on any of them:

  1. title overlap      - same headline, edited
  2. lead overlap       - same opening paragraphs
  3. shared distinctives - rare terms (names, models, places, numbers) that appear
                           in only a few published items across the estate.
                           Two rare terms in common is a topic collision even when
                           every word of the headline differs.

Modes:
  --topic "headline or question" [--lead "opening"]   check one candidate before writing
  --audit                                             pairwise audit of everything published
  --cache PATH                                        reuse a saved estate snapshot (fast)

Exit code: 0 clear, 1 taken, 2 needs a human look.
"""
import argparse, json, os, re, sys, urllib.request, html, itertools
from collections import Counter

UA = {'User-Agent': 'dupcheck/1.0 (estate duplicate audit)'}
REGISTRY = 'https://msalah3003-blip.github.io/publications_registry.json'
SITE_BASE = 'https://msalah3003-blip.github.io/'

STOP = set("""في من على عن الى إلى مع هو هي ما لا لم لن قد كل بعد قبل بين عند حتى هذا هذه ذلك التي الذي
اللي ازاي إزاي ليه لماذا كيف ماذا متى اين أين هل ثم او أو اي أي بس كمان برضه كده لكن ولا فيه فيها منه منها
عليه عليها اليه اليها ده دي دول هما احنا انا انت انتو كان كانت يكون تكون ممكن لازم عشان علشان زي جدا اكتر
على اللي هقول قال يقول بتاع بتاعة حاجة حاجات نفس نفسها
the a an of in on and or to for is are was were be been how why what when where who which that this these those
it its as at by from with without into about over under more most less than then there their they we you i
est et le la les un une des du pour pourquoi qui que dans sur au aux il elle nous vous ils
ist das der die und warum wie was ein eine mit von zu den dem sich auch
neden neden neden bir ve bu da de ile mi mı ne
por que para uma um com nao não os as do da em
perché che di e il lo gli una con non
""".split())

AR_DIAC = re.compile(r'[\u064B-\u0652\u0670\u0640]')

# Arabic glues the article and its prepositions onto the word: السيارة, والسيارة, بالسيارة, للسيارة
# are one word to a reader and four different tokens to a set. That inflated the shared-term count by
# two or three per word and made almost every candidate look like a near-duplicate: on the 21:36Z
# feed, 41 of 46 rows carried CHECK, and the ones read by hand shared one word between them
# (السيارات / سياره / للسيارات, لقاح / اللقاح). Only prefixes that carry the article are stripped,
# because bare و / ب / ل are also the first letter of ordinary words.
AR_ARTICLE = ("وبال", "وال", "فبال", "فال", "كال", "بال", "لل", "ال")


def _drop_article(w):
    for p in AR_ARTICLE:
        if w.startswith(p) and len(w) - len(p) >= 3:
            return w[len(p):]
    return w


def norm_tokens(text):
    t = html.unescape(text or '')
    t = AR_DIAC.sub('', t)
    t = re.sub('[إأآٱ]', 'ا', t).replace('ة', 'ه').replace('ى', 'ي').replace('ؤ', 'و').replace('ئ', 'ي')
    t = t.lower()
    # Arabic punctuation is in the same Unicode block as the letters, so a plain "keep the block"
    # rule left «متحده،» and «متحده» as two different tokens: a shared word counted twice, and a
    # comma was enough to make a term look distinctive. Punctuation goes first, letters stay.
    t = re.sub(r'[\u060C\u061B\u061F\u066A\u066B\u066C\u06D4\u0600-\u0605]', ' ', t)
    t = re.sub(r'[^\w\s\u0600-\u06FF]', ' ', t)
    out = []
    for w in t.split():
        if len(w) < 3:
            continue
        w = _drop_article(w)
        if len(w) >= 3 and w not in STOP:
            out.append(w)
    return out

def jac(a, b):
    if not a or not b:
        return 0.0
    A, B = set(a), set(b)
    return len(A & B) / len(A | B)

def get(url, timeout=25):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout).read().decode('utf-8', 'replace')

def clean(html_text, limit=1200):
    txt = re.sub(r'<[^>]+>', ' ', html_text or '')
    return html.unescape(re.sub(r'\s+', ' ', txt)).strip()[:limit]

def load_estate():
    items = []
    reg = json.loads(get(REGISTRY))
    for key, b in reg.get('blogs', {}).items():
        try:
            feed = json.loads(get(b['url'].rstrip('/') + '/feeds/posts/default?alt=json&max-results=500'))
        except Exception as e:
            print('warn: blog feed failed', key, e, file=sys.stderr)
            continue
        for e in feed['feed'].get('entry', []):
            body = clean(e.get('content', {}).get('$t', '') or e.get('summary', {}).get('$t', ''))
            items.append({'where': key, 'kind': 'blog', 'title': e['title']['$t'], 'lead': body, 'url': e['link'][-1]['href']})
    for s in reg.get('sites', {}).get('list', []):
        slug = s['slug']
        try:
            sm = get(SITE_BASE + slug + '/sitemap.xml')
        except Exception:
            continue
        urls = [u for u in re.findall(r'<loc>([^<]+)</loc>', sm) if u.count('/') >= 4 and not u.endswith('.xml')]
        for u in urls[:60]:
            try:
                page = get(u)
            except Exception:
                continue
            m = re.search(r'<title>([^<]+)</title>', page)
            if not m:
                continue
            p = re.search(r'<p[^>]*>(.*?)</p>', page, re.S)
            items.append({'where': slug, 'kind': 'site', 'title': html.unescape(m.group(1)).strip(),
                          'lead': clean(p.group(1)) if p else '', 'url': u})
    return items

def idf(df, n, term):
    import math
    return math.log((n + 1) / (df.get(term, 0) + 1))

def build_index(items):
    df = Counter()
    for it in items:
        for t in set(norm_tokens(it['title']) + norm_tokens(it['lead'])):
            df[t] += 1
    # A term is distinctive when only a handful of published items use it at all.
    #
    # 2026-12-25: this was 2% of the estate (23 terms of 1,153), which is not "a handful": almost
    # every content word in a news headline cleared it, so every candidate shared two or three
    # "rare" terms with something and 41 of 46 rows carried CHECK. At 0.4% (4 terms) a shared term
    # is a name, a model, a place or a number that only a few posts have ever used, which is what
    # the check was for. Measured on the 21:36Z feed against the estate snapshot: 28 of 46 rows
    # CLEAR, 14 CHECK, 4 DUP topic - and the rows still flagged are the ones that share a subject
    # (the two Apple stories, the two central-bank stories, the submersible).
    cut = max(2, int(0.004 * len(items)))
    return df, cut

def distinctives(text, df, cut):
    return {t for t in set(norm_tokens(text)) if df.get(t, 0) <= cut}

def compare(a, b, df, cut, len_est=0):
    ta, tb = norm_tokens(a['title']), norm_tokens(b['title'])
    la, lb = norm_tokens(a['lead']), norm_tokens(b['lead'])
    da = distinctives(a['title'] + ' ' + a['lead'], df, cut)
    db = distinctives(b['title'] + ' ' + b['lead'], df, cut)
    shared = sorted(da & db)
    weight = sum(idf(df, len_est, t) for t in shared)
    return {'title': jac(ta, tb), 'lead': jac(la, lb), 'shared': shared, 'weight': weight}

def verdict(s):
    """What the numbers say about one comparison.

    2026-12-25: a shared term is only evidence when there are at least two of them. One rare word in
    common is a coincidence of subject matter, not a duplicate, and treating it as CHECK is what made
    the flag useless: 41 of 46 rows in the 21:36Z feed carried CHECK, including rows whose best match
    was a different story about a different event. Two rare terms in common, with the weight they
    carry, is a topic collision worth reading. The floor is measured, not chosen: on that feed this
    rule separates the rows that share a real subject from the rows that share a word.
    """
    if s['title'] >= 0.50:
        return 'DUP title'
    if s['lead'] >= 0.35:
        return 'DUP lead'
    weight, shared = s.get('weight', 0), len(s.get('shared') or [])
    if weight >= 12 and shared >= 2:
        return 'DUP topic'
    if weight >= 6 and shared >= 2:
        return 'CHECK'
    return None

def rank(s):
    return max(s['title'], s['lead']) + 0.05 * s.get('weight', 0)

def cmd_topic(args, items, df, cut):
    cand = {'title': args.topic, 'lead': args.lead or ''}
    rows = []
    for it in items:
        s = compare(cand, it, df, cut, len(items))
        v = verdict(s)
        if v:
            rows.append((rank(s), v, it, s))
    rows.sort(reverse=True, key=lambda r: r[0])
    print('checked %d published items' % len(items))
    strong = [r for r in rows if r[1] != 'CHECK']
    if strong:
        print('TAKEN: %d published item(s) already cover this topic.' % len(strong))
        for score, v, it, s in strong[:10]:
            print('  %-10s [%s] %s' % (v, it['where'], it['title'][:85]))
            print('      %s' % it['url'])
            print('      shared: %s' % ', '.join(s['shared'][:6]))
        return 1
    if rows:
        print('CHECK: one rare term in common with %d item(s). Read them before writing.' % len(rows))
        for score, v, it, s in rows[:6]:
            print('  [%s] %s' % (it['where'], it['title'][:85]))
            print('      %s' % it['url'])
            print('      shared: %s' % ', '.join(s['shared'][:4]))
        return 2
    print('CLEAR: nothing published covers this topic.')
    return 0

def cmd_audit(args, items, df, cut):
    print('published items:', len(items))
    out = []
    for a, b in itertools.combinations(items, 2):
        if a['url'] == b['url']:
            continue
        s = compare(a, b, df, cut, len(items))
        v = verdict(s)
        if v and v != 'CHECK':
            out.append((rank(s), v, a, b, s))
    out.sort(reverse=True, key=lambda r: r[0])
    print('duplicate pairs:', len(out))
    for score, v, a, b, s in out[:40]:
        print('  %-10s [%s] %s' % (v, a['where'], a['title'][:70]))
        print('             [%s] %s' % (b['where'], b['title'][:70]))
        print('      %s' % a['url'])
        print('      %s' % b['url'])
    return 0

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--topic')
    p.add_argument('--lead', default='')
    p.add_argument('--audit', action='store_true')
    p.add_argument('--cache', default='')
    a = p.parse_args()
    if not a.topic and not a.audit:
        p.error('give --topic "..." or --audit')
    if a.cache and os.path.exists(a.cache):
        items = json.load(open(a.cache, encoding='utf-8'))
        print('estate snapshot:', a.cache, len(items), 'items')
    else:
        items = load_estate()
        if a.cache:
            json.dump(items, open(a.cache, 'w', encoding='utf-8'), ensure_ascii=False)
    df, cut = build_index(items)
    return cmd_topic(a, items, df, cut) if a.topic else cmd_audit(a, items, df, cut)

if __name__ == '__main__':
    sys.exit(main())
