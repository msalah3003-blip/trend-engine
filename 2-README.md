# Trend Engine

A monitoring system for what is rising across fields, languages and platforms. Free sources only,
no API keys, no server: GitHub Actions runs it on a schedule and commits the data, GitHub Pages
serves the dashboard.

- Dashboard: https://msalah3003-blip.github.io/trend-engine/
- Feed for the app: https://msalah3003-blip.github.io/trend-engine/data/latest.json
- History: data/topics.json (per-topic score and rank over runs) and data/history/YYYY-MM-DD.json

## What it reads (all keyless)

Google Trends daily RSS in 20 geographies, Google News RSS in 14 editions (Arabic: Egypt, Saudi,
UAE; English: US, UK, India, Nigeria; plus DE, FR, ES, BR, TR, JP, ID), Apple charts (apps, music,
books, podcasts) in 18 country/chart pairs, Hacker News, GitHub trending, CoinGecko, arXiv, PubMed,
and Wikipedia top articles in 12 languages.

Per topic it then measures Wikipedia pageviews in up to three languages (24h vs the prior 7-day
median and the slope), Google News article and outlet counts in English and Arabic, GDELT article
lists for the top few, sentiment and headline frames over the headlines it actually fetched.

## How it ranks

score = 100 * sum(weight * component) / sum(weight of available components)

reach 0.32, sustained direction 0.18, velocity 0.12, volume 0.08, competition 0.10, unused angle
0.08, property fit 0.07, Arabic language demand 0.05.

Every component stores its own raw numbers and the endpoint it came from, with the time it was
read. Direction needs at least two runs: on a first run the topic says so instead of pretending.

**The current ordering is provisional.** The reach component still lets single-market search spikes
rank above multi-market subjects; weights are being tuned until that stops.

## What it cannot see

Reddit (403 from datacenter IPs, needs a free OAuth app), YouTube (needs a free API key), X,
TikTok, Instagram, Google search volume beyond the daily RSS, paid traffic estimates, Spotify
charts. A source that does not answer is listed as failed in the JSON, and the list is shorter.
