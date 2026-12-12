# Maintenance notes

Not a changelog. Things a person picking this repo up has to know that the code does not say.

## A plaintext push credential was left in a git config on the run box

A fine-grained GitHub token with **push on this repository** was stored in plain text in
`/home/sandbox/replay/repo/.git/config`, inside that clone's remote URL: not in the vault, no expiry
recorded here, nothing rotating it. Treat it as compromised. Do not read it, copy it, or build a push
from it.

- The push path is the vault: `tools vault write-file` writes the login `GitHub publishing token
  (m.salah3003)` to a 0600 file, `trend-run.sh` reads it into a `GIT_CONFIG` `http.extraheader`
  (`Authorization: Basic`, `x-access-token:<token>`), never argv, never a remote URL, and shreds the
  file on exit. That token carries contents write on this repo (measured 2026-12-12).
- **Open, with the owner:** revoke that plaintext token in GitHub, and delete the clone at
  `/home/sandbox/replay/repo` or rewrite its remote to a token-free URL. Nothing in this repo reads it.

## The engine pass resets its own clone

`trend-engine.sh` runs `git reset --hard origin/main` and `git clean -fd` in the code clone at the
start of every pass. An unpushed local commit there is gone at the next pass, so a change has to be
pushed before the pass runs, not after.

## The workspace git remote cannot be changed from inside the sandbox

`git remote set-url` and every other remote change are refused by the harness:
`Blocked: The workspace git remote is managed by setup. Do not add, remove, rename, or change git
remotes from the agent shell.` Editing `.git/config` by hand would be the same act through another
door, so it is not a workaround. Consequences:

- A credential already embedded in a remote URL cannot be removed from inside. The only fix available
  from here is to rotate it at GitHub; the URL can be rewritten by whoever owns the box setup.
- Keep credentials out of remote URLs from the start: read the token from the vault into
  `http.extraheader` (what `trend-run.sh` does), never into the URL.

## A test that looks like it checks the credential but does not

`git ls-remote` against a public repository answers **without authentication**, so it returns refs with
a wrong token and with no token at all. Measured 2026-12-12 on this repo: a deliberately bogus token and
no credential both returned `refs/heads/main`. So an `ls-remote` success says nothing about whether the
credential in a URL is live.

To test a credential, call something that requires it:

```sh
T=<token>   # read it out of the URL, never echo it
curl -s -o /dev/null -w 'user=%{http_code}\n' -H "Authorization: Bearer $T" https://api.github.com/user
# 200 = live, 401 = dead. Then a write probe for scope:
curl -s -o /dev/null -w 'blob=%{http_code}\n' -X POST -H "Authorization: Bearer $T" \
  -H 'Content-Type: application/json' -d '{"content":"x","encoding":"utf-8"}' \
  https://api.github.com/repos/msalah3003-blip/trend-engine/git/blobs
# 201 = can write here, 403 = live but no write scope on this repo
```

## Generated files are rebuilt, not merged

The hub feed has more than one producer over a day, so a push can always lose the race. On
2026-12-12T22:17Z the hub workflow's commit step rebased onto the hub and hit conflicts in four
generated files at once - `data/trends/latest.json`, `data/trends/history.json`,
`data/trends/state/topics.json`, `data/trends/state/translations.json` - and the job died with
`##[error]rebase conflict` after the publish step had already succeeded. Rebasing generated JSON
conflicts every time, and a retry conflicts again.

The rule, in `.github/workflows/trends.yml` of `msalah3003-blip/msalah3003-blip.github.io`: a rejected
push throws our commit away, resets onto the hub, and **rebuilds** the files from the same payload.
Generated files are rebuilt, never merged. If you find yourself resolving a conflict in a file this
engine wrote, the design is being undone.

## The box is a scheduler, not a producer

`trend-run.sh` dispatches the hub workflow and exits; it no longer writes the feed. One writer for the
repo is the point - two producers is how the rebase conflict above happened. `TREND_DISPATCH=0` puts
the old engine-and-push path back, and it exists as a rollback, not as a normal option.

## Platform note, not ours: the cron drops slots

GitHub's scheduler dropped the 22:17Z slot on 2026-12-12 (no run with `event=schedule` at all), and
the hourly `17 * * * *` had fired only seven times in four days before that. One dropped slot is the
platform. Nothing here depends on the cron: the external timer dispatches, and the cron is a backstop.
