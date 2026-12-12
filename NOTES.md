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
