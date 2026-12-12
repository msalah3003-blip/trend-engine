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
