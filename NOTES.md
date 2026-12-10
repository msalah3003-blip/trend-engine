# Maintenance notes

Not a changelog. Things a person picking this repo up has to know that the code does not say.

## A push credential is sitting in a git config on the box

A fine-grained GitHub token with **push on this repository** is stored in plain text in
`/home/sandbox/replay/repo/.git/config`, inside that clone's remote URL. It is not in the vault, it
has no expiry date recorded here, and nothing rotates it.

- Never copy the value into another file, a commit, a message, a log or a report. Point at the
  location instead, as this note does.
- Any script that needs to push here can read it from that file, build an `http.extraheader`
  `Authorization: Basic` value from `x-access-token:<token>`, and never put it in argv or a remote
  URL.
- **To do in a maintenance session, with the owner:** issue a new token, put it in the vault as a
  login item, switch the push path to `tools vault write-file`, and revoke the old one.

## The engine pass resets its own clone

`trend-engine.sh` runs `git reset --hard origin/main` and `git clean -fd` in the code clone at the
start of every pass. An unpushed local commit there is gone at the next pass, so a change has to be
pushed before the pass runs, not after.
