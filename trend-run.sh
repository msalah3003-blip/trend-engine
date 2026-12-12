#!/bin/bash
# Invocation: bash trend-run.sh   (needs git and python3 with outbound network)
# Set before running anywhere else: TREND_DIR (default /home/sandbox/trend-run), TREND_LOG
#   (default /tmp/trend-run.log), TOKEN_FILE (default: newest /home/sandbox/.vault/github-publishing-token-*/password)
# Writes: the hub repo data/trends/ - latest.json, history.json, history/<stamp>.json, published.json
# One run of the trend engine outside GitHub Actions. Fresh box safe, run-twice safe.
# Code lives in trend-engine (archive). The copy anyone reads is published to the hub repo:
#   https://msalah3003-blip.github.io/data/trends/latest.json
#   https://msalah3003-blip.github.io/data/trends/history.json
# Needs: git, python3, outbound internet, and the push token in a file:
#   TOKEN_FILE=<path>  (default: newest /home/sandbox/.vault/github-publishing-token-*/password)
# The token is read once, passed to git through environment config (never argv, never a remote URL,
# never written to the repo), and the token file is shredded on exit.
# Exit: 0 pushed or nothing newer to push; non-zero with one "FAIL: reason" line on stdout.
set -u
CODE_URL="https://github.com/msalah3003-blip/trend-engine.git"
HUB_URL="https://github.com/msalah3003-blip/msalah3003-blip.github.io.git"
PUB_PATH="data/trends"
DIR="${TREND_DIR:-/home/sandbox/trend-run}"
LOG="${TREND_LOG:-/tmp/trend-run.log}"
FULL_KEEP=24      # full payload snapshots kept (about 850KB each); the index keeps 168 runs
INDEX_KEEP=168
LEDGER_KEEP=400   # same cap the engine keeps on data/published.json
START=$(date +%s)
fail() { echo "FAIL: $1"; exit "${2:-1}"; }
TF="${TOKEN_FILE:-$(ls -t /home/sandbox/.vault/github-publishing-token-*/password 2>/dev/null | head -1)}"
cleanup() { [ -n "${TF:-}" ] && [ -f "$TF" ] && { shred -u "$TF" 2>/dev/null || rm -f "$TF"; }; }
trap cleanup EXIT
[ -n "$TF" ] && [ -f "$TF" ] || fail "no token file (fetch it with tools vault write-file first)" 2
mkdir -p "$DIR" || fail "cannot create $DIR"
exec 9>"$DIR.lock"; flock -n 9 || fail "another run holds the lock" 4
B64=$(printf 'x-access-token:%s' "$(cat "$TF")" | base64 -w0)
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="http.https://github.com/.extraheader" GIT_CONFIG_VALUE_0="Authorization: Basic $B64"
export GIT_TERMINAL_PROMPT=0
unset B64

# --- the hub workflow, as a second producer while this path still pushes
# The job in the hub runs the same engine and publishes the same files with GITHUB_TOKEN, so it needs
# no personal token and no secret. TREND_DISPATCH=0 turns it off; TREND_DISPATCH_URL points elsewhere.
# While both producers are live, what keeps them from fighting is the hub-newer guard on each side and
# the workflow's own concurrency group - not luck. Order of work: this push, then the dispatch, and
# only after the feed has been seen to move does the push come out.
DISPATCH_URL="${TREND_DISPATCH_URL:-https://api.github.com/repos/msalah3003-blip/msalah3003-blip.github.io/actions/workflows/trends.yml/dispatches}"
dispatch_hub() {
  [ "${TREND_DISPATCH:-1}" = "0" ] && { echo "dispatch: off (TREND_DISPATCH=0)"; return 0; }
  [ -n "${TF:-}" ] && [ -f "$TF" ] || { echo "dispatch: no token file, skipped"; return 0; }
  _code=$(curl -sS -o "$DIR/dispatch.json" -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $(cat "$TF")" \
    -H 'Accept: application/vnd.github+json' \
    -H 'Content-Type: application/json' \
    -d '{"ref":"main"}' "$DISPATCH_URL" 2>>"$LOG") || _code=000
  if [ "$_code" = "204" ]; then
    echo "dispatch: hub workflow queued (204)"
  else
    echo "dispatch: refused ($_code) - see $DIR/dispatch.json"
    return 1
  fi
}

# The hub workflow is the producer now and this script is the scheduler: it queues the job and touches
# nothing. TREND_DISPATCH=0 restores the old path, where this box runs the engine and pushes the feed
# itself - kept because a scheduler that cannot be turned back into a producer is a single point of
# failure. The push is out of the default path because one producer is the point: on 2026-12-12 two of
# them raced and the workflow died on a rebase conflict over generated JSON.
if [ "${TREND_DISPATCH:-1}" != "0" ]; then
  dispatch_hub || fail "dispatch refused - the hub workflow did not queue" 5
  echo "OK: dispatched the hub workflow; nothing published from this box"
  exit 0
fi
gen() { python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['generated_at'])" "$1" 2>/dev/null; }
genin() { python3 -c "import json,sys;print(json.load(sys.stdin)['generated_at'])" 2>/dev/null; }
sync_repo() { # $1 = url, $2 = dir
  if [ -d "$2/.git" ]; then
    cd "$2" || fail "cd $2"
    git fetch -q origin main >>"$LOG" 2>&1 || fail "git fetch failed in $2"
    git reset -q --hard origin/main && git clean -qfd || fail "git reset failed in $2"
  else
    rm -rf "$2"; git clone -q "$1" "$2" >>"$LOG" 2>&1 || fail "git clone failed for $1"
    cd "$2" || fail "cd $2"
  fi
  git config user.name "trend-engine"; git config user.email "trend-engine@users.noreply.github.com"
}

# --- the published ledger, merged additively
# The engine keeps data/published.json inside the clone, and the archive copy is no longer written
# (retired: the hub feed is the only published copy), so without
# this the ledger restarts from the repo's copy on every run. The durable copy lives in the hub repo
# beside the feed. Merging is by post url (then blog+post, then topic+blog): entries are only ever
# added, never replaced by a smaller set, so a run that dies before its push cannot drop what an
# earlier run wrote. The write goes through a temp file and a rename, so a half-written ledger never
# replaces a good one.
merge_ledger() { # $1 hub ledger, $2 local ledger, $3 output path
  python3 - "$1" "$2" "$3" "$LEDGER_KEEP" <<'PY'
import json, os, sys
from datetime import datetime, timezone


def load(path):
    try:
        with open(path) as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {"taken": []}
    except Exception:
        return {"taken": []}


def key(t):
    url = (t.get("url") or "").strip()
    if url:
        return ("url", url)
    post = (t.get("post") or "").strip()
    if post:
        return ("post", (t.get("blog") or "").strip(), post)
    return ("topic", (t.get("topic") or "").strip(), (t.get("blog") or "").strip())


def stamp(t):
    s = t.get("published") or t.get("matched_at") or ""
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return d.timestamp()
    except Exception:
        return 0.0


hub_path, local_path, out_path = sys.argv[1], sys.argv[2], sys.argv[3]
keep = int(sys.argv[4]) if len(sys.argv) > 4 else 400
hub, local = load(hub_path), load(local_path)
hub_taken = [t for t in hub.get("taken") or [] if isinstance(t, dict)]
local_taken = [t for t in local.get("taken") or [] if isinstance(t, dict)]
merged = {}
for t in hub_taken:
    merged.setdefault(key(t), t)
local_keys = {key(t) for t in local_taken}
for t in local_taken:
    merged.setdefault(key(t), t)
taken = sorted(merged.values(), key=stamp, reverse=True)
dropped = max(0, len(taken) - keep)
taken = taken[:keep]
hub_keys = {key(t) for t in hub_taken}


def merge_list(name, keyfn):
    """The skipped and picks lists are history, not a set of live entries: same key, never rewritten."""
    h = [x for x in hub.get(name) or [] if isinstance(x, dict)]
    l = [x for x in local.get(name) or [] if isinstance(x, dict)]
    seen, out = set(), []
    for x in h + l:
        k = keyfn(x)
        if k in seen:
            continue
        seen.add(k)
        out.append(x)
    out.sort(key=lambda x: stamp({"published": x.get("at") or x.get("published") or ""}), reverse=True)
    return h, l, out[:keep]


def skey(x):
    return ("story", (x.get("story_id") or x.get("url") or "").strip(), (x.get("topic") or "").strip())


def pkey(x):
    return ("pick", (x.get("at") or "").strip(), (x.get("story_id") or "").strip(),
            (x.get("topic") or "").strip())


hub_sk, local_sk, skipped = merge_list("skipped", skey)
hub_pk, local_pk, picks = merge_list("picks", pkey)
stamps = [x for x in (hub.get("updated_at"), local.get("updated_at")) if x]
out = {"updated_at": max(stamps, key=lambda x: stamp({"published": x})) if stamps else None,
       "count": len(taken), "taken": taken, "skipped": skipped, "picks": picks}
d = os.path.dirname(out_path)
if d:
    os.makedirs(d, exist_ok=True)
tmp = out_path + ".tmp"
with open(tmp, "w") as f:
    json.dump(out, f, ensure_ascii=False, indent=1)
os.replace(tmp, out_path)
print("ledger: hub %d + local %d -> %d entries (hub-only %d, local-only %d%s)"
      % (len(hub_taken), len(local_taken), len(taken), len(hub_keys - local_keys),
         len(local_keys - hub_keys),
         ", dropped %d past the %d cap" % (dropped, keep) if dropped else ""))
print("ledger: skipped hub %d + local %d -> %d; picks hub %d + local %d -> %d"
      % (len(hub_sk), len(local_sk), len(skipped), len(hub_pk), len(local_pk), len(picks)))
PY
}

# --- 1. the run, in the code repo
sync_repo "$CODE_URL" "$DIR/code"

# seed the published ledger from the hub before the run, so the count is the estate's count and not
# this clone's. Printed at the start of every run, so a report can show it growing across runs.
sync_repo "$HUB_URL" "$DIR/hub"
merge_ledger "$DIR/hub/$PUB_PATH/published.json" "$DIR/code/data/published.json" "$DIR/code/data/published.json"
# seed the previous payload too. Without it the engine compares against whatever data/latest.json the
# code repo was last committed with, which lags the feed by however many runs have happened since, so
# every "new entry" and every route-change count in the payload is measured against the wrong run.
if [ -f "$DIR/hub/$PUB_PATH/latest.json" ]; then
  cp "$DIR/hub/$PUB_PATH/latest.json" "$DIR/code/data/latest.json" \
    || fail "cannot seed the previous payload from the hub"
  echo "previous: seeded from the hub, $(gen "$DIR/code/data/latest.json")"
else
  echo "previous: no hub payload to seed, using the code repo copy $(gen "$DIR/code/data/latest.json")"
fi
cd "$DIR/code" || fail "cd $DIR/code"
OLD=$(gen data/latest.json)
TREND_ENGINE_CACHE_TTL=0 timeout 1500 python3 arabic_run.py >>"$LOG" 2>&1
RC=$?
[ $RC -eq 0 ] || fail "engine exited $RC (see $LOG)" 5
NEW=$(gen data/latest.json)
[ -n "$NEW" ] || fail "latest.json unreadable after run" 6
[ "$NEW" != "$OLD" ] || fail "generated_at did not change ($OLD), refusing to push" 3
N=$(python3 -c "import json;print(len(json.load(open('data/latest.json')).get('items') or []))")
[ "${N:-0}" -gt 0 ] || fail "latest.json has no items, refusing to push" 7
# --- 2. the archive copy in trend-engine is retired (2026-12-09)
# It was written only by a scheduled GitHub Action that stopped firing, and the publishing line read
# the stale file as if it were current. One feed is the source of truth: this run publishes to the hub
# and nothing else. The old address keeps a static notice so a reader gets an answer, not a 404.
echo "archive: retired, not written; the hub feed is the only published copy"
# --- 3. the published copy in the hub repo
sync_repo "$HUB_URL" "$DIR/hub"
# the ledger goes up with the feed, merged the same way: the hub copy is never replaced by less
merge_ledger "$DIR/hub/$PUB_PATH/published.json" "$DIR/code/data/published.json" "$DIR/hub/$PUB_PATH/published.json"
mkdir -p "$PUB_PATH/history"
RH=$(gen "$PUB_PATH/latest.json")
if [ -n "$RH" ] && [[ "$RH" > "$NEW" || "$RH" == "$NEW" ]]; then
  echo "OK: hub already has generated_at $RH (>= ours $NEW), not pushing"; exit 0
fi
cp "$DIR/code/data/latest.json" "$PUB_PATH/latest.json" || fail "cannot copy latest.json to the hub"
STAMP=$(python3 -c "import sys;print(sys.argv[1].replace('-','').replace(':',''))" "$NEW")
cp "$PUB_PATH/latest.json" "$PUB_PATH/history/$STAMP.json"
python3 - "$PUB_PATH" "$FULL_KEEP" "$INDEX_KEEP" "$STAMP" <<'PY' || fail "history index failed"
import json, os, sys
pub, full_keep, index_keep, stamp = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
hdir = os.path.join(pub, "history")
for old in sorted(f for f in os.listdir(hdir) if f.endswith(".json"))[:-full_keep]:
    os.remove(os.path.join(hdir, old))
have = set(os.listdir(hdir))
ipath = os.path.join(pub, "history.json")
try:
    runs = json.load(open(ipath)).get("runs") or []
except Exception:
    runs = []
cur = json.load(open(os.path.join(hdir, stamp + ".json")))
items = cur.get("items") or []
entry = {"generated_at": cur.get("generated_at"), "items": len(items), "snapshot": "history/" + stamp + ".json",
         "top": [{"title": i.get("title"), "score": i.get("score")} for i in items[:5]]}
runs = [r for r in runs if r.get("generated_at") != entry["generated_at"]]
runs.insert(0, entry)
runs = runs[:index_keep]
for r in runs:
    snap = (r.get("snapshot") or "").split("/")[-1]
    if snap not in have:
        r["snapshot"] = None
json.dump({"updated_at": runs[0]["generated_at"] if runs else None,
           "note": "one entry per run; full payloads are kept for the last %d runs, older entries keep the numbers and the top five only" % full_keep,
           "runs": runs}, open(ipath, "w"), ensure_ascii=False, indent=1)
print("history: %d runs in the index, %d full snapshots on disk" % (len(runs), len(have)))
PY
git add "$PUB_PATH"
git diff --cached --quiet && { echo "OK: hub nothing to commit (generated_at $NEW)"; exit 0; }
git commit -q -m "trends: publish $(date -u +%Y-%m-%dT%H:%MZ) ($N items)" >>"$LOG" 2>&1 || fail "hub commit failed"
for i in 1 2 3; do
  git fetch -q origin main >>"$LOG" 2>&1 || fail "git fetch before hub push failed"
  RG=$(git show "origin/main:$PUB_PATH/latest.json" 2>/dev/null | genin)
  if [ -n "$RG" ] && [[ "$RG" > "$NEW" || "$RG" == "$NEW" ]]; then
    echo "OK: hub already has generated_at $RG (>= ours $NEW), not pushing"; exit 0
  fi
  if git push -q origin HEAD:main >>"$LOG" 2>&1; then
    echo "OK: published generated_at $NEW (was $OLD), $N items, in $(( $(date +%s) - START ))s"
    echo "PUBLIC: https://msalah3003-blip.github.io/data/trends/latest.json"
    dispatch_hub || true
    exit 0
  fi
  echo "hub push rejected ($i), rebasing onto the production line" >>"$LOG"
  git pull -q --rebase origin main >>"$LOG" 2>&1 || { git rebase --abort 2>/dev/null; fail "rebase failed"; }
  sleep 5
done
fail "hub push rejected 3 times"
