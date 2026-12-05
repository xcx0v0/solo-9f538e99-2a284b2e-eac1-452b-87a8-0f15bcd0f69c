#!/usr/bin/env bash
# Self-test: run the drill against a live server and assert the outcome.
# Usage: BASE=http://127.0.0.1:8000 ./scripts/selftest.sh
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"

echo "== POST $BASE/exercise/run =="
resp=$(curl -sS -X POST "$BASE/exercise/run")
echo "$resp" | python3 -m json.tool

echo "$resp" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["disk_matches_source"], "disk content does not match /docs"
assert not r["client_pending_after"], "client still has pending blocks"
assert not r["server_dirty_after"], "server still has dirty blocks"
assert len(r["segments"]) == 2, "expected two flush segments"
assert r["segments"][0]["commit_verifier_changed"], "seg1 must see verifier change"
assert r["segments"][1]["rewritten"], "seg2 must still rewrite pre-restart blocks"
print("SELFTEST OK: restart survived, two-segment flush rewrote and persisted all blocks")
'
