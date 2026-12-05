#!/usr/bin/env bash
# Self-test: run the drill against a live server and assert both the
# batching behaviour and the write-back outcome.  Needs curl + python3.
# Usage: BASE=http://127.0.0.1:8000 ./scripts/selftest.sh
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"

echo "== POST $BASE/exercise/run =="
resp=$(curl -sS -X POST "$BASE/exercise/run")
echo "$resp" | python3 -m json.tool

echo "== assert exercise phases =="
echo "$resp" | python3 -c '
import json, sys
r = json.load(sys.stdin)
p = r["phase_restart"]
assert r["disk_matches_source"], "disk content does not match sources"
assert r["all_phases_ok"], "one or more drill phases failed"
assert not r["client_pending_after"], "client still has pending blocks"
assert not r["server_dirty_after"], "server still has dirty blocks"
assert len(p["segments"]) == 2, "expected two restart flush segments"
assert p["segments"][0]["commit_verifier_changed"], \
    "seg1 must see the verifier change"
assert p["segments"][1]["rewritten"], \
    "seg2 must still rewrite pre-restart blocks"
assert r["phase_burst_merge"]["round_ids"], "burst had no round"
assert len(r["phase_burst_merge"]["round_ids"]) == 1, \
    "overlapping COMMITs must share one round"
assert r["phase_burst_merge"]["syncs"] == 1, \
    "overlapping COMMITs must share one fsync"
assert r["phase_burst_merge"]["blocks_flushed"] == \
    len(r["phase_burst_merge"]["persisted_blocks"]), \
    "overlapping blocks must be written once"
assert r["phase_idle_lone_commit"]["syncs"] == 1, \
    "idle lone COMMIT must still sync once"
assert r["phase_queued_during_sync"]["syncs"] == 2, \
    "in-flight COMMIT + queued wave = two fsyncs"
assert len(r["phase_queued_during_sync"]["queued_round_ids"]) == 1, \
    "COMMITs queued mid-sync must share the next round"
assert r["phase_write_during_sync"]["persisted"] == [], \
    "mid-sync write must be deferred, not claimed persisted"
assert r["phase_write_during_sync"]["deferred"], "no deferred block reported"
assert r["phase_failed_flush"]["failed_commits"], "no failed COMMIT reported"
assert r["phase_failed_flush"]["retry_persisted"], "retry persisted nothing"
print("SELFTEST OK: restart survived; merged COMMITs share one fsync; "
      "mid-sync writes deferred; failed round retried")
'

echo "== /stats consistency (commits vs successful syncs) =="
stats=$(curl -sS "$BASE/stats")
echo "$stats" | python3 -c '
import json, sys
s = json.load(sys.stdin)
assert s["syncs"] <= s["rounds"] <= s["commits"], \
    "expected syncs <= rounds <= commits, got %r" % s
assert s["syncs"] == s["rounds"] - s["failed_rounds"] - s["empty_rounds"], \
    "每轮要么一次 fsync、要么失败、要么为空: %r" % s
assert s["commits_ok"] + s["commits_failed"] == s["commits"], \
    "COMMIT outcomes must add up: %r" % s
assert s["commits_failed"] >= 1, "no failed COMMIT recorded"
assert s["requests"] == s["writes"] + s["commits"] + s["reads"], \
    "request breakdown must add up: %r" % s
assert s["failed_rounds"] >= 1, "failed-round injection did not run"
assert s["pending_commits"] == 0, "COMMIT queue did not drain"
assert not s["dirty_blocks"], "dirty blocks left after the drill"
print("STATS OK: %d commits -> %d rounds -> %d syncs, %d blocks flushed once, "
      "%d failed round(s)"
      % (s["commits"], s["rounds"], s["syncs"], s["blocks_flushed"],
         s["failed_rounds"]))
'
