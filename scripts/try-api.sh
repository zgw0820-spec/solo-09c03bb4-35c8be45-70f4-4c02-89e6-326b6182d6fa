#!/usr/bin/env bash
# End-to-end drill against a running server (docker compose up first).
# Covers: selection, delayed receipts, simulated failures, table swap with
# auto-backfill, retry, packet delivery/query, and the exact-once check.
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"

c() { curl -sS -H 'Content-Type: application/json' "$@"; echo; }

echo "== 0. reset to a clean drill =="
c -X POST "$BASE/admin/reset"

echo "== 1. initial state: 2 free slots, 3 channels, all software =="
c "$BASE/state"

echo "== 2. select two accelerated channels (installs occupy slots at acceptance) =="
c -X PUT "$BASE/selection" -d '{"channels": ["ch-sports", "ch-news"]}'
c "$BASE/slots"

echo "== 3. selecting three is rejected (only two hardware slots) =="
c -X PUT "$BASE/selection" -d '{"channels": ["ch-sports", "ch-news", "ch-movies"]}'

echo "== 4. manager does not wait for receipts: inject a packet while pending -> software =="
c -X POST "$BASE/channels/ch-sports/packets" -d '{"seq": 1, "payload": "before-ack"}'

echo "== 5. acknowledge both installs successfully -> hardware forwarding =="
for OP in $(c "$BASE/operations?pending_only=true" | python3 -c 'import sys,json;print(*[o["op_id"] for o in json.load(sys.stdin)])'); do
  c -X POST "$BASE/operations/$OP/ack" -d '{"success": true, "note": "programmed"}'
done
c "$BASE/channels"

echo "== 6. hardware packet: one receipt per subscriber port =="
c -X POST "$BASE/channels/ch-sports/packets" -d '{"seq": 2, "payload": "on-hardware"}'

echo "== 7. swap table: keep ch-news, withdraw ch-sports, queue ch-movies =="
c -X PUT "$BASE/selection" -d '{"channels": ["ch-news", "ch-movies"]}'
c "$BASE/state"

echo "== 8. simulate a FAILED withdraw: entry and slot stay, channel stays hardware =="
WD_OP=$(c "$BASE/channels/ch-sports" | python3 -c 'import sys,json;print(json.load(sys.stdin)["op_id"])')
c -X POST "$BASE/operations/$WD_OP/ack" -d '{"success": false, "note": "ASIC busy"}'
c "$BASE/channels/ch-sports"

echo "== 9. retry the withdraw and succeed: slot frees, ch-movies auto-backfills =="
WD_OP=$(c -X POST "$BASE/channels/ch-sports/retry-withdraw" | python3 -c 'import sys,json;print(json.load(sys.stdin)["op_id"])')
c -X POST "$BASE/operations/$WD_OP/ack" -d '{"success": true}'
c "$BASE/channels/ch-movies"

echo "== 10. simulate a FAILED install of ch-movies, then retry =="
INST_OP=$(c "$BASE/channels/ch-movies" | python3 -c 'import sys,json;print(json.load(sys.stdin)["op_id"])')
c -X POST "$BASE/operations/$INST_OP/ack" -d '{"success": false, "note": "table memory error"}'
c -X POST "$BASE/channels/ch-movies/retry-install"
INST_OP=$(c "$BASE/channels/ch-movies" | python3 -c 'import sys,json;print(json.load(sys.stdin)["op_id"])')
c -X POST "$BASE/operations/$INST_OP/ack" -d '{"success": true}'

echo "== 11. final slot layout: ch-news + ch-movies in hardware, ch-sports software =="
c "$BASE/slots"
c "$BASE/channels"

echo "== 12. packets after the swap take the new paths; query by number =="
c -X POST "$BASE/channels/ch-sports/packets" -d '{"seq": 3, "payload": "now-software"}'
c -X POST "$BASE/channels/ch-movies/packets" -d '{"seq": 1, "payload": "now-hardware"}'
c "$BASE/channels/ch-sports/packets/3"
c "$BASE/channels/ch-movies/packets/1"
c "$BASE/packets"

echo "== 13. exact-once self-check (one receipt per subscriber, unique ports) =="
BASE="$BASE" python3 - <<'PY'
import json, os, sys, urllib.request

with urllib.request.urlopen(os.environ["BASE"] + "/packets") as resp:
    pkts = json.load(resp)

ok = True
for p in pkts:
    ports = [r["subscriber_port"] for r in p["receipts"]]
    same_path = len({r["path"] for r in p["receipts"]}) == 1
    if len(ports) != len(set(ports)) or not same_path:
        ok = False
        print("BAD PACKET", p["channel"], p["seq"])
    print(f'{p["channel"]}#{p["seq"]}: {len(ports)} receipts, '
          f'path={p["forwarding"]}, slot={p["slot"]}')
print("EXACT-ONCE:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
PY

echo "== 14. event log =="
c "$BASE/events"
echo
echo "Drill finished. Interactive docs: $BASE/docs"
