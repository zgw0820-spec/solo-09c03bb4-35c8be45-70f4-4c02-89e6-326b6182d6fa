#!/usr/bin/env bash
# Set-top box (STB) catch-up -> live handoff drill for the news channel.
# Run against a server started with: docker compose up --build -d
#
# Demonstrates every STB rule:
#   1. trial packets can be marked as key-frame head packets (关键帧首包)
#   2. the replay window only holds the last 8 sent packets
#   3. joining without a key-frame in the window -> 409 "try again later"
#   4. catch-up starts at the last key-frame head inside the window
#   5. batches follow send order, at most 3 packets each
#   6. unacked batches are re-fetched as-is, even after window eviction
#   7. only batch-id acks record receipts; double acks are rejected
#   8. an evicted next-packet keeps confirmed receipts and asks to re-join
#   9. the STB joins real-time multicast only after acking the newest packet,
#      including packets that arrive while the last batch is in flight
#  10. per-seq query tells replay delivery apart from live multicast
#  11. the original subscriber ports (port-4/port-5) keep working unchanged
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
CH="ch-news"

c() { curl -sS -H 'Content-Type: application/json' "$@"; echo; }

echo "== 0. clean slate; STB port stb-1 is provisioned on ch-news =="
c -X POST "$BASE/admin/reset"
c "$BASE/"

echo "== 1. join before any key-frame exists -> 409, try again later =="
for SEQ in 1 2 3; do
  c -X POST "$BASE/channels/$CH/packets" \
    -d "{\"seq\": $SEQ, \"payload\": \"plain-$SEQ\"}"
done
c -X POST "$BASE/channels/$CH/stb/join" || true

echo "== 2. send a key-frame head packet, then more trial packets =="
c -X POST "$BASE/channels/$CH/packets" \
  -d '{"seq": 4, "payload": "keyframe-4", "keyframe_first": true}'
for SEQ in 5 6 7 8 9 10; do
  c -X POST "$BASE/channels/$CH/packets" \
    -d "{\"seq\": $SEQ, \"payload\": \"p-$SEQ\"}"
done

echo "== 3. STB joins via the API: anchors at key-frame seq 4 (last keyframe in window) =="
c -X POST "$BASE/channels/$CH/stb/join"

echo "== 4. first batch: up to 3 packets in send order [4,5,6] =="
B1=$(c -X POST "$BASE/channels/$CH/stb/batches")
echo "$B1"
B1_ID=$(echo "$B1" | python3 -c 'import sys,json;print(json.load(sys.stdin)["batch"]["batch_id"])')

echo "== 5. fetch again before acking -> same batch id, identical packets =="
c -X POST "$BASE/channels/$CH/stb/batches"

echo "== 6. acknowledge batch $B1_ID: receipts are recorded now (nothing before the ack) =="
c -X POST "$BASE/channels/$CH/stb/batches/$B1_ID/ack"
echo "   repeated ack -> 409, each batch is recorded exactly once:"
c -X POST "$BASE/channels/$CH/stb/batches/$B1_ID/ack" || true

echo "== 7. next batch [7,8,9]; a NEW packet arrives while it is in flight =="
B2=$(c -X POST "$BASE/channels/$CH/stb/batches")
echo "$B2"
B2_ID=$(echo "$B2" | python3 -c 'import sys,json;print(json.load(sys.stdin)["batch"]["batch_id"])')
# packet 11 arrives before batch [7,8,9] is acknowledged (ack/send concurrency)
c -X POST "$BASE/channels/$CH/packets" -d '{"seq": 11, "payload": "p-11"}'
ACK2=$(c -X POST "$BASE/channels/$CH/stb/batches/$B2_ID/ack")
echo "$ACK2"
echo "   still catching_up: seq 11 existed at ack time and must be replayed first"

echo "== 8. next batch [10,11]; acking it (11 still newest) hands over to live =="
B3=$(c -X POST "$BASE/channels/$CH/stb/batches")
echo "$B3"
B3_ID=$(echo "$B3" | python3 -c 'import sys,json;print(json.load(sys.stdin)["batch"]["batch_id"])')
c -X POST "$BASE/channels/$CH/stb/batches/$B3_ID/ack"

echo "== 9. live multicast: later packets reach the STB immediately; fetch returns no batch =="
c -X POST "$BASE/channels/$CH/packets" -d '{"seq": 12, "payload": "live-12"}'
c -X POST "$BASE/channels/$CH/packets" \
  -d '{"seq": 13, "payload": "live-13", "keyframe_first": true}'
c -X POST "$BASE/channels/$CH/stb/batches"

echo "== 10. query by packet number: replay vs live source =="
for SEQ in 4 11 12 13; do
  c "$BASE/channels/$CH/stb/packets/$SEQ"
done

echo "== 11. subscriber ports still get every trial packet (port-4/port-5), STB stays separate =="
c "$BASE/channels/$CH/packets/12"

echo "== 12. unacked batch survives window eviction (fresh join scenario) =="
# re-join on a brand-new key-frame the STB has never received live
c -X POST "$BASE/channels/$CH/packets" \
  -d '{"seq": 31, "payload": "keyframe-31", "keyframe_first": true}'
for SEQ in 32 33; do
  c -X POST "$BASE/channels/$CH/packets" -d "{\"seq\": $SEQ, \"payload\": \"p-$SEQ\"}"
done
c -X POST "$BASE/channels/$CH/stb/join"
BX=$(c -X POST "$BASE/channels/$CH/stb/batches")   # [31,32,33], left unacked
echo "$BX"
# push the whole batch out of the 8-packet window
for SEQ in $(seq 34 40); do
  c -X POST "$BASE/channels/$CH/packets" -d "{\"seq\": $SEQ, \"payload\": \"p-$SEQ\"}"
done
echo "   same batch re-fetched as-is; packets flagged in_window=false:"
c -X POST "$BASE/channels/$CH/stb/batches"
BX_ID=$(echo "$BX" | python3 -c 'import sys,json;print(json.load(sys.stdin)["batch"]["batch_id"])')
echo "   acking it still records the replay receipts (window no longer needed):"
c -X POST "$BASE/channels/$CH/stb/batches/$BX_ID/ack"

echo "== 13. self-check: gap-free, no duplicates, source labels consistent =="
BASE="$BASE" CH="$CH" python3 - <<'PY'
import json, os, sys, urllib.request

base = os.environ["BASE"]
ch = os.environ["CH"]
with urllib.request.urlopen(f"{base}/channels/{ch}/stb/session") as r:
    sess = json.load(r)
received = sess["received"]
seqs = [x["seq"] for x in received]
ok = seqs == sorted(seqs) and len(seqs) == len(set(seqs))
# every recorded packet must have a matching per-seq source query
for item in received:
    with urllib.request.urlopen(f"{base}/channels/{ch}/stb/packets/{item['seq']}") as r:
        d = json.load(r)
    if d["source"] != item["source"]:
        ok = False
        print("SOURCE MISMATCH", item)
# confirmed receipts from the current session must be a gap-free prefix
anchor = sess["start_keyframe_seq"]
own = sorted(s for s in seqs if s >= anchor)
if own:
    with urllib.request.urlopen(f"{base}/channels/{ch}/stb/packets/{own[-1]}") as r:
        pass
    if own != list(range(anchor, anchor + len(own))):
        ok = False
        print("GAP OR DUP in current session", own)
print("state:", sess["state"], "(catching_up is expected here: the evicted",
      "batch is intentionally left unacked in step 12)")
print("recorded receipts:", len(seqs),
      "| replay:", sum(1 for x in received if x["source"] == "replay"),
      "| live:", sum(1 for x in received if x["source"] == "live"))
print("STB HANDOFF:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
PY

echo
echo "STB drill finished. Interactive docs: $BASE/docs"
