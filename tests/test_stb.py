"""State-machine tests for the news-channel set-top box (STB) access port.

Covers (see README "机顶盒接入口"):
  * key-frame head marking and the 8-packet replay window
  * API join: start at the last key-frame head inside the window, 409 otherwise
  * batches of at most 3 packets in send order; unacked batches re-fetched
    as-is even after window eviction
  * ack-by-batch-id records receipts, each batch exactly once
  * evicted next-packet -> keep confirmed receipts, ask to re-join
  * join live only after acknowledging the then-newest packet; concurrent
    sends during ack handoff never lose/duplicate/reorder packets
  * per-seq delivery source query: replay vs live
  * original subscriber ports keep receiving every trial packet unchanged
"""
import threading
import unittest

from app.engine import (
    BATCH_ACKED,
    SRC_LIVE,
    SRC_REPLAY,
    STB_CATCHING_UP,
    STB_LIVE,
    ConflictError,
    EngineError,
    MulticastEngine,
    NotFoundError,
)

PROVISIONED = {
    "ch-sports": ["port-1", "port-2", "port-3"],
    "ch-news": ["port-4", "port-5"],
    "ch-movies": ["port-6", "port-7", "port-8"],
}
STB_PORTS = {"ch-news": "stb-1"}
NEWS = "ch-news"


def make_engine(window: int = 8, batch: int = 3):
    return MulticastEngine(
        PROVISIONED, stb_ports=STB_PORTS,
        replay_window_size=window, batch_size=batch,
    )


def send(eng, seq, keyframe=False, payload=""):
    return eng.send_packet(NEWS, seq, payload or f"p{seq}", keyframe_first=keyframe)


def seqs_of(fetch_view):
    return [p["seq"] for p in fetch_view["batch"]["packets"]]


def bid_of(fetch_view):
    return fetch_view["batch"]["batch_id"]


class JoinTests(unittest.TestCase):
    def test_no_stb_port_on_other_channels(self):
        eng = make_engine()
        send(eng, 1, keyframe=True)
        with self.assertRaises(EngineError):
            eng.stb_join("ch-sports")
        with self.assertRaises(NotFoundError):
            eng.stb_join("nope")

    def test_join_without_keyframe_refused_try_again_later(self):
        eng = make_engine()
        for seq in range(1, 5):
            send(eng, seq)  # no key-frame head anywhere
        with self.assertRaises(ConflictError) as ctx:
            eng.stb_join(NEWS)
        self.assertIn("try again later", str(ctx.exception))
        # after a key-frame head is sent, the join succeeds
        send(eng, 5, keyframe=True)
        view = eng.stb_join(NEWS)
        self.assertEqual(view["state"], STB_CATCHING_UP)
        self.assertEqual(view["start_keyframe_seq"], 5)
        self.assertEqual(view["cursor_seq"], 5)

    def test_join_starts_at_last_keyframe_in_window(self):
        eng = make_engine()
        send(eng, 1, keyframe=True)   # keyframe, oldest
        for seq in range(2, 6):
            send(eng, seq)
        send(eng, 6, keyframe=True)   # latest keyframe -> join anchor
        view = eng.stb_join(NEWS)
        self.assertEqual(view["start_keyframe_seq"], 6)
        self.assertEqual(view["replay_window"], [1, 2, 3, 4, 5, 6])

    def test_keyframe_outside_window_cannot_anchor_join(self):
        eng = make_engine()
        send(eng, 1, keyframe=True)
        for seq in range(2, 11):   # window now holds seq 3..10 (8 packets)
            send(eng, seq)
        self.assertEqual(eng._replay_windows[NEWS], [3, 4, 5, 6, 7, 8, 9, 10])
        with self.assertRaises(ConflictError):
            eng.stb_join(NEWS)  # seq 1 keyframe already evicted
        send(eng, 11, keyframe=True)
        self.assertEqual(eng.stb_join(NEWS)["start_keyframe_seq"], 11)


class BatchTests(unittest.TestCase):
    def _joined_engine(self, n=10, keyframes=(1, 5)):
        eng = make_engine()
        for seq in range(1, n + 1):
            send(eng, seq, keyframe=seq in keyframes)
        eng.stb_join(NEWS)  # anchors at seq 5
        return eng

    def test_batches_max_three_in_send_order(self):
        eng = self._joined_engine(n=10)  # anchor 5, packets 5..10 to replay
        first = eng.stb_fetch_batch(NEWS)
        self.assertEqual(seqs_of(first), [5, 6, 7])
        second = eng.stb_fetch_batch(NEWS)  # ack first, then next batch
        # fetching again without acking must return the SAME batch
        self.assertEqual(seqs_of(second), [5, 6, 7])
        self.assertEqual(second["batch"]["batch_id"], first["batch"]["batch_id"])
        eng.stb_ack_batch(NEWS, first["batch"]["batch_id"])
        third = eng.stb_fetch_batch(NEWS)
        self.assertEqual(seqs_of(third), [8, 9, 10])
        # last batch reaches the live edge: cursor becomes None but still
        # catching_up until the ack
        self.assertIsNone(third["session"]["cursor_seq"])
        self.assertEqual(third["session"]["state"], STB_CATCHING_UP)

    def test_unacked_batch_refetched_as_is_after_eviction(self):
        eng = make_engine(window=8, batch=3)
        for seq in range(1, 9):
            send(eng, seq, keyframe=(seq == 1))
        eng.stb_join(NEWS)
        batch = eng.stb_fetch_batch(NEWS)       # [1,2,3], left unacked
        self.assertEqual(seqs_of(batch), [1, 2, 3])
        # 6 more packets push seq 1..3 out of the 8-packet window
        for seq in range(9, 15):
            send(eng, seq)
        self.assertNotIn(1, eng._replay_windows[NEWS])
        again = eng.stb_fetch_batch(NEWS)       # still the exact same batch
        self.assertEqual(again["batch"]["batch_id"], batch["batch"]["batch_id"])
        self.assertEqual(seqs_of(again), [1, 2, 3])
        flags = {p["seq"]: p["in_window"] for p in again["batch"]["packets"]}
        self.assertEqual(flags, {1: False, 2: False, 3: False})

    def test_ack_records_receipts_and_repeated_ack_rejected(self):
        eng = self._joined_engine(n=7)  # anchor 5: replay 5,6,7
        b1 = eng.stb_fetch_batch(NEWS)
        self.assertEqual(seqs_of(b1), [5, 6, 7])
        # nothing recorded before the ack
        self.assertEqual(eng.stb_session_view(NEWS)["received_count"], 0)
        view = eng.stb_ack_batch(NEWS, b1["batch"]["batch_id"])
        self.assertEqual(
            [(r["seq"], r["source"]) for r in view["received"]],
            [(5, SRC_REPLAY), (6, SRC_REPLAY), (7, SRC_REPLAY)],
        )
        # repeated ack does not record anything a second time
        with self.assertRaises(ConflictError):
            eng.stb_ack_batch(NEWS, b1["batch"]["batch_id"])
        self.assertEqual(eng.stb_session_view(NEWS)["received_count"], 3)
        with self.assertRaises(NotFoundError):
            eng.stb_ack_batch(NEWS, 999)

    def test_evicted_next_packet_keeps_receipts_and_asks_rejoin(self):
        eng = make_engine(window=8, batch=3)
        for seq in range(1, 9):
            send(eng, seq, keyframe=(seq == 1))
        eng.stb_join(NEWS)
        b1 = eng.stb_fetch_batch(NEWS)        # [1,2,3]
        eng.stb_ack_batch(NEWS, bid_of(b1))  # confirmed receipts 1,2,3
        # advance the window so the next needed packet (4) gets evicted
        for seq in range(9, 14):
            send(eng, seq)                    # window: 6..13
        self.assertNotIn(4, eng._replay_windows[NEWS])
        with self.assertRaises(ConflictError) as ctx:
            eng.stb_fetch_batch(NEWS)
        self.assertIn("re-join", str(ctx.exception))
        # confirmed receipts are retained
        kept = eng.stb_session_view(NEWS)
        self.assertEqual(
            sorted(r["seq"] for r in kept["received"]), [1, 2, 3]
        )
        # a fresh keyframe lets the STB re-join; old receipts stay recorded
        send(eng, 14, keyframe=True)
        rejoin = eng.stb_join(NEWS)
        self.assertEqual(rejoin["start_keyframe_seq"], 14)
        self.assertEqual(
            sorted(r["seq"] for r in rejoin["received"]), [1, 2, 3]
        )

    def test_fetch_without_join_rejected(self):
        eng = make_engine()
        send(eng, 1, keyframe=True)
        with self.assertRaises(ConflictError):
            eng.stb_fetch_batch(NEWS)
        with self.assertRaises(NotFoundError):
            eng.stb_session_view(NEWS)


class LiveHandoffTests(unittest.TestCase):
    def test_live_only_after_acking_the_newest_packet(self):
        eng = make_engine()
        for seq in range(1, 7):
            send(eng, seq, keyframe=(seq == 1))
        eng.stb_join(NEWS)
        b1 = eng.stb_fetch_batch(NEWS)   # [1,2,3]
        eng.stb_ack_batch(NEWS, bid_of(b1))
        b2 = eng.stb_fetch_batch(NEWS)   # [4,5,6] -> newest packet at fetch time
        # a packet arrives while b2 is in flight (ack and send concurrent)
        send(eng, 7)
        eng.stb_ack_batch(NEWS, bid_of(b2))
        sess = eng.stb_session_view(NEWS)
        # not live yet: seq 7 was already sent at ack time and must be replayed
        self.assertEqual(sess["state"], STB_CATCHING_UP)
        self.assertEqual(sess["cursor_seq"], 7)
        b3 = eng.stb_fetch_batch(NEWS)
        self.assertEqual(seqs_of(b3), [7])
        eng.stb_ack_batch(NEWS, b3["batch"]["batch_id"])
        self.assertEqual(eng.stb_session_view(NEWS)["state"], STB_LIVE)
        # packets sent afterwards arrive via real-time multicast immediately
        send(eng, 8)
        send(eng, 9)
        sess = eng.stb_session_view(NEWS)
        sources = {r["seq"]: r["source"] for r in sess["received"]}
        self.assertEqual(sources[6], SRC_REPLAY)
        self.assertEqual(sources[7], SRC_REPLAY)
        self.assertEqual(sources[8], SRC_LIVE)
        self.assertEqual(sources[9], SRC_LIVE)
        # once live, fetching a batch reports "nothing to replay"
        view = eng.stb_fetch_batch(NEWS)
        self.assertIsNone(view["batch"])
        self.assertEqual(view["session"]["state"], STB_LIVE)

    def test_delivery_source_queryable_by_seq(self):
        eng = make_engine()
        for seq in range(1, 5):
            send(eng, seq, keyframe=(seq == 3))
        eng.stb_join(NEWS)  # anchor 3; seq 1-2 predate the join and stay unreceived
        b = eng.stb_fetch_batch(NEWS)  # [3,4], newest packets at ack time
        eng.stb_ack_batch(NEWS, bid_of(b))
        self.assertEqual(eng.stb_session_view(NEWS)["state"], STB_LIVE)
        send(eng, 5)  # after handoff -> real-time multicast
        self.assertEqual(eng.stb_packet_delivery(NEWS, 3)["source"], SRC_REPLAY)
        self.assertEqual(eng.stb_packet_delivery(NEWS, 4)["source"], SRC_REPLAY)
        self.assertEqual(eng.stb_packet_delivery(NEWS, 5)["source"], SRC_LIVE)
        # packet sent before the join anchor: exists, but never received by STB
        self.assertIsNone(eng.stb_packet_delivery(NEWS, 1)["source"])
        # a packet that was never sent -> 404
        with self.assertRaises(NotFoundError):
            eng.stb_packet_delivery(NEWS, 404)

    def test_full_catchup_is_gap_free_and_exactly_once(self):
        eng = make_engine()
        total = 20
        for seq in range(1, total + 1):
            send(eng, seq, keyframe=(seq in (1, 13)))
        eng.stb_join(NEWS)  # anchor 13 (keyframe 1 already left the 8-window)
        self.assertEqual(eng.stb_session_view(NEWS)["start_keyframe_seq"], 13)
        while True:
            view = eng.stb_fetch_batch(NEWS)
            if view["batch"] is None:
                break
            eng.stb_ack_batch(NEWS, view["batch"]["batch_id"])
            if eng.stb_session_view(NEWS)["state"] == STB_LIVE:
                break
        # more live traffic after handoff
        for seq in range(total + 1, total + 6):
            send(eng, seq)
        sess = eng.stb_session_view(NEWS)
        seqs = [r["seq"] for r in sess["received"]]
        self.assertEqual(seqs, list(range(13, total + 6)))  # no gap, no dup, ordered
        self.assertEqual(len(seqs), len(set(seqs)))
        self.assertEqual(
            [r["source"] for r in sess["received"] if r["seq"] <= total],
            [SRC_REPLAY] * (total - 13 + 1),
        )
        self.assertEqual(
            [r["source"] for r in sess["received"] if r["seq"] > total],
            [SRC_LIVE] * 5,
        )

    def test_concurrent_sends_and_acks_hand_off_cleanly(self):
        eng = make_engine()
        for seq in range(1, 7):
            send(eng, seq, keyframe=(seq == 1))
        eng.stb_join(NEWS)
        errors = []

        def worker_send():
            try:
                for seq in range(7, 60):
                    send(eng, seq, keyframe=(seq % 10 == 0))
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        t = threading.Thread(target=worker_send)
        t.start()
        # drive catch-up concurrently; re-join whenever eviction asks us to
        rejoins = 0
        while True:
            try:
                view = eng.stb_fetch_batch(NEWS)
            except ConflictError:
                send(eng, 1000 + rejoins, keyframe=True)
                eng.stb_join(NEWS)
                rejoins += 1
                continue
            if view["batch"] is None:
                break
            eng.stb_ack_batch(NEWS, view["batch"]["batch_id"])
        t.join()
        self.assertEqual(errors, [])
        # drain whatever was sent during the join, then verify final state
        sess = eng.stb_session_view(NEWS)
        self.assertEqual(sess["state"], STB_LIVE)
        own = sorted(r["seq"] for r in sess["received"]
                     if r["seq"] >= sess["start_keyframe_seq"])
        order = eng._send_order[NEWS]
        start_idx = order.index(sess["start_keyframe_seq"])
        self.assertEqual(own, sorted(order[start_idx:]))  # gap-free, no dup
        # every seq has exactly one recorded source
        self.assertEqual(len(own), len(set(own)))

    def test_original_subscriber_ports_unaffected_by_stb(self):
        eng = make_engine()
        pkt = send(eng, 1, keyframe=True)
        # subscriber receipts still go to port-4/port-5, STB port not mixed in
        self.assertEqual(
            sorted(r["subscriber_port"] for r in pkt["receipts"]),
            ["port-4", "port-5"],
        )
        eng.stb_join(NEWS)
        b = eng.stb_fetch_batch(NEWS)
        eng.stb_ack_batch(NEWS, bid_of(b))
        pkt2 = send(eng, 2)
        self.assertEqual(
            sorted(r["subscriber_port"] for r in pkt2["receipts"]),
            ["port-4", "port-5"],
        )
        # packet view carries both the subscriber receipts and STB delivery
        view = eng.get_packet(NEWS, 1)
        self.assertTrue(view["keyframe_first"])
        self.assertEqual(view["stb_delivery"]["source"], SRC_REPLAY)
        self.assertEqual(view["stb_delivery"]["stb_port"], "stb-1")
        view2 = eng.get_packet(NEWS, 2)
        self.assertFalse(view2["keyframe_first"])
        self.assertEqual(view2["stb_delivery"]["source"], SRC_LIVE)

    def test_rejoin_never_double_counts_confirmed_receipts(self):
        eng = make_engine()
        for seq in range(1, 9):
            send(eng, seq, keyframe=(seq in (1, 5)))
        eng.stb_join(NEWS)  # anchor 5
        b = eng.stb_fetch_batch(NEWS)   # [5,6,7]
        eng.stb_ack_batch(NEWS, bid_of(b))
        # evict 8.. by more sends, then re-join at a newer keyframe
        for seq in range(9, 14):
            send(eng, seq)
        send(eng, 14, keyframe=True)
        view = eng.stb_join(NEWS)
        # old confirmed receipts remain, each still exactly one entry
        seqs = [r["seq"] for r in view["received"]]
        self.assertEqual(sorted(seqs), [5, 6, 7])
        # re-fetching the new session's first batch and acking adds no dup
        b2 = eng.stb_fetch_batch(NEWS)
        self.assertEqual(seqs_of(b2), [14])
        view = eng.stb_ack_batch(NEWS, bid_of(b2))
        seqs = [r["seq"] for r in view["received"]]
        self.assertEqual(sorted(seqs), [5, 6, 7, 14])
        self.assertEqual(len(seqs), len(set(seqs)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
