"""State-machine unit tests for the two-slot multicast engine (stdlib unittest)."""
import unittest

from app.engine import (
    ABSENT,
    FAILED,
    INSTALLED,
    INSTALL_FAILED,
    INSTALLING,
    PENDING,
    SUCCEEDED,
    WITHDRAWING,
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


def make_engine():
    return MulticastEngine(PROVISIONED, slot_count=2)


class InitialStateTests(unittest.TestCase):
    def test_initial(self):
        eng = make_engine()
        snap = eng.snapshot()
        self.assertEqual(snap["hardware_slots"], 2)
        self.assertTrue(all(s["state"] == "free" for s in snap["slots"]))
        self.assertEqual(snap["selected_channels"], [])
        for ch in snap["channels"]:
            self.assertEqual(ch["table_state"], ABSENT)
            self.assertEqual(ch["forwarding"], "software")
            self.assertIsNone(ch["slot"])


class SelectionTests(unittest.TestCase):
    def test_select_starts_pending_installs_and_occupies_slots(self):
        eng = make_engine()
        result = eng.select(["ch-sports", "ch-news"])
        self.assertEqual(len(result["installs_started"]), 2)
        snap = eng.snapshot()
        # slots occupied from acceptance, before any receipt
        self.assertEqual(len(snap["pending_operations"]), 2)
        self.assertTrue(all(s["state"] == INSTALLING for s in snap["slots"]))
        for ch in snap["channels"]:
            if ch["channel"] in ("ch-sports", "ch-news"):
                self.assertEqual(ch["table_state"], INSTALLING)
                self.assertEqual(ch["forwarding"], "software")  # not confirmed yet

    def test_too_many_selected_rejected(self):
        eng = make_engine()
        with self.assertRaises(EngineError):
            eng.select(["ch-sports", "ch-news", "ch-movies"])

    def test_unknown_and_duplicate_rejected(self):
        eng = make_engine()
        with self.assertRaises(NotFoundError):
            eng.select(["ch-sports", "nope"])
        with self.assertRaises(EngineError):
            eng.select(["ch-sports", "ch-sports"])

    def test_third_channel_queued_software_until_slot_frees(self):
        eng = make_engine()
        # fill both slots and confirm the entries
        eng.select(["ch-sports", "ch-news"])
        for op in eng.list_operations():
            eng.acknowledge(op["op_id"], True)
        # replace selection: news out (withdraw), movies in (queued behind the lease)
        eng.select(["ch-sports", "ch-movies"])
        snap = eng.snapshot()
        held = {s["channel"] for s in snap["slots"] if s["channel"]}
        self.assertEqual(held, {"ch-sports", "ch-news"})  # slot still held until receipt
        movies = next(c for c in snap["channels"] if c["channel"] == "ch-movies")
        self.assertEqual(movies["table_state"], ABSENT)
        self.assertEqual(movies["forwarding"], "software")
        # once the withdraw receipt frees news' slot, movies backfills it
        news = next(c for c in snap["channels"] if c["channel"] == "ch-news")
        out = eng.acknowledge(news["op_id"], True)
        self.assertEqual(len(out["backfilled_op_ids"]), 1)
        held = {s["channel"] for s in eng.snapshot()["slots"] if s["channel"]}
        self.assertEqual(held, {"ch-sports", "ch-movies"})


class ReceiptTests(unittest.TestCase):
    def test_successful_install_switches_to_hardware(self):
        eng = make_engine()
        eng.select(["ch-sports"])
        op_id = eng.snapshot()["channels"][0]["op_id"]
        eng.acknowledge(op_id, True)
        ch = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(ch["table_state"], INSTALLED)
        self.assertEqual(ch["forwarding"], "hardware")

    def test_failed_install_releases_slot_and_backfills(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        ops = {o["channel"]: o["op_id"] for o in eng.list_operations()}
        # fail the sports install -> slot frees; only news remains selected-pending
        out = eng.acknowledge(ops["ch-sports"], False, note="simulated HW fault")
        self.assertEqual(out["operation"]["state"], FAILED)
        self.assertEqual(out["backfilled_op_ids"], [])
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], INSTALL_FAILED)
        self.assertIsNone(sports["slot"])
        free = [s for s in eng.snapshot()["slots"] if s["state"] == "free"]
        self.assertEqual(len(free), 1)

        # re-selecting sports (still selected) resets the failed state, then adding
        # movies to the selection makes reconcile consume the freed slot with movies
        eng.select(["ch-movies", "ch-news"])
        movies = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-movies")
        self.assertEqual(movies["table_state"], INSTALLING)
        self.assertIsNotNone(movies["slot"])

        # and the failed channel itself: re-selection clears the failure and
        # queues a fresh install; with both slots occupied it waits for a release
        eng.select(["ch-sports", "ch-movies"])  # news de-selected; sports back in
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], ABSENT)  # re-selection clears failure
        self.assertTrue(sports["selected"])
        # explicit retry with no free slot is a no-op (nothing to retry yet: state=absent)
        with self.assertRaises(ConflictError):
            eng.retry_install("ch-sports")
        # release news' slot: its install was still pending, so the withdraw was
        # deferred; confirm the install first, then ack the auto-issued withdraw
        news = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-news")
        self.assertTrue(news["withdraw_requested"])
        eng.acknowledge(news["op_id"], True)  # install ok -> withdraw starts
        news = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-news")
        self.assertEqual(news["table_state"], WITHDRAWING)
        out = eng.acknowledge(news["op_id"], True)
        self.assertEqual(len(out["backfilled_op_ids"]), 1)
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], INSTALLING)

    def test_retry_failed_install(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        ops = {o["channel"]: o["op_id"] for o in eng.list_operations()}
        eng.acknowledge(ops["ch-sports"], False)
        out = eng.retry_install("ch-sports")
        self.assertEqual(len(out["installs_started"]), 1)
        new_op = eng.list_operations()[-1]
        self.assertEqual(new_op["channel"], "ch-sports")
        self.assertEqual(new_op["state"], PENDING)

    def test_retry_requires_failed_state_and_selection(self):
        eng = make_engine()
        eng.select(["ch-sports"])
        with self.assertRaises(ConflictError):
            eng.retry_install("ch-sports")  # still installing, not failed
        op = eng.list_operations()[0]["op_id"]
        eng.acknowledge(op, False)
        eng.select([])  # de-select
        with self.assertRaises(ConflictError):
            eng.retry_install("ch-sports")

    def test_withdraw_success_releases_slot_and_backfills(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        for op in eng.list_operations():
            eng.acknowledge(op["op_id"], True)
        # replace selection: sports out, movies in
        eng.select(["ch-news", "ch-movies"])
        snap = eng.snapshot()
        sports = next(c for c in snap["channels"] if c["channel"] == "ch-sports")
        movies = next(c for c in snap["channels"] if c["channel"] == "ch-movies")
        self.assertEqual(sports["table_state"], WITHDRAWING)
        # both slots still held (sports withdrawing + news installed), so the
        # movies install is queued and does not occupy a slot yet
        self.assertEqual(movies["table_state"], ABSENT)
        self.assertIsNone(movies["slot"])
        wd = sports["op_id"]
        out = eng.acknowledge(wd, True)
        self.assertEqual(len(out["backfilled_op_ids"]), 1)
        movies = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-movies")
        self.assertEqual(movies["table_state"], INSTALLING)
        self.assertIsNotNone(movies["slot"])

    def test_withdraw_failure_keeps_entry_and_slot(self):
        eng = make_engine()
        eng.select(["ch-sports"])
        install_op = eng.list_operations()[0]["op_id"]
        eng.acknowledge(install_op, True)
        ref = eng.withdraw("ch-sports")
        wd = ref["op_id"]
        eng.acknowledge(wd, False, note="withdraw rejected by ASIC")
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], INSTALLED)
        self.assertEqual(sports["forwarding"], "hardware")
        self.assertIsNotNone(sports["slot"])
        # retry the withdraw
        new_wd = eng.retry_withdraw("ch-sports")
        self.assertEqual(new_wd["kind"], "withdraw")
        self.assertEqual(new_wd["state"], PENDING)
        self.assertEqual(new_wd["op_id"], wd + 1)
        eng.acknowledge(new_wd["op_id"], True)
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], ABSENT)
        self.assertIsNone(sports["slot"])

    def test_double_ack_rejected(self):
        eng = make_engine()
        eng.select(["ch-sports"])
        op = eng.list_operations()[0]["op_id"]
        eng.acknowledge(op, True)
        with self.assertRaises(ConflictError):
            eng.acknowledge(op, True)

    def test_deferred_withdraw_during_installing(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        # request withdraw before the install receipt
        ref = eng.withdraw("ch-sports")
        self.assertEqual(ref["kind"], "install")  # returns the in-flight install op
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertTrue(sports["withdraw_requested"])
        self.assertEqual(sports["table_state"], INSTALLING)
        # install succeeds -> withdraw must start automatically, no INSTALLED exposure
        eng.acknowledge(ref["op_id"], True)
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], WITHDRAWING)
        self.assertFalse(sports["withdraw_requested"])
        wd = sports["op_id"]
        eng.acknowledge(wd, True)
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], ABSENT)
        self.assertIsNone(sports["slot"])

    def test_deferred_withdraw_cancelled_by_failed_install(self):
        eng = make_engine()
        eng.select(["ch-sports"])
        op = eng.list_operations()[0]["op_id"]
        eng.withdraw("ch-sports")
        eng.acknowledge(op, False)  # install fails -> nothing to withdraw
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], INSTALL_FAILED)
        self.assertFalse(sports["withdraw_requested"])
        self.assertIsNone(sports["slot"])
        self.assertEqual(len([o for o in eng.list_operations() if o["state"] == PENDING]), 0)


class TableSwapTests(unittest.TestCase):
    """End-to-end accelerated-channel swap (换表)."""

    def test_full_swap_flow(self):
        eng = make_engine()
        # 1. select A,B and confirm both
        eng.select(["ch-sports", "ch-news"])
        for op in eng.list_operations():
            eng.acknowledge(op["op_id"], True)
        pkt = eng.send_packet("ch-sports", 1, "live")
        self.assertEqual(pkt["forwarding"], "hardware")
        self.assertEqual(len(pkt["receipts"]), 3)

        # 2. swap to B,C without waiting: A withdraws, C waits for a slot
        eng.select(["ch-news", "ch-movies"])
        snap = eng.snapshot()
        a = next(c for c in snap["channels"] if c["channel"] == "ch-sports")
        b = next(c for c in snap["channels"] if c["channel"] == "ch-news")
        c = next(c for c in snap["channels"] if c["channel"] == "ch-movies")
        self.assertEqual(a["table_state"], WITHDRAWING)
        self.assertEqual(b["table_state"], INSTALLED)  # untouched, stays hardware
        self.assertEqual(c["table_state"], ABSENT)
        # B keeps forwarding hardware throughout the swap
        self.assertEqual(b["forwarding"], "hardware")

        # 3. ack A withdraw -> slot frees -> C auto-backfills
        eng.acknowledge(a["op_id"], True)
        c = next(x for x in eng.snapshot()["channels"] if x["channel"] == "ch-movies")
        self.assertEqual(c["table_state"], INSTALLING)
        self.assertIsNotNone(c["slot"])

        # 4. ack C install -> now B and C are hardware
        eng.acknowledge(c["op_id"], True)
        snap = eng.snapshot()
        for cid in ("ch-news", "ch-movies"):
            ch = next(x for x in snap["channels"] if x["channel"] == cid)
            self.assertEqual(ch["forwarding"], "hardware")
        a = next(x for x in snap["channels"] if x["channel"] == "ch-sports")
        self.assertEqual(a["forwarding"], "software")
        self.assertEqual(len([s for s in snap["slots"] if s["state"] == "free"]), 0)

        # 5. post-swap packets use the new paths; A now software
        pkt_a = eng.send_packet("ch-sports", 2, "rerun")
        pkt_c = eng.send_packet("ch-movies", 1, "premiere")
        self.assertEqual(pkt_a["forwarding"], "software")
        self.assertIsNone(pkt_a["slot"])
        self.assertEqual(pkt_c["forwarding"], "hardware")
        self.assertEqual(len(pkt_c["receipts"]), 3)


class PacketTests(unittest.TestCase):
    def test_exactly_one_receipt_per_subscriber_and_query(self):
        eng = make_engine()
        eng.select(["ch-news"])
        eng.acknowledge(eng.list_operations()[0]["op_id"], True)
        pkt = eng.send_packet("ch-news", 7, "headline")
        ports = [r["subscriber_port"] for r in pkt["receipts"]]
        self.assertEqual(sorted(ports), sorted(PROVISIONED["ch-news"]))
        self.assertEqual(len(ports), len(set(ports)))
        for r in pkt["receipts"]:
            self.assertEqual(r["path"], "hardware")
            self.assertIsNotNone(r["slot"])
        # queryable by number
        got = eng.get_packet("ch-news", 7)
        self.assertEqual(got["receipts"], pkt["receipts"])

    def test_software_packet_before_confirmation(self):
        eng = make_engine()
        eng.select(["ch-news"])  # receipt pending
        pkt = eng.send_packet("ch-news", 1)
        self.assertEqual(pkt["forwarding"], "software")
        self.assertTrue(all(r["path"] == "software" for r in pkt["receipts"]))
        self.assertTrue(all(r["slot"] is None for r in pkt["receipts"]))

    def test_duplicate_seq_rejected(self):
        eng = make_engine()
        eng.send_packet("ch-news", 1)
        with self.assertRaises(ConflictError):
            eng.send_packet("ch-news", 1)
        # same seq on another channel is fine (seq is per-channel)
        eng.send_packet("ch-sports", 1)

    def test_packet_listing_filter(self):
        eng = make_engine()
        eng.send_packet("ch-news", 2)
        eng.send_packet("ch-news", 1)
        eng.send_packet("ch-sports", 1)
        all_pkts = eng.list_packets()
        self.assertEqual(len(all_pkts), 3)
        news = eng.list_packets("ch-news")
        self.assertEqual([p["seq"] for p in news], [1, 2])  # sorted by seq


class InvariantTests(unittest.TestCase):
    def test_reselection_while_pending_never_loses_leases(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        # churn selections before any receipt
        eng.select(["ch-news", "ch-movies"])
        eng.select(["ch-sports", "ch-movies"])
        eng.select(["ch-sports", "ch-news"])
        snap = eng.snapshot()
        held = [s for s in snap["slots"] if s["channel"]]
        self.assertEqual(len(held), 2)
        channels = [s["channel"] for s in held]
        self.assertEqual(len(set(channels)), 2)
        # every pending op still references a valid lease
        for op in snap["pending_operations"]:
            lease = eng.slots[op["slot"]]
            self.assertIsNotNone(lease)
            self.assertEqual(lease.channel, op["channel"])

    def test_clear_selection_releases_everything_after_acks(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        for op in eng.list_operations():
            eng.acknowledge(op["op_id"], True)
        eng.select([])
        for op in eng.list_operations():
            if op["state"] == PENDING:
                eng.acknowledge(op["op_id"], True)
        snap = eng.snapshot()
        self.assertTrue(all(s["state"] == "free" for s in snap["slots"]))
        self.assertTrue(all(c["table_state"] == ABSENT for c in snap["channels"]))

    def test_reselection_cancels_deferred_withdraw(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        eng.withdraw("ch-sports")  # deferred: install receipt still pending
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertTrue(sports["withdraw_requested"])
        # manager changes mind before the receipt and selects it again
        eng.select(["ch-sports", "ch-movies"])
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertFalse(sports["withdraw_requested"])
        self.assertEqual(sports["table_state"], INSTALLING)
        # install now succeeds normally and reaches INSTALLED, no withdraw op appears
        eng.acknowledge(sports["op_id"], True)
        sports = next(c for c in eng.snapshot()["channels"] if c["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], INSTALLED)
        self.assertFalse(any(o["kind"] == "withdraw" for o in eng.list_operations()))

    def test_manual_withdraw_never_backfilled_while_deselected(self):
        eng = make_engine()
        eng.select(["ch-sports", "ch-news"])
        for op in eng.list_operations():
            eng.acknowledge(op["op_id"], True)
        # only one channel selected afterwards: free slot must stay free
        eng.withdraw("ch-news")
        wd = next(o for o in eng.list_operations() if o["kind"] == "withdraw")
        out = eng.acknowledge(wd["op_id"], True)
        self.assertEqual(out["backfilled_op_ids"], [])
        snap = eng.snapshot()
        self.assertEqual(len([s for s in snap["slots"] if s["state"] == "free"]), 1)
        self.assertEqual(snap["selected_channels"], ["ch-sports"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
