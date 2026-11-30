"""End-to-end HTTP tests for the STB access port (FastAPI TestClient).

Walks the complete set-top box lifecycle over HTTP:
key-frame marking -> join (incl. 409 try-again-later) -> batched catch-up
with re-fetch and idempotent ack -> eviction/re-join -> live handoff under
concurrent packet injection -> per-seq delivery source query.
"""
import threading
import unittest

from fastapi.testclient import TestClient

from app.main import PROVISIONED, app

NEWS = "ch-news"


def send(c, seq, keyframe=False, payload=""):
    return c.post(
        f"/channels/{NEWS}/packets",
        json={"seq": seq, "payload": payload or f"p{seq}",
              "keyframe_first": keyframe},
    )


def batch_seqs(view):
    return [p["seq"] for p in view["batch"]["packets"]]


class StbApiTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.client.post("/admin/reset")

    def test_stb_port_provisioned_only_on_news(self):
        info = self.client.get("/").json()
        self.assertEqual(info["stb_ports"], {"ch-news": "stb-1"})
        # other channels reject STB joins
        r = self.client.post("/channels/ch-sports/stb/join")
        self.assertEqual(r.status_code, 400)

    def test_join_refused_without_keyframe_then_succeeds(self):
        c = self.client
        # only plain packets: the window has no key-frame head packet yet
        for seq in range(1, 4):
            self.assertEqual(send(c, seq).status_code, 200)
        r = c.post(f"/channels/{NEWS}/stb/join")
        self.assertEqual(r.status_code, 409)
        self.assertIn("try again later", r.json()["detail"])
        send(c, 4, keyframe=True)
        r = c.post(f"/channels/{NEWS}/stb/join")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["start_keyframe_seq"], 4)
        self.assertEqual(r.json()["stb_port"], "stb-1")

    def test_full_catchup_ack_once_and_live_handoff(self):
        c = self.client
        for seq in range(1, 11):
            send(c, seq, keyframe=(seq in (1, 6)))
        r = c.post(f"/channels/{NEWS}/stb/join")  # anchor 6
        self.assertEqual(r.json()["start_keyframe_seq"], 6)

        # first fetch: at most three packets, in send order
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(batch_seqs(r.json()), [6, 7, 8])
        batch_id = r.json()["batch"]["batch_id"]
        # repeated fetch before ack: identical batch, same id
        r2 = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(r2.json()["batch"]["batch_id"], batch_id)
        self.assertEqual(batch_seqs(r2.json()), [6, 7, 8])
        # no receipts recorded before the ack
        self.assertEqual(c.get(f"/channels/{NEWS}/stb/session").json()["received_count"], 0)

        # ack records receipts; double ack is 409 and records nothing twice
        r = c.post(f"/channels/{NEWS}/stb/batches/{batch_id}/ack")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["received_count"], 3)
        dup = c.post(f"/channels/{NEWS}/stb/batches/{batch_id}/ack")
        self.assertEqual(dup.status_code, 409)
        self.assertEqual(c.get(f"/channels/{NEWS}/stb/session").json()["received_count"], 3)
        unknown = c.post(f"/channels/{NEWS}/stb/batches/999/ack")
        self.assertEqual(unknown.status_code, 404)

        # next batch [9,10] reaches the live edge; acking flips to live
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(batch_seqs(r.json()), [9, 10])
        last_id = r.json()["batch"]["batch_id"]
        # inject a packet while the last batch is still unacked
        send(c, 11)
        ack = c.post(f"/channels/{NEWS}/stb/batches/{last_id}/ack")
        # packet 11 existed at ack time -> still catching up, must replay it
        self.assertEqual(ack.json()["state"], "catching_up")
        self.assertEqual(ack.json()["cursor_seq"], 11)
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(batch_seqs(r.json()), [11])
        c.post(f"/channels/{NEWS}/stb/batches/{r.json()['batch']['batch_id']}/ack")
        sess = c.get(f"/channels/{NEWS}/stb/session").json()
        self.assertEqual(sess["state"], "live")

        # subsequent packets arrive through real-time multicast
        send(c, 12)
        send(c, 13)
        # per-packet source query
        self.assertEqual(
            c.get(f"/channels/{NEWS}/stb/packets/8").json()["source"], "replay"
        )
        self.assertEqual(
            c.get(f"/channels/{NEWS}/stb/packets/11").json()["source"], "replay"
        )
        self.assertEqual(
            c.get(f"/channels/{NEWS}/stb/packets/12").json()["source"], "live"
        )
        self.assertEqual(
            c.get(f"/channels/{NEWS}/stb/packets/13").json()["source"], "live"
        )
        # live session has nothing left to replay
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertIsNone(r.json()["batch"])
        # packet views also expose the STB delivery and the key-frame flag
        pkt = c.get(f"/channels/{NEWS}/packets/6").json()
        self.assertTrue(pkt["keyframe_first"])
        self.assertEqual(pkt["stb_delivery"]["source"], "replay")
        pkt12 = c.get(f"/channels/{NEWS}/packets/12").json()
        self.assertFalse(pkt12["keyframe_first"])
        self.assertEqual(pkt12["stb_delivery"]["stb_port"], "stb-1")
        # original subscriber ports are untouched
        self.assertEqual(
            sorted(x["subscriber_port"] for x in pkt12["receipts"]),
            sorted(PROVISIONED[NEWS]),
        )
        # global snapshot includes the STB session
        state = c.get("/state").json()
        self.assertEqual(len(state["stb_sessions"]), 1)

    def test_eviction_keeps_receipts_and_rejoin_resumes(self):
        c = self.client
        for seq in range(1, 9):
            send(c, seq, keyframe=(seq == 1))
        c.post(f"/channels/{NEWS}/stb/join")
        r = c.post(f"/channels/{NEWS}/stb/batches")  # [1,2,3]
        c.post(f"/channels/{NEWS}/stb/batches/{r.json()['batch']['batch_id']}/ack")
        # push packet 4 out of the 8-packet window
        for seq in range(9, 14):
            send(c, seq)
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(r.status_code, 409)
        self.assertIn("re-join", r.json()["detail"])
        # confirmed receipts survive
        sess = c.get(f"/channels/{NEWS}/stb/session").json()
        self.assertEqual(sorted(x["seq"] for x in sess["received"]), [1, 2, 3])
        # re-join on a fresh keyframe; old receipts stay, no double counting
        send(c, 14, keyframe=True)
        r = c.post(f"/channels/{NEWS}/stb/join")
        self.assertEqual(r.json()["start_keyframe_seq"], 14)
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(batch_seqs(r.json()), [14])
        ack = c.post(
            f"/channels/{NEWS}/stb/batches/{r.json()['batch']['batch_id']}/ack"
        )
        self.assertEqual(
            sorted(x["seq"] for x in ack.json()["received"]), [1, 2, 3, 14]
        )

    def test_unacked_batch_survives_window_eviction(self):
        c = self.client
        for seq in range(1, 9):
            send(c, seq, keyframe=(seq == 1))
        c.post(f"/channels/{NEWS}/stb/join")
        r = c.post(f"/channels/{NEWS}/stb/batches")  # [1,2,3], left unacked
        batch_id = r.json()["batch"]["batch_id"]
        for seq in range(9, 15):
            send(c, seq)
        # same batch re-fetched as-is, flagged as outside the window
        r = c.post(f"/channels/{NEWS}/stb/batches")
        self.assertEqual(r.json()["batch"]["batch_id"], batch_id)
        self.assertEqual(batch_seqs(r.json()), [1, 2, 3])
        self.assertTrue(all(p["in_window"] is False for p in r.json()["batch"]["packets"]))
        ack = c.post(f"/channels/{NEWS}/stb/batches/{batch_id}/ack")
        self.assertEqual(ack.status_code, 200)
        self.assertEqual(
            sorted(x["seq"] for x in ack.json()["received"]), [1, 2, 3]
        )

    def test_concurrent_sends_during_handoff_no_loss_or_dup(self):
        c = self.client
        for seq in range(1, 7):
            send(c, seq, keyframe=(seq == 1))
        c.post(f"/channels/{NEWS}/stb/join")

        def producer():
            for seq in range(7, 80):
                send(c, seq, keyframe=(seq % 10 == 0))

        t = threading.Thread(target=producer)
        t.start()
        evicted = False
        while True:
            r = c.post(f"/channels/{NEWS}/stb/batches")
            if r.status_code == 409:  # next packet evicted: re-join after producer ends
                evicted = True
                break
            view = r.json()
            if view["batch"] is None:
                break
            c.post(
                f"/channels/{NEWS}/stb/batches/{view['batch']['batch_id']}/ack"
            )
        t.join()
        if evicted:
            # re-join on a fresh keyframe; confirmed receipts are retained
            send(c, 200, keyframe=True)
            c.post(f"/channels/{NEWS}/stb/join")
        # drain remaining catch-up until the live handoff
        while c.get(f"/channels/{NEWS}/stb/session").json()["state"] != "live":
            view = c.post(f"/channels/{NEWS}/stb/batches").json()
            if view["batch"] is None:
                break
            c.post(
                f"/channels/{NEWS}/stb/batches/{view['batch']['batch_id']}/ack"
            )
        sess = c.get(f"/channels/{NEWS}/stb/session").json()
        seqs = [x["seq"] for x in sess["received"]]
        self.assertEqual(len(seqs), len(set(seqs)))  # no duplicates
        order = sorted(seqs)
        self.assertEqual(seqs, order)                # in order
        # gap-free from the latest join keyframe to the newest sent packet
        anchor = sess["start_keyframe_seq"]
        newest = max(seqs)
        self.assertEqual(order, list(range(anchor, newest + 1)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
