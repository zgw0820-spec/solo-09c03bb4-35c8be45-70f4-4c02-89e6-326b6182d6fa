"""End-to-end API tests using FastAPI's TestClient (httpx transport)."""
import unittest

from fastapi.testclient import TestClient

from app.main import PROVISIONED, app


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.client.post("/admin/reset")

    def test_root_and_initial_state(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["hardware_slots"], 2)
        state = self.client.get("/state").json()
        self.assertEqual(len(state["slots"]), 2)
        self.assertEqual(len(state["channels"]), 3)
        for ch in state["channels"]:
            self.assertEqual(ch["subscribers"], PROVISIONED[ch["channel"]])

    def test_full_drill_through_http(self):
        c = self.client
        # select two channels -> pending installs occupy both slots immediately
        r = c.put("/selection", json={"channels": ["ch-sports", "ch-news"]})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(len(r.json()["installs_started"]), 2)
        state = c.get("/state").json()
        self.assertEqual(len(state["pending_operations"]), 2)
        self.assertTrue(all(s["state"] == "installing" for s in state["slots"]))

        # selecting three is rejected
        r = c.put("/selection", json={"channels": ["ch-sports", "ch-news", "ch-movies"]})
        self.assertEqual(r.status_code, 400)

        # confirm both installs
        for op in c.get("/operations?pending_only=true").json():
            r = c.post(f"/operations/{op['op_id']}/ack", json={"success": True})
            self.assertEqual(r.status_code, 200)
        news = next(x for x in c.get("/channels").json() if x["channel"] == "ch-news")
        self.assertEqual(news["forwarding"], "hardware")

        # numbered packet: exactly one receipt per subscriber, queryable by seq
        r = c.post("/channels/ch-news/packets", json={"seq": 100, "payload": "x"})
        self.assertEqual(r.status_code, 200)
        pkt = r.json()
        self.assertEqual(pkt["forwarding"], "hardware")
        ports = sorted(x["subscriber_port"] for x in pkt["receipts"])
        self.assertEqual(ports, sorted(PROVISIONED["ch-news"]))
        got = c.get("/channels/ch-news/packets/100").json()
        self.assertEqual(got["receipts"], pkt["receipts"])

        # swap: news stays, sports out, movies in (queued)
        c.put("/selection", json={"channels": ["ch-news", "ch-movies"]})
        sports = next(x for x in c.get("/channels").json() if x["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], "withdrawing")
        # manager can still inject packets while receipts are pending
        r = c.post("/channels/ch-sports/packets", json={"seq": 101})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["forwarding"], "software")  # withdrawing -> software

        # failed withdraw keeps the entry and the slot
        wd = sports["op_id"]
        r = c.post(f"/operations/{wd}/ack", json={"success": False, "note": "asic busy"})
        self.assertEqual(r.status_code, 200)
        sports = next(x for x in c.get("/channels").json() if x["channel"] == "ch-sports")
        self.assertEqual(sports["table_state"], "installed")
        movies = next(x for x in c.get("/channels").json() if x["channel"] == "ch-movies")
        self.assertIsNone(movies["slot"])

        # retry withdraw, then succeed -> movies backfills automatically
        r = c.post("/channels/ch-sports/retry-withdraw")
        wd2 = r.json()["op_id"]
        r = c.post(f"/operations/{wd2}/ack", json={"success": True})
        # sports' slot is released and the selected movies channel backfills it
        self.assertEqual(len(r.json()["backfilled_op_ids"]), 1)
        movies = next(x for x in c.get("/channels").json() if x["channel"] == "ch-movies")
        self.assertEqual(movies["table_state"], "installing")
        self.assertIsNotNone(movies["slot"])

        # simulate install failure then retry
        inst = movies["op_id"]
        r = c.post(f"/operations/{inst}/ack", json={"success": False})
        self.assertEqual(r.status_code, 200)
        r = c.post("/channels/ch-movies/retry-install")
        self.assertEqual(r.status_code, 200)
        new_inst = c.get("/channels/ch-movies").json()["op_id"]
        c.post(f"/operations/{new_inst}/ack", json={"success": True})
        movies = c.get("/channels/ch-movies").json()
        self.assertEqual(movies["forwarding"], "hardware")

        # final slot layout: news + movies
        slots = c.get("/slots").json()
        self.assertEqual(sorted(s["channel"] for s in slots), ["ch-movies", "ch-news"])
        self.assertEqual(c.get("/packets").json().__len__(), 2)
        self.assertEqual(c.get("/events").status_code, 200)

    def test_error_cases(self):
        c = self.client
        self.assertEqual(c.post("/channels/nope/packets", json={"seq": 1}).status_code, 404)
        self.assertEqual(c.post("/operations/999/ack", json={"success": True}).status_code, 404)
        c.post("/channels/ch-news/packets", json={"seq": 1})
        r = c.post("/channels/ch-news/packets", json={"seq": 1})
        self.assertEqual(r.status_code, 409)


if __name__ == "__main__":
    unittest.main(verbosity=2)
