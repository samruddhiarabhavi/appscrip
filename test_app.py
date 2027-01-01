import os, tempfile, time, unittest
import app

class Platform(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "t.db")
        self.c = app.connect(self.path)
        app.START = 0
        app.add_rule(self.c, "hot", "threshold", {"field": "temperature", "gt": 80})
        self.now = time.time()

    def tearDown(self):
        self.c.close(); self.dir.cleanup()

    def ev(self, i, temp=90, ago=0):
        return {"event_id": i, "type": "reading", "ts": self.now - ago, "payload": {"temperature": temp}}

    def send(self, *events):
        out = app.ingest(self.c, "d1", list(events))
        while app.process_one(self.c): pass
        return out

    def count(self, table):
        return self.c.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    def test_duplicates_and_repeat_matches_make_one_incident(self):
        self.send(self.ev("a"), self.ev("b"))
        self.assertEqual(self.send(self.ev("a"))["duplicates"], 1)
        self.assertEqual(self.count("incidents"), 1)
        self.assertEqual(self.count("incident_events"), 2)

    def test_malformed_is_rejected_and_rest_accepted(self):
        out = self.send({"nope": 1}, self.ev("a", 20))
        self.assertEqual((out["accepted"], out["rejected"]), (1, 1))

    def test_accepted_events_survive_restart(self):
        app.ingest(self.c, "d1", [self.ev("a")])
        self.c.close()
        self.c = app.connect(self.path)
        self.assertTrue(app.process_one(self.c))
        self.assertEqual(self.count("incidents"), 1)

    def test_late_event_does_not_reopen(self):
        self.send(self.ev("a", ago=100))
        app.act(self.c, 1, "resolve")
        self.send(self.ev("late", ago=50))
        self.assertEqual(self.count("incidents"), 1)

    def test_notification_retries(self):
        self.send(self.ev("a"))
        def fail(*_): raise OSError("down")
        app.notify_once(self.c, fail, self.now + 1)
        self.assertFalse(app.notify_once(self.c, fail, self.now + 1))
        app.notify_once(self.c, lambda *_: None, self.now + 60)
        self.assertEqual(self.c.execute("SELECT status FROM outbox").fetchone()[0], "sent")

    def test_silence_opens_once_per_outage(self):
        app.add_rule(self.c, "quiet", "silence", {"seconds": 10})
        self.send(self.ev("a", 20))
        app.check_silence(self.c, self.now + 60)
        app.act(self.c, 1, "resolve", self.now + 61)
        app.check_silence(self.c, self.now + 90)
        self.assertEqual(self.count("incidents"), 1)

    def test_overload_is_refused(self):
        old, app.MAX_PENDING = app.MAX_PENDING, 1
        try: self.assertIsNone(app.ingest(self.c, "d1", [self.ev("a"), self.ev("b")]))
        finally: app.MAX_PENDING = old

if __name__ == "__main__":
    unittest.main()
