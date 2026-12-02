import time
import unittest

from directory import db, jobs, listing_readiness
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row
from test_listing_readiness import mcp_row

DAY = 86400


class DownAfterDaysTests(TemporaryDatabaseTestCase):
    """A listing that stops answering is degraded first and down after DOWN_AFTER_DAYS."""

    def setUp(self):
        super().setUp()
        with db.writer() as conn:
            for label in ("fresh", "old", "back", "partial", "late"):
                db.upsert_mcp_server(conn, _row("mcp", label))
        self.ids = {r["slug"]: r["id"] for r in self.query("SELECT slug, id FROM mcp_servers")}

    def _set(self, slug, health, down_since=None):
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET health=?, down_since=? WHERE slug=?",
                         (health, down_since, slug))

    def _state(self):
        return {r["slug"]: (r["health"], r["down_since"])
                for r in self.query("SELECT slug, health, down_since FROM mcp_servers")}

    def test_a_batch_write_grades_each_probe_verdict(self):
        now = int(time.time())
        old = now - (jobs.DOWN_AFTER_DAYS + 1) * DAY
        self._set("fresh", "down")                       # first failed probe
        self._set("old", "down", old)                    # failing for 15 days
        self._set("back", "ok", now - 3 * DAY)           # answered again
        self._set("partial", "degraded", now - 2 * DAY)  # answered in part, not a failure
        with db.writer() as conn:
            jobs._record_failures(conn, "mcp_servers",
                                  [self.ids[s] for s in ("fresh", "old", "back", "partial")], now)
        s = self._state()
        self.assertEqual(s["fresh"], ("degraded", now))
        self.assertEqual(s["old"], ("down", old))
        self.assertEqual(s["back"], ("ok", None))
        self.assertEqual(s["partial"], ("degraded", None))

    def test_the_sweep_turns_a_failure_down_after_fourteen_days(self):
        now = int(time.time())
        old = now - (jobs.DOWN_AFTER_DAYS + 1) * DAY
        self._set("late", "degraded", old)            # not probed since it crossed 14 days
        self._set("fresh", "degraded", now - 3 * DAY)
        jobs._maintain_down_since("mcp_servers")
        s = self._state()
        self.assertEqual(s["late"], ("down", old))
        self.assertEqual(s["fresh"], ("degraded", now - 3 * DAY))


class ProbeVerdictTests(unittest.TestCase):
    """Scores and page text follow the probe itself, not the 14-day label."""

    def test_a_failing_listing_scores_and_reads_as_not_answering(self):
        failing = {"health": "degraded", "down_since": 1, "latency_ms": 120, "readiness_score": 90}
        down = dict(failing, health="down")
        self.assertEqual(db.probe_health(failing), "down")
        self.assertEqual(db.probe_health({"health": "degraded", "down_since": None}), "degraded")
        self.assertEqual(db._score_x402(failing), db._score_x402(down))
        self.assertEqual(db.mcp_quality_score(failing), db.mcp_quality_score(down))
        self.assertEqual(db._score_a2a(failing), db._score_a2a(down))
        rating = db.score_breakdown(failing)
        self.assertTrue(rating["capped"])
        self.assertEqual(rating["components"][0]["note"], "Endpoint did not respond")
        live = next(c for c in listing_readiness.assess_mcp(
            mcp_row(health="degraded", down_since=1), now=int(time.time()))["criteria"]
            if c["key"] == "live")
        self.assertEqual(live["state"], "unreachable")


if __name__ == "__main__":
    unittest.main()
