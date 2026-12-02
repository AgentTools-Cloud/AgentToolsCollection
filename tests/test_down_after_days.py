import time
import unittest

from directory import db, jobs
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row

DAY = 86400


class DownAfterDaysTests(TemporaryDatabaseTestCase):
    """A listing that stops answering is degraded first and down after DOWN_AFTER_DAYS."""

    def setUp(self):
        super().setUp()
        with db.writer() as conn:
            for label in ("fresh", "old", "back", "partial", "unprobed", "late"):
                db.upsert_mcp_server(conn, _row("mcp", label))

    def _set(self, slug, health, checked, down_since=None):
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET health=?, health_checked=?, down_since=? WHERE slug=?",
                         (health, checked, down_since, slug))

    def _state(self):
        return {r["slug"]: (r["health"], r["down_since"])
                for r in self.query("SELECT slug, health, down_since FROM mcp_servers")}

    def test_failing_listing_is_degraded_until_fourteen_days_then_down(self):
        now = int(time.time())
        start = now - 5
        old = now - (jobs.DOWN_AFTER_DAYS + 1) * DAY
        self._set("fresh", "down", now)                         # first failure in this pass
        self._set("old", "down", now, old)                      # failing for 15 days
        self._set("back", "ok", now, now - 3 * DAY)              # answered again
        self._set("partial", "degraded", now, now - 2 * DAY)     # answers, but not fully: not a failure
        self._set("unprobed", "degraded", now - DAY, now - 3 * DAY)  # failing, not probed this pass
        self._set("late", "degraded", now - DAY, old)           # failing, not probed, now past 14 days
        jobs._maintain_down_since("mcp_servers", start)
        s = self._state()
        self.assertEqual(s["fresh"][0], "degraded")
        self.assertIsNotNone(s["fresh"][1])
        self.assertEqual(s["old"], ("down", old))
        self.assertEqual(s["back"], ("ok", None))
        self.assertEqual(s["partial"], ("degraded", None))
        self.assertEqual(s["unprobed"], ("degraded", now - 3 * DAY))
        self.assertEqual(s["late"], ("down", old))

    def test_next_failing_probe_keeps_the_original_start(self):
        now = int(time.time())
        first = now - 3 * DAY
        self._set("fresh", "down", now, first)   # the probe wrote down again; clock keeps running
        jobs._maintain_down_since("mcp_servers", now - 5)
        self.assertEqual(self._state()["fresh"], ("degraded", first))


if __name__ == "__main__":
    unittest.main()
