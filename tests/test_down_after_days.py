import time
import unittest

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import db, jobs, listing_readiness, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row, _upsert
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


class ShutDownHostTests(TemporaryDatabaseTestCase):
    """On a host its operator shut down, a failing listing is down at once; the 14 days apply everywhere else."""

    GONE = "https://server.smithery.ai/acme/tool/mcp"

    def setUp(self):
        super().setUp()
        self.assertIn("server.smithery.ai", jobs.SHUT_DOWN_HOSTS)
        with db.writer() as conn:
            db.upsert_mcp_server(conn, _row("mcp", "gone", endpoint=self.GONE))
            db.upsert_mcp_server(conn, _row("mcp", "lookalike", endpoint="https://server.smithery.ai.example/mcp"))
            db.upsert_mcp_server(conn, _row("mcp", "elsewhere"))
            db.upsert_a2a_agent(conn, _row("a2a", "cardonly"))
            conn.execute("UPDATE a2a_agents SET endpoint_url=NULL, health='down' WHERE slug='cardonly'")
        self.ids = {r["slug"]: r["id"] for r in self.query("SELECT slug, id FROM mcp_servers")}

    def _set(self, slug, health, down_since=None):
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET health=?, down_since=? WHERE slug=?",
                         (health, down_since, slug))

    def _state(self):
        return {r["slug"]: (r["health"], r["down_since"])
                for r in self.query("SELECT slug, health, down_since FROM mcp_servers")}

    def test_a_first_failure_on_a_shut_down_host_is_down_and_keeps_its_real_start(self):
        now = int(time.time())
        for slug in ("gone", "lookalike", "elsewhere"):
            self._set(slug, "down")
        with db.writer() as conn:
            jobs._record_failures(conn, "mcp_servers", list(self.ids.values()), now)
            agent = conn.execute("SELECT id FROM a2a_agents WHERE slug='cardonly'").fetchone()["id"]
            jobs._record_failures(conn, "a2a_agents", [agent], now)
        s = self._state()
        self.assertEqual(s["gone"], ("down", now))
        self.assertEqual(s["lookalike"], ("degraded", now))
        self.assertEqual(s["elsewhere"], ("degraded", now))
        self.assertEqual(self.query("SELECT health FROM a2a_agents WHERE slug='cardonly'")[0]["health"], "degraded")
        jobs._maintain_down_since("mcp_servers")
        self.assertEqual(self._state(), s)

    def test_the_sweep_turns_a_failure_already_graded_degraded_down(self):
        since = int(time.time()) - DAY
        self._set("gone", "degraded", since)       # failed before the host was known to be shut down
        self._set("elsewhere", "degraded", since)
        self._set("lookalike", "degraded")         # answers in part: not a failure
        jobs._maintain_down_since("mcp_servers")
        s = self._state()
        self.assertEqual(s["gone"], ("down", since))
        self.assertEqual(s["elsewhere"], ("degraded", since))
        self.assertEqual(s["lookalike"], ("degraded", None))

    def test_an_answer_from_a_shut_down_host_clears_the_failure(self):
        now = int(time.time())
        self._set("gone", "ok", now - DAY)
        with db.writer() as conn:
            jobs._record_failures(conn, "mcp_servers", [self.ids["gone"]], now)
        self.assertEqual(self._state()["gone"], ("ok", None))


class DownPageTests(TemporaryDatabaseTestCase):
    """2026-12-28: an operator asked that its shut-down service be marked discontinued and its connection
    instructions obsolete. The page of a down listing gave them as if they worked."""

    PAGES = {"x402": ("services", "/services/", "How to call"), "a2a": ("a2a_agents", "/a2a/agents/", "How to call"),
             "mcp": ("mcp_servers", "/mcp/servers/", "How to connect")}

    def test_a_down_page_says_so_beside_its_connection_details(self):
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for kind, (table, path, heading) in self.PAGES.items():
            with db.writer() as conn:
                for label, endpoint in (("gone", "https://slop-checker.lazynext.com/" + kind), ("silent", None)):
                    _upsert(kind)(conn, _row(kind, "%s-%s" % (label, kind), endpoint=endpoint))
            for label, badge, note in (("gone", "● down · discontinued", "obsolete"),
                                       ("silent", "● down<", "will probably not work")):
                with self.subTest(kind=kind, label=label):
                    slug = "%s-%s" % (label, kind)
                    with db.writer() as conn:
                        conn.execute("UPDATE %s SET health='ok' WHERE slug=?" % table, (slug,))
                    self.assertNotIn("data-down-note", client.get(path + slug).text)
                    with db.writer() as conn:
                        conn.execute("UPDATE %s SET health='down' WHERE slug=?" % table, (slug,))
                    page = client.get(path + slug).text
                    self.assertIn(badge, page)
                    section = page.split(">%s</h2>" % heading, 1)[1].split("</section>", 1)[0]
                    self.assertIn(note, section.split("data-down-note", 1)[1].split("</p>", 1)[0])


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
