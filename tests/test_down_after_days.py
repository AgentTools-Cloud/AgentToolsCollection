import re
import time
import unittest
from unittest.mock import patch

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


class AskedAgainTests(TemporaryDatabaseTestCase):
    """One request without an answer used to be the verdict of the day: a listing that answered in the last
    week is asked up to twice more after the pass (2026-12-29)."""

    def setUp(self):
        super().setUp()
        self.asked = []
        self.answers = {}
        self.enterContext(patch.object(jobs, "_wait_for_host"))

    def answer(self, url):
        self.asked.append(url)
        left = self.answers[url]
        code = left.pop(0) if len(left) > 1 else left[0]
        return {"status": "ok" if code == 200 else "down", "latency_ms": 5, "http_status": code}

    def add_mcp(self, slug, *codes, down_since=None):
        url = "https://%s.example/mcp" % slug
        with db.writer() as conn:
            db.upsert_mcp_server(conn, _row("mcp", slug, endpoint=url))
            conn.execute("UPDATE mcp_servers SET down_since=? WHERE slug=?", (down_since, slug))
        self.answers[url] = list(codes)
        return url

    def run_mcp(self):
        with patch.object(jobs.crawlers, "probe_mcp_health",
                          side_effect=lambda url, discover_modern=False: self.answer(url)):
            self.assertEqual(jobs.cmd_health_mcp(), 0)
        history = {}
        for r in self.query("SELECT m.slug, h.status FROM mcp_health_history h "
                            "JOIN mcp_servers m ON m.id=h.server_id ORDER BY h.id"):
            history.setdefault(r["slug"], []).append(r["status"])
        return {r["slug"]: (r["health"], history.get(r["slug"]))
                for r in self.query("SELECT slug, health FROM mcp_servers")}

    def test_an_mcp_server_that_answers_a_repeat_is_healthy_and_recorded_once(self):
        now = int(time.time())
        asleep = self.add_mcp("asleep", None, 503, 200)
        lost = self.add_mcp("lost", None, 200, down_since=now - 2 * DAY)
        gone = self.add_mcp("gone", None)
        long_gone = self.add_mcp("longgone", None, 200, down_since=now - (jobs.ASK_AGAIN_DAYS + 1) * DAY)
        suspended = self.add_mcp("suspended", 402, 200)
        up = self.add_mcp("up", 200)
        self.assertEqual(self.run_mcp(), {
            "asleep": ("ok", ["ok"]), "lost": ("ok", ["ok"]), "gone": ("degraded", ["down"]),
            "longgone": ("degraded", ["down"]), "suspended": ("degraded", ["down"]), "up": ("ok", ["ok"])})
        self.assertEqual({u: self.asked.count(u) for u in self.answers},
                         {asleep: 3, lost: 2, gone: 3, long_gone: 1, suspended: 1, up: 1})
        self.assertEqual(set(self.asked[6:]), {asleep, lost, gone})  # only after every listing had its turn

    def test_the_second_repeat_waits_for_the_first_to_have_started_the_service(self):
        self.add_mcp("asleep", None, None, 200)
        with patch.dict("os.environ", {"AGENT_TOOLS_ASK_AGAIN_GAP": "60"}), \
                patch.object(jobs.time, "sleep") as sleep:
            self.assertEqual(self.run_mcp()["asleep"], ("ok", ["ok"]))
        self.assertEqual([round(c.args[0]) for c in sleep.call_args_list], [60])

    def test_a_platform_that_is_down_is_not_asked_again_for_every_listing(self):
        urls = [self.add_mcp("same/%d" % n, 503) for n in range(3)]
        with patch.object(jobs, "ASK_AGAIN_PER_HOST", 1), \
                patch.object(jobs, "_probe_host", return_value="same.example"):
            self.assertEqual({v[1][0] for v in self.run_mcp().values()}, {"down"})
        self.assertEqual(sorted(self.asked.count(u) for u in urls), [1, 1, 3])

    def test_a_listing_that_moved_before_the_repeat_keeps_the_verdict_of_its_new_address(self):
        old = self.add_mcp("moved", None)
        self.add_mcp("up", 200)
        answer = self.answer

        def moves_meanwhile(url):
            if url == old and self.asked.count(old) == 1:
                with db.writer() as conn:
                    conn.execute("UPDATE mcp_servers SET endpoint_url='https://new.example/mcp', health='ok' "
                                 "WHERE slug='moved'")
            return answer(url)

        self.answer = moves_meanwhile
        self.assertEqual(self.run_mcp()["moved"], ("ok", None))

    def test_an_x402_listing_is_asked_again_too(self):
        with db.writer() as conn:
            for slug, codes in (("asleep", (503, 200)), ("gone", (None,)), ("missing", (404, 200))):
                url = "https://%s.example/pay" % slug
                db.upsert_service(conn, {"slug": slug, "name": slug, "url": url, "source": "test",
                                         "source_id": slug, "health": "unknown"})
                self.answers[url] = list(codes)
        with patch.object(jobs.crawlers, "probe_health",
                          side_effect=lambda url, *_a, **_k: dict(self.answer(url), x402=False)), \
                patch.object(jobs, "cmd_address_check"), patch.object(jobs, "cmd_ownership_recheck"), \
                patch.object(jobs, "cmd_rescore"):
            self.assertEqual(jobs.cmd_health(only_unknown=True), 0)
        self.assertEqual({r["slug"]: (r["status"], r["http_status"]) for r in self.query(
            "SELECT s.slug, h.status, h.http_status FROM health_history h JOIN services s ON s.id=h.service_id")},
            {"asleep": ("ok", 200), "gone": ("down", None), "missing": ("down", 404)})
        self.assertEqual(len(self.query("SELECT 1 FROM health_history")), 3)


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


    def test_an_address_on_a_shut_down_host_is_text_and_any_other_stays_a_link(self):
        # 2026-12-30: an operator asked that the agent card of its retired service be shown without a link.
        gone, elsewhere = "https://slop-checker.lazynext.com", "https://github.com/lazynext/slop-checker"
        fields = {"x402": {"url": gone, "openapi_url": gone + "/openapi.json", "well_known_url": gone + "/.well-known/x402"},
                  "a2a": {"card_url": gone + "/card.json", "homepage_url": elsewhere, "documentation_url": gone + "/docs",
                          "provider_name": "Lazynext", "provider_url": gone + "/about"},
                  "mcp": {"homepage_url": gone + "/home", "source_code_url": elsewhere}}
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for kind, (table, path, _heading) in self.PAGES.items():
            with db.writer() as conn:
                _upsert(kind)(conn, _row(kind, "gone-" + kind, endpoint=gone + "/" + kind))
                conn.execute("UPDATE %s SET %s WHERE slug=?" % (table, ", ".join(k + "=?" for k in fields[kind])),
                             (*fields[kind].values(), "gone-" + kind))
            on_host = {v for v in fields[kind].values() if v.startswith(gone)}
            for health, linked in (("down", set()), ("ok", on_host)):
                with self.subTest(kind=kind, health=health):
                    with db.writer() as conn:
                        conn.execute("UPDATE %s SET health=? WHERE slug=?" % table, (health, "gone-" + kind))
                    page = client.get(path + "gone-" + kind).text
                    links = set(re.findall(r'<a [^>]*href="(https://[^"]+)"', page))
                    self.assertEqual({u for u in links if u.startswith(gone)} & on_host, linked)
                    self.assertTrue(all(">%s<" % u in page for u in on_host))   # still shown
                    self.assertEqual(elsewhere in links, elsewhere in fields[kind].values())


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
