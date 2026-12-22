"""The daily check asks the listing address itself where its health probe leaves open what that address
answers, and the call example rests on the answer. Offline: mocked HTTP, temporary database."""
import os
import sys
import unittest
from contextlib import closing
from unittest.mock import patch

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from directory import cards, db, jobs  # noqa: E402
from test_resources_search_and_payto_limit import _TempDB  # noqa: E402

A, B, C, D = ("https://a.example.test/pay", "https://b.example.test/pay",
              "https://c.example.test/", "https://d.example.test/pay")


class AddressAnswer(unittest.TestCase):
    def ask(self, handler, *request):
        seen = []

        def reply(sent):
            seen.append(sent)
            return handler(sent)

        with patch.object(jobs.public_http, "client",
                          side_effect=lambda **k: httpx.Client(transport=httpx.MockTransport(reply), **k)):
            return jobs._address_answer(*request), seen

    def test_one_request_made_the_way_the_example_shows_it(self):
        status, seen = self.ask(lambda sent: httpx.Response(308, headers={"location": A + "/"}), "GET", A, None)
        self.assertEqual(status, 308)      # the redirect is the answer, as it is for curl without -L
        self.assertEqual([(sent.method, str(sent.url), sent.content) for sent in seen], [("GET", A, b"")])
        self.assertNotIn("content-type", seen[0].headers)
        status, seen = self.ask(lambda sent: httpx.Response(402), "POST", A, '{"q":"x"}')
        self.assertEqual((status, seen[0].method, seen[0].content, seen[0].headers["content-type"]),
                         (402, "POST", b'{"q":"x"}', "application/json"))

    def test_no_http_answer_is_none(self):
        def refuse(sent):
            raise httpx.ConnectError("refused")

        self.assertIsNone(self.ask(refuse, "GET", A, None)[0])


class AddressCheck(_TempDB):
    def add(self, slug, url, **columns):
        with db.writer() as c:
            db.upsert_service(c, {"slug": slug, "name": slug, "url": url, "source": "test",
                                  "source_id": slug, "health": "ok"})
            if columns:
                c.execute("UPDATE services SET %s WHERE slug=?" % ", ".join(k + "=?" for k in columns),
                          (*columns.values(), slug))

    def stored(self):
        return {r["slug"]: (r["address_status"], r["address_checked"])
                for r in self.q("SELECT slug, address_status, address_checked FROM services")}

    def template(self, slug):
        with closing(db.connect(read_only=True)) as c:
            row = db.row_to_dict(c.execute("SELECT * FROM services WHERE slug=?", (slug,)).fetchone())
        return cards.build_call_template(row)["http_x402"]

    def asked(self, answers, run=None, **kw):
        calls = []

        def answer(method, url, body):
            calls.append((method, url, body))
            return answers.get(url)

        with patch.object(jobs, "_address_answer", side_effect=answer):
            self.assertEqual((run or jobs.cmd_address_check)(**kw), 0)
        return sorted(calls)

    def test_asks_where_the_example_has_no_evidence_and_stores_the_answer(self):
        self.add("handshake", A, mcp_url="https://a.example.test/mcp", http_status=200, health_checked=1000)
        self.add("silent", B, mcp_url="https://b.example.test/mcp", http_status=200, health_checked=1000)
        self.add("head", C, http_status=200, health_checked=1000)
        self.add("quoted", D, http_status=402, health_checked=1000)
        measured = "SELECT http_status, x402_ok, health, health_checked FROM services ORDER BY slug"
        before = self.q(measured)
        self.assertEqual(self.asked({A: 402, C: 301}), [("GET", A, None), ("GET", B, None), ("GET", C, None)])
        stored = self.stored()
        self.assertEqual((stored["handshake"][0], stored["silent"][0], stored["head"][0], stored["quoted"]),
                         (402, None, 301, (None, None)))
        self.assertTrue(all(stored[slug][1] > 1000 for slug in ("handshake", "silent", "head")))
        # the example rests on the answer, and only the example: health and the 402 badge are untouched
        self.assertEqual(self.template("handshake")["example"]["basis"], "availability_check")
        self.assertIn("# expect HTTP 402 Payment Required", self.template("handshake")["curl_probe"])
        self.assertIn("# not confirmed: our last availability check got no HTTP answer here",
                      self.template("silent")["curl_probe"])
        self.assertIn("# our last availability check got HTTP 301 here, not 402", self.template("head")["curl_probe"])
        self.assertEqual(self.q(measured), before)
        # the next round asks all of them again
        self.assertEqual([call[1] for call in self.asked({})], [A, B, C])

    def test_an_answer_older_than_the_round_before_no_longer_stands(self):
        self.add("handshake", A, mcp_url="https://a.example.test/mcp", http_status=200, health_checked=10_000_000)
        self.asked({A: 402})
        self.assertEqual(self.template("handshake")["example"]["basis"], "availability_check")
        with db.writer() as c:       # as if the rounds had stopped for two days
            c.execute("UPDATE services SET address_checked=? WHERE slug='handshake'",
                      (10_000_000 - cards.ADDRESS_CHECK_FRESH - 1,))
        self.assertIn("# not confirmed: our availability check has not requested this address",
                      self.template("handshake")["curl_probe"])
        self.assertEqual([call[1] for call in self.asked({A: 402})], [A])
        self.assertEqual(self.template("handshake")["example"]["basis"], "availability_check")

    def test_a_round_without_ids_leaves_quarantined_listings_to_their_own_round(self):
        self.add("fresh", A, mcp_url="https://a.example.test/mcp")
        self.add("old", B, mcp_url="https://b.example.test/mcp", down_since=1000)
        self.assertEqual([call[1] for call in self.asked({})], [A])
        self.assertEqual([call[1] for call in self.asked({}, quarantined_only=True)], [B])
        ids = [r["id"] for r in self.q("SELECT id FROM services WHERE slug='old'")]
        self.assertEqual([call[1] for call in self.asked({}, ids=ids)], [B])

    def test_an_address_change_drops_the_answer(self):
        self.assertIn("address_status", db._MEASURED_RESET["x402"])
        self.assertIn("address_checked", db._MEASURED_RESET["x402"])

    def test_the_health_job_asks_the_listings_it_probed_and_survives_a_failure(self):
        self.add("new", C, health="unknown")
        self.add("known", D)
        probe = {"status": "ok", "latency_ms": 1, "http_status": 200, "x402": False}
        with patch.object(jobs.crawlers, "probe_health", return_value=probe), \
                patch.object(jobs, "cmd_ownership_recheck") as claims, patch.object(jobs, "cmd_rescore"), \
                patch.object(jobs, "_maintain_down_since"):
            self.assertEqual(self.asked({C: 402}, run=jobs.cmd_health, only_unknown=True), [("GET", C, None)])
            claims.assert_called_once_with()
            self.assertEqual(self.template("new")["example"]["basis"], "availability_check")
            self.assertEqual(self.stored()["known"], (None, None))
            with db.writer() as c:
                c.execute("UPDATE services SET health='unknown' WHERE slug='new'")
            with patch.object(jobs, "cmd_address_check", side_effect=RuntimeError("boom")):
                self.assertEqual(jobs.cmd_health(only_unknown=True), 0)
            self.assertEqual(self.q("SELECT health FROM services WHERE slug='new'"), [{"health": "ok"}])

    def test_the_health_job_can_probe_just_the_listings_named(self):
        self.add("named", A)
        self.add("quarantined", B, health="down", down_since=1000)
        self.add("other", D, health="degraded")
        ids = [r["id"] for r in self.q("SELECT id FROM services WHERE slug IN ('named', 'quarantined')")]
        probed = []

        def probe(url, *_args, **_kw):
            probed.append(url)
            return {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True}

        with patch.object(jobs.crawlers, "probe_health", side_effect=probe), \
                patch.object(jobs, "cmd_ownership_recheck") as claims, patch.object(jobs, "cmd_rescore"), \
                patch.object(jobs, "cmd_health_a2a") as a2a, patch.object(jobs, "cmd_health_mcp") as mcp, \
                patch.object(jobs, "cmd_stats_snapshot") as snapshot:
            self.assertEqual(self.asked({}, run=jobs.cmd_health, ids=ids), [])
            self.assertEqual(self.asked({}, run=jobs.cmd_health, ids=[]), [])
        self.assertEqual(sorted(probed), [A, B])
        self.assertEqual({r["slug"]: (r["health"], r["down_since"])
                          for r in self.q("SELECT slug, health, down_since FROM services")},
                         {"named": ("ok", None), "quarantined": ("ok", None), "other": ("degraded", None)})
        # a miss in the ownership recheck counts towards revoking a claim: only the scheduled passes run it
        for scheduled_only in (claims, a2a, mcp, snapshot):
            scheduled_only.assert_not_called()
        with patch.object(jobs, "cmd_health", return_value=0) as run:
            self.assertEqual(jobs.main(["health", "--ids", "%d,%d" % tuple(ids)]), 0)
            run.assert_called_once_with(ids=ids)
            self.assertEqual(jobs.main(["health"]), 0)
            self.assertEqual(run.call_args_list[-1].kwargs, {"a2a_beside_mcp": True})   # the daily run

    def test_the_daily_run_keeps_the_a2a_pass_in_a_process_of_its_own_next_to_the_mcp_pass(self):
        # 2026-12-22: the A2A pass asks every listing that answers once more alone (latency is no longer taken
        # inside the worker pool) and takes about an hour instead of seven minutes. Next to the MCP pass it adds
        # nothing to the daily run; it is another process because a thread would share the interpreter with the
        # MCP pass's workers, which is what made the latencies wrong.
        import subprocess
        self.add("known", A)
        order = []

        class Pass:
            def __init__(self, hangs=False):
                self.hangs = hangs

            def wait(self, timeout=None):
                if self.hangs and timeout is not None:
                    raise subprocess.TimeoutExpired("health-a2a", timeout)
                order.append("a2a process over")
                return 0

            def kill(self):
                order.append("a2a process stopped")

        def start(argv, **_kw):
            order.append("a2a process started: " + " ".join(argv[1:]))
            return Pass(hangs=hanging)

        probe = {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True}
        with patch.object(jobs.crawlers, "probe_health", return_value=probe), \
                patch.object(jobs, "cmd_ownership_recheck"), patch.object(jobs, "cmd_rescore"), \
                patch.object(jobs, "cmd_address_check"), patch.object(jobs, "cmd_readiness"), \
                patch.object(jobs, "cmd_stats_snapshot"), patch.object(jobs, "cmd_history_rollup"), \
                patch.object(jobs, "cmd_health_a2a", side_effect=lambda: order.append("a2a pass here")), \
                patch.object(jobs, "cmd_health_mcp", side_effect=lambda: order.append("mcp pass")), \
                patch("subprocess.Popen", side_effect=start) as popen:
            hanging = False
            self.assertEqual(jobs.cmd_health(a2a_beside_mcp=True), 0)
            self.assertEqual(order, ["a2a process started: -m directory.jobs health-a2a", "mcp pass",
                                     "a2a process over"])
            # Not the daily run from the timer (a caller in this process, the tests): the pass runs here, first.
            del order[:]
            self.assertEqual(jobs.cmd_health(), 0)
            self.assertEqual(order, ["a2a pass here", "mcp pass"])
            # A pass still going long after the MCP pass is stopped, and the daily run goes on.
            del order[:]
            hanging = True
            self.assertEqual(jobs.cmd_health(a2a_beside_mcp=True), 0)
            self.assertEqual(order[1:], ["mcp pass", "a2a process stopped", "a2a process over"])
            # No process to be had: the pass runs here.
            del order[:]
            popen.side_effect = OSError("cannot fork")
            self.assertEqual(jobs.cmd_health(a2a_beside_mcp=True), 0)
            self.assertEqual(order, ["a2a pass here", "mcp pass"])


if __name__ == "__main__":
    unittest.main()
