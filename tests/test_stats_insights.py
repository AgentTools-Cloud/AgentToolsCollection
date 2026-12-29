"""Sections 14-21 of /stats and the collections behind them (offline)."""

import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from unittest.mock import patch

import httpx

from directory import bot_traffic, buyers, crawlers, db, jobs, stats, stats_insights as S
from test_ingestion_pipeline import TemporaryDatabaseTestCase


class EarnersTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.now = int(time.time())
        pay = json.dumps({"price_min_usd": 0.01})
        with db.writer() as c:
            for i, (slug, q) in enumerate((("a", 0.9), ("b", 0.5), ("c", 0.7))):
                c.execute("INSERT INTO services(id, slug, name, url, source, created_at, updated_at, "
                          "health, payment, quality_score) VALUES(?,?,?,?,'test',1,1,'ok',?,?)",
                          (i + 1, slug, slug.upper(), f"https://{slug}.example/", pay, q))
            # 0xaa is advertised by listings 1 and 2; 0xbb by 3.
            for sid, addr in ((1, "0xaa"), (2, "0xaa"), (3, "0xbb")):
                c.execute("INSERT INTO service_paytos VALUES(?,?,?,?,?)",
                          (sid, "base", addr, self.now, self.now))
            db.record_payto_activity(c, {
                ("base", "0xaa"): {"ok": True, "tx": 300, "payers": 30, "raw_tx": 300},
                ("base", "0xbb"): {"ok": True, "tx": 50, "payers": 40, "raw_tx": 50},
            }, self.now)

    def test_one_row_per_wallet_named_after_best_listing(self):
        with closing(db.connect(read_only=True)) as c:
            e = S.x402_earners(c, self.now)
        self.assertEqual(e["sellers"], 2)
        self.assertEqual(e["listings"], 3)
        self.assertEqual([r["name"] for r in e["top"]], ["C", "A"])   # by paying wallets
        a = e["top"][1]
        self.assertEqual((a["listings"], a["payments"], a["revenue_floor_usd"]), (2, 300, 3.0))
        self.assertEqual(e["revenue_floor_total_usd"], 3.5)

    def test_public_snapshot_trims_the_list(self):
        from directory import stats
        snap = {"earners": {"top": [{"name": str(i)} for i in range(25)]}}
        self.assertEqual(len(stats.public_snapshot(snap)["earners"]["top"]), S.EARNERS_PUBLIC)

    def buyers_section(self):
        with closing(db.connect(read_only=True)) as c:
            return S.x402_earners(c, self.now)["buyers"]

    def test_sellers_are_grouped_by_buyer_once_nearly_all_are_labelled(self):
        def label(address, value):
            with db.writer() as c:
                c.execute("INSERT INTO seller_buyers VALUES('base',?,?,'h','m',?)", (address, value, self.now))
        label("0xaa", "builder")
        label("0xgone", "work")                       # no longer a paid seller
        self.assertEqual(self.buyers_section()["available"], False)
        label("0xbb", "personal")
        out = self.buyers_section()
        self.assertEqual((out["available"], out["labelled"]), (True, 2))
        self.assertEqual([(r["count"], r["pct"]) for r in out["rows"]], [(1, 50.0), (0, 0.0), (1, 50.0), (0, 0.0)])

    def test_a_seller_is_asked_about_once_until_its_texts_change(self):
        asked = []

        def handler(request):
            sellers = json.loads(json.loads(request.content)["messages"][1]["content"].split("\nSellers:\n")[1])
            asked.append(len(sellers))
            answer = {"items": [{"p": s["p"], "label": "work"} for s in sellers]}
            return httpx.Response(200, json={"choices": [{"message": {"content": "```json\n%s\n```" % json.dumps(answer)}}]})

        real = httpx.Client
        model = {"AGENT_TOOLS_SAFETY_BASE_URL": "http://model.invalid", "AGENT_TOOLS_SAFETY_API_KEY": "k",
                 "AGENT_TOOLS_SAFETY_MODEL": "m"}
        with patch.dict(os.environ, {**model, "AGENT_TOOLS_SAFETY_MODEL": ""}):
            self.assertEqual(buyers.label_sellers(now=self.now), {"configured": False})
        with patch.dict(os.environ, model), patch.object(
                buyers.httpx, "Client", lambda **kw: real(transport=httpx.MockTransport(handler), **kw)):
            self.assertEqual(buyers.label_sellers(now=self.now)["labelled"], 2)
            self.assertEqual(buyers.label_sellers(now=self.now)["to_label"], 0)
            with db.writer() as c:
                c.execute("UPDATE services SET description='now sells shirts' WHERE id=3")
            self.assertEqual(buyers.label_sellers(now=self.now)["labelled"], 1)
        self.assertEqual(asked, [2, 1])
        self.assertEqual(self.buyers_section()["rows"][1]["count"], 2)


class PatternTests(TemporaryDatabaseTestCase):
    def test_pattern_columns_and_earliest_payment_are_kept(self):
        now = int(time.time())
        res = {"ok": True, "tx": 4, "payers": 2, "raw_tx": 4,
               "daily": {"2026-11-28": 3, "2026-11-29": 1}, "max_window_tx": 3,
               "amount_sum_usd": 0.04, "amounts": {"10000": 4}, "first_paid_at": now - 500}
        with db.writer() as c:
            db.record_payto_activity(c, {("base", "0xaa"): res}, now)
            db.record_payto_activity(c, {("base", "0xaa"): {**res, "first_paid_at": now - 100}}, now + 1)
        with closing(db.connect(read_only=True)) as c:
            row = c.execute("SELECT * FROM payto_activity").fetchone()
        self.assertEqual(json.loads(row["daily_json"]), {"2026-11-28": 3, "2026-11-29": 1})
        self.assertEqual((row["max_window_tx"], row["distinct_amounts"], row["top_amount_share"]),
                         (3, 1, 1.0))
        self.assertEqual(row["first_paid_at"], now - 500)      # earliest wins
        self.assertEqual(row["pattern_since"], now)            # first run that stored patterns

    def test_merge_across_slices(self):
        m = crawlers.merge_pattern([
            {"daily": {"d1": 2}, "amounts": {"5": 2}, "max_window_tx": 2, "amount_sum_usd": 1.0,
             "first_paid_at": 200},
            {"daily": {"d1": 1, "d2": 4}, "amounts": {"5": 1, "7": 4}, "max_window_tx": 4,
             "amount_sum_usd": 2.5, "first_paid_at": 100}])
        self.assertEqual(m["daily"], {"d1": 3, "d2": 4})
        self.assertEqual(m["amounts"], {"5": 3, "7": 4})
        self.assertEqual((m["max_window_tx"], m["amount_sum_usd"], m["first_paid_at"]), (4, 3.5, 100))

    def test_section_waits_for_a_week_of_series(self):
        with closing(db.connect(read_only=True)) as c:
            self.assertFalse(S.payment_patterns(c, int(time.time()))["available"])


class ToolChangeTests(TemporaryDatabaseTestCase):
    def test_added_removed_and_redescribed_tools_are_history(self):
        with db.writer() as c:
            _, sid = db.upsert_mcp_server(c, {"slug": "m", "name": "M", "endpoint_url": "https://m.example/mcp",
                                              "source": "smithery", "source_id": "m"})
            c.execute("UPDATE mcp_servers SET tools_json=?, tools_text=? WHERE id=?",
                      (json.dumps([{"name": "a"}, {"name": "b"}]), "a x b y", sid))
            jobs._record_tool_changes(c, [(sid, ["a", "c"], "a x c z", None)], 10)
            jobs._record_tool_changes(c, [(sid, ["a", "b"], "a CHANGED b y", None)], 11)
        with closing(db.connect(read_only=True)) as c:
            rows = [(r["field"], r["old"], r["new"]) for r in db.listing_changes(c, "mcp", sid, 10)
                    if r["field"].startswith("tool")]
        self.assertIn(("tools", "removed: b", "added: c"), rows)
        self.assertTrue(any(f == "tool_descriptions" for f, _o, _n in rows))

    def test_reading_past_the_first_page_is_not_a_change_and_a_failed_page_loses_nothing(self):
        # 2026-12-23: the probe follows tools/list to its last page. What it now reads beyond the first page of a
        # list captured before was not added by the server.
        def listed(names, count, complete=True, first_page=None):
            return {"status": "ok", "latency_ms": 5, "http_status": 200, "conformance": "pass", "tool_count": count,
                    "tools": [{"name": n, "description": "d"} for n in names], "tools_complete": complete,
                    "tools_first_page": first_page, "protocol_version": "2025-11-25"}

        def probe(res):
            with patch.object(jobs.crawlers, "probe_mcp_health", return_value=res), patch.object(jobs, "_wait_for_host"):
                jobs.cmd_health_mcp(ids=[sid])
            with closing(db.connect(read_only=True)) as c:
                row = c.execute("SELECT tool_count, tools_json, health FROM mcp_servers WHERE id=?", (sid,)).fetchone()
                changes = [(r["old"], r["new"]) for r in db.listing_changes(c, "mcp", sid, 10) if r["field"] == "tools"]
            return row["tool_count"], [t["name"] for t in json.loads(row["tools_json"])], row["health"], changes

        with db.writer() as c:
            _, sid = db.upsert_mcp_server(c, {"slug": "paged", "name": "Paged", "endpoint_url": "https://p.example/mcp",
                                              "source": "smithery", "source_id": "paged"})
            c.execute("UPDATE mcp_servers SET tools_json=?, tools_text='a d b d', tool_count=2, health_checked=? WHERE id=?",
                      (json.dumps([{"name": "a", "description": "d"}, {"name": "b", "description": "d"}]),
                       jobs._ONE_PAGE_CAPTURES_UNTIL - 3600, sid))
        self.assertEqual(probe(listed("abcde", 5, first_page=["a", "b"])), (5, list("abcde"), "ok", []))
        # The third page fails today: the list read to the end before stays, and nothing was removed.
        self.assertEqual(probe(listed("abcd", 4, complete=False, first_page=["a", "b"])), (5, list("abcde"), "ok", []))
        # A tool the server really adds is still recorded, also when it starts a second page.
        with db.writer() as c:
            c.execute("UPDATE mcp_servers SET health_checked=? WHERE id=?", (jobs._ONE_PAGE_CAPTURES_UNTIL + 3600, sid))
        self.assertEqual(probe(listed("abcdef", 6, first_page=list("abcde"))), (6, list("abcdef"), "ok", [(None, "added: f")]))


class ReliabilityTests(TemporaryDatabaseTestCase):
    def test_a_listing_taken_down_is_not_counted_though_its_probes_are_kept(self):
        now = int(time.time())
        with db.writer() as c:
            for slug, status in (("listed", "ok"), ("removed", "down")):
                _, agent_id = db.upsert_a2a_agent(c, {
                    "slug": slug, "name": slug, "endpoint_url": f"https://{slug}.example/a2a",
                    "card_url": f"https://{slug}.example/.well-known/agent-card.json",
                    "source": "fixture", "source_id": slug})
                c.executemany("INSERT INTO a2a_health_history(agent_id, checked_at, status) VALUES(?,?,?)",
                              [(agent_id, now - day * 86400, status) for day in range(5)])
            c.execute("DELETE FROM a2a_agents WHERE slug='removed'")
        with closing(db.connect(read_only=True)) as c:
            shown = stats.reliability(c, now)["a2a"]
        self.assertEqual((shown["tracked"], [(r["label"], r["count"]) for r in shown["uptime"] if r["count"]]), (1, [("100%", 1)]))


class HostingTests(unittest.TestCase):
    def test_platform_from_host(self):
        self.assertEqual(S.platform_of("https://x.y.workers.dev/mcp"), "Cloudflare Workers")
        self.assertEqual(S.platform_of("https://app-abc.a.run.app/"), "Google Cloud Run")
        self.assertEqual(S.platform_of("https://api.example.com/"), "Own domain or other")
        self.assertIsNone(S.platform_of(""))


class BotTrafficTests(TemporaryDatabaseTestCase):
    def test_classify(self):
        self.assertEqual(bot_traffic.classify("Mozilla/5.0 (compatible; GPTBot/1.2)"),
                         ("AI training crawler", "GPTBot"))
        self.assertEqual(bot_traffic.classify("Mozilla/5.0 (compatible; ShapBot/1)")[1], "ShapBot")
        self.assertEqual(bot_traffic.classify("Forge-Query-Ranking/1.0"),
                         ("Other automated client", "Forge-Query-Ranking"))
        self.assertEqual(bot_traffic.classify("Mozilla/5.0 (Windows NT 10.0) Chrome/120")[0],
                         "Browser or unknown")

    def test_complete_utc_days_only_and_no_ip_kept(self):
        line = ('1.2.3.4 - 1.2.3.4 [{t}] "GET /mcp HTTP/1.1" 200 10 cc=US rt=0.1 '
                'ua="{ua}" xpay_req_len=- ref="-"\n')
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "site.access.log")
            with open(path, "w") as f:
                f.write(line.format(t="27/Nov/2026:23:00:00 +0800", ua="GPTBot/1"))   # 11-27 UTC (oldest, partial)
                f.write(line.format(t="28/Nov/2026:09:00:00 +0800", ua="GPTBot/1"))   # 11-28 UTC
                f.write(line.format(t="28/Nov/2026:10:00:00 +0800", ua="curl/8"))
                f.write(line.format(t="29/Nov/2026:09:00:00 +0800", ua="GPTBot/1"))   # 11-29 UTC
            written = bot_traffic.cmd_bot_traffic(db.writer, base=path)
        self.assertIn("2026-11-28", written)
        self.assertNotIn("2026-11-27", written)
        with closing(db.connect(read_only=True)) as c:
            rows = c.execute("SELECT * FROM bot_traffic WHERE day='2026-11-28' ORDER BY agent").fetchall()
            self.assertEqual([(r["agent"], r["requests"]) for r in rows],
                             [("GPTBot", 1), ("curl or wget", 1)])
            self.assertNotIn("1.2.3.4", json.dumps([dict(r) for r in rows]))
            out = S.crawler_traffic(c, int(time.mktime((2026, 11, 30, 0, 0, 0, 0, 0, 0))))
        self.assertTrue(out["available"])


if __name__ == "__main__":
    unittest.main()
