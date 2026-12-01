"""Entry pages and the API list each entry's known listings (2026-12-01).

Known listings are the outside directories and registries where we have seen an entry; our own
intake channels (submissions, manual adds, the a2a/mcp/x402 mirror markers) are not places where
it is listed. Every location stays recorded in listing_sources.
"""
import os
import sys
import time
import unittest
from contextlib import closing
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(__file__))

from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from directory import db, routes  # noqa: E402
from test_resources_search_and_payto_limit import _TempDB  # noqa: E402

DAY = 86400


class KnownListings(_TempDB):
    def setUp(self):
        super().setUp()
        now = int(time.time())
        with db.writer() as c:
            db.upsert_service(c, {
                "slug": "seller", "name": "Seller lookups", "url": "https://seller.example/v1/pay",
                "description": "Paid lookups", "source": "x402scan", "source_id": "s1",
                "health": "ok"})
            sid = c.execute("SELECT id FROM services WHERE slug='seller'").fetchone()[0]
            c.execute("INSERT INTO listing_sources(kind, listing_id, source, source_id, "
                      "first_seen, last_seen) VALUES ('x402', ?, 'a2a', "
                      "'agenstry:seller.example', ?, ?)", (sid, now, now))
            db.upsert_mcp_server(c, {
                "slug": "weather-remote", "name": "Weather remote",
                "description": "weather forecasts", "endpoint_url": "https://w.example/mcp",
                "health": "ok", "source": "mcp-registry", "source_id": "w"})
            mid = c.execute("SELECT id FROM mcp_servers WHERE slug='weather-remote'").fetchone()[0]
            for source, url, first, last in (
                    ("pulsemcp", "https://www.pulsemcp.com/servers/w", now - 90 * DAY, now - 60 * DAY),
                    ("submission", "https://w.example/mcp", now, now),
                    ("smithery", "javascript:alert(1)", now, now)):
                c.execute("INSERT INTO listing_sources(kind, listing_id, source, source_id, source_url, "
                          "first_seen, last_seen) VALUES ('mcp', ?, ?, 'w', ?, ?, ?)",
                          (mid, source, url, first, last))
            db.upsert_a2a_agent(c, {
                "slug": "helper-a2a", "name": "Helper", "endpoint_url": "https://helper.example/a2a",
                "card_url": "https://helper.example/.well-known/agent-card.json",
                "source": "agenstry", "source_id": "helper.example"})
        app = FastAPI()
        app.include_router(routes.router)
        self.client = TestClient(app)
        self.enterContext(patch.object(routes.search_terms, "record"))

    @staticmethod
    def directories(body):
        return sorted(s["directory"] for s in body["known_listings"])

    def test_pages_list_known_listings_without_our_own_channels(self):
        pages = {"/services/seller": ["x402scan"],
                 "/mcp/servers/weather-remote": ["MCP Registry", "PulseMCP", "smithery"],
                 "/a2a/agents/helper-a2a": ["Agenstry"]}
        for path, shown in pages.items():
            r = self.client.get(path)
            self.assertEqual(r.status_code, 200, path)
            section = r.text.split('id="known-listings"', 1)[1].split("</section>", 1)[0]
            self.assertIn("Known listings", section, path)
            self.assertEqual(section.count("rounded-full"), len(shown), path)
            for text in shown:
                self.assertIn(text, section, path)
            for text in ("submission", "javascript:"):
                self.assertNotIn(text, section, path)
            self.assertNotIn("Listed at (", r.text, path)
        self.assertIn("last seen ", self.client.get("/mcp/servers/weather-remote").text)

    def test_api_returns_known_listings_not_sources(self):
        x402 = self.client.get("/api/v1/services/seller").json()
        mcp = self.client.get("/api/v1/mcp/servers/weather-remote").json()
        a2a = self.client.get("/api/v1/a2a/agents/helper-a2a").json()
        self.assertEqual(self.directories(x402), ["x402scan"])
        self.assertEqual(self.directories(mcp), ["mcp-registry", "pulsemcp", "smithery"])
        self.assertEqual(self.directories(a2a), ["agenstry"])
        by_dir = {s["directory"]: s for s in mcp["known_listings"]}
        self.assertEqual(by_dir["pulsemcp"]["url"], "https://www.pulsemcp.com/servers/w")
        self.assertIsNone(by_dir["smithery"]["url"])
        for body in (x402, mcp, a2a):
            self.assertNotIn("sources", body)
        found = self.client.get("/api/v1/search", params={"q": "Seller"}).json()["services"]
        self.assertEqual(self.directories(found[0]), ["x402scan"])
        for kind, expected in (("x402", ["x402scan"]), ("mcp", ["mcp-registry", "pulsemcp", "smithery"]),
                               ("a2a", ["agenstry"])):
            items = self.client.get("/api/v1/export", params={"kind": kind}).json()["items"]
            self.assertEqual(len(items), 1, kind)
            self.assertEqual(self.directories(items[0]), expected, kind)
            self.assertNotIn("sources", items[0], kind)

    def test_every_location_stays_recorded(self):
        with closing(db.connect(read_only=True)) as c:
            names = {r["source"] for r in db.listing_sources(c, "x402", c.execute(
                "SELECT id FROM services WHERE slug='seller'").fetchone()[0])}
        self.assertEqual(names, {"x402scan", "a2a"})


if __name__ == "__main__":
    unittest.main()
