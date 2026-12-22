"""An MCP listing that names no credential is filed by what its last anonymous probe met (2026-12-22).

The unified API has reported a server that answered 401 or 403 as needing a credential since 2026-11-26. The
HTML directory kept reading the stated method alone: its "Open" filter, its counts and its badges held 20,944
servers that refuse anonymous callers, and their pages said "Access: not declared". Both also took a
directory's "open" for the owner's: 15 more.
"""
import html
import re
from contextlib import closing

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import db, resources, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase

OAUTH = '{"resource_metadata": true, "server_metadata": true}'
TIER = {"open": "open", "human_key": "key", "agent_pays": "x402"}
KEY, OPEN = "🔑 human key", "🔓 open"


class _Listings(TemporaryDatabaseTestCase):
    def add(self, slug, auth=None, status=200, discovery=None, x402=0, owner=False):
        with db.writer() as conn:
            db.upsert_mcp_server(conn, {
                "slug": slug, "name": slug, "description": "fixture",
                "endpoint_url": "https://%s.example/mcp" % slug, "auth_method": auth,
                "http_status": status, "health": "ok", "source": "fixture", "source_id": slug})
            # Written by the probes and by an owner's edit, not by a crawl.
            conn.execute("UPDATE mcp_servers SET auth_discovery_json=?, x402_supported=?, owner_edited=? WHERE slug=?",
                         (discovery, x402, '["auth_method", "name"]' if owner else None, slug))


class AccessTierTests(_Listings):
    def test_filter_and_counts_file_each_listing_where_the_api_does(self):
        cells = [(auth, status, owner)
                 for auth in (None, "", "none", "open", "public", "null", "unknown", "[]", "oauth", "bearer_api_key")
                 for status in (200, 401, 403, None) for owner in (False, True)]
        slugs = {cell: "cell-%03d" % n for n, cell in enumerate(cells)}
        for (auth, status, owner), slug in slugs.items():
            self.add(slug, auth, status, owner=owner)
        self.add("paid", None, 401, x402=1)
        with closing(db.connect(read_only=True)) as conn:
            api = {row["slug"]: TIER[resources.normalize_mcp_server(db.mcp_row_to_dict(row))["access"]["model"]]
                   for row in conn.execute("SELECT * FROM mcp_servers")}
            listed = {row["slug"]: tier for tier in TIER.values()
                      for row in db.search_mcp(conn, access=tier, limit=500)}
            stats = db.mcp_stats(conn)
        for (auth, status, owner), slug in slugs.items():
            with self.subTest(auth=auth, http_status=status, owner=owner):
                self.assertEqual(listed[slug], api[slug])
        self.assertEqual(listed["paid"], "x402")
        self.assertEqual({tier: stats["access_" + tier] for tier in TIER.values()},
                         {tier: sum(got == tier for got in api.values()) for tier in TIER.values()})
        # The rule, not only the agreement. Nothing stated and a refused probe is not open; "open" from a
        # directory yields to the probe and the owner's does not; a named credential stands.
        for cell, tier in (((None, 401, False), "key"), (("", 403, False), "key"), (("null", 401, False), "key"),
                           ((None, 401, True), "key"), (("none", 401, False), "key"), (("open", 403, False), "key"),
                           (("none", 401, True), "open"), (("open", 403, True), "open"),
                           ((None, 200, False), "open"), ((None, None, False), "open"), (("none", 200, False), "open"),
                           (("oauth", 200, False), "key"), (("bearer_api_key", 401, False), "key")):
            with self.subTest(cell=cell):
                self.assertEqual(listed[slugs[cell]], tier)


class AccessPageTests(_Listings):
    CLOSED = {"signs-in", "wants-a-key", "refuses", "states-a-key", "listed-open", "listed-open-refuses"}
    ANSWERING = {"answers", "owner-says-open"}

    def setUp(self):
        super().setUp()
        self.add("signs-in", None, 401, OAUTH)
        self.add("wants-a-key", None, 401)
        self.add("refuses", "", 403)
        self.add("answers", None, 200)
        self.add("states-a-key", "bearer_api_key", 401)
        self.add("listed-open", "open", 401, OAUTH)
        self.add("listed-open-refuses", "none", 403)
        self.add("owner-says-open", "none", 401, owner=True)
        app = FastAPI()
        app.include_router(routes.router)
        self.client = TestClient(app)

    def test_filter_badges_and_counts_follow_the_probe(self):
        for access, slugs, badge, other in (("key", self.CLOSED, KEY, OPEN), ("open", self.ANSWERING, OPEN, KEY)):
            for view in ("cards", "table"):
                with self.subTest(access=access, view=view):
                    page = self.client.get("/_partials/mcp", params={"access": access, "view": view},
                                           headers={"HX-Request": "true"}).text
                    self.assertEqual(set(re.findall(r'href="/mcp/servers/([^"]+)"', page)), slugs)
                    self.assertEqual(page.count(badge), len(slugs))
                    self.assertNotIn(other, page)
                    if view == "cards":     # the stated method is a badge of its own unless the probe overrode it
                        stated = set(re.findall(r">(open|none|bearer_api_key)</span>", page))
                        self.assertEqual(stated, {"bearer_api_key"} if access == "key" else {"none"})
        page = self.client.get("/mcp").text
        self.assertIn("Open: no credentials (2). Human key: provision a key or OAuth first (6).", page)
        board = page[page.index("Top rated"):]
        rows = re.findall(r'<tr class="hover:bg-slate-50/60">(.*?)</tr>', board[:board.index("</table>")], re.S)
        self.assertEqual({re.search(r'href="/mcp/servers/([^"]+)"', row).group(1): KEY in row for row in rows},
                         {slug: slug in self.CLOSED for slug in self.CLOSED | self.ANSWERING})

    def test_page_says_what_the_probe_met_and_keeps_a_statement(self):
        answered = "the endpoint answered our probe with HTTP 401"
        for slug, line, card, note in (
                ("signs-in", "Access: OAuth sign-in (the listing declares nothing; %s and publishes OAuth metadata)."
                 % answered, "oauth from our probe, not declared",
                 "publishes OAuth metadata, so this request is refused as it stands. "
                 "An MCP client that supports MCP authorization signs in for you."),
                ("wants-a-key", "Access: credentials required (the listing declares nothing; %s)." % answered,
                 "required from our probe, not declared", "the listing does not record in which header"),
                ("refuses", "Access: not declared; the endpoint refused our probe (HTTP 403).",
                 "— probe refused (HTTP 403)", None),
                ("answers", "Access: not declared.", "—", None),
                ("states-a-key", "Access: bearer_api_key.", "bearer_api_key", "it needs an API key"),
                ("listed-open", 'Access: OAuth sign-in (the listing says "open"; %s and publishes OAuth metadata).'
                 % answered, 'oauth from our probe; listed as "open"', "publishes OAuth metadata"),
                ("listed-open-refuses", 'Access: listed as "none"; the endpoint refused our probe (HTTP 403).',
                 "none probe refused (HTTP 403)", None),
                ("owner-says-open", "Access: none.", "none", "the listing does not record in which header")):
            with self.subTest(slug=slug):
                page = self.client.get("/mcp/servers/" + slug).text

                def shown(pattern):
                    found = re.search(pattern, page, re.S).group(1)
                    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", found)).split())
                self.assertEqual(shown(r"<p[^>]*data-access[^>]*>(.*?)</p>"), line)
                self.assertEqual(shown(r'>Auth</div>(.*?)<div class="stat-card">'), card)
                if note:
                    self.assertIn(note, page)
                else:
                    self.assertNotIn("answered our last probe", page)
