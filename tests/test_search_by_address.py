"""A web address or a host name typed into the search finds the listing at it (2026-12-23)."""

from contextlib import closing
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import db, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row

SEARCH = {"x402": db.search, "mcp": db.search_mcp, "a2a": db.search_a2a}


class SearchByAddressTests(TemporaryDatabaseTestCase):
    def listing(self, kind, slug, url, name="Weather tools", **extra):
        row = _row(kind, slug, endpoint=url, name=name, **extra)
        if kind == "a2a":
            row["card_url"] = extra.get("card_url") or "https://cards.example/%s.json" % slug
        return self.seed(kind, row, health="ok")

    def found(self, kind, q, **options):
        with closing(db.connect(read_only=True)) as conn:
            return [row["slug"] for row in SEARCH[kind](conn, q=q, **options)]

    def test_an_address_finds_its_listing_however_it_is_typed(self):
        for kind in SEARCH:
            self.listing(kind, kind + "-one", "https://api.maker.com/v1/tools")
            self.listing(kind, kind + "-two", "https://api.maker.com/v2/tools")
            for typed in ("https://api.maker.com/v1/tools", "https://API.Maker.com/v1/tools", "api.maker.com/v1/tools/",
                          "http://www.api.maker.com/v1/tools", " <https://api.maker.com/v1/tools> "):
                with self.subTest(kind=kind, typed=typed):
                    self.assertEqual(self.found(kind, typed), [kind + "-one"])
        self.listing("a2a", "by-card", "https://rpc.other.com/", card_url="https://other.com/.well-known/agent-card.json")
        self.assertEqual(self.found("a2a", "other.com/.well-known/agent-card.json"), ["by-card"])
        self.listing("mcp", "bare", "https://twin.com/mcp")
        self.listing("mcp", "www", "https://www.twin.com/mcp")
        self.assertEqual(self.found("mcp", "https://www.twin.com/mcp"), ["www", "bare"])
        self.assertEqual(self.found("mcp", "twin.com/mcp"), ["bare", "www"])

    def test_a_host_finds_what_is_on_it_and_below_it(self):
        self.listing("mcp", "below", "https://eu.maker.com/mcp")
        self.listing("mcp", "on-host", "https://www.maker.com/mcp")
        for n, url in enumerate(("https://notmaker.com/mcp", "https://maker.com.other.net/mcp",
                                 "https://other.net/mcp?to=https://maker.com/mcp")):
            self.listing("mcp", "stranger-%d" % n, url)
        for typed in ("maker.com", "https://maker.com/", "www.maker.com"):
            self.assertEqual(self.found("mcp", typed), ["on-host", "below"], typed)
        # The maker's site, with a path or a subdomain we do not list.
        self.assertEqual(self.found("mcp", "https://maker.com/sse"), ["on-host", "below"])
        self.assertEqual(set(self.found("mcp", "https://docs.maker.com/start")), {"on-host", "below"})

    def test_the_other_listings_of_a_platform_do_not_answer_for_an_unlisted_address(self):
        for n in range(3):
            self.listing("mcp", "tenant-%d" % n, "https://platform.com/tenant-%d/mcp" % n)
            self.listing("mcp", "app-%d" % n, "https://app-%d.apps.com/mcp" % n)
        with patch.object(db, "_HOST_LISTINGS", 2), patch.object(db, "_SITE_HOSTS", 2):
            self.assertEqual(self.found("mcp", "https://platform.com/tenant-9/mcp"), [])
            self.assertEqual(self.found("mcp", "https://app-9.apps.com/mcp"), [])
            self.assertEqual(self.found("mcp", "https://platform.com/tenant-1/mcp"), ["tenant-1"])
            self.assertEqual(self.found("mcp", "https://app-1.apps.com/sse"), ["app-1"])
            self.assertEqual(len(self.found("mcp", "platform.com")), 3)
            self.assertEqual(len(self.found("mcp", "apps.com")), 3)

    def test_the_text_matches_follow_in_their_own_order(self):
        self.listing("mcp", "at-address", "https://cal.com/mcp")
        for n in range(4):
            self.listing("mcp", "about-%d" % n, "https://helper-%d.example/mcp" % n, name="Cal.com helper %d" % n)
        for sort in db.SEARCH_SORTS:
            with self.subTest(sort=sort):
                with patch.object(db, "listed_at", return_value={}):
                    by_text = self.found("mcp", "cal.com", sort=sort)
                self.assertEqual(len(by_text), 4)
                self.assertEqual(self.found("mcp", "cal.com", sort=sort), ["at-address", *by_text])
                self.assertEqual([slug for offset in (0, 2, 4) for slug in
                                  self.found("mcp", "cal.com", sort=sort, limit=2, offset=offset)],
                                 ["at-address", *by_text])
        self.assertEqual(self.found("mcp", "cal.com", health="down"), [])

    def test_other_queries_are_not_taken_for_addresses(self):
        self.listing("mcp", "maker", "https://maker.com/mcp")
        with closing(db.connect(read_only=True)) as conn:
            for typed in (None, "", "maker", "maker com", "someone@maker.com", "gpt-4.1", "node.js", "@maker.com/server",
                          "io.github.maker/tools", "ftp://maker.com/mcp", "install https://maker.com/mcp", "www.com"):
                self.assertEqual(db.listed_at(conn, "mcp", typed), {}, typed)

    def test_an_address_folded_into_a_listing_and_a_repository_find_it(self):
        survivor = self.listing("mcp", "survivor", "https://new.maker.com/mcp")
        with db.writer() as conn:
            conn.execute("INSERT INTO listing_folds (kind, absorbed_slug, absorbed_url, survivor_id, folded_at) "
                         "VALUES ('mcp', 'old', 'https://before.example/mcp', ?, 1)", (survivor,))
        self.assertEqual(self.found("mcp", "https://before.example/mcp"), ["survivor"])
        self.legacy("mcp", _row("mcp", "code-only", source="github", source_id="Maker/Tool-Server"), endpoint_url=None)
        self.assertEqual(self.found("mcp", "https://github.com/maker/tool-server/tree/main", scope="code"), ["code-only"])

    def test_the_api_and_the_page_show_it_first_and_count_it(self):
        self.listing("mcp", "mine", "https://mcp.maker.com/mcp")
        # Matches the words of any address ("https", "com") once a search is relaxed.
        self.listing("x402", "wordy", "https://pay.example/", name="Https com gateway",
                     mcp_url="https://pay.example/mcp")
        app = FastAPI()
        app.include_router(routes.router)
        with TestClient(app) as client:
            for sort in db.SEARCH_SORTS:
                for path, key in (("/api/v1/mcp/search", "servers"), ("/api/v1/resources/search", "resources")):
                    with self.subTest(path=path, sort=sort):
                        body = client.get(path, params={"q": "https://mcp.maker.com/mcp", "sort": sort}).json()
                        self.assertEqual([item["slug"] for item in body[key]], ["mine"])
                        self.assertEqual(body["total_matched"], 1)
                        self.assertFalse([field for field in body[key][0] if field.startswith("_")])
            # Two servers of one name: the box that tells them apart is for a name, not above the address typed.
            self.listing("mcp", "namesake", "https://elsewhere.example/mcp")
            self.assertIn("Exact name matches", client.get("/mcp", params={"q": "Weather tools"}).text)
            page = client.get("/mcp", params={"q": "maker.com"}).text
            self.assertIn("/mcp/servers/mine", page)
            self.assertNotIn("Exact name matches", page)
            for n, url in enumerate(("https://twin.org/mcp", "https://elsewhere.example/twin")):
                self.listing("mcp", "twin-%d" % n, url, name="twin.org")
            self.assertIn("Exact name matches", client.get("/mcp", params={"q": "twin.org"}).text)
            self.assertIn("No matching MCP servers", client.get("/mcp", params={"q": "https://unlisted.com/mcp"}).text)
