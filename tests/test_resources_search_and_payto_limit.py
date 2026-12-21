"""Endpoint text is searchable on the origin listing; submissions are limited
per payTo as well as per IP (2026-11-03)."""
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import db, fold_origin, jobs, routes

ORIGIN = "https://seller.example"
PAY = "0x719227f384b66BFEF00093D6d8d32fA9dC2B40e7"


def payment(pay_to=PAY):
    return {"pay_to": pay_to, "accepts": [{"payTo": pay_to, "network": "eip155:8453"}],
            "max_amount_usdc": 0.02}


class _TempDB(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="resources-search-")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "t.db")
        self.enterContext(patch.dict(os.environ, {
            "AGENT_TOOLS_DB_PATH": self.path,
            "PRIVACY_SUPPRESSION_KEY": "offline-fixture-only-not-a-real-secret"}))
        self.enterContext(patch.object(db, "DEFAULT_DB_PATH", self.path))
        real_connect, real_writer = db.connect, db.writer
        self.real_connect = real_connect
        self.enterContext(patch.object(db, "connect", side_effect=lambda db_path=None, read_only=False, set_wal=True, **kw: real_connect(self.path, read_only=read_only, set_wal=set_wal, **kw)))
        self.enterContext(patch.object(db, "writer", side_effect=lambda db_path=None, immediate=False, **kw: real_writer(self.path, immediate=immediate, **kw)))
        self.enterContext(patch.object(db.time, "sleep"))
        db.init_db(self.path)

    def q(self, sql, params=()):
        with closing(db.connect(read_only=True)) as c:
            return [dict(r) for r in c.execute(sql, params)]

    def search(self, text):
        with closing(db.connect(read_only=True)) as c:
            return [r["slug"] for r in db.search(c, q=text, limit=50)]


class ResourcesTextSearch(_TempDB):
    def test_solana_filter_matches_verified_mainnet_chain_ids(self):
        mainnet = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
        networks = {
            "exact": mainnet,
            "legacy": "solana",
            "devnet": "solana:EtWTRABZaYq6iMfeYKouRu166VU2xqa1",
            "base": "base",
        }
        with db.writer() as c:
            for slug, network in networks.items():
                db.upsert_service(c, {
                    "slug": slug, "name": f"Regional research {slug}",
                    "url": f"https://{slug}.example/v1/research",
                    "mcp_url": f"https://{slug}.example/mcp",
                    "source": "fixture", "source_id": slug, "chains": [network],
                })

        with closing(db.connect(read_only=True)) as c:
            for query in (None, "regional research", "regional quangle"):
                with self.subTest(query=query):
                    self.assertEqual({row["slug"] for row in db.search(c, q=query, chain="solana")},
                                     {"exact", "legacy"})
                    self.assertEqual(db.count_mcp_search(c, q=query, chain="solana"), 2)
            self.assertEqual([row["slug"] for row in db.search(c, chain=mainnet)], ["exact"])
            self.assertEqual([row["slug"] for row in db.search(c, chain=networks["devnet"])], ["devnet"])
            self.assertEqual([row["slug"] for row in db.search(c, chain="base")], ["base"])

    def test_endpoint_description_finds_the_origin_listing(self):
        with db.writer() as c:
            db.upsert_service(c, {
                "slug": "seller", "name": "Seller utilities", "url": ORIGIN + "/v1/verify",
                "description": "Verify a USDC payment", "source": "fixture", "source_id": "s",
                "resources_text": db.resources_text([
                    {"url": ORIGIN + "/v1/btcfeecalc", "description": "Bitcoin fee calculator"},
                    {"url": ORIGIN + "/v1/lnisps", "description": "Lightning hosting by ISP"}])})
            db.upsert_service(c, {"slug": "other", "name": "Other", "url": "https://o.example/x",
                                  "description": "unrelated", "source": "fixture", "source_id": "o"})
        self.assertEqual(self.search("bitcoin fee calculator"), ["seller"])
        self.assertEqual(self.search("lightning ISP"), ["seller"])
        self.assertEqual(self.search("btcfeecalc"), ["seller"])

    def test_name_match_still_outranks_endpoint_text(self):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "weather-api", "name": "Weather API", "url": "https://w.example/x",
                                  "description": "forecast", "source": "fixture", "source_id": "w"})
            db.upsert_service(c, {"slug": "kitchen-sink", "name": "Kitchen sink", "url": "https://k.example/x",
                                  "description": "many tools", "source": "fixture", "source_id": "k",
                                  "resources_text": "v1 weather weather now and forecast"})
        with closing(db.connect(read_only=True)) as c:
            rows = db.search(c, q="weather", sort="relevance", limit=10)
        self.assertEqual([r["slug"] for r in rows][0], "weather-api")

    def test_migration_adds_column_to_existing_index_and_rebuilds(self):
        # Simulate a pre-migration database: old FTS without resources_text.
        with closing(sqlite3.connect(self.path)) as c:
            c.executescript("""
                DROP TRIGGER services_ai; DROP TRIGGER services_ad; DROP TRIGGER services_au;
                DROP TABLE services_fts;
                CREATE VIRTUAL TABLE services_fts USING fts5(
                  name, name_zh, description, description_zh, tags, category,
                  content='services', content_rowid='id', tokenize='porter unicode61');
            """)
            c.execute("INSERT INTO services(slug,name,url,source,source_id,resources_text,created_at,updated_at) "
                      "VALUES('pre','Pre','https://p.example/x','fixture','p','v1 polymarket odds',0,0)")
            c.commit()
        db.init_db(self.path)
        self.assertEqual(self.search("polymarket"), ["pre"])
        db.init_db(self.path)  # idempotent
        self.assertEqual(self.search("polymarket"), ["pre"])

    def test_resources_text_is_bounded_and_deduplicated(self):
        t = db.resources_text([{"url": ORIGIN + "/v1/a", "description": "x" * 1000}] * 3
                              + [ORIGIN + "/v1/b?k=1"], limit=1000)
        lines = t.splitlines()
        self.assertEqual(len(lines), 2)
        self.assertLessEqual(len(t), 1000)
        self.assertEqual(lines[0], "v1 a | " + "x" * 200)
        self.assertEqual(lines[1], "v1 b")

    def test_bare_path_is_filled_by_later_description(self):
        t = db.resources_text([ORIGIN + "/v1/btcfeecalc",
                               {"url": ORIGIN + "/v1/btcfeecalc", "description": "Bitcoin fee calculator"}])
        self.assertEqual(t, "v1 btcfeecalc | Bitcoin fee calculator")
        # feeding its own output back changes nothing
        self.assertEqual(db.resources_text(t.splitlines()), t)

    def test_feeding_output_back_with_new_entries_does_not_duplicate(self):
        ents = [{"url": ORIGIN + "/v1/p%d" % i, "description": "thing %d" % i} for i in range(50)]
        t1 = db.resources_text(ents)
        t2 = db.resources_text(t1.splitlines() + ents + [ORIGIN + "/v1/p3"])
        self.assertEqual(t1, t2)
        t3 = db.resources_text(t1.splitlines() + [{"url": ORIGIN + "/v1/new", "description": "fresh"}])
        self.assertEqual(len(t3.splitlines()), 51)

    def test_many_endpoints_keep_their_descriptions(self):
        ents = [{"url": ORIGIN + "/v1/p%03d" % i, "description": "endpoint number %d " % i + "y" * 150}
                for i in range(600)]
        t = db.resources_text(ents)
        self.assertEqual(len(t.splitlines()), 600)
        self.assertIn("endpoint number 599", t)


SITE = "https://two.example"
USDC = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
VIDEOS, CHECK = SITE + "/v1/video-search", SITE + "/v1/redirect-check"
VIDEO_BODY = {"keyword": "tea", "max_results": 1}
CHECK_BODY = {"source_url": "https://example.com/"}


def two_routes():
    """A site that sells two unrelated APIs. Its listing sits at one of them."""
    terms = lambda scheme, amount: [{"scheme": scheme, "network": "eip155:8453", "amount": amount,  # noqa: E731
                                     "asset": USDC, "payTo": PAY}]
    return [
        {"url": VIDEOS, "kind": "x402-resource", "method": "POST", "accepts": terms("upto", "2500"),
         "description": "Search public short videos and image posts by keyword.", "probe_body": dict(VIDEO_BODY)},
        {"url": CHECK, "kind": "x402-resource", "method": "POST", "accepts": terms("exact", "3000"),
         "description": "Check whether a URL redirects to the expected target."},
    ]


def listing(url=CHECK, routes=None, **more):
    routes = two_routes() if routes is None else routes
    row = {"url": url, "resource_samples": routes}
    row.update(more)
    db._apply_resource_prices(row)
    return row


class MatchedRoutes(unittest.TestCase):
    """Which of a listing's paid routes the words of a query single out (db.matched_routes)."""

    def names(self, row, query):
        return [route["url"] for route in db.matched_routes(row, query)]

    def test_the_words_of_another_route_name_that_route(self):
        route, = db.matched_routes(listing(), "short videos")
        self.assertEqual(route, {
            "url": VIDEOS, "method": "POST",
            "description": "Search public short videos and image posts by keyword.",
            "price_usd": 0.0025, "price_scheme": "upto", "example_body": VIDEO_BODY})
        # singular for plural and plural for singular, a synonym of the index (find = search), a word of the path
        for query in ("post", "keywords", "find", "video-search API", "Short VIDEOS for agents"):
            self.assertEqual(self.names(listing(), query), [VIDEOS], query)

    def test_the_listing_address_stays_the_answer_when_it_matches_as_well_or_nothing_does(self):
        row = listing()
        for query in ("redirect target",        # its own words
                      "check short",            # one word each: the listing address is among the best
                      "two apis",               # words of the listing, of no route
                      "v1", "keyword url v1",   # v1 is in every route and tells none apart; one word each
                      "the api for a service",  # stop words only
                      "", None):
            self.assertEqual(self.names(row, query), [], query)
        # The same site listed at its other route: the same query now names the verifier.
        self.assertEqual(self.names(listing(url=VIDEOS), "redirect target"), [CHECK])
        self.assertEqual(self.names(listing(url=VIDEOS), "short videos"), [])
        # A trailing slash is the same address.
        self.assertEqual(self.names(listing(url=CHECK + "/"), "redirect target"), [])

    def test_one_word_of_a_long_question_does_not_name_a_route(self):
        row = listing(name="Two APIs")
        # A search by a whole sentence finds listings by any of its words. Half of them, or none.
        for query in ("view completed call transcript videos",          # 1 of 5
                      "convert short clips to slides quickly",          # 1 of 6
                      "videos about cooking recipes"):                  # 1 of 3
            self.assertEqual(self.names(row, query), [], query)
        for query in ("short videos about cooking recipes",             # 2 of 4
                      "can you get me your short videos please",        # filler words do not count
                      "posts by keyword"):
            self.assertEqual(self.names(row, query), [VIDEOS], query)

    def test_words_of_the_listings_name_do_not_count_against_the_route(self):
        # The seller's name next to what is wanted: "acme" and "cloud" say which listing, not which route.
        self.assertEqual(self.names(listing(name="Acme Cloud"), "acme cloud x402 videos"), [VIDEOS])
        self.assertEqual(self.names(listing(name="Other"), "acme cloud x402 videos"), [])
        # A name that already has the route's word: the route still wins by that word.
        self.assertEqual(self.names(listing(name="Video search and redirect check"), "video"), [VIDEOS])

    def test_a_listing_at_a_free_address_names_its_paid_route(self):
        row = listing(url=SITE + "/a2a")
        self.assertEqual(self.names(row, "redirect"), [CHECK])
        self.assertEqual(self.names(row, "agent"), [])
        # A word that every route has does not pick the first of them.
        self.assertEqual(self.names(row, "v1"), [])
        self.assertEqual(self.names(row, "v1 redirect"), [CHECK])
        # Its only paid route, by that route's words.
        self.assertEqual(self.names(listing(url=SITE + "/a2a", routes=two_routes()[:1]), "videos"), [VIDEOS])

    def test_routes_that_match_equally_come_in_the_sellers_order_and_are_capped(self):
        routes = [{"url": "%s/v1/quote/%s" % (SITE, coin), "description": "Price of %s" % coin}
                  for coin in ("btc", "eth", "sol", "doge", "ada")] + [{"url": SITE + "/v1/health"}]
        row = listing(url=SITE + "/v1/health", routes=routes)
        self.assertEqual(self.names(row, "price"), [SITE + "/v1/quote/btc", SITE + "/v1/quote/eth", SITE + "/v1/quote/sol"])
        self.assertEqual(self.names(row, "eth price"), [SITE + "/v1/quote/eth"])
        self.assertEqual(len(db.matched_routes(row, "price", limit=5)), 5)

    def test_an_address_template_is_marked_and_comes_after_an_address_that_can_be_called(self):
        routes = [{"url": SITE + "/v1/pools/{id}", "method": "get", "description": "Pool details"},
                  {"url": SITE + "/v1/pools/:id/fees", "method": "GET-OR-POST", "description": "Pool fees"},
                  {"url": SITE + "/v1/pools", "description": "Pool list"},
                  {"url": SITE + "/v1/health"}]
        named = db.matched_routes(listing(url=SITE + "/v1/health", routes=routes), "pool")
        self.assertEqual([(r["url"], r.get("url_template"), r.get("method")) for r in named],
                         [(SITE + "/v1/pools", None, None), (SITE + "/v1/pools/{id}", True, "GET"),
                          (SITE + "/v1/pools/:id/fees", True, None)])

    def test_words_in_another_script_and_in_the_query_string_count(self):
        routes = [{"url": SITE + "/task?task=sentiment", "description": "情感分析 for a text"},
                  {"url": SITE + "/task?task=summary", "description": "Summarise a text"}]
        row = listing(url=SITE + "/task?task=summary", routes=routes)
        self.assertEqual(self.names(row, "sentiment"), [SITE + "/task?task=sentiment"])
        self.assertEqual(self.names(row, "情感"), [SITE + "/task?task=sentiment"])
        self.assertEqual(self.names(row, "text"), [])

    def test_a_route_on_another_host_is_not_named(self):
        routes = two_routes()
        routes[0]["url"] = "https://elsewhere.example/v1/video-search"
        self.assertEqual(self.names(listing(routes=routes), "short videos"), [])
        self.assertEqual(self.names({"url": "", "resource_samples": two_routes()}, "short videos"), [])
        self.assertEqual(self.names({"url": CHECK, "resource_samples": None}, "short videos"), [])
        # Addresses that do not parse are passed over, wherever they stand.
        odd = [{"url": "https://[two.example/v1/video-search", "description": "short videos"}, "not a route", None]
        self.assertEqual(self.names(listing(routes=odd + two_routes()), "short videos"), [VIDEOS])
        self.assertEqual(self.names({"url": "https://[two.example/x", "resource_samples": two_routes()}, "short videos"), [])

    def test_the_example_is_the_descriptors_body_else_what_the_402_declares(self):
        from directory import bazaar
        routes = two_routes()
        del routes[0]["probe_body"]
        row = listing(url=SITE + "/a2a", routes=routes + [{"url": SITE + "/v1/rates", "description": "Exchange rates"}])
        self.assertNotIn("example_body", db.matched_routes(row, "videos")[0])
        row["declared"] = {
            bazaar.key(VIDEOS): {"decl": {"type": "http", "method": "POST", "body_type": "json", "body": {"q": "tea"}}},
            bazaar.key(SITE + "/v1/rates"): {"decl": {"type": "http", "method": "GET", "query_params": {"base": "usd"}}}}
        self.assertEqual(db.matched_routes(row, "videos")[0]["example_body"], {"q": "tea"})
        rates, = db.matched_routes(row, "exchange rates")
        self.assertEqual((rates["method"], rates["example_url"]), ("GET", SITE + "/v1/rates?base=usd"))
        self.assertNotIn("example_body", rates)
        # The body the descriptor declares, where the route quoted for it, comes first.
        row["resource_samples"][0]["probe_body"] = dict(VIDEO_BODY)
        self.assertEqual(db.matched_routes(row, "videos")[0]["example_body"], VIDEO_BODY)


class MatchedRouteInSearch(_TempDB):
    """A search that finds a listing by the words of one paid route answers with that route."""

    def setUp(self):
        super().setUp()
        with db.writer() as c:
            db.upsert_service(c, {
                "slug": "two", "name": "Two APIs", "url": CHECK, "source": "fixture", "source_id": "two",
                "description": "A video search API and a redirect checker.", "chains": ["base"],
                "price_min": 0.0025, "price_max": 0.003, "currency": "USDC",
                "resource_count": 2, "resource_samples": two_routes(),
                "resources_text": db.resources_text(two_routes())})
            db.upsert_service(c, {"slug": "other", "name": "Short videos elsewhere", "url": "https://o.example/x",
                                  "description": "unrelated", "source": "fixture", "source_id": "o"})
            c.execute("UPDATE services SET health='ok'")
        app = FastAPI()
        app.include_router(routes.router)
        self.client = TestClient(app)

    def row(self, query, **options):
        with closing(db.connect(read_only=True)) as c:
            return next(r for r in db.search(c, q=query, limit=10, **options) if r["slug"] == "two")

    def test_the_search_row_carries_the_route_only_where_asked_for(self):
        self.assertNotIn("matched_resources", self.row("short videos"))
        named = self.row("short videos", with_routes=True)["matched_resources"]
        self.assertEqual([(r["url"], r["method"], r["price_usd"], r["price_scheme"], r["example_body"]) for r in named],
                         [(VIDEOS, "POST", 0.0025, "upto", VIDEO_BODY)])
        self.assertNotIn("matched_resources", self.row("redirect target", with_routes=True))
        self.assertNotIn("matched_resources", self.row("two apis", with_routes=True))

    def test_a_host_with_several_listings_keeps_each_at_its_own_address(self):
        # A gateway or a marketplace: the routes its descriptor lists are the host's, not one listing's.
        for other in ("https://two.example/v1/another", "https://www.two.example/x", "http://two.example/y"):
            with db.writer() as c:
                db.upsert_service(c, {"slug": "second", "name": "Second", "url": other,
                                      "source": "fixture", "source_id": "second"})
            self.assertNotIn("matched_resources", self.row("short videos", with_routes=True), other)
            with db.writer() as c:
                c.execute("DELETE FROM services WHERE slug='second'")
        # A host whose name only begins the same is another site.
        with db.writer() as c:
            db.upsert_service(c, {"slug": "second", "name": "Second", "url": "https://two.example.evil.test/v1",
                                  "source": "fixture", "source_id": "second"})
        self.assertIn("matched_resources", self.row("short videos", with_routes=True))

    def test_a_failure_while_naming_routes_leaves_the_search_result_as_it_was(self):
        with patch.object(db, "matched_routes", side_effect=RuntimeError("boom")), self.assertLogs("directory.db", "ERROR"):
            row = self.row("short videos", with_routes=True)
        self.assertEqual(row["url"], CHECK)
        self.assertNotIn("matched_resources", row)

    def test_the_x402_search_api_lists_the_route_and_keeps_the_listing_address(self):
        found = {s["slug"]: s for s in self.client.get("/api/v1/search", params={"q": "short videos"}).json()["services"]}
        self.assertEqual(found["two"]["url"], CHECK)
        self.assertEqual([r["url"] for r in found["two"]["matched_resources"]], [VIDEOS])
        self.assertNotIn("matched_resources", found["other"])
        own, = self.client.get("/api/v1/search", params={"q": "redirect target"}).json()["services"]
        self.assertNotIn("matched_resources", own)

    def test_the_unified_search_answers_with_the_route_to_call(self):
        def item(query):
            body = self.client.get("/api/v1/resources/search", params={"q": query}).json()
            return next(r for r in body["resources"] if r["slug"] == "two")

        videos = item("short videos")
        self.assertEqual((videos["endpoint_url"], videos["listing_endpoint_url"]), (VIDEOS, CHECK))
        self.assertEqual((videos["call_hint"]["http_x402"]["url"], videos["call_hint"]["http_x402"]["method"]),
                         (VIDEOS, "POST"))
        self.assertEqual(videos["matched_resources"][0]["example_body"], VIDEO_BODY)
        # A search for the other API, and one for the site, still answer with the listing address.
        for query in ("redirect target", "two apis"):
            own = item(query)
            self.assertEqual(own["endpoint_url"], CHECK, query)
            self.assertEqual(own["call_hint"]["http_x402"]["url"], CHECK, query)
            self.assertNotIn("matched_resources", own)
            self.assertNotIn("listing_endpoint_url", own)

    def test_a_template_route_is_listed_but_the_listing_address_stays_the_one_to_call(self):
        with db.writer() as c:
            samples = [{"url": SITE + "/v1/pools/{id}", "method": "GET", "description": "Liquidity pool details"}] + two_routes()
            c.execute("UPDATE services SET resource_samples=?, resources_text=? WHERE slug='two'",
                      (json.dumps(samples), db.resources_text(samples)))
        body = self.client.get("/api/v1/resources/search", params={"q": "liquidity pool"}).json()
        item = next(r for r in body["resources"] if r["slug"] == "two")
        self.assertEqual((item["endpoint_url"], item["call_hint"]["http_x402"]["url"]), (CHECK, CHECK))
        self.assertNotIn("listing_endpoint_url", item)
        self.assertEqual([(r["url"], r["url_template"]) for r in item["matched_resources"]],
                         [(SITE + "/v1/pools/{id}", True)])

    def test_the_mcp_copy_of_a_listing_keeps_its_mcp_address(self):
        from directory import resources
        row = dict(self.row("short videos", with_routes=True), mcp_url=SITE + "/mcp")
        self.assertEqual(resources.normalize_service(row)["endpoint_url"], VIDEOS)
        as_mcp = resources.normalize_service(row, as_mcp=True)
        self.assertEqual((as_mcp["type"], as_mcp["endpoint_url"]), ("mcp", SITE + "/mcp"))
        self.assertNotIn("matched_resources", as_mcp)

    def test_the_broker_and_the_ask_candidates_name_the_route(self):
        from directory import ask, resources
        with closing(db.connect(read_only=True)) as c:
            pick = next(p for p in resources.broker_recommend(c, "short videos")["recommendations"] if p["slug"] == "two")
            cards_ = ask._retrieve_rows(c, "short videos", candidate_limit=5, category=None, chain=None,
                                        health=None, min_confidence=None, has_mcp=False)
        self.assertEqual((pick["call_hint"]["http_x402"]["url"], pick["matched_resources"][0]["url"]), (VIDEOS, VIDEOS))
        self.assertNotIn("endpoint_url", pick)
        self.assertEqual(next(r for r in cards_ if r["slug"] == "two")["matched_resources"][0]["url"], VIDEOS)


class MCPKeywordSearch(_TempDB):
    def add_mcp(self, slug, name, **fields):
        with db.writer() as connection:
            db.upsert_mcp_server(connection, {
                "slug": slug, "name": name,
                "endpoint_url": "https://%s.example/mcp" % slug,
                "source": "fixture", "source_id": slug, "health": "ok",
                **fields,
            })
            for field in ("tools_text", "quality_score", "created_at", "updated_at"):
                if field in fields:
                    connection.execute("UPDATE mcp_servers SET " + field + "=? WHERE slug=?",
                                       (fields[field], slug))

    def mcp_search(self, **params):
        app = FastAPI()
        app.include_router(routes.router)
        response = TestClient(app).get("/api/v1/mcp/search", params=params)
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_keyword_default_uses_relevance_not_source_confidence(self):
        self.add_mcp("procurement-title", "Procurement directory", confidence=0.55)
        self.add_mcp("general-tools", "General utilities", confidence=1.0,
                     description="Procurement is one of many utilities")
        default = self.mcp_search(q="procurement")
        relevance = self.mcp_search(q="procurement", sort="relevance")
        self.assertEqual(default["servers"][0]["slug"], "procurement-title")
        self.assertEqual([row["slug"] for row in default["servers"]],
                         [row["slug"] for row in relevance["servers"]])
        self.assertEqual(default["sort"], "default")

    def test_complete_word_does_not_match_an_unrelated_brand_prefix(self):
        self.add_mcp("tender-directory", "Government tenders")
        self.add_mcp("tenderly-tools", "Tenderly blockchain tools",
                     description="Tenderly development utilities")
        body = self.mcp_search(q="tenders")
        self.assertEqual([row["slug"] for row in body["servers"]],
                         ["tender-directory"])
        self.assertEqual(body["total_matched"], 1)

    def test_match_counting_reads_the_full_text_index_first(self):
        # With health= the planner walked idx_mcp_health and probed the full-text
        # table once per row: 15 s per MCP search on the production catalogue.
        self.add_mcp("translator", "Translator", description="Translate text")
        self.add_mcp("weather", "Weather")
        seen = []
        with closing(db.connect(read_only=True)) as c:
            c.set_trace_callback(seen.append)
            keys, services = db.mcp_search_keys(c, q="translate", health="ok")
            c.set_trace_callback(None)
            plans = [[r[3] for r in c.execute("EXPLAIN QUERY PLAN " + sql)]
                     for sql in seen if " MATCH " in sql and sql.lstrip().startswith("SELECT")
                     and "_docsize" not in sql]
        self.assertEqual((keys, services), ({"https://translator.example/mcp"}, set()))
        self.assertGreaterEqual(len(plans), 2)   # MCP listings, then x402 services with an mcp_url
        for plan in plans:
            self.assertRegex(plan[0], r"^SCAN (mcp|services)_fts VIRTUAL TABLE", plans)

    def test_title_hit_outranks_repeated_tool_text(self):
        self.add_mcp("procurement-title", "Procurement directory",
                     tools_text="utility " * 1000)
        self.add_mcp("general-tools", "General utilities",
                     tools_text="procurement " * 100)
        for sort in ("default", "relevance"):
            with self.subTest(sort=sort):
                body = self.mcp_search(q="procurement", sort=sort)
                self.assertEqual(body["servers"][0]["slug"], "procurement-title")

    def test_keyword_default_is_consistent_across_search_paths(self):
        self.add_mcp("mcp-title", "Procurement directory", confidence=0.55)
        self.add_mcp("mcp-general", "General utilities", confidence=1.0,
                     description="Procurement utilities")
        with db.writer() as connection:
            for slug, name, description, confidence in (
                    ("service-title", "Procurement directory", "Contracts", 0.55),
                    ("service-general", "General utilities", "Procurement utilities", 1.0)):
                db.upsert_service(connection, {
                    "slug": slug, "name": name, "description": description,
                    "url": "https://%s.example/api" % slug,
                    "source": "fixture", "source_id": slug,
                    "health": "ok", "confidence": confidence})
            for slug, name, description, confidence in (
                    ("a2a-title", "Procurement directory", "Contracts", 0.55),
                    ("a2a-general", "General utilities", "Procurement utilities", 1.0)):
                connection.execute(
                    "INSERT INTO a2a_agents(slug,name,description,card_url,source,source_id,"
                    "health,confidence,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (slug, name, description, "https://%s.example/card.json" % slug,
                     "fixture", slug, "ok", confidence, 1, 1))
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for path, result_key in (("/api/v1/search", "services"),
                                 ("/api/v1/mcp/search", "servers"),
                                 ("/api/v1/a2a/search", "agents"),
                                 ("/api/v1/resources/search", "resources")):
            with self.subTest(path=path):
                default = client.get(path, params={"q": "procurement"}).json()
                relevance = client.get(path, params={"q": "procurement", "sort": "relevance"}).json()
                self.assertEqual([row["slug"] for row in default[result_key]],
                                 [row["slug"] for row in relevance[result_key]])
                self.assertTrue(default[result_key][0]["slug"].endswith("-title"))
                self.assertFalse({field for row in default[result_key] for field in row
                                  if field.startswith("_") or field in ("search_rank", "search_priority")})

    def test_without_keyword_keeps_existing_browse_order(self):
        self.add_mcp("procurement-title", "Procurement directory", confidence=0.55)
        self.add_mcp("general-tools", "General utilities", confidence=1.0)
        for query in (None, "", "   ", "?!"):
            with self.subTest(query=query):
                params = {} if query is None else {"q": query}
                default = self.mcp_search(**params)
                relevance = self.mcp_search(**params, sort="relevance")
                self.assertEqual([row["slug"] for row in default["servers"]],
                                 ["general-tools", "procurement-title"])
                self.assertEqual(default["servers"], relevance["servers"])

    def test_explicit_sorts_and_pages_remain_stable(self):
        for index in range(5):
            self.add_mcp("procurement-%d" % index, "Procurement %d" % index,
                         confidence=0.5, quality_score=index * 10,
                         created_at=index, updated_at=index)
        for sort in ("default", "relevance", "quality", "newest", "name"):
            with self.subTest(sort=sort):
                full = self.mcp_search(q="procurement", sort=sort, limit=10)
                first = self.mcp_search(q="procurement", sort=sort, limit=2)
                second = self.mcp_search(q="procurement", sort=sort, limit=2, offset=2)
                self.assertEqual(first["servers"] + second["servers"], full["servers"][:4])
                self.assertEqual(first["total_matched"], 5)
                self.assertEqual(second["total_matched"], 5)
                if sort in ("quality", "newest"):
                    self.assertEqual([row["slug"] for row in full["servers"]],
                                     ["procurement-%d" % index for index in range(4, -1, -1)])
                elif sort == "name":
                    self.assertEqual([row["slug"] for row in full["servers"]],
                                     ["procurement-%d" % index for index in range(5)])

    def test_exact_name_group_is_complete_outside_page_window(self):
        self.add_mcp("first-directory", "Procurement directory")
        self.add_mcp("second-directory", "Procurement directory")
        body = self.mcp_search(q="Procurement directory", limit=1)
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["exact_name_matches"]["count"], 2)
        self.assertTrue(body["exact_name_matches"]["complete"])

    def test_duplicate_endpoints_do_not_leave_holes_in_pages(self):
        with db.writer() as connection:
            for index in range(5):
                db.upsert_service(connection, {
                    "slug": "procurement-%d" % index,
                    "name": "Procurement tools",
                    "url": "https://service-%d.example/api" % index,
                    "mcp_url": "https://procurement-%d.example/mcp" % max(0, index - 2),
                    "source": "fixture", "source_id": "procurement-%d" % index,
                })
        full = self.mcp_search(q="procurement", limit=10)
        first = self.mcp_search(q="procurement", limit=2)
        second = self.mcp_search(q="procurement", limit=2, offset=2)
        self.assertEqual(first["count"], 2)
        self.assertEqual(first["servers"] + second["servers"], full["servers"])
        self.assertEqual(first["total_matched"], 3)

    def test_total_matched_counts_all_unique_endpoints_before_pagination(self):
        with db.writer() as connection:
            for index in range(4):
                db.upsert_service(connection, {
                    "slug": "procurement-%d" % index,
                    "name": "Procurement tools %d" % index,
                    "url": "https://service-%d.example/api" % index,
                    "mcp_url": "https://procurement-%d.example/mcp" % min(index, 2),
                    "source": "fixture", "source_id": "procurement-%d" % index,
                })
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for limit, offset in ((1, 0), (1, 1), (2, 0), (10, 0), (1, 3)):
            with self.subTest(limit=limit, offset=offset):
                response = client.get("/api/v1/mcp/search", params={
                    "q": "procurement", "limit": limit, "offset": offset})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["total_matched"], 3)


class FoldKeepsText(_TempDB):
    def add(self, path, sub_id, desc):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-sub%d" % sub_id, "name": path,
                                  "url": ORIGIN + path, "source": "submission",
                                  "source_id": "sub:%d" % sub_id, "payment": payment(),
                                  "description": desc,
                                  "resources_text": db.resources_text([{"url": ORIGIN + path, "description": desc}])})

    def test_folded_rows_text_stays_searchable(self):
        self.add("/v1/verify", 1, "Verify a USDC payment")
        self.add("/v1/btcfeecalc", 2, "Bitcoin fee calculator")
        self.add("/v1/weather", 3, "Weather forecast by city")
        with db.writer() as c:
            fold_origin.fold(c, ORIGIN, PAY, {})
        self.assertEqual(len(self.q("SELECT id FROM services")), 1)
        self.assertEqual(self.search("bitcoin fee calculator"), ["seller-sub1"])
        self.assertEqual(self.search("weather forecast"), ["seller-sub1"])


class PayToLimit(_TempDB):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(jobs, "SUBMIT_PAYTO_LIMIT_PER_DAY", 2))

    def submit_via_route(self, path, ip, pay_to=PAY, origin=ORIGIN):
        app = FastAPI(); app.include_router(routes.router)
        verdict = {"status": "verified", "evidence": ["402"], "verified_url": origin + path,
                   "payment": payment(pay_to)}
        async def _noop(_u):
            return None
        with patch.object(routes, "_require_public_url", _noop), \
                patch.object(routes, "_conn", lambda: self.real_connect(self.path, read_only=True)), \
                patch.object(routes.directory_crawlers, "url_retired", lambda _u: False), \
                patch.object(jobs.crawlers, "verify_x402", lambda *_a, **_k: verdict), \
                patch.object(jobs.crawlers, "fetch_wellknown_resources", return_value={}), \
                patch.object(jobs.crawlers, "check_health", return_value="ok"), \
                patch.object(jobs.mailer, "send_approval_email", return_value=True), \
                patch.object(jobs.mailer, "send_admin_notification", return_value=True), \
                patch.object(routes.limits, "client_ip_from_request", lambda _r: ip):
            return TestClient(app).post("/api/v1/submit", json={
                "name": path, "url": origin + path, "contact": "op@seller.example",
                "description": "d " + path})

    def test_rotating_ips_cannot_exceed_payto_limit(self):
        codes = [self.submit_via_route("/v1/p%d" % i, "2a09:bac5::%x" % i).status_code
                 for i in range(4)]
        self.assertEqual(codes[:2], [200, 200])
        self.assertEqual(codes[2:], [429, 429])
        st = [r["status"] for r in self.q("SELECT status FROM submissions ORDER BY id")]
        self.assertEqual(st, ["approved", "approved", "rate_limited", "rate_limited"])
        # the first two folded into one listing; the limited ones listed nothing
        self.assertEqual(len(self.q("SELECT id FROM services")), 1)

    def test_other_payto_is_not_affected(self):
        for i in range(3):
            self.submit_via_route("/v1/p%d" % i, "198.51.100.%d" % i)
        r = self.submit_via_route("/v1/x", "198.51.100.9", pay_to="0x" + "3" * 40,
                                  origin="https://another.example")
        self.assertEqual(r.status_code, 200)

    def test_limiter_failure_does_not_block_listing(self):
        with patch.object(db, "hit_rate_limit", side_effect=RuntimeError("down")):
            self.assertIsNone(jobs._payto_submission_limited(1, {"payment": payment()}))


if __name__ == "__main__":
    unittest.main()
