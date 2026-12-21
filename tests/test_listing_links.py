"""Owners can add up to five links (official site, docs, related listings) to any listing (2026-12-01)."""
import json
from contextlib import closing

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import a2a_readiness, db, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase

HOST = "links-owner.example"
GUIDE = "https://github.com/defcron/release-data-qa-mcp/tree/main/examples/buyer"
SITE = "https://www.jeremycarter.ca/"


class OwnerLinkTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        with db.writer() as conn:
            self.uid = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','links-fixture','links-fixture','active',1)").lastrowid
            self.oid = conn.execute(
                "INSERT INTO domain_ownership(user_id,host,method,token_hash,status,"
                "created_at,verified_at) VALUES(?,?,'wellknown_file','fixture','verified',1,1)",
                (self.uid, HOST)).lastrowid
            self.mcp_row = {"slug": "links-mcp", "name": "Links MCP", "description": "fixture",
                            "endpoint_url": "https://%s/mcp" % HOST, "health": "ok",
                            "source": "submission", "source_id": "links:mcp"}
            db.upsert_mcp_server(conn, dict(self.mcp_row))
            db.upsert_service(conn, {"slug": "links-x402", "name": "Links x402", "description": "fixture",
                                     "url": "https://%s/pay" % HOST, "health": "ok",
                                     "source": "submission", "source_id": "links:x402"})
            db.upsert_a2a_agent(conn, {"slug": "links-a2a", "name": "Links A2A",
                                       "endpoint_url": "https://%s/a2a" % HOST,
                                       "card_url": "https://%s/.well-known/agent-card.json" % HOST,
                                       "source": "submission", "source_id": "links:a2a"})
            self.ids = {kind: conn.execute("SELECT id FROM %s WHERE slug=?" % db._KIND_TABLE[kind],
                                           ("links-" + kind,)).fetchone()[0]
                        for kind in ("mcp", "x402", "a2a")}

    def edit(self, kind, changes):
        with db.writer() as conn:
            return db.apply_listing_edits(conn, kind, self.ids[kind], self.uid, self.oid, changes, via="api")

    def stored(self, kind):
        with closing(db.connect(read_only=True)) as conn:
            return db.stored_links(conn.execute("SELECT links FROM %s WHERE id=?" % db._KIND_TABLE[kind],
                                                (self.ids[kind],)).fetchone()[0])

    def test_every_kind_takes_lines_or_a_list(self):
        text = "Buyer guide | %s\n%s\n\n" % (GUIDE, SITE)
        expected = [{"label": "Buyer guide", "url": GUIDE}, {"label": "", "url": SITE}]
        for kind in ("mcp", "x402", "a2a"):
            with self.subTest(kind=kind):
                self.assertEqual(self.edit(kind, {"links": text}), (["links"], []))
                self.assertEqual(self.stored(kind), expected)
                self.assertEqual(self.edit(kind, {"links": expected}), ([], []))
                self.assertEqual(self.edit(kind, {"links": []}), (["links"], []))
                self.assertEqual(self.stored(kind), [])

    def test_bad_links_are_rejected_and_nothing_changes(self):
        self.edit("mcp", {"links": GUIDE})
        for value in ("http://insecure.example.com/", "https://127.0.0.1/admin", "https://localhost/x",
                      "https://svc.internal/x", "https://user:pw@site.example.com/", "javascript:alert(1)",
                      "Guide | https://ok.example.com/\u202egnp.exe", [{"label": "x" * 61, "url": GUIDE}],
                      ["https://a%d.example.com/" % i for i in range(6)], [{"url": 5}], {"url": GUIDE}, 7):
            with self.subTest(value=value):
                applied, rejected = self.edit("mcp", {"links": value})
                self.assertEqual(applied, [])
                self.assertTrue(rejected)
        self.assertEqual(self.stored("mcp"), [{"label": "", "url": GUIDE}])

    def test_links_show_on_pages_and_in_the_api(self):
        self.edit("mcp", {"links": [{"label": "Buyer guide", "url": GUIDE}]})
        self.edit("x402", {"links": [{"label": "Official site", "url": SITE}]})
        self.edit("a2a", {"links": [GUIDE]})
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for page, api, text in (("/mcp/servers/links-mcp", "/api/v1/mcp/servers/links-mcp", "Buyer guide"),
                                ("/services/links-x402", "/api/v1/services/links-x402", "Official site"),
                                ("/a2a/agents/links-a2a", "/api/v1/a2a/agents/links-a2a", GUIDE)):
            with self.subTest(page=page):
                r = client.get(page)
                self.assertEqual(r.status_code, 200)
                section = r.text.split('id="links"', 1)[1].split("</section>", 1)[0]
                self.assertIn(text, section)
                self.assertIn('rel="nofollow ugc noopener"', section)
                self.assertEqual(len(client.get(api).json()["links"]), 1)
        items = client.get("/api/v1/export", params={"kind": "mcp"}).json()["items"]
        self.assertEqual(items[0]["links"], [{"label": "Buyer guide", "url": GUIDE}])

    def test_a_claimed_listing_page_shows_the_owner_verified_badge(self):
        # /about promises the badge and the claim letters repeat it; no detail page rendered one (Hidden Price
        # claimed its three listings on 2026-12-21 and its MCP and A2A pages said nothing).
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        pages = ("/mcp/servers/links-mcp", "/services/links-x402", "/a2a/agents/links-a2a")
        for page in pages:
            with self.subTest(page=page, claimed=False):
                r = client.get(page)
                self.assertEqual(r.status_code, 200)
                self.assertNotIn("data-owner-verified", r.text)
                self.assertIn("data-claim-cta>", r.text)       # the "Claim this listing" prompt
        with db.writer() as conn:
            db.sync_owner_verified(conn)   # the verified whole-host claim of setUp now marks its three listings
        for page in pages:
            with self.subTest(page=page, claimed=True):
                text = client.get(page).text
                self.assertIn("data-owner-verified", text)
                self.assertIn("✓ Owner verified", text)
                self.assertNotIn("data-claim-cta>", text)

    def test_a_claim_reaches_the_stored_a2a_readiness_report(self):
        # The A2A report is stored when the agent is probed. Hidden Price claimed at 14:06 on 2026-12-21 and its
        # page went on saying "Verified identity 0/10 ... Claim the listing"; the next probe was a day away.
        probed = 1_800_000_000
        report = a2a_readiness.assess(
            {"name": "Links A2A"}, "https://%s/.well-known/agent-card.json" % HOST,
            rpc={"state": "live", "latency_ms": 200}, uptime_ok=5, uptime_total=5,
            owner_verified=False, x402_supported=False, now=probed)

        def store(conn):   # what the probe pass writes, computed with the flag it read when it began
            conn.execute("UPDATE a2a_agents SET health='ok', readiness_score=?, readiness_grade=?, readiness_json=?, "
                         "readiness_checked=? WHERE id=?",
                         (report["score"], report["grade"], json.dumps(report), probed, self.ids["a2a"]))

        def row():
            with closing(db.connect(read_only=True)) as conn:
                r = dict(conn.execute("SELECT * FROM a2a_agents WHERE id=?", (self.ids["a2a"],)).fetchone())
            r["identity"] = next(c for c in json.loads(r["readiness_json"])["criteria"] if c["key"] == "identity")
            return r

        with db.writer() as conn:
            store(conn)
            db.sync_owner_verified(conn)           # the verified claim of setUp
        claimed = row()
        self.assertEqual(claimed["identity"]["points"], 3)
        self.assertEqual(claimed["identity"]["fix"], "Declare provider.organization and provider.url in the Agent Card.")
        self.assertGreater(claimed["readiness_score"], report["score"])
        self.assertEqual(claimed["readiness_checked"], probed)                # nothing was measured again
        self.assertEqual(claimed["quality_score"], db._score_a2a(claimed))    # scored from the rebuilt report

        with db.writer() as conn:                  # a pass that began before the claim stores its report after it
            store(conn)
            self.assertEqual(db.realign_a2a_identity(conn, [self.ids["a2a"]]), 1)
            self.assertEqual(db.realign_a2a_identity(conn, [self.ids["a2a"]]), 0)
        self.assertEqual(row()["identity"], claimed["identity"])

        with db.writer() as conn:                  # the claim lapses
            conn.execute("UPDATE domain_ownership SET status='revoked' WHERE id=?", (self.oid,))
            db.sync_owner_verified(conn)
        lapsed = row()
        self.assertEqual((lapsed["owner_verified"], lapsed["identity"]["points"], lapsed["readiness_score"]),
                         (0, 0, report["score"]))

    def test_links_are_in_change_history_and_survive_a_recrawl(self):
        self.edit("mcp", {"links": [GUIDE]})
        with closing(db.connect(read_only=True)) as conn:
            sources = [r[0] for r in conn.execute(
                "SELECT source FROM listing_changes WHERE kind='mcp' AND listing_id=? AND field='links'",
                (self.ids["mcp"],))]
        self.assertEqual(sources, ["owner:api"])
        with db.writer() as conn:
            db.upsert_mcp_server(conn, dict(self.mcp_row, description="recrawled"))
        self.assertEqual(self.stored("mcp"), [{"label": "", "url": GUIDE}])

    def test_history_trigger_upgrade_replaces_the_old_ones(self):
        with db.writer() as conn:
            for name in ("services_changes_v1", "services_created_v1"):
                conn.execute("DROP TRIGGER IF EXISTS %s" % name)
                conn.execute("CREATE TRIGGER %s AFTER INSERT ON services BEGIN SELECT 1; END" % name)
            db.ensure_change_history(conn)
            names = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'services_%'")}
        self.assertTrue({"services_changes_v2", "services_created_v2"} <= names)
        self.assertFalse({"services_changes_v1", "services_created_v1"} & names)
