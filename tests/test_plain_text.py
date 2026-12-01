"""Listing names and descriptions are stored as plain text, not HTML-escaped (2026-12-01)."""
import json
from contextlib import closing

from directory import db, jobs, plain_text_cleanup
from test_ingestion_pipeline import TemporaryDatabaseTestCase

HOST = "plain-text.example"


class PlainTextTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        with db.writer() as conn:
            self.uid = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','plain-fixture','plain-fixture','active',1)").lastrowid
            self.oid = conn.execute(
                "INSERT INTO domain_ownership(user_id,host,method,token_hash,status,"
                "created_at,verified_at) VALUES(?,?,'wellknown_file','fixture','verified',1,1)",
                (self.uid, HOST)).lastrowid
            _, self.x402 = db.upsert_service(conn, {
                "slug": "plain-x402", "name": "Cool Websites &amp; Apps",
                "description": "The World&#x27;s list &lt;beta&gt;", "url": "https://%s/pay" % HOST,
                "source": "x402scan", "source_id": "plain:x402"})
            _, self.mcp = db.upsert_mcp_server(conn, {
                "slug": "plain-mcp", "name": "Caf&eacute; MCP", "description": "fixture",
                "endpoint_url": "https://%s/mcp" % HOST, "source": "smithery", "source_id": "plain:mcp"})
            _, self.a2a = db.upsert_a2a_agent(conn, {
                "slug": "plain-a2a", "name": "Tom &amp; Jerry", "description": "&euro;5 a call",
                "endpoint_url": "https://%s/a2a" % HOST,
                "card_url": "https://%s/.well-known/agent-card.json" % HOST,
                "source": "a2aregistry", "source_id": "plain:a2a"})

    def text(self, table, listing_id):
        with closing(db.connect(read_only=True)) as conn:
            return tuple(conn.execute("SELECT name, description FROM %s WHERE id=?" % table,
                                      (listing_id,)).fetchone())

    def test_decoder_leaves_urls_and_invalid_code_points(self):
        self.assertEqual(db.plain_text("R&D &amp; Co &hearts;"), "R&D & Co \u2665")
        self.assertEqual(db.plain_text("?lang=en&region=us&copy=2"), "?lang=en&region=us&copy=2")
        self.assertEqual(db.plain_text("nest &amp;lt; &#1; &#0; &#xD800; &foo;"),
                         "nest &lt; &#1; &#0; &#xD800; &foo;")
        self.assertIsNone(db.plain_text(None))

    def test_crawled_text_is_stored_plain(self):
        self.assertEqual(self.text("services", self.x402), ("Cool Websites & Apps", "The World's list <beta>"))
        self.assertEqual(self.text("mcp_servers", self.mcp), ("Caf\u00e9 MCP", "fixture"))
        self.assertEqual(self.text("a2a_agents", self.a2a), ("Tom & Jerry", "\u20ac5 a call"))

    def test_self_published_text_is_stored_plain(self):
        with db.writer() as conn:
            jobs._apply_mcp_official(conn, [(self.mcp, {"name": "Weather &amp; Tides",
                                                        "description": "Now &middot; later"})], 0)
            row = dict(conn.execute("SELECT * FROM a2a_agents WHERE id=?", (self.a2a,)).fetchone())
        self.assertEqual(self.text("mcp_servers", self.mcp), ("Weather & Tides", "Now \u00b7 later"))
        fresh = db.owned_card_refresh(row, {"name": "Tom &amp; Jerry 2", "description": "x &lt; y"},
                                      ["https://%s/a2a" % HOST])
        self.assertEqual((fresh.get("name"), fresh.get("description")), ("Tom & Jerry 2", "x < y"))

    def test_owner_text_is_kept_as_typed(self):
        with db.writer() as conn:
            db.apply_listing_edits(conn, "x402", self.x402, self.uid, self.oid,
                                   {"name": "Docs &amp; Tools"}, via="api")
        self.assertEqual(self.text("services", self.x402)[0], "Docs &amp; Tools")

    def test_privacy_check_sees_the_decoded_text(self):
        with db.writer() as conn:
            db._add_privacy_suppression(conn, "*", "host", "hidden-host.example", "fixture", "test")
        with db.writer() as conn, self.assertRaises(db.PrivacySuppressedListingError):
            db.upsert_service(conn, {"slug": "plain-hidden", "name": "Mirror of hidden-host&#46;example",
                                     "url": "https://mirror.example/pay", "source": "x402scan",
                                     "source_id": "plain:hidden"})

    def plan(self):
        with closing(db.connect(read_only=True)) as conn:
            return plain_text_cleanup.plan(conn)

    def test_cleanup_decodes_stored_text_once_and_skips_owner_edits(self):
        with db.writer() as conn:
            conn.execute("UPDATE services SET name='A &amp;amp; B', description='x &amp;amp; y', "
                         "owner_edited=? WHERE id=?", (json.dumps(["description"]), self.x402))
            conn.execute("UPDATE mcp_servers SET description='Caf&eacute;' WHERE id=?", (self.mcp,))
        items = self.plan()
        self.assertEqual(sorted((t, i, sorted(new)) for t, i, _old, new in items),
                         [("mcp_servers", self.mcp, ["description"]), ("services", self.x402, ["name"])])
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET description='changed meanwhile' WHERE id=?", (self.mcp,))
        with db.writer() as conn:
            self.assertEqual(plain_text_cleanup.apply(conn, items), 1)
        self.assertEqual(self.text("services", self.x402), ("A &amp; B", "x &amp;amp; y"))
        self.assertEqual(self.text("mcp_servers", self.mcp)[1], "changed meanwhile")
        self.assertEqual(self.plan(), [])
        with db.writer() as conn:
            db.set_change_source(conn, "source:x402scan")  # a crawl on old code stores the title again
            conn.execute("UPDATE services SET name='A &amp;amp; B' WHERE id=?", (self.x402,))
        with db.writer() as conn:
            self.assertEqual(plain_text_cleanup.apply(conn, self.plan()), 1)
        self.assertEqual(self.text("services", self.x402)[0], "A &amp; B")
        self.assertEqual(self.plan(), [])
        with closing(db.connect(read_only=True)) as conn:
            change = conn.execute("SELECT old_value, new_value, source FROM listing_changes "
                                  "WHERE kind='x402' AND listing_id=? AND field='name' "
                                  "ORDER BY id DESC LIMIT 1", (self.x402,)).fetchone()
        self.assertEqual(tuple(change), ("A &amp;amp; B", "A &amp; B", plain_text_cleanup.SOURCE))
