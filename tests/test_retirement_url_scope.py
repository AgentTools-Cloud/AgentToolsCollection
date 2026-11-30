"""Retired addresses block only their own listing kind, and never a live listing that still uses them."""

from contextlib import closing

from directory import db
from test_ingestion_pipeline import TemporaryDatabaseTestCase


class RetirementUrlScopeTests(TemporaryDatabaseTestCase):
    def blocked(self, kind, row):
        with closing(db.connect(read_only=True)) as c:
            try:
                db.assert_listing_not_retired(c, kind, row)
            except db.RetiredListingError:
                return True
        return False

    def retire(self, kind, slug, code):
        with db.writer() as c:
            db.retire_listing(c, kind, slug, "note", "test", reason_code=code)

    def a2a(self, slug, endpoint, card):
        with db.writer() as c:
            db.upsert_a2a_agent(c, {"slug": slug, "name": slug, "source": "test", "source_id": slug,
                                    "endpoint_url": endpoint, "card_url": card})

    def test_retired_address_blocks_only_the_same_kind(self):
        url = "https://shared.example/mcp"
        self.a2a("agent", url, "https://shared.example/.well-known/agent-card.json")
        self.retire("a2a", "agent", "duplicate")
        self.assertTrue(self.blocked("a2a", {"endpoint_url": url}))
        self.assertFalse(self.blocked("mcp", {"endpoint_url": url}))
        self.assertFalse(self.blocked("x402", {"url": url}))
        with db.writer() as c:
            created, _ = db.upsert_mcp_server(c, {"slug": "server", "name": "server", "source": "test",
                                                  "source_id": "server", "endpoint_url": url})
        self.assertTrue(created)

    def test_retired_duplicate_does_not_freeze_the_listing_it_duplicated(self):
        endpoint = "https://dup.example/a2a"
        old_card = "https://dup.example/old/.well-known/agent-card.json"
        self.a2a("kept", endpoint, "https://dup.example/.well-known/agent-card.json")
        self.a2a("old", "https://dup.example/a2a-old", old_card)
        with db.writer() as c:
            # Legacy duplicates share the survivor's endpoint.
            c.execute("UPDATE a2a_agents SET endpoint_url=? WHERE slug='old'", (endpoint,))
        self.retire("a2a", "old", "duplicate")
        with closing(db.connect(read_only=True)) as c:
            kept = dict(c.execute("SELECT * FROM a2a_agents WHERE slug='kept'").fetchone())
        self.assertFalse(self.blocked("a2a", kept))
        self.assertFalse(self.blocked("a2a", {"endpoint_url": endpoint}))
        self.assertTrue(self.blocked("a2a", {"endpoint_url": endpoint, "card_url": old_card}))
        self.assertTrue(self.blocked("a2a", {"slug": "old", "endpoint_url": "https://elsewhere.example/a2a"}))

    def test_superseded_address_reused_by_the_replacement_stays_updatable(self):
        url = "https://pay.example/x402/v1/maps"
        with db.writer() as c:
            db.upsert_service(c, {"slug": "first", "name": "first", "url": url, "source": "test",
                                  "source_id": "first"})
            db.upsert_service(c, {"slug": "second", "name": "second", "url": url + "/next",
                                  "source": "test", "source_id": "second"})
        self.retire("x402", "first", "superseded")
        self.assertTrue(self.blocked("x402", {"url": url}))
        with db.writer() as c:
            c.execute("UPDATE services SET url=? WHERE slug='second'", (url,))
        self.assertFalse(self.blocked("x402", {"url": url}))

    def test_plain_retirement_still_blocks_readding(self):
        url = "https://gone.example/mcp"
        with db.writer() as c:
            db.upsert_mcp_server(c, {"slug": "gone", "name": "gone", "source": "test",
                                     "source_id": "gone", "endpoint_url": url})
        self.retire("mcp", "gone", "service_discontinued")
        with db.writer() as c:
            with self.assertRaises(db.RetiredListingError):
                db.upsert_mcp_server(c, {"slug": "gone-again", "name": "gone", "source": "other",
                                         "source_id": "g2", "endpoint_url": url})

    def test_owner_removal_blocks_the_address_for_every_kind(self):
        url = "https://removed.example/mcp"
        with db.writer() as c:
            db.upsert_mcp_server(c, {"slug": "removed", "name": "removed", "source": "test",
                                     "source_id": "removed", "endpoint_url": url})
            db.upsert_mcp_server(c, {"slug": "mirror", "name": "mirror", "source": "test",
                                     "source_id": "mirror", "endpoint_url": url + "-mirror"})
        self.retire("mcp", "removed", "owner_removal_request")
        with db.writer() as c:
            c.execute("UPDATE mcp_servers SET endpoint_url=? WHERE slug='mirror'", (url,))
        self.assertTrue(self.blocked("mcp", {"endpoint_url": url}))
        self.assertTrue(self.blocked("a2a", {"endpoint_url": url}))
        self.assertTrue(self.blocked("x402", {"url": url}))
