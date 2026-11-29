"""Every retirement carries a reason code from a fixed list."""

import sqlite3
from contextlib import closing

from directory import db
from test_ingestion_pipeline import TemporaryDatabaseTestCase


class RetirementReasonCodeTests(TemporaryDatabaseTestCase):
    def add(self, slug="coded"):
        with db.writer() as c:
            db.upsert_mcp_server(c, {"slug": slug, "name": slug, "source": "test",
                                     "source_id": slug,
                                     "endpoint_url": "https://%s.example/mcp" % slug})

    def test_code_is_required_and_must_be_known(self):
        self.add()
        with db.writer() as c:
            with self.assertRaises(TypeError):
                db.retire_listing(c, "mcp", "coded", "note", "test")
            with self.assertRaises(ValueError):
                db.retire_listing(c, "mcp", "coded", "note", "test", reason_code="because")
        with closing(db.connect(read_only=True)) as c:
            self.assertIsNotNone(c.execute("SELECT 1 FROM mcp_servers WHERE slug='coded'").fetchone())

    def test_code_is_stored_with_the_note(self):
        self.add()
        with db.writer() as c:
            db.retire_listing(c, "mcp", "coded", "Removed at the operator's request.", "staff-email:test",
                              reason_code="owner_removal_request")
        with closing(db.connect(read_only=True)) as c:
            row = db.get_retired_listing(c, "mcp", "coded")
        self.assertEqual(row["reason_code"], "owner_removal_request")
        self.assertEqual(row["reason"], "Removed at the operator's request.")

    def test_every_code_has_a_public_label(self):
        for code, label in db.RETIREMENT_REASONS.items():
            self.assertTrue(label and label[0].isupper(), code)
        self.assertEqual(db.retirement_reason_code(" duplicate "), "duplicate")

    def test_legacy_rows_are_classified_once(self):
        cases = {
            ("Ephemeral tunnel host (*.hostc.app): no longer reachable.", "admin:x"): "tunnel_unstable",
            ("Tunnel host unreachable for 7 consecutive days", "auto:stale-tunnel"): "tunnel_unstable",
            ("Owner-confirmed migration from stale LocalTunnel origin to https://x", "ops"): "superseded",
            ("Withdrawn by verified operator", "owner:1"): "owner_withdrawn",
            ("Replaced by verified operator", "owner:1"): "superseded",
            ("Duplicate of /mcp/servers/x (X at https://x/mcp)", "staff-cli"): "duplicate",
            ("RedQueen x402 inference API discontinued on 2026-11-12", "admin:x"): "service_discontinued",
            ("owner_removal_request", "staff-email:20261129"): "owner_removal_request",
            ("something else", "staff"): "other",
        }
        for (reason, actor), code in cases.items():
            self.assertEqual(db._legacy_retirement_code(reason, actor), code, reason)

    def test_migration_adds_and_backfills_the_column(self):
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE retired_listings (id INTEGER PRIMARY KEY, reason TEXT, retired_by TEXT)")
        conn.executemany("INSERT INTO retired_listings(reason, retired_by) VALUES(?,?)",
                         [("Withdrawn by verified operator", "owner:1"),
                          ("Tunnel host unreachable", "auto:stale-tunnel")])
        db._migrate_retirement_reason_codes(conn)
        db._migrate_retirement_reason_codes(conn)  # idempotent
        self.assertEqual([r[0] for r in conn.execute("SELECT reason_code FROM retired_listings ORDER BY id")],
                         ["owner_withdrawn", "tunnel_unstable"])

    def test_gone_page_shows_the_label_and_note(self):
        from directory import routes
        class Req:
            class url:
                path = "/mcp/servers/x"
        html = routes.TEMPLATES.get_template("retired.html").render(
            request=Req, retired={"reason": "Asked by email.", "reason_code": "owner_removal_request",
                                   "reason_label": db.RETIREMENT_REASONS["owner_removal_request"],
                                   "slug": "x", "kind": "mcp", "name": "X", "retired_display": "2026-11-29",
                                   "retired_by": "staff-email:test", "original_url": "https://x.example/mcp",
                                   "replacement": None})
        self.assertIn("Removed at the operator", html)
        self.assertIn("Asked by email.", html)


if __name__ == "__main__":
    import unittest
    unittest.main()
