"""Ingestion lookups use indexes: (source, source_id) and the host-prefix
compatibility path for addresses stored before canonicalization (2026-12-06)."""
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from directory import db


class EndpointLookupIndexes(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="endpoint-lookup-")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "t.db")
        db.init_db(self.path)

    def conn(self):
        c = sqlite3.connect(self.path)
        c.row_factory = sqlite3.Row
        return closing(c)

    def add_mcp(self, c, slug, endpoint, source="fixture", source_id=None):
        c.execute("INSERT INTO mcp_servers(slug, name, endpoint_url, source, source_id, "
                  "created_at, updated_at) VALUES (?,?,?,?,?,0,0)",
                  (slug, slug, endpoint, source, source_id or slug))
        return c.execute("SELECT id FROM mcp_servers WHERE slug=?", (slug,)).fetchone()[0]

    def plan(self, c, sql, params):
        return " ".join(r[3] for r in c.execute("EXPLAIN QUERY PLAN " + sql, params))

    def test_indexes_exist_and_are_used(self):
        with self.conn() as c:
            names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='index'")}
            for name, _table, _cols in db._LOOKUP_INDEXES:
                self.assertIn(name, names)
            plan = self.plan(c, "SELECT id FROM mcp_servers WHERE source=? AND source_id=?", ("a", "b"))
            self.assertIn("idx_mcp_source_identity", plan)
            clause, params = db._authority_prefix("endpoint_url", "https://example.com/mcp")
            plan = self.plan(c, "SELECT * FROM mcp_servers WHERE %s ORDER BY id" % clause, params)
            self.assertIn("idx_mcp_endpoint_lower", plan)
            self.assertNotIn("SCAN mcp_servers", plan)

    def test_legacy_address_is_still_found(self):
        with self.conn() as c:
            legacy = self.add_mcp(c, "legacy", "https://Agent--Example.run.tools")
            self.add_mcp(c, "other", "https://agent--example.run.tools/other")
            c.commit()
            found = db._find_exact_endpoint_row(c, "mcp_servers", ("endpoint_url",),
                                                "https://agent--example.run.tools/")
            self.assertEqual(found["id"], legacy)
            self.assertIsNone(db._find_exact_endpoint_row(
                c, "mcp_servers", ("endpoint_url",), "https://agent--example.run.tools/",
                exclude_id=legacy))

    def test_prefix_is_literal_not_a_like_pattern(self):
        with self.conn() as c:
            self.add_mcp(c, "axb", "https://AXB.example.com")
            c.commit()
            self.assertIsNone(db._find_exact_endpoint_row(
                c, "mcp_servers", ("endpoint_url",), "https://a_b.example.com/"))

    def test_services_and_retirement_live_use_paths(self):
        with self.conn() as c:
            c.execute("INSERT INTO services(slug, name, url, source, source_id, created_at, "
                      "updated_at) VALUES ('s','S','https://Pay.Example.com/v1/x','fixture','s',0,0)")
            c.commit()
            row = db._find_exact_endpoint_row(c, "services", ("url", "mcp_url"),
                                              "https://pay.example.com/v1/x")
            self.assertEqual(row["slug"], "s")
            self.assertTrue(db._url_in_live_use(c, "x402", "https://pay.example.com/v1/x"))
            self.assertFalse(db._url_in_live_use(c, "x402", "https://pay.example.com/v1/y"))


if __name__ == "__main__":
    unittest.main()
