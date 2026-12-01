"""Safety scans propose new endpoints for the directory; the intake review decides (2026-12-01)."""

from unittest.mock import patch

from directory import db, safety_service
from test_ingestion_pipeline import TemporaryDatabaseTestCase


def _probe(_url):
    return {"status": "degraded", "http_status": 405, "latency_ms": 5, "tools": None}


class SafetyScanIndexingTests(TemporaryDatabaseTestCase):
    def scan(self, url):
        with patch.object(safety_service.directory_crawlers, "probe_mcp_health", _probe):
            return safety_service.scan_endpoint(url, db_path=self.path, with_llm=False)

    def count(self):
        with db.connect(self.path, read_only=True) as conn:
            return conn.execute("SELECT COUNT(*) FROM mcp_servers").fetchone()[0]

    def test_documentation_hosts_are_proposed_like_any_other(self):
        # 2026-12-01: no fixed host rule; with the intake gate on they wait for the review.
        out = self.scan("https://tools.example.com/mcp")
        self.assertEqual(out["source"], "new_scan")
        self.assertTrue(out["indexed"])
        with db.writer(self.path) as conn:
            db.set_meta(conn, "intake_gate", "on")
        out = self.scan("https://demo.test/mcp")
        self.assertIn("verdict", out)
        self.assertFalse(out["indexed"])
        self.assertIsNone(out["slug"])
        with db.connect(self.path, read_only=True) as conn:
            held = conn.execute("SELECT kind, address, state FROM intake_candidates").fetchall()
        self.assertEqual([tuple(r) for r in held], [("mcp", "https://demo.test/mcp", "pending")])
        self.assertEqual(self.count(), 1)

    def test_real_reachable_host_is_still_indexed(self):
        out = self.scan("https://mcp.real-vendor.io/mcp")
        self.assertTrue(out["indexed"])
        self.assertEqual(self.count(), 1)
