"""Free tunnel addresses that expire within an hour are refused at intake (2026-12-01)."""
from contextlib import closing
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import crawlers, db, ingestion, jobs, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase

PINGGY = "https://wrpxx-159-89-4-32.free.pinggy.net/evidence"
REFUSED = (PINGGY, "https://uljtt-30-47-152-61.run.pinggy-free.link/x", "https://abcd.a.free.pinggy.link/x",
           "https://1a2b3c.lhr.life/mcp", "https://xyz.tunnelmole.net/a2a", "https://X.LHR.LIFE./x",
           "https://curly-wolverine-95.loca.lt/v1/mprices")
KEPT = ("https://made-particle-issues-adjust.trycloudflare.com/x", "https://a.ngrok-free.dev/x",
        "https://a.serveousercontent.com/x", "https://box.tail1234.ts.net/x", "https://1-2-3-4.sslip.io/x",
        "https://pinggy.io/x", "https://example.com/?lang=en&lhr.life")


class TemporaryTunnelTests(TemporaryDatabaseTestCase):
    def test_only_expiring_free_tunnels_are_refused(self):
        for url in REFUSED:
            with self.subTest(url=url):
                self.assertTrue(crawlers.is_rejected_tunnel_host(url))
                self.assertTrue(crawlers.is_ephemeral_host(url))
                self.assertFalse(crawlers._url_acceptable(url))
                with self.assertRaisesRegex(db.MetadataValidationError, "temporary_tunnel"):
                    ingestion.validate_endpoint(url)
        for url in KEPT:
            with self.subTest(url=url):
                self.assertFalse(crawlers.is_rejected_tunnel_host(url))
                ingestion.validate_endpoint(url)
        # Long-lived quick tunnels stay listed and go after 7 days down, as before.
        for url in KEPT[:3]:
            self.assertTrue(crawlers.is_ephemeral_host(url))
            self.assertTrue(crawlers._url_acceptable(url))

    def test_submissions_are_refused_before_anything_is_stored(self):
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        with closing(db.connect(read_only=True)) as conn:
            before = conn.execute("SELECT COUNT(*) FROM submissions").fetchone()[0]
        for path, body in (("/api/v1/submit", {"name": "x", "url": PINGGY, "contact": "x@example.com"}),
                           ("/api/v1/mcp/submit", {"url": REFUSED[3], "contact": "x@example.com"}),
                           ("/api/v1/a2a/submit", {"url": REFUSED[4], "contact": "x@example.com"})):
            with self.subTest(path=path):
                r = client.post(path, json=body)
                self.assertEqual(r.status_code, 422, r.text)
                self.assertEqual(r.json()["detail"]["error"], "temporary_tunnel")
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM submissions").fetchone()[0], before)

    def test_auto_review_rejects_without_probing(self):
        with db.writer() as conn:
            sub_id = db.create_submission(conn, {"name": "x", "url": "https://shop.example/pay",
                                                 "mcp_url": REFUSED[3], "contact": "x@example.com",
                                                 "_source": "mcp-register"})
        with (patch.object(crawlers, "verify_x402") as probe,
              patch.object(jobs.mailer, "send_admin_notification"),
              patch.object(jobs.mailer, "send_rejection_email")):
            result = jobs.review_submission(sub_id, "auto-review (test)")
        probe.assert_not_called()
        self.assertEqual(result["status"], "rejected")
