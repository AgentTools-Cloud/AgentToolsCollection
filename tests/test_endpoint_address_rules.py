"""Listing addresses that point at local/private hosts or test-callback hosts are refused (offline only)."""

import unittest

from directory import db, ingestion, public_http


class StaticBlockReasonTests(unittest.TestCase):
    def test_local_private_and_callback_hosts(self):
        cases = {
            "http://127.0.0.1/": "non_public_endpoint",
            "http://localhost./": "local_endpoint",
            "https://agent.ponyo.local/mcp": "local_endpoint",
            "http://127.0.0.1.nip.io:8000/": "non_public_endpoint",
            "http://app.10-0-0-5.sslip.io/a2a": "non_public_endpoint",
            "http://169.254.169.254.nip.io/computeMetadata/v1/": "non_public_endpoint",
            "http://169.254.169.254/latest/meta-data/": "non_public_endpoint",
            "http://2130706433/": "non_public_endpoint",
            "http://0x7f000001/": "non_public_endpoint",
            "http://0.0.0.0:19999/a2a/jsonrpc": "non_public_endpoint",
            "http://[::1]:8080/": "non_public_endpoint",
            "http://db2me3tboleent.oast.me:1/": "test_callback_endpoint",
            "https://webhook.site/b1d9b39a": "test_callback_endpoint",
            "https://43435c09.webhook.site": "test_callback_endpoint",
        }
        for url, reason in cases.items():
            with self.subTest(url=url):
                self.assertEqual(public_http.static_block_reason(url), reason)

    def test_public_hosts_pass(self):
        for url in ("https://example.com/a2a", "http://18-220-76-66.nip.io/mcp", "https://mcp.pipedream.net/v2",
                    "http://8.8.8.8:8402/api", "https://notwebhook.site.example.com/x"):
            with self.subTest(url=url):
                self.assertIsNone(public_http.static_block_reason(url))

    def test_ingestion_rejects_with_reason_code(self):
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("http://127.0.0.1.nip.io/")
        self.assertEqual(str(caught.exception), "non_public_endpoint")
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("https://x.oast.live/")
        self.assertEqual(str(caught.exception), "test_callback_endpoint")
        ingestion.validate_endpoint("https://example.com/a2a")


if __name__ == "__main__":
    unittest.main()
