"""Address facts (2026-12-01): no fixed rule refuses an address at intake; the review judges it
from these facts. static_block_reason still keeps our own probes off local, private and
test-callback hosts (offline only)."""

import unittest
from unittest.mock import patch

from directory import crawlers, ingestion, intake_gate, public_http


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


class IntakeAddressTests(unittest.TestCase):
    def test_no_fixed_rule_refuses_an_address(self):
        for url in ("http://127.0.0.1.nip.io/", "https://x.oast.live/", "http://8.8.8.8:8402/api",
                    "http://134744072/mcp", "http://10.0.0.2/mcp",
                    "https://wrpxx-159-89-4-32.free.pinggy.net/x", "https://1a2b3c.lhr.life/mcp"):
            with self.subTest(url=url):
                self.assertIsNone(ingestion.validate_endpoint(url))

    def test_the_review_gets_the_facts(self):
        with patch.object(crawlers, "_host_safety", return_value="public"):
            self.assertEqual(intake_gate.address_facts("http://8.8.8.8:8402/api"),
                             {"host": "8.8.8.8", "ip_literal": True, "ip_is_public": True,
                              "directory_probe_refused": "ip_literal_host"})
            self.assertEqual(intake_gate.address_facts("https://webhook.site/b1d9b39a"),
                             {"host": "webhook.site", "dns": "resolves to public addresses",
                              "directory_probe_refused": "test_callback_endpoint"})
            self.assertEqual(intake_gate.address_facts("https://mcp.example.org/mcp"),
                             {"host": "mcp.example.org", "dns": "resolves to public addresses"})
        self.assertEqual(intake_gate.address_facts("http://10.0.0.2/mcp")["directory_probe_refused"],
                         "non_public_endpoint")
        with patch.object(crawlers, "_host_safety", return_value="unresolvable"):
            self.assertEqual(intake_gate.address_facts("https://gone.example.net/mcp")["dns"], "does not resolve")


if __name__ == "__main__":
    unittest.main()
