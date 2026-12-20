"""Listing addresses that point at local/private hosts or test-callback hosts are refused (offline only)."""

import unittest
from unittest.mock import patch

from directory import crawlers, db, ingestion, intake_gate, public_http
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row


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
            "https://7f000001.08080808.rbndr.us:8787/": "test_callback_endpoint",
            "https://a9fea9fe.08080808.rbndr.us/": "test_callback_endpoint",
            "http://make-8.8.8.8-rebind-169.254.169.254-rr.1u.ms/mcp": "test_callback_endpoint",
        }
        for url, reason in cases.items():
            with self.subTest(url=url):
                self.assertEqual(public_http.static_block_reason(url), reason)

    def test_public_hosts_pass(self):
        for url in ("https://example.com/a2a", "http://18-220-76-66.nip.io/mcp", "https://mcp.pipedream.net/v2",
                    "http://8.8.8.8:8402/api", "https://notwebhook.site.example.com/x", "https://notrbndr.us/mcp"):
            with self.subTest(url=url):
                self.assertIsNone(public_http.static_block_reason(url))

    def test_ingestion_rejects_with_reason_code(self):
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("http://127.0.0.1.nip.io/")
        self.assertEqual(str(caught.exception), "non_public_endpoint")
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("https://x.oast.live/")
        self.assertEqual(str(caught.exception), "test_callback_endpoint")
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("https://7f000001.01010101.rbndr.us:18549/mcp")
        self.assertEqual(str(caught.exception), "test_callback_endpoint")
        ingestion.validate_endpoint("https://example.com/a2a")

    def test_ingestion_rejects_public_ip_addresses(self):
        for url in ("http://8.8.8.8:8402/api", "https://45.134.38.53/a2a/v1", "http://134744072/mcp",
                    "http://0x08080808/mcp"):
            with self.subTest(url=url):
                with self.assertRaises(db.MetadataValidationError) as caught:
                    ingestion.validate_endpoint(url)
                self.assertEqual(str(caught.exception), "ip_address_endpoint")
        with self.assertRaises(db.MetadataValidationError):
            ingestion.validate_endpoint("https://[2001:4860:4860::8888]/mcp")
        with self.assertRaises(db.MetadataValidationError) as caught:
            ingestion.validate_endpoint("http://10.0.0.2/mcp")
        self.assertEqual(str(caught.exception), "non_public_endpoint")
        for url in ("http://18-220-76-66.nip.io/mcp", "https://api.8x8.com/mcp", "https://1password.com/mcp"):
            with self.subTest(url=url):
                ingestion.validate_endpoint(url)


class AddressFactsTests(unittest.TestCase):
    def test_the_review_gets_the_facts(self):
        with patch.object(crawlers, "_host_safety", return_value="public"):
            self.assertEqual(intake_gate.address_facts("https://webhook.site/b1d9b39a"),
                             {"host": "webhook.site", "dns": "resolves to public addresses",
                              "directory_probe_refused": "test_callback_endpoint"})
            self.assertEqual(intake_gate.address_facts("https://mcp.example.org/mcp"),
                             {"host": "mcp.example.org", "dns": "resolves to public addresses"})
        with patch.object(crawlers, "_host_safety", return_value="unresolvable"):
            self.assertEqual(intake_gate.address_facts("https://gone.example.net/mcp")["dns"], "does not resolve")


class PastedCredentialTests(unittest.TestCase):
    def test_a_credential_in_the_query_drops_the_query(self):
        cases = {
            "https://agentbay.example.com/sse?APIKEY=akm-0123456789abcdef&IMAGEID=windows_latest":
                "https://agentbay.example.com/sse",
            "https://api.example.com/mcp?api_key=wsk_0123456789ab": "https://api.example.com/mcp",
            "https://notes.example.com/p/page?token=nsp_0123456789abcdefghij": "https://notes.example.com/p/page",
        }
        for url, kept in cases.items():
            with self.subTest(url=url):
                self.assertEqual(db.strip_pasted_credentials(url), (kept, True))

    def test_words_flags_and_short_values_stay(self):
        for url in ("https://hosait.example.com/mcp?auth=required",
                    "https://mcp.example.com/mcp?read_only=false&services_scope=all&allow_secrets=false",
                    "https://mcp.example.com/mcp?session=abc", "https://mcp.example.com/mcp"):
            with self.subTest(url=url):
                self.assertEqual(db.strip_pasted_credentials(url), (url, False))


class PastedCredentialWriteTests(TemporaryDatabaseTestCase):
    def test_every_source_stores_the_address_without_the_key(self):
        with db.writer() as conn:
            db.upsert_mcp_server(conn, _row("mcp", "keyed", "https://keyed.example/sse?APIKEY=akm-0123456789abcdef"))
            db.upsert_a2a_agent(conn, _row("a2a", "agent", "https://agent.example/a2a?token=tok_0123456789"))
        (mcp,) = self.query("SELECT endpoint_url, auth_method FROM mcp_servers")
        self.assertEqual((mcp["endpoint_url"], mcp["auth_method"]), ("https://keyed.example/sse", "required"))
        (a2a,) = self.query("SELECT endpoint_url FROM a2a_agents")
        self.assertEqual(a2a["endpoint_url"], "https://agent.example/a2a")


if __name__ == "__main__":
    unittest.main()
