"""ecosyste.ms caps keyword pagination at page 100 (2026-12): the crawl keeps
what it read; agentalog is a lead source again (2026-12-06)."""
import io
import unittest
import urllib.error
from unittest.mock import patch

from directory import code_mcp, peers


def page(n):
    return {"packages": [{"ecosystem": "npm", "name": f"pkg-{n}-{i}"} for i in range(2)]}, {}


def capped(url):
    return urllib.error.HTTPError(url, 400, "Bad Request", {}, io.BytesIO(
        b'{"error":"Pagination is capped at page 100. Use the data exports."}'))


class EcosystemsCap(unittest.TestCase):
    def test_cap_keeps_pages_already_read(self):
        def fake_get(url, timeout=60):
            n = int(url.rsplit("page=", 1)[1])
            if n > 3:
                raise capped(url)
            return page(n)
        with patch.object(code_mcp, "_get", side_effect=fake_get):
            rows = code_mcp.fetch_ecosystems("mcp-server")
        self.assertEqual(len(rows), 6)

    def test_other_400_still_raises(self):
        def fake_get(url, timeout=60):
            raise urllib.error.HTTPError(url, 400, "Bad Request", {}, io.BytesIO(b'{"error":"bad"}'))
        with patch.object(code_mcp, "_get", side_effect=fake_get):
            with self.assertRaises(urllib.error.HTTPError):
                code_mcp.fetch_ecosystems("mcp-server")

    def test_cap_on_one_keyword_does_not_drop_the_next(self):
        def fake_get(url, timeout=60):
            n = int(url.rsplit("page=", 1)[1])
            if "mcp-server" in url and n > 1:
                raise capped(url)
            if "mcp-server" not in url and n > 1:
                return {"packages": []}, {}
            kw = url.split("/keywords/")[1].split("?")[0]
            return {"packages": [{"ecosystem": "npm", "name": f"{kw}-pkg-mcp"}]}, {}
        with patch.object(code_mcp, "_get", side_effect=fake_get):
            rows = code_mcp.fetch_ecosystems_all(("mcp-server", "model-context-protocol"))
        self.assertEqual(len(rows), 2)


class AgentalogLeadSource(unittest.TestCase):
    def test_agentalog_is_a_lead_source(self):
        self.assertIs(peers.A2A_LEAD_SOURCES["agentalog"], peers.agentalog_fetch_leads)


if __name__ == "__main__":
    unittest.main()
