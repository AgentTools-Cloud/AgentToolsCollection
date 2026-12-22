"""The official MCP Registry crawler reports every usable address an entry declares (2026-12-22)."""
import unittest
from unittest.mock import MagicMock, patch

from directory import crawlers


def _entry(name, remotes, latest=True, status="active"):
    return {"server": {"name": name, "description": "d", "remotes": remotes},
            "_meta": {"io.modelcontextprotocol.registry/official": {
                "status": status, "isLatest": latest, "updatedAt": "2026-12-22T00:00:00Z"}}}


class RegistryRemotesTests(unittest.TestCase):
    def fetch(self, servers):
        response = MagicMock()
        response.json.return_value = {"servers": servers, "metadata": {}}
        client = MagicMock()
        client.__enter__.return_value.get.return_value = response
        with patch.object(crawlers.httpx, "Client", return_value=client):
            return {row["source_id"]: row for row in crawlers.fetch_mcp_registry()}

    def test_every_usable_remote_is_reported_and_the_first_is_listed(self):
        rows = self.fetch([
            _entry("site.example/two", [{"type": "streamable-http", "url": "https://two.example/v1/mcp"},
                                        {"type": "streamable-http", "url": "https://two.example/mcp"},
                                        {"type": "sse", "url": "https://two.example/mcp"}]),
            _entry("site.example/template", [{"type": "streamable-http", "url": "https://{tenant}.example/mcp"},
                                             {"type": "sse", "url": "https://template.example/sse"}]),
            _entry("site.example/old", [{"type": "sse", "url": "https://old.example/sse"}], latest=False),
        ])
        self.assertEqual(sorted(rows), ["site.example/template", "site.example/two"])
        two, template = rows["site.example/two"], rows["site.example/template"]
        self.assertEqual((two["endpoint_url"], two["_remotes"]),
                         ("https://two.example/v1/mcp", ["https://two.example/v1/mcp", "https://two.example/mcp"]))
        # A template is not an address: the usable remote is the one listed and the only one reported.
        self.assertEqual((template["endpoint_url"], template["_remotes"]),
                         ("https://template.example/sse", ["https://template.example/sse"]))


if __name__ == "__main__":
    unittest.main()
