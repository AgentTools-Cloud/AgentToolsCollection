"""search() without filters names the current x402 count from the snapshot."""
import asyncio
import os
import unittest
from unittest import mock

os.environ.setdefault("AGENT_TOOLS_DB_PATH", "/tmp/unused-test.db")

from directory import mcp_app, stats


class NoFilterCount(unittest.TestCase):
    def run_search(self):
        return asyncio.run(mcp_app.search())

    def test_count_from_snapshot(self):
        snap = {"kpis": {"x402": {"indexed": 27592}}}
        with mock.patch.object(stats, "latest", return_value=snap):
            out = self.run_search()
        self.assertEqual(out["error"], "no_filter")
        self.assertIn("27,592 x402 services", out["message"])

    def test_no_snapshot_falls_back(self):
        with mock.patch.object(stats, "latest", side_effect=RuntimeError):
            out = self.run_search()
        self.assertIn("many x402 services", out["message"])
        self.assertNotIn("2000+", out["message"])


if __name__ == "__main__":
    unittest.main()
