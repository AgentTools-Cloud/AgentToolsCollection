"""Full-text indexes are rewritten only when indexed text changes; ingestion
reports re-seen rows separately from changed ones (2026-12-05)."""
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from directory import db, ingestion


def mcp_row(**extra):
    row = {"slug": "fixture-mcp", "name": "Fixture MCP", "description": "weather tools",
           "endpoint_url": "https://api.example.com/mcp", "source": "fixture",
           "source_id": "fixture-1"}
    row.update(extra)
    return row


class FtsUpdateTriggers(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="fts-triggers-")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "t.db")
        db.init_db(self.path)

    def fts_blocks(self, table="mcp_fts"):
        with closing(sqlite3.connect(self.path)) as c:
            return c.execute(f"SELECT COUNT(*), MAX(id) FROM {table}_data").fetchone()

    def search(self, text):
        with closing(sqlite3.connect(self.path)) as c:
            return [r[0] for r in c.execute(
                "SELECT m.slug FROM mcp_fts JOIN mcp_servers m ON m.id = mcp_fts.rowid "
                "WHERE mcp_fts MATCH ?", (text,))]

    def ingest(self, row):
        with db.writer(self.path, immediate=True) as c:
            return ingestion.ingest_batch(c, "mcp", "fixture", [row], db.upsert_mcp_server)

    def test_triggers_fire_only_on_indexed_text_changes(self):
        with closing(sqlite3.connect(self.path)) as c:
            for name in ("mcp_au", "services_au", "a2a_au"):
                sql = c.execute("SELECT sql FROM sqlite_master WHERE name=?", (name,)).fetchone()[0]
                self.assertIn("WHEN", sql.upper(), name)

    def test_unchanged_rows_leave_the_index_alone(self):
        first = self.ingest(mcp_row())
        self.assertEqual(first["added"], 1)
        before = self.fts_blocks()
        again = self.ingest(mcp_row())
        self.assertEqual((again["updated"], again.get("changed", 0)), (1, 0))
        with db.writer(self.path) as c:
            c.execute("UPDATE mcp_servers SET last_seen=last_seen+1, health='ok', latency_ms=5")
        self.assertEqual(self.fts_blocks(), before)
        self.assertEqual(self.search("weather"), ["fixture-mcp"])

    def test_text_change_is_indexed_and_counted(self):
        self.ingest(mcp_row())
        changed = self.ingest(mcp_row(description="stock quotes"))
        self.assertEqual((changed["updated"], changed["changed"]), (1, 1))
        self.assertEqual(self.search("stock"), ["fixture-mcp"])
        self.assertEqual(self.search("weather"), [])

    def test_migration_replaces_unconditional_triggers(self):
        self.ingest(mcp_row())
        with closing(sqlite3.connect(self.path)) as c:
            c.executescript("""
                DROP TRIGGER mcp_au;
                CREATE TRIGGER mcp_au AFTER UPDATE ON mcp_servers BEGIN
                  INSERT INTO mcp_fts(mcp_fts, rowid, name, description, tags, tools_text)
                    VALUES('delete', old.id, old.name, old.description, old.tags, old.tools_text);
                  INSERT INTO mcp_fts(rowid, name, description, tags, tools_text)
                    VALUES (new.id, new.name, new.description, new.tags, new.tools_text);
                END;
            """)
        db.init_db(self.path)
        db.init_db(self.path)  # idempotent
        with closing(sqlite3.connect(self.path)) as c:
            sql = c.execute("SELECT sql FROM sqlite_master WHERE name='mcp_au'").fetchone()[0]
        self.assertIn("WHEN", sql.upper())
        before = self.fts_blocks()
        with db.writer(self.path) as c:
            c.execute("UPDATE mcp_servers SET last_seen=12345")
        self.assertEqual(self.fts_blocks(), before)
        self.ingest(mcp_row(description="maps and routes"))
        self.assertEqual(self.search("routes"), ["fixture-mcp"])


if __name__ == "__main__":
    unittest.main()
