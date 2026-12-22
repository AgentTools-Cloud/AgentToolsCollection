"""A process renders the templates it started with (2026-12-22).

Jinja reloads a template whose file changed, and a release changes the files under processes that still run
the old code: the rolling restart leaves the second instance on it for about 25 seconds. On 2026-12-22 a new
template called a global added by the same release, and four pages answered 500 from that instance.
"""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import jinja2
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

from directory import claim_invite_routes, claim_invites, db, routes, templating
from test_ingestion_pipeline import TemporaryDatabaseTestCase


class FreezeTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.write("page.html", "{% include 'part.html' %} for {{ who|shout }}")
        self.write("part.html", "old part")
        self.write("next.html", "{{ who|added_by_the_next_release }}")
        self.templates = Jinja2Templates(directory=str(self.folder))
        self.templates.env.filters["shout"] = str.upper

    def write(self, name, text, age=100):
        path = self.folder / name
        path.write_text(text)
        stamp = path.stat().st_mtime - age      # Jinja compares modification times
        os.utime(path, (stamp, stamp))

    def render(self, name):
        return self.templates.env.get_template(name).render(who="you")

    def release(self):
        """What a fast-forward does to the files under a running process."""
        self.write("part.html", "new part {{ added_by_the_release() }}", age=0)
        (self.folder / "page.html").unlink()

    def test_frozen_process_keeps_what_it_started_with(self):
        with self.assertLogs(templating.log, "WARNING") as logged:
            self.assertEqual(templating.freeze(self.templates), 2)
        self.assertIn("next.html", logged.output[0])        # does not compile here: left out, the rest frozen
        self.release()
        self.assertEqual(self.render("page.html"), "old part for YOU")      # first use is after the release
        self.assertEqual(self.render("part.html"), "old part")

    def test_unfrozen_process_follows_the_files(self):
        with patch.dict(os.environ, {"AGENT_TOOLS_TEMPLATE_RELOAD": "1"}):
            self.assertEqual(templating.freeze(self.templates), 0)
        self.assertEqual(self.render("part.html"), "old part")
        self.release()
        with self.assertRaises(jinja2.UndefinedError):      # what the four pages met
            self.render("part.html")


class StartupTests(TemporaryDatabaseTestCase):
    def test_application_reads_no_template_after_startup(self):
        import fresh_server
        app = fresh_server.load().app
        environments = (routes.TEMPLATES.env, claim_invite_routes.TEMPLATES.env)
        for env in environments:        # other tests share these environments
            self.addCleanup(setattr, env, "cache", env.cache)
            self.addCleanup(setattr, env, "auto_reload", env.auto_reload)
        initialize = db.init_db
        with patch.object(db, "init_db", side_effect=lambda: initialize(self.path)), TestClient(app) as client:
            for env in environments:
                self.enterContext(patch.object(env.loader, "get_source",
                                               side_effect=AssertionError("template read after startup")))
            for path in ("/", "/mcp", "/mcp/code", "/x402", "/a2a", "/about", "/docs/claim", "/bot", "/terms",
                         claim_invites.UNSUBSCRIBE_PATH):
                with self.subTest(path=path):
                    self.assertEqual(client.get(path).status_code, 200)
            self.assertEqual(client.get("/mcp/servers/none").status_code, 404)


if __name__ == "__main__":
    unittest.main()
