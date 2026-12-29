"""One address is one A2A/MCP listing that lists every source (2026-12-01)."""

from contextlib import closing
from copy import deepcopy

from fastapi import FastAPI
from fastapi.testclient import TestClient

from directory import db, listing_folds, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row, _upsert

TABLE = {"a2a": "a2a_agents", "mcp": "mcp_servers"}
PAGE = {"a2a": "/a2a/agents/", "mcp": "/mcp/servers/"}
API = {"a2a": "/api/v1/a2a/agents/", "mcp": "/api/v1/mcp/servers/"}


class ListingFoldTests(TemporaryDatabaseTestCase):
    def upsert(self, kind, row):
        with db.writer() as conn:
            return _upsert(kind)(conn, deepcopy(row))

    def row(self, kind, lid):
        return self.query(f"SELECT * FROM {TABLE[kind]} WHERE id=?", (lid,))

    def source_names(self, kind, lid):
        return {s["source"] for s in self.query(
            "SELECT source FROM listing_sources WHERE kind=? AND listing_id=?", (kind, lid))}

    def fold(self, kind, retired=False):
        with db.writer(immediate=True) as conn:
            return (listing_folds.fold_retired_duplicates if retired else listing_folds.fold_groups)(conn, kind)

    def test_claimed_copy_folds_only_when_its_owner_asks(self):
        keep = self.legacy("mcp", _row("mcp", "own-old", endpoint="https://own.example/mcp/", source="registry-a"))
        copy = self.legacy("mcp", _row("mcp", "own-new", endpoint="https://own.example/mcp", source="registry-b"))
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET owner_verified=1 WHERE id IN (?,?)", (keep, copy))
        with db.writer(immediate=True) as conn:
            with self.assertRaises(ValueError):
                listing_folds.fold_into(conn, "mcp", keep, copy)
            self.assertEqual(listing_folds.fold_groups(conn, "mcp")["folded"], 0)
            listing_folds.fold_into(conn, "mcp", keep, copy, owner_approved=True)
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM mcp_servers")], [keep])
        self.assertEqual(self.source_names("mcp", keep), {"registry-a", "registry-b"})
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual(db.resolve_folded_slug(conn, "mcp", "own-new"), "own-old")

    def test_slash_variant_from_another_source_joins_the_listing(self):
        for kind in ("a2a", "mcp"):
            with self.subTest(kind=kind):
                lid = self.seed(kind, _row(kind, kind + "-slash", endpoint=f"https://slash-{kind}.example/rpc/",
                                           source="registry-a"))
                self.assertEqual(self.upsert(kind, _row(kind, kind + "-slash-b", source="registry-b",
                                                        endpoint=f"https://slash-{kind}.example/rpc")),
                                 (False, lid))
                self.assertEqual(self.source_names(kind, lid), {"registry-a", "registry-b"})

    def test_an_apify_actor_at_its_standby_root_and_at_its_mcp_path_is_one_listing(self):
        host = "https://someone--%s.apify.actor"
        # The Store source lists the standby root, the registry the MCP path: whichever comes second joins the first.
        first = self.seed("mcp", _row("mcp", "actor-a-root", endpoint=host % "a" + "/", source="apify"))
        self.assertEqual(self.upsert("mcp", _row("mcp", "actor-a-mcp", endpoint=host % "a" + "/mcp", source="registry-b")),
                         (False, first))
        self.assertEqual(self.source_names("mcp", first), {"apify", "registry-b"})
        self.assertEqual(self.row("mcp", first)[0]["endpoint_url"], host % "a" + "/")
        second = self.seed("mcp", _row("mcp", "actor-b-mcp", endpoint=host % "b" + "/mcp/", source="registry-b"))
        self.assertEqual(self.upsert("mcp", _row("mcp", "actor-b-root", endpoint=host % "b", source="apify")),
                         (False, second))
        # wellknown.network naming the MCP path binds to the listing at the root instead of being held for review.
        named = _row("mcp", "actor-a-wellknown", endpoint=host % "a" + "/mcp", source="wellknown")
        result = self.ingest_wellknown("mcp", [named])
        self.assertEqual((result["added"], result["errors"]), (0, []))
        self.assertEqual([b["listing_id"] for b in self.bindings("mcp")], [first])
        # Pairs listed before this rule fold like any two listings at one address: the older one stays.
        keep = self.legacy("mcp", _row("mcp", "actor-c-mcp", endpoint=host % "c" + "/mcp", source="registry-b"))
        copy = _row("mcp", "actor-c-root", endpoint=host % "c" + "/", source="apify")
        self.legacy("mcp", copy)
        out = self.fold("mcp")
        self.assertEqual((out["groups"], out["folded"]), (1, 1))
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM mcp_servers ORDER BY id")], [first, second, keep])
        self.assertEqual(self.source_names("mcp", keep), {"registry-b", "apify"})
        self.assertEqual(self.upsert("mcp", copy), (False, keep))
        # Not one listing: another path on a standby host, and a root next to /mcp on any other host.
        self.seed("mcp", _row("mcp", "actor-d-sse", endpoint=host % "d" + "/sse", source="registry-b"))
        self.assertTrue(self.upsert("mcp", _row("mcp", "actor-d-root", endpoint=host % "d" + "/", source="apify"))[0])
        self.assertFalse(db.same_listing_address("https://api.example/", "https://api.example/mcp"))
        self.assertFalse(db.same_listing_address(host % "a" + "/mcp?token=1", host % "a" + "/"))

    def test_copies_fold_into_one_listing_and_stay_folded(self):
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        for kind in ("a2a", "mcp"):
            with self.subTest(kind=kind):
                old = _row(kind, kind + "-old", endpoint=f"https://same-{kind}.example/rpc", source="registry-a")
                copy = _row(kind, kind + "-copy", endpoint=f"https://same-{kind}.example/rpc/", source="registry-a")
                other = _row(kind, kind + "-other", endpoint=f"https://same-{kind}.example/rpc", source="registry-c")
                keep = self.legacy(kind, old)
                self.legacy(kind, copy)
                self.legacy(kind, other)
                before = self.row(kind, keep)
                out = self.fold(kind)
                self.assertEqual((out["groups"], out["folded"]), (1, 2))
                self.assertEqual([r["id"] for r in self.query(f"SELECT id FROM {TABLE[kind]}")], [keep])
                self.assertEqual(self.row(kind, keep), before)
                self.assertEqual(self.source_names(kind, keep), {"registry-a", "registry-c"})
                with closing(db.connect(read_only=True)) as conn:
                    self.assertEqual(db.resolve_folded_slug(conn, kind, copy["slug"]), old["slug"])
                for prefix in (PAGE[kind], API[kind]):
                    r = client.get(prefix + copy["slug"], follow_redirects=False)
                    self.assertEqual((r.status_code, r.headers["location"]), (301, prefix + old["slug"]))
                # The sources list the copies again: they vouch for the survivor and change nothing else.
                self.assertEqual(self.upsert(kind, dict(copy, description="changed")), (False, keep))
                self.assertEqual(self.upsert(kind, dict(other, description="changed")), (False, keep))
                self.assertEqual(len(self.query(f"SELECT id FROM {TABLE[kind]}")), 1)
                self.assertEqual(self.row(kind, keep)[0]["description"], before[0]["description"])
                # The survivor's own source still updates it.
                self.upsert(kind, dict(old, description="fresh"))
                self.assertEqual(self.row(kind, keep)[0]["description"], "fresh")

    def test_another_remote_of_one_registry_entry_with_the_same_tools_is_one_listing(self):
        # The official MCP Registry entry of Hidden Price declares /v1/mcp and /mcp. The registry crawler listed
        # the first; another source reported the second as a server of its own (2026-12-21: 306 entries held as
        # 673 listings). Same tools at both: one listing. Other tools or unreadable tools: listed apart.
        import json
        tools = json.dumps([{"name": "search", "description": "Search filings", "inputSchema": {"type": "object"}},
                            {"name": "fetch", "description": "Fetch one filing"}])
        reordered = json.dumps(list(reversed(json.loads(tools))))
        other_data = tools.replace("filings", "patents").replace("one filing", "one patent")   # same tool names
        entry = "site.example/server"
        mine = dict(_row("mcp", "reg-first", endpoint="https://reg.example/v1/mcp", source="mcp-registry"),
                    source_id=entry)
        first = self.legacy("mcp", _row("mcp", "reg-older-copy", endpoint="https://reg.example/mcp", source="census"),
                            tools_json=reordered)
        keep = self.legacy("mcp", mine, tools_json=tools)
        dataset = self.legacy("mcp", _row("mcp", "reg-dataset", endpoint="https://reg.example/s/patents/mcp",
                                          source="census"), tools_json=other_data)
        # Same tools at another resource path, and the same tools behind payment: neither is the same server.
        resource = self.legacy("mcp", _row("mcp", "reg-resource", endpoint="https://reg.example/s/filings/mcp",
                                           source="census"), tools_json=tools)
        paid = self.legacy("mcp", _row("mcp", "reg-paid", endpoint="https://x402.reg.example/sse", source="census"),
                           tools_json=tools, x402_supported=1)
        gated = self.legacy("mcp", _row("mcp", "reg-gated", endpoint="https://reg.example/account", source="census"))
        unrelated = self.legacy("mcp", _row("mcp", "reg-unrelated", endpoint="https://elsewhere.example/mcp",
                                            source="census"), tools_json=tools)
        with db.writer() as conn:
            self.assertEqual(db.set_mcp_registry_remotes(conn, entry, [
                "https://reg.example/v1/mcp", "https://reg.example/mcp/", "https://reg.example/s/patents/mcp",
                "https://reg.example/account", "https://reg.example/s/filings/mcp", "https://x402.reg.example/sse"]), 6)
            self.assertEqual(db.set_mcp_registry_remotes(conn, "one.example/single", ["https://elsewhere.example/mcp"]), 1)
        with closing(db.connect(read_only=True)) as conn:
            plan, left = listing_folds.registry_remote_plan(conn)
        self.assertEqual((plan, left), ([(keep, first)], []))      # the registry's own listing survives the older copy
        with db.writer(immediate=True) as conn:
            self.assertEqual(listing_folds.fold_registry_remotes(conn, plan)["folded"], 1)
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM mcp_servers ORDER BY id")],
                         sorted([keep, dataset, resource, paid, gated, unrelated]))
        self.assertEqual(self.source_names("mcp", keep), {"mcp-registry", "census"})
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual(db.resolve_folded_slug(conn, "mcp", "reg-older-copy"), "reg-first")
            self.assertEqual(listing_folds.registry_remote_plan(conn), ([], []))
        # The source that listed the copy sends it again, and a source that never listed it sends the same address:
        # both vouch for the survivor. The survivor keeps its own address.
        again = _row("mcp", "reg-older-copy", endpoint="https://reg.example/mcp", source="census")
        self.assertEqual(self.upsert("mcp", again), (False, keep))
        third = _row("mcp", "reg-third", endpoint="https://reg.example/mcp/", source="registry-c")
        self.assertEqual(self.upsert("mcp", third), (False, keep))
        self.assertEqual(self.source_names("mcp", keep), {"mcp-registry", "census", "registry-c"})
        self.assertEqual(self.row("mcp", keep)[0]["endpoint_url"], "https://reg.example/v1/mcp")
        self.assertEqual(len(self.query("SELECT id FROM mcp_servers")), 6)
        # A claimed copy is left alone; a copy whose tools changed since the plan is not folded.
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET tools_json=?, owner_verified=1, endpoint_url=? WHERE id=?",
                         (tools, "https://reg.example/sse", gated))
            db.set_mcp_registry_remotes(conn, entry, ["https://reg.example/v1/mcp", "https://reg.example/sse"])
        with closing(db.connect(read_only=True)) as conn:
            plan, left = listing_folds.registry_remote_plan(conn)
        self.assertEqual((plan, left), ([(gated, keep)], []))      # the claimed one survives
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET tools_json=? WHERE id=?", (other_data, keep))
        with db.writer(immediate=True) as conn:
            self.assertEqual(listing_folds.fold_registry_remotes(conn, plan)["folded"], 0)
        # The entry drops to one remote: nothing is recorded for it any more.
        with db.writer() as conn:
            db.set_mcp_registry_remotes(conn, entry, [])
        self.assertEqual(self.query("SELECT count(*) AS n FROM mcp_registry_remotes WHERE source_id=?", (entry,)), [{"n": 0}])

    def test_remotes_of_one_registry_entry_on_another_site_stay_listed(self):
        # 2026-12-22, the full registry: single entries declared a shop per country, a sandbox next to
        # production and two brands of one company, each answering with the same tool definitions.
        import json
        tools = json.dumps([{"name": "search", "description": "Search the catalogue"}])
        shop = "shop.example/server"

        def listing(slug, endpoint, source="census", **extra):
            return self.legacy("mcp", dict(_row("mcp", slug, endpoint=endpoint, source=source), **extra), tools_json=tools)

        keep = listing("shop-ee", "https://mcp.shop.example/mcp", source="mcp-registry", source_id=shop)
        entry_label = listing("shop-ee-apex", "https://shop.example/api/mcp")       # the same site
        country = listing("shop-lv", "https://lv.shop.example/mcp")
        sandbox = listing("shop-sandbox", "https://sandbox.shop.example/mcp")
        brand = listing("shop-brand", "https://othershop.example/mcp")
        # A platform's default hostname belongs to the entry's only own site; with two own sites it belongs to neither.
        solo = "solo.example/server"
        deployed = listing("solo-worker", "https://solo-mcp.acct.workers.dev/mcp")
        named = listing("solo-own", "https://solo.example/mcp")
        twin = "twin.example/server"
        twins = [listing("twin-a", "https://twin-a.example/mcp"), listing("twin-b", "https://twin-b.example/mcp"),
                 listing("twin-worker", "https://twin.acct.workers.dev/mcp")]
        with db.writer() as conn:
            db.set_mcp_registry_remotes(conn, shop, [
                "https://mcp.shop.example/mcp", "https://shop.example/api/mcp", "https://lv.shop.example/mcp",
                "https://sandbox.shop.example/mcp", "https://othershop.example/mcp"])
            db.set_mcp_registry_remotes(conn, solo, ["https://solo-mcp.acct.workers.dev/mcp", "https://solo.example/mcp"])
            db.set_mcp_registry_remotes(conn, twin, [
                "https://twin-a.example/mcp", "https://twin-b.example/mcp", "https://twin.acct.workers.dev/mcp"])
        with closing(db.connect(read_only=True)) as conn:
            plan, left = listing_folds.registry_remote_plan(conn)
        # Neither listing of `solo` is the registry's own: the one on the site's own host survives the older one.
        self.assertEqual((sorted(plan), left), ([(keep, entry_label), (named, deployed)], []))
        with db.writer(immediate=True) as conn:
            self.assertEqual(listing_folds.fold_registry_remotes(conn, plan + [(keep, country)])["folded"], 2)
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM mcp_servers ORDER BY id")],
                         sorted([keep, country, sandbox, brand, named] + twins))

    def test_a_listing_at_an_address_another_left_is_folded_when_it_is_the_same_server(self):
        # 2026-12-29: WTN's registry entry moved from workers.dev to its own domain, and within the hour a source
        # still naming the old address was given a second listing. So were 98 of the 367 addresses left since 12-01.
        import json
        tools = json.dumps([{"name": "quote", "description": "Compare bundles"}])
        full = json.dumps([{"name": "quote", "description": "Compare bundles"}, {"name": "order"}])

        def pair(name, old, new, *, there=None, entry=None, **columns):
            """The registry's listing, approved at `old` (under the entry's name of the time) and standing at `new`,
            and another source's listing at `old`."""
            keep = self.legacy("mcp", _row("mcp", name, endpoint=new, source="mcp-registry"), **columns)
            with db.writer() as conn:
                conn.execute("INSERT INTO intake_candidates(kind,address,source,source_id,row_json,sources_json,state,"
                             "listing_id,first_seen,last_seen) VALUES('mcp',?,'mcp-registry',?,'{}','[]','approved',?,1,1)",
                             (old, entry or "identity-" + name, keep))
            copy = _row("mcp", name + "-copy", endpoint=old, source="census")
            return keep, self.legacy("mcp", copy, **{**columns, **(there or {})})

        domain = pair("domain", "https://wtn.acct.workers.dev/mcp", "https://wtn.example/mcp", tools_json=tools)
        gated = pair("gated", "https://old-gated.example/mcp", "https://gated.example/api/mcp")   # neither shows its tools
        renamed = pair("renamed", "https://os.brew.example/mcp", "https://brew.example/mcp", entry="os.brew/go", tools_json=tools)
        pair("lite", "https://lite.example/mcp", "https://lite.example/mcp/lite", tools_json=tools, there={"tools_json": full})
        pair("plugin", "https://plugin.example/mcp", "https://plugin.example/mcp/plugin")
        pair("paid", "https://paid.example/mcp", "https://pay.example/mcp", tools_json=tools, there={"x402_supported": 1})
        pair("claimed", "https://claimed.example/mcp", "https://claim.example/mcp", tools_json=tools,
             there={"owner_verified": 1})
        pair("broken", "https://broken.example/mcp", "https://broke.example/mcp", tools_json=tools, health="down",
             there={"health": "ok"})
        pair("declared", "https://declared.example/mcp", "https://declare.example/mcp", tools_json=tools)
        with db.writer() as conn:
            db.set_mcp_registry_remotes(conn, "identity-declared", ["https://declare.example/mcp", "https://declared.example/mcp"])
        with closing(db.connect(read_only=True)) as conn:
            plan = listing_folds.left_address_plan(conn)
        self.assertEqual(plan, [domain, gated, renamed])
        with db.writer(immediate=True) as conn:
            self.assertEqual(listing_folds.fold_left_addresses(conn, plan)["folded"], 3)
        # The old address vouches for the listing from now on, whoever names it.
        keep, listed = domain[0], len(self.query("SELECT id FROM mcp_servers"))
        for source in ("census", "registry-c"):
            again = _row("mcp", "domain-copy", endpoint="https://wtn.acct.workers.dev/mcp/", source=source)
            self.assertEqual(self.upsert("mcp", again), (False, keep))
        self.assertEqual(self.row("mcp", keep)[0]["endpoint_url"], "https://wtn.example/mcp")
        self.assertEqual(self.source_names("mcp", keep), {"mcp-registry", "census", "registry-c"})
        # Its own source may take it back there.
        back = _row("mcp", "domain", endpoint="https://wtn.acct.workers.dev/mcp", source="mcp-registry")
        self.assertEqual(self.upsert("mcp", back), (False, keep))
        self.assertEqual(self.row("mcp", keep)[0]["endpoint_url"], "https://wtn.acct.workers.dev/mcp")
        self.assertEqual(len(self.query("SELECT id FROM mcp_servers")), listed)

    def test_a_page_keeps_its_address_when_the_source_renames_and_moves_the_listing(self):
        for kind, table in db.INTAKE_TABLES.items():
            with self.subTest(kind=kind):
                row = _row(kind, kind + "-at-old-host", endpoint=f"https://old-{kind}.example/rpc")
                lid = self.seed(kind, row)
                self.upsert(kind, {**row, "slug": kind + "-at-new-host", "name": "New name",
                                   db.INTAKE_ADDRESS[kind]: f"https://new-{kind}.example/rpc"})
                now = self.query(f"SELECT slug, name, {db.INTAKE_ADDRESS[kind]} AS at FROM {table} WHERE id=?", (lid,))[0]
                self.assertEqual(dict(now), {"slug": kind + "-at-old-host", "name": "New name",
                                             "at": f"https://new-{kind}.example/rpc"})

    def test_claimed_listings_are_never_folded_and_only_gain_a_source(self):
        copy = self.legacy("a2a", _row("a2a", "claimed-copy", endpoint="https://claimed.example/a2a/",
                                       source="registry-b"))
        claimed = self.legacy("a2a", _row("a2a", "claimed", endpoint="https://claimed.example/a2a",
                                          source="registry-a"), owner_verified=1)
        first = self.legacy("a2a", _row("a2a", "both-a", endpoint="https://both.example/a2a"), owner_verified=1)
        second = self.legacy("a2a", _row("a2a", "both-b", endpoint="https://both.example/a2a/"),
                             owner_edited='["description"]')
        third = self.legacy("a2a", _row("a2a", "both-c", endpoint="https://both.example/a2a", source="registry-c"))
        before = {lid: self.row("a2a", lid) for lid in (claimed, first, second)}
        out = self.fold("a2a")
        self.assertEqual(out["folded"], 2)
        self.assertEqual(out["left_alone"], [["both-a", "both-b"]])
        self.assertEqual({lid: self.row("a2a", lid) for lid in before}, before)
        self.assertEqual(self.row("a2a", copy) + self.row("a2a", third), [])
        self.assertEqual(self.source_names("a2a", claimed), {"registry-a", "registry-b"})
        self.assertEqual(self.source_names("a2a", first), {"fixture", "registry-c"})

    def test_reviewed_listing_survives_over_an_older_copy(self):
        older = self.legacy("mcp", _row("mcp", "older", endpoint="https://reviewed.example/mcp/"))
        reviewed = self.legacy("mcp", _row("mcp", "reviewed", endpoint="https://reviewed.example/mcp",
                                           source="registry-b"))
        with db.writer() as conn:
            conn.execute("INSERT INTO agent_reviews (kind,listing_id,endpoint,mode,action,created_at) "
                         "VALUES('mcp',?,?,'offline','keep',1)", (reviewed, "https://reviewed.example/mcp"))
        self.fold("mcp")
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM mcp_servers")], [reviewed])
        self.assertEqual(self.row("mcp", older), [])

    def test_wellknown_copy_comes_back_to_the_survivor_after_the_fold(self):
        from directory import wellknown_binding
        for kind in ("a2a", "mcp"):
            with self.subTest(kind=kind):
                keep = self.legacy(kind, _row(kind, kind + "-wk-keep", endpoint=f"https://wk-{kind}.example/x",
                                              source="registry-a"))
                copy = _row(kind, kind + "-wk-copy", endpoint=f"https://wk-{kind}.example/x/", source="wellknown")
                self.legacy(kind, copy)
                before = self.row(kind, keep)
                self.fold(kind)
                with db.writer() as conn:
                    self.assertEqual(wellknown_binding.upsert_listing(conn, kind, deepcopy(copy)), (False, keep))
                self.assertEqual(self.source_names(kind, keep), {"registry-a", "wellknown"})
                self.assertEqual({k: v for k, v in self.row(kind, keep)[0].items() if k != "last_seen"},
                                 {k: v for k, v in before[0].items() if k != "last_seen"})

    def test_a2a_slash_variant_does_not_flip_a_healthy_address(self):
        lid = self.seed("a2a", _row("a2a", "healthy", endpoint="https://healthy.example/a2a"), health="ok")
        self.assertEqual(self.upsert("a2a", _row("a2a", "healthy-2", endpoint="https://healthy.example/a2a/")),
                         (False, lid))
        self.assertEqual(self.row("a2a", lid)[0]["endpoint_url"], "https://healthy.example/a2a")

    def test_command_dry_run_changes_nothing_and_apply_folds_in_batches(self):
        import io
        import json
        from contextlib import redirect_stdout
        from unittest.mock import patch
        for n in range(3):
            self.legacy("mcp", _row("mcp", "cli-%d" % n, endpoint="https://cli-%d.example/mcp" % n))
            self.legacy("mcp", _row("mcp", "cli-%d-copy" % n, endpoint="https://cli-%d.example/mcp/" % n,
                                    source="registry-b"))

        def run(*args):
            buf = io.StringIO()
            with redirect_stdout(buf), patch.object(listing_folds, "BATCH", 2):
                self.assertEqual(listing_folds.main(["--kind", "mcp", *args]), 0)
            return json.loads(buf.getvalue())
        dry = run()
        self.assertEqual((dry["groups"], dry["folded"], dry["left_alone"], dry["dry_run"]), (3, 3, [], True))
        self.assertEqual(len(self.query("SELECT id FROM mcp_servers")), 6)
        self.assertEqual(run("--apply")["folded"], 3)
        self.assertEqual(sorted(r["slug"] for r in self.query("SELECT slug FROM mcp_servers")),
                         ["cli-0", "cli-1", "cli-2"])

    def test_duplicate_retired_before_folds_becomes_a_fold(self):
        keep = self.seed("a2a", _row("a2a", "kept", endpoint="https://kept.example/a2a", source="registry-a"))
        dup = _row("a2a", "dup", endpoint="https://dup.example/", source="registry-b")
        self.seed("a2a", dup)
        with db.writer() as conn:
            db.retire_listing(conn, "a2a", "dup", "Duplicate of kept: the A2A address this agent answers on is "
                              "already listed there.", "admin:test", reason_code="duplicate")
        out = self.fold("a2a", retired=True)
        self.assertEqual((out["retired_duplicates"], out["folded"]), (1, 1))
        self.assertEqual(self.source_names("a2a", keep), {"registry-a", "registry-b"})
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual(db.resolve_folded_slug(conn, "a2a", "dup"), "kept")
        self.assertEqual(self.upsert("a2a", dup), (False, keep))
        self.assertEqual(len(self.query("SELECT id FROM a2a_agents")), 1)
        self.assertEqual(self.fold("a2a", retired=True)["folded"], 0)

    def test_crawl_batch_sends_a_retired_copy_to_its_survivor(self):
        from directory import ingestion
        keep = self.seed("a2a", _row("a2a", "kept-b", endpoint="https://kept-b.example/a2a", source="registry-a"))
        dup = _row("a2a", "dup-b", endpoint="https://dup-b.example/", source="registry-b")
        self.seed("a2a", dup)
        with db.writer() as conn:
            db.retire_listing(conn, "a2a", "dup-b", "Duplicate of kept-b: the A2A address this agent answers on "
                              "is already listed there.", "admin:test", reason_code="duplicate")
        self.fold("a2a", retired=True)
        with db.writer() as conn:
            out = ingestion.ingest_batch(conn, "a2a", "registry-b", [deepcopy(dup)], db.upsert_a2a_agent)
        self.assertEqual((out["updated"], out["rejected"]), (1, 0))
        self.assertEqual([r["id"] for r in self.query("SELECT id FROM a2a_agents")], [keep])
