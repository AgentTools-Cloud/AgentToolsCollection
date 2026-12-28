"""reverify's x402 mirror joins the listing of a seller already listed on the
same origin with the same payTo instead of minting a "<slug>-x402" twin
(2026-11-27).

Directories such as CDP Bazaar list a site's root; reverify then finds the paid
path and used to create a second row for it. fold_review merged 4,033 of these
on 11-03 and 956 more on 11-27; this stops new ones being created.
"""
import json
import os
import sys
import unittest
from contextlib import closing

sys.path.insert(0, os.path.dirname(__file__))

from directory import db, reverify_x402  # noqa: E402
from test_resources_search_and_payto_limit import _TempDB  # noqa: E402

PAYTO = "0x" + "ab" * 20
OTHER = "0x" + "cd" * 20


def _pay(addr):
    return {"network": "eip155:8453", "pay_to": addr, "max_amount_usdc": 0.01}


def _root(c, host="seller.example", addr=PAYTO):
    db.upsert_service(c, {
        "slug": host.replace(".", "-") + "-bazaar", "name": "Seller",
        "url": "https://%s" % host, "source": "cdp-bazaar",
        "source_id": "bazaar:" + host, "payment": _pay(addr) if addr else None,
    })


def _mirror(c, url, addr=PAYTO, slug="seller-example-bazaar", through=None):
    """The daily pass's copy of a paid address; `through`: the x402 listing it was reading when it found it."""
    t = {"slug": slug, "name": "Seller", "endpoint": "https://seller.example",
         "delivery": "x402", "source": "x402", "source_id": slug}
    verdict = {"status": "verified", "verified_url": url, "payment": _pay(addr)}
    guard = None
    if through is not None:
        row = c.execute("SELECT id, url FROM services WHERE id=?", (through,)).fetchone()
        guard = {"table": "services", "id": row["id"], "endpoint": row["url"]}
    return reverify_x402._mirror_service_in_tx(
        c, reverify_x402._build_service(t, verdict), None, guard)


def _only(c):
    return c.execute("SELECT id FROM services ORDER BY id").fetchone()[0]


def _count(c):
    return c.execute("SELECT count(*) FROM services").fetchone()[0]


class SameOriginMirror(_TempDB):
    def test_paid_path_joins_existing_seller(self):
        with db.writer() as c:
            _root(c)
            res = _mirror(c, "https://seller.example/api/run")
            self.assertTrue(res.get("same_origin"), res)
            self.assertEqual(res["slug"], "seller-example-bazaar")
            self.assertEqual(_count(c), 1)
            row = c.execute("SELECT url, x402_ok FROM services").fetchone()
            self.assertEqual(row["url"].rstrip("/"), "https://seller.example")
            self.assertEqual(row["x402_ok"], 1)
        # A second night finds the source identity on that row and still
        # leaves the seller listing's URL alone.
        with db.writer() as c:
            _mirror(c, "https://seller.example/api/run")
            self.assertEqual(_count(c), 1)
            self.assertEqual(c.execute("SELECT url FROM services").fetchone()[0].rstrip("/"),
                             "https://seller.example")

    def test_other_payto_still_gets_its_own_row(self):
        with db.writer() as c:
            _root(c)
            res = _mirror(c, "https://seller.example/api/run", addr=OTHER)
            self.assertTrue(res.get("created"), res)
            self.assertEqual(_count(c), 2)

    def test_origin_without_payto_is_not_joined(self):
        with db.writer() as c:
            _root(c, addr=None)
            res = _mirror(c, "https://seller.example/api/run")
            self.assertTrue(res.get("created"), res)
            self.assertEqual(_count(c), 2)

    def test_other_origin_is_not_joined(self):
        with db.writer() as c:
            _root(c, host="other.example")
            res = _mirror(c, "https://seller.example/api/run")
            self.assertTrue(res.get("created"), res)
        with closing(db.connect(read_only=True)) as c:
            self.assertEqual(_count(c), 2)


    def test_http_and_https_of_a_host_are_one_site(self):
        # 2026-12-28: http://mcp.shapers.si was listed beside https://mcp.shapers.si, at another price.
        with db.writer() as c:
            _root(c)
            res = _mirror(c, "http://seller.example/api/run")
            self.assertEqual((res.get("same_origin"), res["slug"], _count(c)), (True, "seller-example-bazaar", 1))
            # Where both are listed already, an address joins the listing of its own scheme.
            c.execute("INSERT INTO services (slug, name, url, source, source_id, payment, created_at, updated_at) "
                      "SELECT 'plain', name, 'http://seller.example/', 'test', 'plain', payment, 1, 1 FROM services")
            for scheme, slug in (("http", "plain"), ("https", "seller-example-bazaar")):
                self.assertEqual(db.find_same_origin_service(c, scheme + "://seller.example/other", PAYTO)["slug"], slug)
                self.assertEqual(_mirror(c, scheme + "://seller.example/other", slug="again-" + scheme)["slug"], slug)
            self.assertEqual(_count(c), 2)


class FoundThroughAListing(_TempDB):
    """2026-12-20: a listing registered at a free address of its site is verified through a paid one. The paid
    address is that listing's. It was told only by the payTo stored with the listing, and most sources name
    none: the paid address was then proposed as a second listing of the site."""

    def test_a_listing_that_names_no_payto_takes_the_paid_address_found_through_it(self):
        with db.writer() as c:
            _root(c, addr=None)
            root = _only(c)
            res = _mirror(c, "https://seller.example/api/run", through=root)
            self.assertTrue(res.get("same_origin"), res)
            self.assertEqual((res["listing_id"], _count(c)), (root, 1))
            row = c.execute("SELECT url, x402_ok, payment, official_fields FROM services").fetchone()
            self.assertEqual(row["url"].rstrip("/"), "https://seller.example")
            self.assertEqual(row["x402_ok"], 1)
            # It keeps the payTo its site asks for, as the seller's own statement: no source's copy replaces it.
            self.assertEqual(json.loads(row["payment"])["pay_to"], PAYTO)
            self.assertIn("payment", json.loads(row["official_fields"]))
        # The next passes, whichever paid address they verify it through, add no listing either.
        with db.writer() as c:
            for url in ("https://seller.example/api/run", "https://seller.example/api/other"):
                res = _mirror(c, url, through=root)
                self.assertFalse(res.get("created"), res)
            self.assertEqual(_count(c), 1)
            self.assertEqual(c.execute("SELECT url FROM services").fetchone()[0].rstrip("/"), "https://seller.example")
        # And the seller is told by the payTo it keeps now: the copy of another listing on the site joins it.
        with db.writer() as c:
            res = _mirror(c, "https://seller.example/api/third", slug="seller-example-elsewhere")
            self.assertEqual((res.get("same_origin"), res.get("listing_id"), _count(c)), (True, root, 1))

    def test_a_listing_that_names_another_payto_is_left_as_before(self):
        with db.writer() as c:
            _root(c, addr=OTHER)
            root = _only(c)
            res = _mirror(c, "https://seller.example/api/run", through=root)
            self.assertTrue(res.get("created"), res)
            self.assertEqual(_count(c), 2)
            self.assertEqual(json.loads(c.execute("SELECT payment FROM services WHERE id=?", (root,)).fetchone()[0])["pay_to"], OTHER)

    def test_only_the_listing_it_was_found_through_takes_it(self):
        with db.writer() as c:
            _root(c, addr=None)
            db.upsert_service(c, {"slug": "seller-docs", "name": "Docs", "url": "https://seller.example/docs",
                                  "source": "402index", "source_id": "docs"})
            root, docs = [r[0] for r in c.execute("SELECT id FROM services ORDER BY id")]
            # Two listings at two paths of a host nobody reviewed may be two tenants: nothing is joined there,
            # as for a payTo match (the descriptor read may be the other tenant's).
            res = _mirror(c, "https://seller.example/api/run", slug="seller-docs", through=docs)
            self.assertTrue(res.get("created"), res)
            c.execute("DELETE FROM services WHERE id=?", (res["listing_id"],))
            c.execute("DELETE FROM listing_sources WHERE listing_id=?", (res["listing_id"],))
            # On a host reviewed as one operator's, the listing it was found through takes it, not the other.
            c.execute("INSERT INTO shared_hosts(host,path_count,listing_count,verdict,updated_at) "
                      "VALUES('seller.example',2,2,'single_operator',1)")
            res = _mirror(c, "https://seller.example/api/run", slug="seller-docs", through=docs)
            self.assertEqual((res.get("same_origin"), res.get("listing_id"), _count(c)), (True, docs, 2))
            self.assertIsNone(c.execute("SELECT payment FROM services WHERE id=?", (root,)).fetchone()[0])
            self.assertEqual(json.loads(c.execute("SELECT payment FROM services WHERE id=?", (docs,)).fetchone()[0])["pay_to"], PAYTO)

    def test_an_owners_listing_takes_only_what_it_declares(self):
        with db.writer() as c:
            _root(c, addr=None)
            root = _only(c)
            c.execute("UPDATE services SET owner_verified=1 WHERE id=?", (root,))
            res = _mirror(c, "https://seller.example/api/run", through=root)
            self.assertTrue(res.get("created"), res)
            self.assertIsNone(c.execute("SELECT payment FROM services WHERE id=?", (root,)).fetchone()[0])

    def test_a_copy_of_another_listing_is_not_found_through_it(self):
        # The copy of an MCP server on the site (its guard names another table) and a copy with no guard:
        # the listing that names no payTo is not taken for the seller.
        with db.writer() as c:
            _root(c, addr=None)
            service = reverify_x402._build_service(
                {"slug": "seller-mcp", "name": "Seller MCP", "endpoint": "https://seller.example/mcp",
                 "delivery": "mcp", "source": "official-registry", "source_id": "seller"},
                {"status": "verified", "verified_url": "https://seller.example/api/run", "payment": _pay(PAYTO)})
            self.assertIsNone(reverify_x402._same_origin_seller(c, service, None))
            self.assertIsNotNone(reverify_x402._same_origin_seller(c, service, _only(c)))
            # The MCP server's row has the number the listing has in its own table: it is not that listing.
            c.execute("INSERT INTO mcp_servers(id, slug, name, endpoint_url, source, source_id, created_at, updated_at) "
                      "VALUES(?, 'seller-mcp', 'Seller MCP', 'https://seller.example/mcp', 'official-registry', "
                      "'seller', 1, 1)", (_only(c),))
            res = reverify_x402._mirror_service_in_tx(c, service, None, {
                "table": "mcp_servers", "id": _only(c), "endpoint": "https://seller.example/mcp"})
            self.assertTrue(res.get("created"), res)
            self.assertIsNone(c.execute("SELECT payment FROM services WHERE id=?", (_only(c),)).fetchone()[0])


if __name__ == "__main__":
    unittest.main()
