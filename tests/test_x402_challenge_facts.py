"""What a 402 challenge states about itself -- its x402 version and the resource
description -- is recorded by the daily health probe and read by the readiness
score. Offline: mocked HTTP, temporary database."""
import base64
import json
import os
import sys
import unittest
from contextlib import closing
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from directory import crawlers, db, jobs, listing_readiness as L  # noqa: E402
from test_listing_readiness import NOW, by_key, x402_row  # noqa: E402
from test_resources_search_and_payto_limit import _TempDB  # noqa: E402

URL = "https://pay.example.test/api/read"
ACCEPT = {"scheme": "exact", "network": "eip155:8453", "amount": "2000",
          "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
          "payTo": "0x" + "ab" * 20, "maxTimeoutSeconds": 300}
V2 = {"x402Version": 2, "error": "Payment required",
      "resource": {"url": URL, "description": "Read one page as Markdown"},
      "accepts": [ACCEPT]}
V1 = {"x402Version": 1,
      "accepts": [{"scheme": "exact", "network": "base", "maxAmountRequired": "2000",
                   "resource": URL, "description": "Weather by city",
                   "payTo": "0x" + "ab" * 20, "asset": ACCEPT["asset"]}]}


def answer(status=402, header=None, body=None, method="GET"):
    headers = {}
    if header is not None:
        headers["PAYMENT-REQUIRED"] = base64.b64encode(json.dumps(header).encode()).decode()
    content = json.dumps(body).encode() if body is not None else b""
    return httpx.Response(status, headers=headers, content=content,
                          request=httpx.Request(method, URL))


class ChallengeFacts(unittest.TestCase):
    def test_v2_header_and_body(self):
        self.assertEqual(crawlers.challenge_facts(answer(header=V2, body=V2)),
                         {"x402_version": 2, "description": "Read one page as Markdown"})

    def test_v2_header_alone_as_in_a_head_answer(self):
        self.assertEqual(crawlers.challenge_facts(answer(header=V2, method="HEAD")),
                         {"x402_version": 2, "description": "Read one page as Markdown"})

    def test_v1_body_describes_the_resource_in_accepts(self):
        self.assertEqual(crawlers.challenge_facts(answer(body=V1)),
                         {"x402_version": 1, "description": "Weather by city"})

    def test_the_service_is_named_in_the_resource(self):
        named = dict(V2, resource=dict(V2["resource"], serviceName="  Page \n Reader "))
        self.assertEqual(crawlers.challenge_facts(answer(header=named))["service_name"], "Page Reader")

    def test_nothing_stated_gives_nothing(self):
        self.assertEqual(crawlers.challenge_facts(answer(body={"error": "pay first"})), {})
        broken = httpx.Response(402, headers={"PAYMENT-REQUIRED": "not base64!"},
                                content=b"<html>pay</html>", request=httpx.Request("GET", URL))
        self.assertEqual(crawlers.challenge_facts(broken), {})


class HealthProbe(unittest.TestCase):
    def setUp(self):
        crawlers._WK_CACHE.clear()

    def probe(self, reply, **kw):
        transport = httpx.MockTransport(lambda request: reply)
        with patch.object(crawlers.public_http, "client",
                          side_effect=lambda **k: httpx.Client(transport=transport, **k)):
            return crawlers.probe_health(URL, **kw)

    def test_a_402_verdict_carries_what_the_challenge_states(self):
        res = self.probe(answer(header=V2, body=V2), method_hint="GET", inspect_payment=False)
        self.assertEqual((res["status"], res["http_status"], res["x402"]), ("ok", 402, True))
        self.assertEqual((res["x402_version"], res["description"]),
                         (2, "Read one page as Markdown"))
        res = self.probe(answer(header=V2), inspect_payment=False)   # HEAD-first path
        self.assertEqual((res["http_status"], res["x402_version"]), (402, 2))

    def test_other_answers_carry_nothing(self):
        res = self.probe(httpx.Response(200, json={"ok": True}), method_hint="GET",
                         inspect_payment=False)
        self.assertEqual(res["status"], "ok")
        self.assertNotIn("x402_version", res)
        self.assertNotIn("description", res)


class HealthJob(_TempDB):
    def run_health(self, result):
        with patch.object(jobs.crawlers, "probe_health", return_value=result), \
                patch.object(jobs, "cmd_ownership_recheck"), patch.object(jobs, "cmd_rescore"), \
                patch.object(jobs, "_maintain_down_since"):
            self.assertEqual(jobs.cmd_health(only_unknown=True), 0)
        return self.q("SELECT health, x402_ok, x402_version, challenge_description "
                      "FROM services WHERE slug='pay'")[0]

    def test_the_health_job_keeps_what_was_stated_last(self):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "pay", "name": "Pay", "url": URL,
                                  "source": "test", "source_id": "pay", "health": "unknown"})
        ok = {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True}
        row = self.run_health(dict(ok, x402_version=2, description="Read one page as Markdown"))
        self.assertEqual((row["x402_ok"], row["x402_version"], row["challenge_description"]),
                         (1, 2, "Read one page as Markdown"))
        with db.writer() as c:
            c.execute("UPDATE services SET health='unknown' WHERE slug='pay'")
        row = self.run_health(ok)   # this time the challenge stated nothing
        self.assertEqual((row["x402_version"], row["challenge_description"]),
                         (2, "Read one page as Markdown"))


class Description(_TempDB):
    """A listing that says nothing of what it sells is described by its own 402."""

    def crawl(self, description):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "pay", "name": "Pay", "url": URL, "description": description,
                                  "source": "test", "source_id": "pay"})
        return self.description()

    def description(self):
        return self.q("SELECT description FROM services WHERE slug='pay'")[0]["description"]

    def health(self, text):
        with db.writer() as c:
            c.execute("UPDATE services SET health='unknown' WHERE slug='pay'")
        result = {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True, "x402_version": 2,
                  "description": text}
        with patch.object(jobs.crawlers, "probe_health", return_value=result), \
                patch.object(jobs, "cmd_ownership_recheck"), patch.object(jobs, "cmd_rescore"), \
                patch.object(jobs, "_maintain_down_since"):
            jobs.cmd_health(only_unknown=True)
        return self.description()

    def test_a_directory_that_knows_none_is_filled_in_and_does_not_take_it_back(self):
        for nothing in (None, "Paid API listed on verantis", "Data & utilities",
                        "x402 provider pay.example.test (discovery lead: x402lint)"):
            with self.subTest(nothing=nothing):
                with db.writer() as c:
                    c.execute("DELETE FROM services")
                self.crawl(nothing)
                self.assertEqual(self.health("Read one page as Markdown"), "Read one page as Markdown")
                self.assertEqual(self.crawl(nothing), "Read one page as Markdown")
                self.assertEqual(self.health("Read one page as &lt;Markdown&gt;"), "Read one page as <Markdown>")

    def test_a_source_that_lost_its_words_does_not_take_them_back(self):
        self.crawl("Reads pages for agents.")
        for nothing in (None, "", "Paid API listed on verantis", "Crypto & on-chain"):
            self.assertEqual(self.crawl(nothing), "Reads pages for agents.")
        self.assertEqual(self.crawl("Reads pages and PDF files."), "Reads pages and PDF files.")

    def test_a_real_description_stays(self):
        self.crawl("Reads pages for agents.")
        self.assertEqual(self.health("Read one page as Markdown"), "Reads pages for agents.")
        with db.writer() as c:
            c.execute("UPDATE services SET description='', owner_edited='[\"description\"]'")
        self.assertEqual(self.health("Read one page as Markdown"), "")

    def test_a_402_that_describes_the_payment_only_is_no_description(self):
        self.crawl("Data & utilities")
        for text in ("Payment of 0.005000 USDC on Base to 0x" + "ab" * 20, "Paid resource", "GET /v1/agent-repos",
                     "Route"):
            self.assertEqual(self.health(text), "Data & utilities")


class Name(_TempDB):
    """A listing that has only its host for a name is named as its own 402 names the service."""

    def listing(self, host, name=None, **columns):
        with db.writer() as c:
            _, sid = db.upsert_service(c, {"slug": host, "name": name or host, "url": "https://%s/api/read" % host,
                                           "source": "test", "source_id": host, "health": "unknown"})
            for column, value in columns.items():
                c.execute("UPDATE services SET %s=? WHERE id=?" % column, (value, sid))
        return sid

    def health(self, stated):
        """One pass in which each host's 402 names the service as given."""
        def probe(url, *args, **kwargs):
            out = {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True, "x402_version": 2}
            name = stated.get(url.split("/")[2])
            return dict(out, service_name=name) if name else out

        with db.writer() as c:
            c.execute("UPDATE services SET health='unknown'")
        with patch.object(jobs.crawlers, "probe_health", side_effect=probe), \
                patch.object(jobs, "cmd_address_check"), patch.object(jobs, "cmd_ownership_recheck"), \
                patch.object(jobs, "cmd_rescore"), patch.object(jobs, "_maintain_down_since"):
            jobs.cmd_health(only_unknown=True)
        return {r["slug"]: r["name"] for r in self.q("SELECT slug, name FROM services")}

    def test_it_is_named_once_and_a_directory_does_not_take_it_back(self):
        self.listing("api.tides.test")
        self.listing("www.reader.test", name="https://reader.test")
        self.listing("named.test", name="Named by its source")
        self.listing("owned.test", owner_edited='["name"]')
        stated = {"api.tides.test": "Tides &amp; Currents", "www.reader.test": "PageReader", "named.test": "Other",
                  "owned.test": "Somebody Else"}
        want = {"api.tides.test": "Tides & Currents", "www.reader.test": "PageReader",
                "named.test": "Named by its source", "owned.test": "owned.test"}
        self.assertEqual(self.health(stated), want)
        for host in ("api.tides.test", "named.test"):   # a source crawled again that knows the host only
            self.listing(host)
        self.assertEqual(self.health({}), want)

    def test_a_name_that_says_no_more_than_the_host_is_not_used(self):
        stated = {"hdx.sheets.workers.test": "hdx", "one.test": "other.host.test", "two.test": "lp_range_optimizer",
                  "three.test": "x402 Protected Content", "four.test": "ab", "a.pay.test": "Pay Services",
                  "b.pay.test": "Pay Services", "c.shop.test": "Pay Services", "maths.test": "Factorial",
                  "tax-calc.test": "US Tax Calculators"}
        for host in stated:
            self.listing(host, **({"resource_count": 5} if host in ("maths.test", "tax-calc.test") else {}))
        self.assertEqual({host: name for host, name in self.health(stated).items() if host != name},
                         {"c.shop.test": "Pay Services", "tax-calc.test": "US Tax Calculators"})


class Chains(_TempDB):
    """A listing is on the chain its own payment terms are on, and its page names each chain once."""

    def test_the_health_job_puts_it_on_the_chain_of_its_terms(self):
        solana = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
        cases = {"trial.test": (["base-sepolia"], {"network": "base"}, ["base"]),
                 "silent.test": ([], {"network": "eip155:8453"}, ["base"]),
                 "both.test": (["eip155:8453"], {"networks": ["eip155:8453", solana]}, ["eip155:8453", "solana"]),
                 "same.test": (["eip155:8453", "polygon"], {"network": "base"}, ["eip155:8453", "polygon"]),
                 "testing.test": (["base"], {"network": "eip155:84532"}, ["base"])}
        with db.writer() as c:
            for host, (chains, payment, _) in cases.items():
                db.upsert_service(c, {"slug": host, "name": host, "url": "https://%s/api" % host, "source": "test",
                                      "source_id": host, "chains": chains, "payment": payment, "health": "unknown"})
        reply = {"status": "ok", "latency_ms": 1, "http_status": 402, "x402": True}
        with patch.object(jobs.crawlers, "probe_health", return_value=reply), \
                patch.object(jobs, "cmd_address_check"), patch.object(jobs, "cmd_ownership_recheck"), \
                patch.object(jobs, "cmd_rescore"), patch.object(jobs, "_maintain_down_since"):
            jobs.cmd_health(only_unknown=True)
        self.assertEqual({r["slug"]: json.loads(r["chains"]) for r in self.q("SELECT slug, chains FROM services")},
                         {host: want for host, (_, _, want) in cases.items()})

    def test_pages_name_each_chain_once(self):
        from directory import routes
        given = ["base", "eip155:8453", "solana", "solana:5eykt4usfv8p8njdtrepy1vzqkqzkvdp", "eip155:480", "aws:base"]
        with db.writer() as c:
            db.upsert_service(c, {"slug": "pay", "name": "Pay", "url": URL, "source": "test", "source_id": "pay",
                                  "chains": given})
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app)
        self.assertIn(">Base, Solana, World Chain, aws:base<", client.get("/services/pay").text)
        card = client.get("/_partials/services").text
        self.assertEqual([card.count(">%s<" % name) for name in ("Base", "Solana", "World Chain", "eip155:8453")],
                         [1, 1, 1, 0])


class Approval(_TempDB):
    """A listing starts with what its approval saw. 2026-12-22: only the verdict of the probe made
    at approval was kept, so the page of a listing that had just passed verification said "we have
    not seen a 402 challenge" and "no descriptor on record" and graded it F until the daily passes."""

    def approve(self, probe, descriptor=True):
        with db.writer() as c:
            sub_id = db.create_submission(c, {"url": URL, "name": "Reader",
                                              "contact": "op@pay.example.test"})
        found = {"well_known_url": "https://pay.example.test/.well-known/x402",
                 "descriptor_observed": descriptor, "resource_count": 1,
                 "resource_samples": [{"url": URL, "kind": "x402-resource", "method": "GET"}]}
        payment = {"scheme": "exact", "network": "eip155:8453", "asset": ACCEPT["asset"],
                   "amount_raw": "2000", "max_amount_usdc": 0.002, "currency": "USDC",
                   "pay_to": ACCEPT["payTo"]}
        with patch.object(jobs.crawlers, "fetch_wellknown_resources", return_value=found), \
                patch.object(jobs.crawlers, "probe_health", return_value=probe), \
                patch.object(jobs, "_address_answer", return_value=None), \
                patch.object(jobs.mailer, "send_approval_email", return_value=True):
            listed = jobs._approve(sub_id, verdict={"status": "verified", "verified_url": URL,
                                                    "payment": payment})
        self.assertTrue(listed["created"])
        row = self.q("SELECT * FROM services")[0]
        with closing(db.connect(read_only=True)) as c:
            return row, L.for_x402_row(c, dict(row))

    def test_a_new_listing_is_graded_on_the_probe_made_at_its_approval(self):
        row, report = self.approve({"status": "ok", "latency_ms": 120, "http_status": 402,
                                    "x402": True, "x402_version": 2,
                                    "description": "Read one page as Markdown"})
        self.assertEqual((row["health"], row["http_status"], row["x402_ok"], row["x402_version"],
                          row["latency_ms"]), ("ok", 402, 1, 2, 120))
        self.assertEqual(self.q("SELECT status, http_status, x402 FROM health_history"),
                         [{"status": "ok", "http_status": 402, "x402": 1}])
        k = by_key(report)
        self.assertEqual((k["live"]["state"], k["protocol_version"]["points"],
                          k["uptime"]["points"]), ("live", 10, 15))
        # the descriptor read for the resource list is on record; nobody has claimed the listing
        self.assertEqual(k["identity"]["points"], 5)
        self.assertEqual((row["readiness_score"], row["readiness_grade"]),
                         (report["score"], report["grade"]))
        self.assertIn(row["readiness_grade"], ("A", "B"))
        # the quality score reads that readiness: it is stored after it, not a day later
        self.assertEqual(row["quality_score"], db._score_x402(row))
        self.assertGreater(db._x402_ready(row), 0.8)

    def test_a_probe_that_gets_no_402_leaves_what_the_verification_saw(self):
        row, report = self.approve({"status": "ok", "latency_ms": 80, "http_status": 200,
                                    "x402": False}, descriptor=False)
        self.assertEqual((row["x402_ok"], row["descriptor_checked_at"]), (1, None))
        k = by_key(report)
        self.assertEqual((k["live"]["state"], k["identity"]["points"]), ("seen_before", 0))


class Readiness(unittest.TestCase):
    def row(self, **extra):
        samples = [{"url": URL, "method": "GET", "accepts": [ACCEPT]}] + [
            {"url": f"https://pay.example.test/r{i}", "kind": "x402-resource", "description": "d"}
            for i in range(2)]
        return x402_row(url=URL, resource_samples=json.dumps(samples), resource_count=225, **extra)

    def test_version_comes_from_our_own_probe_when_no_sample_records_one(self):
        k = by_key(L.assess_x402(self.row(), now=NOW))
        self.assertEqual(k["protocol_version"]["status"], "n/a")
        k = by_key(L.assess_x402(self.row(x402_version=2), now=NOW))
        self.assertEqual((k["protocol_version"]["points"], k["protocol_version"]["detail"]),
                         (10, "Speaks x402 v2."))
        k = by_key(L.assess_x402(self.row(x402_version=1), now=NOW))
        self.assertEqual((k["protocol_version"]["points"], k["protocol_version"]["status"]),
                         (5, "partial"))

    def test_the_listings_own_resource_is_described_by_its_challenge(self):
        k = by_key(L.assess_x402(self.row(), now=NOW))
        self.assertEqual((k["skills"]["points"], k["skills"]["detail"]),
                         (8, "225 paid resources; 1 sampled lack a description."))
        k = by_key(L.assess_x402(self.row(challenge_description="Read one page as Markdown"),
                                 now=NOW))
        self.assertEqual((k["skills"]["points"], k["skills"]["detail"]),
                         (10, "Declares 225 paid resource(s)."))

    def test_a_challenge_description_does_not_cover_other_resources(self):
        samples = json.dumps([{"url": "https://pay.example.test/other", "kind": "x402-resource"}] * 3)
        k = by_key(L.assess_x402(x402_row(url=URL, resource_samples=samples, resource_count=3,
                                          challenge_description="Read one page as Markdown"),
                                 now=NOW))
        self.assertEqual(k["skills"]["points"], 8)


if __name__ == "__main__":
    unittest.main()
