"""What an A2A agent asks for a message (offline, 2027-01-02)."""

import base64
import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx

from directory import a2a_payment, db, jobs, reverify_x402

HOST = "https://counthatch.market.example"
CARD_URL, ENDPOINT = HOST + "/.well-known/agent-card.json", HOST + "/a2a/v1"
NOW = 1_798_890_000
PAYEE = "0x0c8cb8b2416f350126f64b2f2b81024c7c45f4e1"
USDC = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"


def accepts(**over):
    return [{"scheme": "exact", "network": "eip155:8453", "amount": "6000000", "asset": USDC, "payTo": PAYEE,
             "maxTimeoutSeconds": 300, "extra": {"name": "USD Coin", "version": "2"}, **over}]


def demand(**over):
    return {"x402Version": 2, "error": "payment required", "resource": {"url": ENDPOINT}, "accepts": accepts(), **over}


def answer(data, status=200, header=None):
    headers = {"PAYMENT-REQUIRED": base64.b64encode(json.dumps(header).encode()).decode()} if header else {}
    return httpx.Response(status, json=data, headers=headers)


def rpc(result):
    return {"jsonrpc": "2.0", "id": 1, "result": result}


def waiting(**message):
    return {"kind": "task", "id": "t", "status": {"state": "input-required", "message": {
        "role": "agent", "parts": [{"kind": "text", "text": "Payment is required."}], **message}}}


FREE = rpc({"kind": "message", "role": "agent", "parts": [{"kind": "text", "text": "No, I answer for free."}]})
OFFLINE = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32603, "message": "this agent has no reachable backend"}}


def card(**over):
    return {"name": "CountHatch", "description": "Paid per call with x402: SendMessage answers 402 with the price.",
            "version": "1", "supportedInterfaces": [{"url": ENDPOINT, "protocolBinding": "JSONRPC",
                                                     "protocolVersion": "1.0"}],
            "capabilities": {"streaming": False},
            "skills": [{"id": "counthatch", "name": "CountHatch", "description": "Demand check.", "tags": ["data"]}], **over}


class TermsTests(unittest.TestCase):
    def usd(self, response):
        payment = a2a_payment.terms(response, ENDPOINT)
        return payment and payment["max_amount_usdc"]

    def test_every_way_an_agent_asks_this_caller_to_pay(self):
        extension = {"x402.payment.status": "payment-required", "x402.payment.required": demand()}
        for name, response in {
            "402 with the header": answer({}, 402, header=demand()),
            "402 with the body": answer(demand(), 402),
            "402 around a JSON-RPC error": answer({"jsonrpc": "2.0", "id": 1, "error": {
                "code": -32000, "message": "Payment Required", "data": {"accepts": accepts()}}}, 402),
            "the x402 extension": answer(rpc(waiting(metadata=extension))),
            "the x402 extension on a 1.0 task": answer(rpc({"task": {"id": "t", "status": {
                "state": "TASK_STATE_INPUT_REQUIRED", "message": {"role": "ROLE_AGENT", "metadata": extension}}}})),
            "a waiting task with the terms in a data part": answer(rpc(waiting(parts=[{"data": demand()}]))),
            "a JSON-RPC error with the terms": answer({"jsonrpc": "2.0", "id": 1, "error": {
                "code": 402, "message": "Payment required", "data": demand()}}),
        }.items():
            with self.subTest(name):
                self.assertEqual(self.usd(response), 6.0)

    def test_what_is_not_a_demand_for_this_message(self):
        for name, response in {
            "a reply that describes a paid address": answer(rpc({"message": {"role": "ROLE_AGENT", "parts": [
                {"text": "POST the address to /api/exposure, $0.05."}, {"data": {"endpoints": {"exposure": {"x402": demand()}}}},
                {"data": demand()}]}})),
            "a finished task that lists prices": answer(rpc({"kind": "task", "id": "t", "status": {"state": "completed"},
                                                             "artifacts": [{"parts": [{"kind": "data", "data": demand()}]}]})),
            "402 without terms": answer({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "data": {"accepts": None}}}, 402),
            "402 naming another host": answer(demand(resource={"url": "https://elsewhere.example/pay"}), 402),
            "testnet money": answer(demand(accepts=accepts(network="eip155:84532")), 402),
            "a price of nothing": answer(demand(accepts=accepts(amount="0")), 402),
            "a page": httpx.Response(200, text="<html>x402</html>"),
        }.items():
            with self.subTest(name):
                self.assertIsNone(self.usd(response))


class AskTests(unittest.TestCase):
    def ask(self, response, flavour="v1", the_card=None):
        client = MagicMock()
        client.post.side_effect = [response]
        return a2a_payment.ask(client, ENDPOINT, flavour, the_card or card()), client.post.call_args

    def test_it_sends_one_message_that_pays_nothing(self):
        uri = "https://github.com/google-a2a/a2a-x402/v0.1"
        extended = card(capabilities={"extensions": [{"uri": uri}, {"uri": "https://example/other"}]})
        for flavour, method, name in (("v1", "SendMessage", "A2A-Extensions"), ("v03", "message/send", "X-A2A-Extensions")):
            with self.subTest(flavour):
                _, call = self.ask(answer(FREE), flavour, extended)
                self.assertEqual(call.args[0], ENDPOINT)
                self.assertEqual(call.kwargs["json"]["method"], method)
                self.assertIn("No work is needed", json.dumps(call.kwargs["json"]))
                self.assertEqual(call.kwargs["headers"][name], uri)
                self.assertFalse([h for h in call.kwargs["headers"] if "payment" in h.lower() or "auth" in h.lower()])

    def test_what_each_answer_means_for_the_next_time(self):
        day = 86400
        for response, paid, next_days in (
                (answer(demand(), 402), True, a2a_payment.PAID_DAYS),
                (answer(FREE), False, a2a_payment.OTHER_DAYS),
                (answer({"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": "skillId required"}}), False, a2a_payment.OTHER_DAYS),
                (httpx.ReadTimeout("slow"), False, a2a_payment.OTHER_DAYS),
                (answer(OFFLINE), False, a2a_payment.BUSY_DAYS),
                (answer({"error": "too_many_requests"}, 429), False, a2a_payment.BUSY_DAYS),
                (httpx.Response(503), False, a2a_payment.BUSY_DAYS)):
            got, _ = self.ask(response)
            with self.subTest(got["answer"]):
                quote = a2a_payment.quote_after(None, got, NOW)
                self.assertEqual(bool(quote), paid)
                self.assertFalse(a2a_payment.due(NOW, got["answer"], quote, NOW + (next_days - 1) * day + 7000))
                self.assertTrue(a2a_payment.due(NOW, got["answer"], quote, NOW + next_days * day - 3600))
        self.assertTrue(a2a_payment.due(None, None, None, NOW))

    def test_an_error_leaves_a_price_standing_for_a_month_and_a_free_answer_does_not(self):
        quote = a2a_payment.quote_after(None, self.ask(answer(demand(), 402))[0], NOW)
        self.assertEqual(json.loads(quote), {"usd": 6.0, "currency": "USDC", "networks": ["eip155:8453"],
                                             "pay_to": PAYEE, "at": NOW})
        offline, free = self.ask(answer(OFFLINE))[0], self.ask(answer(FREE))[0]
        self.assertEqual(a2a_payment.quote_after(quote, offline, NOW + 20 * 86400), quote)
        self.assertIsNone(a2a_payment.quote_after(quote, offline, NOW + 31 * 86400))
        self.assertIsNone(a2a_payment.quote_after(quote, free, NOW + 86400))


class DailyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="a2a-payment-")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "test.db")
        real_connect, real_writer = db.connect, db.writer

        def connect(db_path=None, read_only=False, set_wal=True, *, timeout=30.0):
            return real_connect(self.path, read_only=read_only, set_wal=set_wal, timeout=timeout)

        def writer(db_path=None, immediate=False, *, timeout=None, priority=None):
            return real_writer(self.path, immediate=immediate, timeout=timeout, priority=priority)

        for p in (patch.dict(os.environ, {"AGENT_TOOLS_DB_PATH": self.path,
                                          "PRIVACY_SUPPRESSION_KEY": "offline-fixture-only-not-a-real-secret"}),
                  patch.object(db, "DEFAULT_DB_PATH", self.path), patch.object(db, "connect", side_effect=connect),
                  patch.object(db, "writer", side_effect=writer)):
            p.start()
            self.addCleanup(p.stop)
        db.init_db(self.path)
        self.id = self.add("counthatch", ENDPOINT, CARD_URL)

    def add(self, slug, endpoint, card_url):
        with db.writer() as c:
            return db.upsert_a2a_agent(c, {"slug": slug, "name": slug, "description": "x402", "card_url": card_url,
                                           "endpoint_url": endpoint, "source": "fixture", "source_id": slug})[1]

    def row(self, listing_id=None):
        with closing(db.connect(read_only=True)) as c:
            return dict(c.execute("SELECT * FROM a2a_agents WHERE id=?", (listing_id or self.id,)).fetchone())

    def health(self, response, at=None, the_card=None, state="live"):
        """One daily health pass in which the agent answers a message with `response`; how many it was sent."""
        probe = {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass", "card_url": CARD_URL,
                 "card": the_card or card(), "callable": True, "endpoint": ENDPOINT}
        client = MagicMock()
        post = client.return_value.__enter__.return_value.post
        post.side_effect = lambda *a, **k: response
        with patch.object(jobs.a2a_mod, "probe_a2a_health", return_value=probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", return_value={
                    "state": state, "latency_ms": 5, "http_status": 200, "detail": ""}), \
                patch.object(jobs.public_http, "client", client), \
                patch.object(jobs.time, "time", return_value=at or time.time()):
            jobs.cmd_health_a2a(ids=[self.id])
        return post.call_count

    def daily_x402_pass(self):
        with patch.object(reverify_x402.crawlers, "verify_x402",
                          return_value={"status": "uncertain", "evidence": [], "payment": None}):
            reverify_x402.reverify(targets=("a2a",), workers=1)

    def found(self):
        with closing(db.connect(read_only=True)) as c:
            return [a["slug"] for a in db.search_a2a(c, x402_only=True)]

    def test_an_agent_that_charges_for_its_messages_is_an_x402_agent(self):
        start = int(time.time())
        self.assertEqual(self.health(answer(demand(), 402), at=start), 1)
        row = self.row()
        self.assertEqual((row["x402_supported"], row["price_hint_usd"], row["payto"], row["x402_answer"]),
                         (1, 6.0, PAYEE, "HTTP 402"))
        self.assertEqual(json.loads(row["readiness_json"])["payment_evidence"]["grade"], "x402_challenge")

        # Neither the pass that asks by GET nor a directory that lists it again takes that back.
        other = self.add("other", "https://other.example/a2a", "https://other.example/.well-known/agent-card.json")
        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET x402_supported=1 WHERE id=?", (other,))
        self.daily_x402_pass()
        self.add("counthatch", ENDPOINT, CARD_URL)
        self.assertEqual(self.found(), ["counthatch"])
        self.assertEqual(self.row()["price_hint_usd"], 6.0)
        with closing(db.connect(read_only=True)) as c:
            self.assertEqual(db.get_a2a_by_slug(c, "counthatch")["x402_quote"]["networks"], ["eip155:8453"])

        # It is asked once a week, not every day. When it answers for free, it stops being one.
        self.assertEqual(self.health(answer(FREE), at=start + 86400), 0)
        self.assertEqual(self.health(answer(FREE), at=start + 7 * 86400), 1)
        self.daily_x402_pass()
        row = self.row()
        self.assertEqual((row["x402_supported"], row["price_hint_usd"], row["payto"]), (0, None, None))

    def test_who_is_asked(self):
        silent = card(description="Free weather.")
        self.assertEqual(self.health(answer(FREE), the_card=silent), 0)
        self.assertEqual(self.health(answer(FREE), state="unreachable"), 0)
        self.assertEqual(self.health(answer(FREE)), 1)


if __name__ == "__main__":
    unittest.main()
