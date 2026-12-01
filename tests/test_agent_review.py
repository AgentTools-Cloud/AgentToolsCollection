"""Probes and the two model reviewers the intake review runs on a proposed listing (offline: network and
model are faked)."""

import json
import unittest
from unittest.mock import patch

from directory import agent_review, intake_gate
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row

CARD = {"name": "Agent", "url": "https://agent-a.example/a2a", "skills": [{"id": "s", "name": "S"}]}


def fake_request(method, url, **kw):
    """Card at the listing's well-known path; the registered address answers A2A 'task not found'."""
    out = {"url": url, "http": 200, "ct": "application/json"}
    if method == "GET" and url.endswith("agent-card.json"):
        return out, json.dumps(CARD)
    if method == "POST":
        body = kw.get("json") or {}
        if body.get("method") in ("tasks/get", "GetTask"):
            return out, json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32001, "message": "Task not found"}})
        return out, json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "Method not found"}})
    return dict(out, http=404, ct="text/html"), "<html>not found</html>"


def reply(obj=None, tool_calls=None):
    msg = {"content": json.dumps(obj) if obj is not None else None}
    if tool_calls:
        msg["tool_calls"] = tool_calls
    return msg, {"prompt_tokens": 100, "completion_tokens": 10, "finish_reason": "stop"}


def candidate(kind, row):
    """A proposed listing as intake_gate reads it from intake_candidates."""
    return {"id": 1, "kind": kind, "address": row["url" if kind == "x402" else "endpoint_url"],
            "row_json": json.dumps(row), "sources_json": "[]", "seen": 1, "listing_id": None}


def review(cand, *replies):
    """Probe one proposal and, given model replies, let both reviewers judge it as the intake review does."""
    with (patch.object(agent_review, "_chat", side_effect=list(replies)) as model,
          patch.object(intake_gate, "address_facts", return_value={"host": "fixture"})):
        row, rec, confirmed = intake_gate.collect(cand)
        payload = intake_gate.evidence(cand, row, rec)
        result = intake_gate.full_review(cand, row, rec, payload) if replies else None
    return confirmed, payload, result, model


class A2AReviewTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.cand = candidate("a2a", _row("a2a", "agent-a", endpoint="https://agent-a.example/a2a"))
        self.enterContext(patch.object(agent_review, "_request", side_effect=fake_request))
        self.enterContext(patch.object(agent_review, "config", return_value=("https://gw.example", "k", "m")))

    def test_task_not_found_confirms_the_agent_and_reaches_the_evidence(self):
        confirmed, payload, _result, _model = review(self.cand)
        self.assertTrue(confirmed)
        self.assertIn("S1", payload["replies"])

    def test_tools_stay_on_the_listing_sites(self):
        call = {"id": "c1", "type": "function",
                "function": {"name": "fetch_page", "arguments": json.dumps({"url": "https://elsewhere.example/"})}}
        _confirmed, _payload, result, _model = review(
            self.cand,
            reply({"verdict": "undecidable", "confidence": "low", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "undecidable", "confidence": "medium", "agree": True, "reason": "still unclear"}))
        self.assertEqual(result["trace"][0]["result"]["error"], "url not on the allowed domains")

    def test_unprobed_other_address_is_not_trusted(self):
        _confirmed, _payload, result, _model = review(
            self.cand,
            reply({"verdict": "a2a", "confidence": "high", "reason": "ok"}),
            reply({"verdict": "a2a_other_address", "confidence": "high", "address": "https://agent-a.example/x",
                   "agree": False, "reason": "other"}))
        self.assertEqual(result["problem"], "address_not_probed")

    def test_message_only_agent_reaches_the_reviewers_with_its_message_reply(self):
        card = dict(CARD, additionalInterfaces=[{"url": "https://agent-a.example/other", "transport": "JSONRPC"}])

        def message_only(method, url, **kw):
            out = {"url": url, "http": 200, "ct": "application/json"}
            if method == "GET" and url.endswith("agent-card.json"):
                return out, json.dumps(card)
            body = kw.get("json") or {}
            if method == "POST" and body.get("method") == "message/send":
                return out, json.dumps({"jsonrpc": "2.0", "id": 1,
                                        "error": {"code": -32602, "message": "message is required"}})
            if method == "POST":
                return out, json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "Method not found"}})
            return dict(out, http=404, ct="text/html"), "<html>not found</html>"

        self.enterContext(patch.object(agent_review, "_request", side_effect=message_only))
        _confirmed, payload, _result, model = review(
            self.cand,
            reply({"verdict": "a2a", "confidence": "high", "reason": "ok"}),
            reply({"verdict": "a2a", "confidence": "high", "agree": True, "reason": "ok"}))
        replies = payload["replies"]
        self.assertIn("POST JSON-RPC message/send with empty params", [r.get("request") for r in replies.values()])
        self.assertFalse([k for k in replies if k.startswith("A")])  # the answer at the registered address settles it
        self.assertIn("implement only message/send", model.call_args_list[0].args[0][0]["content"])


def mcp_request(method, url, **kw):
    """mcp-ok answers initialize; mcp-gone answers 404 with an HTML page."""
    out = {"url": url, "http": 200, "ct": "application/json"}
    if "mcp-ok" in url and method == "POST":
        return out, json.dumps({"jsonrpc": "2.0", "id": 1, "result": {
            "protocolVersion": "2025-06-18", "capabilities": {}, "serverInfo": {"name": "ok"}}})
    return dict(out, http=404, ct="text/html"), "<html>gone</html>"


class McpX402ReviewTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(agent_review, "_request", side_effect=mcp_request))
        self.enterContext(patch.object(agent_review, "config", return_value=("https://gw.example", "k", "m")))

    def test_mcp_answering_initialize_is_confirmed_by_the_probe(self):
        self.assertTrue(review(candidate("mcp", _row("mcp", "mcp-ok")))[0])
        self.assertFalse(review(candidate("mcp", _row("mcp", "mcp-gone")))[0])

    def test_x402_verified_is_confirmed_and_an_unconfirmed_other_address_is_flagged(self):
        def verify(url, well_known=None):
            return {"status": "verified" if "paid" in url else "rejected", "evidence": ["checked " + url]}
        self.enterContext(patch.object(agent_review.crawlers, "verify_x402", side_effect=verify))
        self.assertTrue(review(candidate("x402", _row("x402", "paid")))[0])
        call = {"id": "c1", "type": "function",
                "function": {"name": "probe_x402", "arguments": json.dumps({"url": "https://free.example/v2"})}}
        confirmed, _payload, result, _model = review(
            candidate("x402", _row("x402", "free")),
            reply({"verdict": "x402_other_address", "confidence": "medium", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "x402_other_address", "confidence": "high", "address": "https://free.example/v3",
                   "agree": False, "reason": "moved"}))
        self.assertFalse(confirmed)
        self.assertEqual(result["problem"], "address_not_confirmed")
        self.assertEqual(result["trace"][0]["result"]["status"], "rejected")

    def test_x402_reviewer_can_post_the_inputs_a_resource_asks_for(self):
        def verify(url, well_known=None):
            return {"status": "verified" if "paid" in url else "uncertain",
                    "evidence": ["endpoint %s answers GET with 405 and an unpaid empty POST with 422" % url]}
        posted = []

        def post_view(url, body):
            posted.append((url, body))
            return {"request": "unpaid POST with the given body", "http": 402, "x402_valid": True, "payment": "{}"}

        self.enterContext(patch.object(agent_review.crawlers, "verify_x402", side_effect=verify))
        self.enterContext(patch.object(agent_review, "_post_view", side_effect=post_view))
        call = {"id": "c1", "type": "function", "function": {"name": "probe_x402", "arguments": json.dumps(
            {"url": "https://free.example/v2", "body": {"url": "https://example.com"}})}}
        _confirmed, _payload, result, model = review(
            candidate("x402", _row("x402", "free")),
            reply({"verdict": "undecidable", "confidence": "low", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "x402_other_address", "confidence": "high", "address": "https://free.example/v2",
                   "agree": False, "reason": "with its inputs it asks for payment"}))
        self.assertEqual(posted, [("https://free.example/v2", {"url": "https://example.com"})])
        self.assertIsNone(result["problem"])
        self.assertEqual(intake_gate.decide("x402", result["first"], result["second"], result["problem"]),
                         "write_other")
        self.assertEqual(result["trace"][0]["body"], {"url": "https://example.com"})
        self.assertIn("take only POST", model.call_args_list[0].args[0][0]["content"])

    def test_post_view_sends_the_reviewer_body_unpaid(self):
        import httpx
        from directory import public_http
        seen = []

        def handler(request):
            seen.append((request.method, json.loads(request.content)))
            return httpx.Response(402, json={
                "x402Version": 2, "resource": {"url": "https://free.example/v2"},
                "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": "1000",
                             "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
                             "payTo": "0x1111111111111111111111111111111111111111"}]})

        def client_factory(**kwargs):
            kwargs["transport"] = public_http.PublicTransport(
                resolver=lambda host, port: ["93.184.216.34"], inner=httpx.MockTransport(handler))
            return httpx.Client(**kwargs)

        with patch.object(agent_review.public_http, "client", side_effect=client_factory), \
                patch.object(agent_review.public_http, "static_block_reason", return_value=None):
            out = agent_review._post_view("https://free.example/v2", {"url": "https://example.com"})
        self.assertEqual(seen, [("POST", {"url": "https://example.com"})])
        self.assertEqual((out["http"], out["x402_valid"]), (402, True))


def rpc_error(code, message):
    return {"error": {"code": code, "message": message}}


class FakeAgent:
    """One address: JSON-RPC replies by method (None: not a JSON-RPC server), REST replies by path suffix."""

    def __init__(self, rpc=None, rest=None, dead=False):
        self.rpc, self.rest, self.dead, self.sent = rpc, rest or {}, dead, []

    def __call__(self, method, url, **kw):
        body = kw.get("json")
        rpc_call = method == "POST" and isinstance(body, dict) and "jsonrpc" in body
        self.sent.append(body["method"] if rpc_call else "%s %s" % (method, url.rsplit("/", 1)[-1]))
        out = {"url": url}
        if self.dead:
            out.update(err="ConnectError", dead=True)
            return out, None
        if rpc_call and self.rpc is not None:
            http, payload = self.rpc.get(body["method"], (200, rpc_error(-32601, "Method not found")))
            if isinstance(payload, str):
                return dict(out, http=http, ct="text/plain"), payload
            return dict(out, http=http, ct="application/json"), json.dumps({"jsonrpc": "2.0", "id": 1, **payload})
        for suffix, (http, ct, text) in self.rest.items():
            if method == "POST" and url.endswith(suffix):
                return dict(out, http=http, ct=ct), text
        return dict(out, http=404, ct="text/html"), "<html>not found</html>"


class MessageProbeTests(unittest.TestCase):
    """The empty message probe for agents that implement only message/send or SendMessage."""

    def probe(self, rpc=None, rest=None, rest_hint=False, dead=False):
        agent = FakeAgent(rpc, rest, dead)
        with patch.object(agent_review, "_request", side_effect=agent):
            res = agent_review.probe_address("https://agent.example/a2a", "t1", rest_hint, with_mcp=False)
        return res["probes"], agent.sent

    def test_agent_with_only_message_send(self):
        probes, sent = self.probe({"message/send": (200, rpc_error(-32602, "message is required"))})
        self.assertTrue(agent_review.answers_a2a(probes))
        self.assertEqual(sent, ["tasks/get", "GetTask", "message/send", agent_review.CONTROL_METHOD])
        requests = [agent_review.probe_view(p)["request"] for p in probes]
        self.assertEqual(requests[2:], ["POST JSON-RPC message/send with empty params",
                                        "POST JSON-RPC unknown method with empty params (control)"])

    def test_agent_with_only_send_message(self):
        probes, sent = self.probe({"SendMessage": (200, rpc_error(-32602, "params.message needs messageId"))})
        self.assertTrue(agent_review.answers_a2a(probes))
        self.assertEqual(sent[2:], ["message/send", "SendMessage", agent_review.CONTROL_METHOD])

    def test_a_task_or_message_back_counts_without_a_control(self):
        for method, result in (("message/send", {"kind": "message", "messageId": "m1", "role": "agent", "parts": []}),
                               ("message/send", {"taskId": "t", "status": {"state": "completed"}, "artifacts": []}),
                               ("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_AGENT"}}),
                               ("message/send", {"message": {"role": "agent", "parts": [{"kind": "text", "text": "hi"}]}})):
            probes, sent = self.probe({method: (200, {"result": result})})
            self.assertTrue(agent_review.answers_a2a(probes), result)
            self.assertNotIn(agent_review.CONTROL_METHOD, sent)
            self.assertTrue(agent_review.probe_view(probes[-1]).get("reply_is_a2a_task_or_message"))
        probes, _ = self.probe({"message/send": (200, {"result": {"status": "success", "message": "heartbeat ok"}})})
        self.assertFalse(agent_review.answers_a2a(probes))
        probes, _ = self.probe({"message/send": (200, {"result": {"message": {"role": "assistant", "content": "hi"}}})})
        self.assertFalse(agent_review.answers_a2a(probes))

    def test_a_server_that_rejects_every_method_alike_is_not_a2a(self):
        control = agent_review.CONTROL_METHOD
        for message, other in (
                (rpc_error(-32602, "Invalid params"), rpc_error(-32602, "Invalid params")),
                (rpc_error(-32004, "unknown method 'message/send'"), rpc_error(-32004, "unknown method '%s'" % control)),
                (rpc_error(-32600, "message/send is not allowed here"),
                 rpc_error(-32600, "%s is not allowed here" % control))):
            probes, sent = self.probe({"message/send": (200, message), control: (200, other)})
            self.assertFalse(agent_review.answers_a2a(probes), message)

    def test_credentials_are_not_message_evidence(self):
        probes, sent = self.probe({"message/send": (401, "Unauthorized")})
        self.assertFalse(agent_review.answers_a2a(probes))
        self.assertEqual(sent[-1], "message/send")
        probes, _ = self.probe({"message/send": (200, rpc_error(-32052, "Validation error - api_key is required"))})
        self.assertFalse(agent_review.answers_a2a(probes))

    def test_rest_address_rejecting_the_empty_message_as_a2a(self):
        a2a = {"/message:send": (400, "application/a2a+json", '{"error": {"code": 400, "message": "message missing"}}')}
        probes, sent = self.probe(rest=a2a, rest_hint=True)
        self.assertTrue(agent_review.answers_a2a(probes))
        self.assertIn("POST <address>/message:send with an empty body",
                      [agent_review.probe_view(p).get("request") for p in probes])
        generic = {"/message:send": (400, "application/json", '{"error": "bad request"}')}
        probes, _ = self.probe(rest=generic, rest_hint=True)
        self.assertFalse(agent_review.answers_a2a(probes))

    def test_task_lookup_answers_first_and_unreachable_gets_nothing_more(self):
        probes, sent = self.probe({"tasks/get": (200, rpc_error(-32001, "Task not found"))})
        self.assertEqual(sent, ["tasks/get"])
        self.assertTrue(agent_review.answers_a2a(probes))
        probes, sent = self.probe(dead=True)
        self.assertEqual(sent, ["tasks/get"])
        self.assertFalse(agent_review.answers_a2a(probes))

