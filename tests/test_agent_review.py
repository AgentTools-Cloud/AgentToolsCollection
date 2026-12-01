"""Two-step model review of new A2A listings, shadow mode (offline: network and model are faked)."""

from contextlib import closing
import json
import unittest
from unittest.mock import patch

from directory import agent_review, db, notices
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


class AgentReviewTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.lid = self.seed("a2a", _row("a2a", "agent-a", endpoint="https://agent-a.example/a2a"))
        self.enterContext(patch.object(agent_review, "_request", side_effect=fake_request))
        self.enterContext(patch.object(agent_review, "config", return_value=("https://gw.example", "k", "m")))

    def run_with(self, *replies):
        chat = self.enterContext(patch.object(agent_review, "_chat", side_effect=list(replies)))
        return agent_review.run("a2a", limit=10, workers=1), chat

    def test_confirmed_a2a_is_recorded_and_listing_unchanged(self):
        before = self.query("SELECT * FROM a2a_agents WHERE id=?", (self.lid,))
        result, chat = self.run_with(
            reply({"verdict": "a2a", "confidence": "high", "reason": "ok"}),
            reply({"verdict": "a2a", "confidence": "high", "agree": True, "reason": "ok"}))
        self.assertEqual(result["keep"], 1)
        row = self.query("SELECT * FROM agent_reviews")[0]
        self.assertEqual((row["action"], row["mode"], row["endpoint"]), ("keep", "shadow", "https://agent-a.example/a2a"))
        self.assertIn("S1", json.loads(row["evidence_json"])["replies"])
        self.assertEqual(self.query("SELECT * FROM a2a_agents WHERE id=?", (self.lid,)), before)
        self.assertEqual(self.query("SELECT * FROM listing_reviews"), [])
        # Reviewed address is not picked again; a changed address is.
        self.assertEqual(agent_review.run("a2a", limit=10, workers=1)["selected"], 0)
        with db.writer() as conn:
            conn.execute("UPDATE a2a_agents SET endpoint_url=? WHERE id=?", ("https://agent-a.example/v2", self.lid))
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual([r["id"] for r in agent_review.pending(conn)], [self.lid])

    def test_tools_stay_on_the_listing_sites_and_undecided_goes_to_notice(self):
        call = {"id": "c1", "type": "function",
                "function": {"name": "fetch_page", "arguments": json.dumps({"url": "https://elsewhere.example/"})}}
        result, chat = self.run_with(
            reply({"verdict": "undecidable", "confidence": "low", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "undecidable", "confidence": "medium", "agree": True, "reason": "still unclear"}))
        self.assertEqual(result["undecidable"], 1)
        trace = json.loads(self.query("SELECT trace_json FROM agent_reviews")[0]["trace_json"])
        self.assertEqual(trace[0]["result"]["error"], "url not on the allowed domains")
        queued = self.query("SELECT * FROM listing_reviews")
        self.assertEqual((queued[0]["listing_id"], queued[0]["action"]), (self.lid, "manual"))
        self.assertEqual(json.loads(self.query("SELECT data_json FROM internal_notices WHERE category='agent_review'")
                                    [0]["data_json"])["undecidable"], 1)

    def test_claimed_listing_is_recorded_but_never_queued(self):
        with db.writer() as conn:
            conn.execute("UPDATE a2a_agents SET owner_verified=1 WHERE id=?", (self.lid,))
        before = self.query("SELECT * FROM a2a_agents WHERE id=?", (self.lid,))
        result, _ = self.run_with(
            reply({"verdict": "not_a2a", "confidence": "high", "reason": "x"}),
            reply({"verdict": "undecidable", "confidence": "low", "agree": False, "reason": "unclear"}))
        self.assertEqual(result["owner"], 1)
        self.assertEqual(self.query("SELECT action FROM agent_reviews")[0]["action"], "owner")
        self.assertEqual(self.query("SELECT * FROM listing_reviews"), [])
        self.assertEqual(self.query("SELECT * FROM a2a_agents WHERE id=?", (self.lid,)), before)

    def test_unprobed_other_address_is_not_trusted(self):
        result, _ = self.run_with(
            reply({"verdict": "a2a", "confidence": "high", "reason": "ok"}),
            reply({"verdict": "a2a_other_address", "confidence": "high", "address": "https://agent-a.example/x",
                   "agree": False, "reason": "other"}))
        row = self.query("SELECT action, problem FROM agent_reviews")[0]
        self.assertEqual((row["action"], row["problem"]), ("undecidable", "address_not_probed"))

    def test_model_failure_is_counted_and_retried_next_run(self):
        result, _ = self.run_with(RuntimeError("HTTP 400"))
        self.assertEqual((result["errors"], self.query("SELECT * FROM agent_reviews")), (1, []))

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
        result, chat = self.run_with(
            reply({"verdict": "a2a", "confidence": "high", "reason": "ok"}),
            reply({"verdict": "a2a", "confidence": "high", "agree": True, "reason": "ok"}))
        self.assertEqual(result["keep"], 1)
        replies = json.loads(self.query("SELECT evidence_json FROM agent_reviews")[0]["evidence_json"])["replies"]
        self.assertIn("POST JSON-RPC message/send with empty params", [r.get("request") for r in replies.values()])
        self.assertFalse([k for k in replies if k.startswith("A")])  # the answer at the registered address settles it
        self.assertIn("implement only message/send", chat.call_args_list[0].args[0][0]["content"])

    def test_decide_maps_verdicts(self):
        row = {"owner_verified": None, "owner_edited": None}
        self.assertEqual(agent_review.decide({"verdict": "not_a2a", "confidence": "high"}, None, row, False), "retire")
        self.assertEqual(agent_review.decide({"verdict": "not_a2a", "confidence": "low"}, None, row, False), "undecidable")
        self.assertEqual(agent_review.decide({"verdict": "mcp_only", "confidence": "high", "mcp_address": "u"},
                                             None, row, False), "retire_add_mcp")
        self.assertEqual(agent_review.decide({"verdict": "mcp_only", "confidence": "high", "mcp_address": "u"},
                                             None, row, True), "retire")
        self.assertEqual(agent_review.decide({"verdict": "mcp_only", "confidence": "high", "mcp_address": "u"},
                                             "mcp_address_not_confirmed", row, False), "retire_add_mcp")
        self.assertEqual(agent_review.decide({"verdict": "a2a_other_address", "confidence": "high", "address": "u"},
                                             "address_not_probed", row, False), "undecidable")
        self.assertEqual(agent_review.decide({"verdict": "not_a2a", "confidence": "high"}, None,
                                             {"owner_verified": 1}, False), "owner")
        self.assertEqual(agent_review.decide({"verdict": "not_a2a", "confidence": "low"}, None,
                                             {"owner_edited": '["description"]'}, False), "owner")
        self.assertEqual(agent_review.decide({"verdict": "a2a", "confidence": "high"}, None,
                                             {"owner_verified": 1}, False), "keep")
        self.assertEqual(agent_review.decide(None, None, row, False), "undecidable")

    def test_decide_maps_mcp_and_x402_verdicts(self):
        row = {"owner_verified": None, "owner_edited": None}
        for kind in ("mcp", "x402"):
            d = lambda v, conf="high", problem=None, r=row: agent_review.decide(
                {"verdict": v, "confidence": conf}, problem, r, False, kind)
            self.assertEqual(d(kind), "keep")
            self.assertEqual(d("not_" + kind), "retire")
            self.assertEqual(d("discontinued"), "retire_discontinued")
            self.assertEqual(d(kind + "_other_address"), "fix_address")
            self.assertEqual(d(kind + "_other_address", problem="address_not_confirmed"), "undecidable")
            self.assertEqual(d("not_" + kind, conf="low"), "undecidable")
            self.assertEqual(d("not_" + kind, r={"owner_verified": 1}), "owner")
            self.assertEqual(d("not_" + kind, conf="low", r={"owner_verified": 1}), "owner")
            self.assertEqual(d("a2a"), "undecidable")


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
        self.ok = self.seed("mcp", _row("mcp", "mcp-ok"))
        self.gone = self.seed("mcp", _row("mcp", "mcp-gone"), down_since=1)
        self.paid = self.seed("x402", _row("x402", "paid"))
        self.free = self.seed("x402", _row("x402", "free"))
        self.enterContext(patch.object(agent_review, "_request", side_effect=mcp_request))
        self.enterContext(patch.object(agent_review, "config", return_value=("https://gw.example", "k", "m")))

    def test_mcp_answering_initialize_is_kept_without_a_model(self):
        chat = self.enterContext(patch.object(agent_review, "_chat", side_effect=[
            reply({"verdict": "discontinued", "confidence": "high", "reason": "gone"}),
            reply({"verdict": "discontinued", "confidence": "high", "agree": True, "reason": "gone"})]))
        result = agent_review.run("mcp", limit=10, workers=1)
        self.assertEqual((result["program"], result["keep"], result["retire_discontinued"]), (1, 1, 1))
        self.assertEqual(chat.call_count, 2)  # only the listing that does not answer goes to the model
        rows = {r["listing_id"]: r for r in self.query("SELECT * FROM agent_reviews WHERE kind='mcp'")}
        self.assertEqual((rows[self.ok]["model"], rows[self.ok]["action"]), ("program", "keep"))
        self.assertEqual((rows[self.gone]["model"], rows[self.gone]["action"]), ("m", "retire_discontinued"))
        self.assertIn("days_down", json.loads(rows[self.gone]["evidence_json"])["HEALTH"])
        self.assertEqual(agent_review.run("mcp", limit=10, workers=1)["selected"], 0)

    def test_long_dead_can_be_left_for_later_and_catalog_entries_are_not_reviewed(self):
        with db.writer() as conn:
            conn.execute("UPDATE mcp_servers SET endpoint_url=NULL, kind='catalog' WHERE id=?", (self.ok,))
        chat = self.enterContext(patch.object(agent_review, "_chat", side_effect=AssertionError("no model")))
        result = agent_review.run("mcp", limit=10, workers=1, skip_long_dead=True)
        self.assertEqual((result["selected"], result["long_dead_skipped"], chat.call_count), (0, 1, 0))

    def test_x402_verified_kept_and_unconfirmed_other_address_goes_to_notice(self):
        def verify(url, well_known=None):
            return {"status": "verified" if "paid" in url else "rejected", "evidence": ["checked " + url]}
        self.enterContext(patch.object(agent_review.crawlers, "verify_x402", side_effect=verify))
        call = {"id": "c1", "type": "function",
                "function": {"name": "probe_x402", "arguments": json.dumps({"url": "https://free.example/v2"})}}
        self.enterContext(patch.object(agent_review, "_chat", side_effect=[
            reply({"verdict": "x402_other_address", "confidence": "medium", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "x402_other_address", "confidence": "high", "address": "https://free.example/v3",
                   "agree": False, "reason": "moved"})]))
        result = agent_review.run("x402", limit=10, workers=1)
        self.assertEqual((result["program"], result["keep"], result["undecidable"]), (1, 1, 1))
        row = self.query("SELECT * FROM agent_reviews WHERE kind='x402' AND listing_id=?", (self.free,))[0]
        self.assertEqual(row["problem"], "address_not_confirmed")
        self.assertEqual(json.loads(row["trace_json"])[0]["result"]["status"], "rejected")
        self.assertEqual([(r["kind"], r["listing_id"]) for r in self.query("SELECT * FROM listing_reviews")],
                         [("x402", self.free)])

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
        chat = self.enterContext(patch.object(agent_review, "_chat", side_effect=[
            reply({"verdict": "undecidable", "confidence": "low", "reason": "?"}),
            reply(tool_calls=[call]),
            reply({"verdict": "x402_other_address", "confidence": "high", "address": "https://free.example/v2",
                   "agree": False, "reason": "with its inputs it asks for payment"})]))
        agent_review.run("x402", limit=10, workers=1)
        self.assertEqual(posted, [("https://free.example/v2", {"url": "https://example.com"})])
        row = self.query("SELECT * FROM agent_reviews WHERE kind='x402' AND listing_id=?", (self.free,))[0]
        self.assertEqual((row["action"], row["problem"]), ("fix_address", None))
        self.assertEqual(json.loads(row["trace_json"])[0]["body"], {"url": "https://example.com"})
        self.assertIn("take only POST", chat.call_args_list[0].args[0][0]["content"])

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

