"""Two-step model review of new A2A listings, shadow mode (offline: network and model are faked)."""

from contextlib import closing
import json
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
        self.assertEqual(agent_review.decide(None, None, row, False), "undecidable")
