"""Issue fixes: x402 v2 payment header, MCP auth from the anonymous probe, /bot page, MCP connect snippet."""
import ast
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient
import httpx

from directory import cards, crawlers, public_http, resources

ROOT = Path(__file__).resolve().parents[1]


class X402PaymentHeaderTests(unittest.TestCase):
    def flow(self, version):
        return cards.build_call_template({"url": "https://example.test/pay", "x402_version": version})[
            "http_x402"]["flow"]

    def test_v2_card_retries_with_payment_signature(self):
        flow = self.flow(2)
        self.assertIn("PAYMENT-REQUIRED", flow[0])
        self.assertIn("`PAYMENT-SIGNATURE: <base64 payload>`", flow[3])
        self.assertNotIn("X-PAYMENT", " ".join(flow))

    def test_v1_card_keeps_x_payment(self):
        flow = self.flow(1)
        self.assertIn("`X-PAYMENT: <base64 payload>`", flow[3])
        self.assertNotIn("PAYMENT-SIGNATURE", " ".join(flow))

    def test_unknown_version_names_both_headers(self):
        step = self.flow(None)[3]
        self.assertIn("PAYMENT-SIGNATURE", step)
        self.assertIn("X-PAYMENT", step)

    def test_header_helper_tolerates_text_versions(self):
        self.assertEqual(cards.x402_payment_header({"x402_version": "2"}), "PAYMENT-SIGNATURE")
        self.assertIsNone(cards.x402_payment_header({"x402_version": "v2"}))


class McpAuthFromProbeTests(unittest.TestCase):
    def access(self, **row):
        base = {"slug": "s", "name": "n", "endpoint_url": "https://mcp.example.test/mcp"}
        return resources.normalize_mcp_server({**base, **row})

    def test_401_with_oauth_metadata_is_not_open(self):
        item = self.access(auth_method=None, http_status=401,
                           auth_discovery={"server_metadata": True, "resource_metadata": True})
        self.assertEqual(item["access"]["model"], "human_key")
        self.assertEqual(item["access"]["auth"], "oauth")
        self.assertEqual(item["call_hint"]["mcp"]["auth"], "oauth")

    def test_raw_row_json_and_403_without_metadata(self):
        self.assertEqual(self.access(http_status=401, auth_discovery_json='{"server_metadata": true}')[
            "access"]["auth"], "oauth")
        item = self.access(auth_method="", http_status=403)
        self.assertEqual((item["access"]["model"], item["access"]["auth"]), ("human_key", "required"))

    def test_open_probe_and_owner_declaration_are_kept(self):
        self.assertEqual(self.access(auth_method=None, http_status=200)["access"]["model"], "open")
        self.assertEqual(self.access(auth_method="none", http_status=401,
                                     owner_edited='["auth_method"]')["access"]["model"], "open")
        # 2026-12-22: "none" from a directory is that directory's reading and yields to our probe.
        self.assertEqual(self.access(auth_method="none", http_status=401)["access"]["auth"], "required")
        self.assertEqual(self.access(auth_method="api_key", http_status=401)["access"]["auth"], "api_key")


class BotPageTests(unittest.TestCase):
    def test_bot_page_lists_the_crawler_user_agent(self):
        tree = ast.parse((ROOT / "directory/routes.py").read_text())
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "bot_page")
        templates = Jinja2Templates(directory=str(ROOT / "directory/templates"))
        templates.env.globals.update(build_version="test", current_user=lambda r: None)
        ns = {"__name__": "directory.routes", "__package__": "directory", "router": APIRouter(),
              "Request": Request, "HTMLResponse": HTMLResponse, "TEMPLATES": templates}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(ROOT / "directory/routes.py"), "exec"), ns)
        app = FastAPI()
        app.include_router(ns["router"])
        resp = TestClient(app).get("/bot")
        self.assertEqual(resp.status_code, 200)
        self.assertIn(crawlers.UA, resp.text)
        self.assertTrue(crawlers.UA.endswith("(+https://agent-tools.cloud/bot)"))


class McpConnectSnippetTests(unittest.TestCase):
    def test_initialize_snippet_has_required_params(self):
        # Since 2026-12-16 the snippet is built by routes.mcp_connect_example and the page only prints it.
        from directory import routes
        snippet = routes.mcp_connect_example({"endpoint_url": "https://snippet.example/mcp"})["curl"]
        self.assertNotIn('"params":{}}', snippet)
        for key in ('"protocolVersion"', '"capabilities"', '"clientInfo"'):
            self.assertIn(key, snippet)
        html = (ROOT / "directory/templates/mcp_server.html").read_text()
        self.assertIn("{{ connect.curl }}", html)
        self.assertNotIn('"method":"initialize"', html)


class McpModernRevisionTests(unittest.TestCase):
    """A 2026-07-28 server rejects initialize for that revision but answers server/discover."""

    def probe(self, modern: bool):
        seen = []

        def handle(request):
            body = json.loads(request.content)
            seen.append((body["method"], request.headers.get("mcp-method")))
            if body["method"] == "initialize":
                if modern:
                    return httpx.Response(200, request=request, json={"jsonrpc": "2.0", "id": 1, "error": {
                        "code": -32022, "message": "not available through the initialize handshake"}})
                return httpx.Response(200, request=request, json={
                    "jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-06-18"}})
            if body["method"] == "server/discover":
                return httpx.Response(200, request=request, json={
                    "jsonrpc": "2.0", "id": 3, "result": {"supportedVersions": ["2026-07-28", "bogus"]}})
            if body["method"] == "tools/list":
                if modern and request.headers.get("mcp-method") != "tools/list":
                    return httpx.Response(400, request=request)
                return httpx.Response(200, request=request, json={
                    "jsonrpc": "2.0", "id": 2, "result": {"tools": [{"name": "a"}, {"name": "b"}]}})
            return httpx.Response(202, request=request)

        def factory(**kwargs):
            return httpx.Client(transport=httpx.MockTransport(handle), **kwargs)

        with patch.object(public_http, "client", side_effect=factory):
            return crawlers.probe_mcp_health("https://mcp.example.test/mcp"), seen

    def test_modern_server_reports_discovered_revision_and_tools(self):
        res, seen = self.probe(modern=True)
        self.assertEqual(res["protocol_version"], "2026-07-28")
        self.assertEqual((res["conformance"], res["tool_count"]), ("pass", 2))
        self.assertIn(("server/discover", "server/discover"), seen)
        self.assertNotIn("notifications/initialized", [m for m, _ in seen])

    def test_legacy_server_keeps_the_initialize_path(self):
        res, seen = self.probe(modern=False)
        self.assertEqual((res["protocol_version"], res["tool_count"]), ("2025-06-18", 2))
        self.assertNotIn("server/discover", [m for m, _ in seen])


class McpNegotiatedVersionHeaderTests(unittest.TestCase):
    """After initialize an HTTP client names the negotiated revision in every request (MCP since 2025-06-18).
    The probe did not: about 120 servers that insist on it were shown without tools (2026-12-31)."""

    def probe(self, tools_for, answered="2025-11-25"):
        """`tools_for`: whether the server lists its tools to a request with this MCP-Protocol-Version header."""
        seen = []

        def handle(request):
            body, sent = json.loads(request.content), request.headers.get("mcp-protocol-version")
            seen.append((body["method"], sent))
            if body["method"] == "initialize":
                return httpx.Response(200, request=request, json={"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": answered}})
            if not tools_for(sent):
                return httpx.Response(400, request=request, json={"jsonrpc": "2.0", "id": 2, "error": {"code": -32020, "message": "no"}})
            if body["method"] != "tools/list":
                return httpx.Response(202, request=request)
            page = {"tools": [{"name": "a"}], "nextCursor": "p2"} if "cursor" not in body["params"] else {"tools": [{"name": "b"}]}
            return httpx.Response(200, request=request, json={"jsonrpc": "2.0", "id": 2, "result": page})

        with patch.object(crawlers.public_http, "client",
                          side_effect=lambda **k: httpx.Client(transport=httpx.MockTransport(handle))):
            return crawlers.probe_mcp_health("https://mcp.example/mcp"), seen

    def test_requests_after_initialize_name_the_negotiated_revision(self):
        res, seen = self.probe(lambda sent: sent == "2025-11-25")
        self.assertEqual((res["conformance"], res["tool_count"], res["tools_complete"]), ("pass", 2, True))
        self.assertEqual(seen, [("initialize", None), ("notifications/initialized", "2025-11-25"),
                                ("tools/list", "2025-11-25"), ("tools/list", "2025-11-25")])

    def test_a_server_that_refuses_the_header_is_asked_without_it(self):
        res, seen = self.probe(lambda sent: sent is None)
        self.assertEqual((res["conformance"], res["tool_count"], res["tools_complete"]), ("pass", 2, True))
        self.assertEqual(seen[-3:], [("notifications/initialized", None), ("tools/list", None), ("tools/list", None)])

    def test_only_a_revision_is_sent_back_as_a_header(self):
        res, seen = self.probe(lambda sent: sent is None, answered="v1 beta")
        self.assertEqual((res["conformance"], res["tool_count"]), ("pass", 2))
        self.assertEqual({sent for _method, sent in seen}, {None})


class McpPagedToolsTests(unittest.TestCase):
    """tools/list may come in pages. Until 2026-12-23 the probe read the first one only: a server with 1,253
    tools on 32 pages was shown with 40."""

    PAGES = {None: (["a", "b"], "p2"), "p2": (["c", "d"], "p3"), "p3": (["e"], None)}

    def probe(self, answer, modern=False):
        asked = []

        def handle(request):
            body = json.loads(request.content)
            if body["method"] == "initialize":
                if modern:
                    return httpx.Response(200, request=request, json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32022, "message": "no"}})
                return httpx.Response(200, request=request, headers={"mcp-session-id": "s1"}, json={
                    "jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-11-25"}})
            if body["method"] == "server/discover":
                return httpx.Response(200, request=request, json={
                    "jsonrpc": "2.0", "id": 3, "result": {"supportedVersions": ["2026-07-28"]}})
            if body["method"] == "tools/list":
                asked.append((body["id"], body["params"], request.headers.get("mcp-session-id"), request.headers.get("mcp-method")))
                got = answer(body["params"].get("cursor"))
                if isinstance(got, int):
                    return httpx.Response(got, request=request)
                names, cursor = got
                return httpx.Response(200, request=request, json={"jsonrpc": "2.0", "id": body["id"], "result": {
                    "tools": [{"name": n, "description": "does " + n} for n in names], **({"nextCursor": cursor} if cursor else {})}})
            return httpx.Response(202, request=request)

        with patch.object(public_http, "client", side_effect=lambda **kw: httpx.Client(transport=httpx.MockTransport(handle), **kw)):
            return crawlers.probe_mcp_health("https://mcp.example.test/mcp"), asked

    def test_the_list_is_read_to_its_last_page(self):
        res, asked = self.probe(self.PAGES.get)
        self.assertEqual((res["conformance"], res["tool_count"], res["tools_complete"]), ("pass", 5, True))
        self.assertEqual([t["name"] for t in res["tools"]], ["a", "b", "c", "d", "e"])
        self.assertEqual(res["tools_first_page"], ["a", "b"])
        self.assertEqual([(i, p, s) for i, p, s, _m in asked],
                         [(2, {}, "s1"), (3, {"cursor": "p2"}, "s1"), (4, {"cursor": "p3"}, "s1")])
        # The stateless revision: every page carries _meta and the routing header.
        res, asked = self.probe(self.PAGES.get, modern=True)
        self.assertEqual((res["tool_count"], res["tools_complete"]), (5, True))
        self.assertEqual([(sorted(p), m) for _i, p, _s, m in asked],
                         [(["_meta"], "tools/list"), (["_meta", "cursor"], "tools/list"), (["_meta", "cursor"], "tools/list")])
        # One page: nothing more is asked, and there is no first page to tell apart.
        res, asked = self.probe(lambda _cursor: (["a", "b"], None))
        self.assertEqual((res["tool_count"], res["tools_complete"], res["tools_first_page"], len(asked)), (2, True, None, 1))

    def test_a_long_list_is_counted_in_full_and_kept_to_the_first_hundred(self):
        pages = {None: ([f"t{n}" for n in range(60)], "2"), "2": ([f"t{n}" for n in range(60, 120)], "3"),
                 "3": ([f"t{n}" for n in range(120, 180)], None)}
        res, _asked = self.probe(pages.get)
        self.assertEqual((res["tool_count"], [t["name"] for t in res["tools"]]), (180, [f"t{n}" for n in range(100)]))

    def test_a_list_that_cannot_be_read_to_the_end_says_so(self):
        for name, answer, count, requests in (
                ("a later page fails", lambda cursor: 503 if cursor == "p3" else self.PAGES[cursor], 4, 3),
                ("the cursor is ignored", lambda _cursor: (["a", "b"], "p2"), 2, 2)):
            res, asked = self.probe(answer)
            self.assertEqual((res["status"], res["conformance"], res["tool_count"], res["tools_complete"], len(asked)),
                             ("ok", "pass", count, False, requests), name)
        with patch.object(crawlers, "_MCP_TOOL_PAGES", 4):      # a list without an end
            res, asked = self.probe(lambda cursor: ([f"t{cursor}"], str(int(cursor or 0) + 1)))
        self.assertEqual((res["tool_count"], res["tools_complete"], len(asked)), (4, False, 4))


if __name__ == "__main__":
    unittest.main()
