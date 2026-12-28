import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from directory import crawlers, db, jobs


class _Response:
    def __init__(self, status, payload=None):
        self.status_code = status
        self._payload = payload or {}
        self.headers = {}

    @property
    def content(self):
        import json
        return json.dumps(self._payload).encode()

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


class _Client:
    def __init__(self, responses):
        self._responses = iter(responses)
        self.calls = 0
        self.requests = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def get(self, *args, **kwargs):
        self.calls += 1
        self.requests.append((args, kwargs))
        response = next(self._responses)
        if isinstance(response, Exception):
            raise response
        return response


class _StreamResponse:
    def __init__(self, chunks, url="https://drip.example.test/data"):
        self._chunks = chunks
        self.status_code = 200
        self.headers = {"content-type": "application/json"}
        self.request = crawlers.httpx.Request("GET", url)
        self.extensions = {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_bytes(self):
        yield from self._chunks


class _StreamingClient:
    def __init__(self, response):
        self.response = response

    def stream(self, *_args, **_kwargs):
        return self.response


class CrawlerFailureTests(unittest.TestCase):
    def setUp(self):
        crawlers._WK_CACHE.clear()

    def test_same_origin_request_stops_endless_drip_at_total_deadline(self):
        client = _StreamingClient(_StreamResponse([b"a", b"b"]))
        with patch.object(crawlers.time, "monotonic",
                          side_effect=[0.0, 0.0, 21.0]):
            with self.assertRaisesRegex(RuntimeError, "total time limit"):
                crawlers._request_same_origin(
                    client, "GET", "https://drip.example.test/data",
                    "https://drip.example.test")

    def test_same_origin_request_stops_oversized_stream(self):
        client = _StreamingClient(_StreamResponse(
            [b"x" * (crawlers._MAX_BODY + 1)]))
        with patch.object(crawlers.time, "monotonic",
                          side_effect=[0.0, 0.0]):
            with self.assertRaisesRegex(RuntimeError, "body exceeds limit"):
                crawlers._request_same_origin(
                    client, "GET", "https://drip.example.test/data",
                    "https://drip.example.test")

    def test_same_origin_request_reads_gzip_descriptor(self):
        import gzip
        import httpx
        body = json.dumps({"x402Version": 2, "resources": [
            "https://gz.example.test/api/a", "https://gz.example.test/api/b"]}).encode()

        def handler(request):
            return httpx.Response(200, content=gzip.compress(body), headers={
                "content-type": "application/json",
                "content-encoding": "gzip"})

        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            r = crawlers._request_same_origin(
                client, "GET", "https://gz.example.test/.well-known/x402",
                "https://gz.example.test")
            self.assertEqual(r.content, body)
            self.assertNotIn("content-encoding", r.headers)
            status, obj = crawlers.fetch_well_known(
                client, "https://gz.example.test/.well-known/x402",
                expected_origin="https://gz.example.test")
        self.assertEqual(status, 200)
        self.assertEqual(len(obj["resources"]), 2)

    def test_descriptor_has_larger_cap_than_other_bodies(self):
        import httpx
        entries = [{"url": "https://big.example.test/v1/p%d" % i,
                    "description": "x" * 400} for i in range(4000)]
        body = json.dumps({"x402Version": 2, "resources": entries}).encode()
        self.assertGreater(len(body), crawlers._MAX_BODY)
        self.assertLess(len(body), crawlers._MAX_DESCRIPTOR_BODY)

        def handler(request):
            return httpx.Response(200, content=body,
                                  headers={"content-type": "application/json"})

        crawlers._WK_CACHE.clear()
        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            status, obj = crawlers.fetch_well_known(
                client, "https://big.example.test/.well-known/x402",
                expected_origin="https://big.example.test")
            self.assertEqual(status, 200)
            self.assertEqual(len(obj["resources"]), 4000)
            # an ordinary response of the same size is still refused
            with self.assertRaisesRegex(RuntimeError, "body exceeds limit"):
                crawlers._request_same_origin(
                    client, "GET", "https://big.example.test/v1/p1",
                    "https://big.example.test")

    def test_descriptor_cap_still_bounds_descriptors(self):
        import httpx
        body = b"[" + b"0," * (crawlers._MAX_DESCRIPTOR_BODY // 2 + 1) + b"0]"

        def handler(request):
            return httpx.Response(200, content=body)

        crawlers._WK_CACHE.clear()
        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            status, obj = crawlers.fetch_well_known(
                client, "https://huge.example.test/.well-known/x402",
                expected_origin="https://huge.example.test")
        self.assertIsNone(obj)

    def test_gzip_size_cap_applies_to_decoded_body(self):
        import gzip
        import httpx
        bomb = gzip.compress(b"0" * (crawlers._MAX_BODY + 1))

        def handler(request):
            return httpx.Response(200, content=bomb,
                                  headers={"content-encoding": "gzip"})

        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            with self.assertRaisesRegex(RuntimeError, "body exceeds limit"):
                crawlers._request_same_origin(
                    client, "GET", "https://gz.example.test/x",
                    "https://gz.example.test")

    def test_arc_mainnet_payment_is_valid(self):
        # Arc mainnet (eip155:5042) is already mapped for payTo/on-chain; the
        # verifier whitelist omitted it, leaving aomi.dev pending (2026-11-02).
        base = {"scheme": "exact", "amount_raw": "10000",
                "asset": "0x3600000000000000000000000000000000000000",
                "pay_to": "0xB5a3830c44b37f5E878788D56A32f4185B931212"}
        self.assertTrue(crawlers._valid_payment({**base, "network": "eip155:5042"}))
        self.assertFalse(crawlers._valid_payment({**base, "network": "eip155:5042002"}))

    def test_agenstry_mcp_comes_from_feed_only(self):
        # The anonymous /api/mcp-servers window duplicated the feed and kept
        # answering 429 (2026-12-02/03); its old failed run must not stay on
        # the notice page either.
        from directory import notices
        self.assertNotIn("agenstry", crawlers.MCP_CRAWLERS)
        self.assertIn("agenstry-feed", crawlers.MCP_CRAWLERS)
        self.assertIn("mcp:agenstry", notices.RETIRED_CRAWL_SOURCES)

    def test_x402scan_failure_surfaces(self):
        client = _Client([OSError("upstream unavailable")])
        with patch.object(crawlers.httpx, "Client", return_value=client):
            with self.assertRaisesRegex(RuntimeError, "tRPC fetch failed"):
                crawlers.fetch_x402scan()

    def test_x402scan_uses_only_paid_resource_as_primary_url(self):
        origin = "https://agents.example.test"
        paid = origin + "/v1/property"
        client = _Client([
            _Response(200, {"result": {"data": {"json": [
                {"id": "origin-1"},
            ]}}}),
            _Response(200, {"result": {"data": {"json": [{
                "id": "origin-1",
                "origin": origin,
                "title": "Property Check",
                "resources": [
                    {"resource": origin + "/a2a", "accepts": []},
                    {"resource": paid, "accepts": [{
                        "scheme": "exact",
                        "network": "eip155:8453",
                        "maxAmountRequired": "1000000",
                        "asset": "0x" + "1" * 40,
                        "payTo": "0x" + "2" * 40,
                    }]},
                    {"resource": origin + "/v1/reports", "accepts": []},
                ],
            }]}}}),
        ])
        with patch.object(crawlers.httpx, "Client", return_value=client):
            rows = crawlers.fetch_x402scan()

        self.assertEqual(rows[0]["url"], paid)
        self.assertEqual(rows[0]["well_known_url"], origin + "/.well-known/x402")
        self.assertEqual(rows[0]["resource_count"], 1)
        self.assertEqual(
            [sample["url"] for sample in rows[0]["resource_samples"]],
            [paid],
        )

    def test_a_crawled_listing_gets_no_mcp_address_its_source_did_not_state(self):
        def offer(**extra):
            return [{"scheme": "exact", "network": "eip155:8453", "maxAmountRequired": "1000000",
                     "asset": "0x" + "1" * 40, "payTo": "0x" + "2" * 40, "extra": extra}]

        client = _Client([
            _Response(200, {"result": {"data": {"json": [{"id": "1"}, {"id": "2"}]}}}),
            _Response(200, {"result": {"data": {"json": [
                {"id": "1", "origin": "https://mcp.named.example", "resources": [
                    {"resource": "https://mcp.named.example/find", "accepts": offer()}]},
                {"id": "2", "origin": "https://mcp.stated.example", "resources": [
                    {"resource": "https://mcp.stated.example/find", "response": {"response": {
                        "accepts": offer(mcpServer="https://mcp.stated.example/rpc")}}}]},
            ]}}}),
        ])
        with patch.object(crawlers.httpx, "Client", return_value=client):
            rows = crawlers.fetch_x402scan()
        feed = [{"resource": "https://bazaar.example/v1/mcp-safety", "accepts": offer()}]
        unread = RuntimeError("no directory")
        with patch.object(crawlers, "_bazaar_fetch_raw", return_value=feed), \
                patch.object(crawlers, "apply_feed_declarations"), \
                patch.object(db, "connect", side_effect=unread), patch.object(db, "writer", side_effect=unread):
            rows += crawlers.fetch_cdp_bazaar()

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "directory.db")
            db.init_db(db_path)
            with db.writer(db_path) as conn:
                for row in rows:
                    db.upsert_service(conn, row)
                links = dict(conn.execute("SELECT url, mcp_url FROM services").fetchall())
        self.assertEqual(links, {
            "https://mcp.named.example/find": None,
            "https://mcp.stated.example/find": "https://mcp.stated.example/rpc",
            "https://bazaar.example/": None,
        })

    def test_x402scan_multiple_paid_resources_never_uses_origin(self):
        origin = "https://agents.example.test"
        paid_urls = [origin + "/v1/a", origin + "/v1/b"]
        resources = [{
            "resource": url,
            "accepts": [{
                "scheme": "exact",
                "network": "eip155:8453",
                "maxAmountRequired": "1000000",
                "asset": "0x" + "1" * 40,
                "payTo": "0x" + "2" * 40,
            }],
        } for url in reversed(paid_urls)]
        client = _Client([
            _Response(200, {"result": {"data": {"json": [
                {"id": "origin-1"},
            ]}}}),
            _Response(200, {"result": {"data": {"json": [{
                "id": "origin-1", "origin": origin,
                "resources": resources,
            }]}}}),
        ])
        with patch.object(crawlers.httpx, "Client", return_value=client):
            rows = crawlers.fetch_x402scan()

        self.assertEqual(rows[0]["url"], paid_urls[0])
        self.assertNotEqual(rows[0]["url"], origin)

    def test_x402scan_address_is_a_resource_that_can_be_called_as_written(self):
        from directory import ingestion
        origin = "https://agents.example.test"
        accepts = [{"scheme": "exact", "network": "eip155:8453", "maxAmountRequired": "1000000",
                    "asset": "0x" + "1" * 40, "payTo": "0x" + "2" * 40}]
        cases = {
            # Sorted first are two route templates; a plain resource follows.
            "mixed": ([origin + "/api/score/%7Baddress%7D", origin + "/api/items/:id", origin + "/api/trending"],
                      origin + "/api/trending"),
            # Nothing but templates: the first one, which the address rule then refuses.
            "templates": ([origin + "/api/score/{id}/detail", origin + "/api/score/%7Baddress%7D"],
                          origin + "/api/score/%7Baddress%7D"),
        }
        for label, (urls, expected) in cases.items():
            client = _Client([
                _Response(200, {"result": {"data": {"json": [{"id": "origin-1"}]}}}),
                _Response(200, {"result": {"data": {"json": [{
                    "id": "origin-1", "origin": origin,
                    "resources": [{"resource": url, "accepts": accepts} for url in urls]}]}}}),
            ])
            with self.subTest(label), patch.object(crawlers.httpx, "Client", return_value=client):
                rows = crawlers.fetch_x402scan()
                self.assertEqual(rows[0]["url"], expected)
                self.assertEqual(rows[0]["resource_count"], len(urls))
                if label == "templates":
                    with self.assertRaises(db.MetadataValidationError):
                        ingestion.validate_endpoint(rows[0]["url"])
                else:
                    ingestion.validate_endpoint(rows[0]["url"])

    @staticmethod
    def _x402scan_origin(i):
        url = f"https://o{i}.example.test"
        return {"id": f"origin-{i}", "origin": url, "resources": [{
            "resource": url + "/paid",
            "accepts": [{
                "scheme": "exact",
                "network": "eip155:8453",
                "maxAmountRequired": "1000000",
                "asset": "0x" + "1" * 40,
                "payTo": "0x" + "2" * 40,
            }],
        }]}

    def test_x402scan_builds_rows_batch_by_batch(self):
        listed = _Response(200, {"result": {"data": {"json": [
            {"id": "origin-1"}, {"id": "origin-2"}]}}})
        client = _Client([listed] + [
            _Response(200, {"result": {"data": {"json": [self._x402scan_origin(i)]}}})
            for i in (1, 2)])
        events = []
        real_get, real_accepts = client.get, crawlers._resource_accepts

        def get(*args, **kwargs):
            events.append("get")
            return real_get(*args, **kwargs)

        def accepts(res):
            events.append(res["resource"])
            return real_accepts(res)

        client.get = get
        with patch.object(crawlers.httpx, "Client", return_value=client), \
                patch.object(crawlers, "X402SCAN_ID_BATCH", 1), \
                patch.object(crawlers, "_resource_accepts", side_effect=accepts):
            rows = crawlers.fetch_x402scan()

        self.assertEqual([row["url"] for row in rows],
                         ["https://o1.example.test/paid", "https://o2.example.test/paid"])
        self.assertEqual(events, ["get", "get", "https://o1.example.test/paid",
                                  "get", "https://o2.example.test/paid"])

    def test_x402scan_dropped_batch_keeps_other_rows(self):
        listed = _Response(200, {"result": {"data": {"json": [
            {"id": "origin-1"}, {"id": "origin-2"}]}}})
        client = _Client([listed] + [OSError("batch down")] * 3 + [
            _Response(200, {"result": {"data": {"json": [self._x402scan_origin(2)]}}})])
        with patch.object(crawlers.httpx, "Client", return_value=client), \
                patch.object(crawlers, "X402SCAN_ID_BATCH", 1), \
                patch.object(crawlers.time, "sleep"):
            with self.assertRaises(crawlers.PartialCrawl) as caught:
                crawlers.fetch_x402scan()

        self.assertEqual([row["url"] for row in caught.exception.items],
                         ["https://o2.example.test/paid"])
        self.assertIn("1 origin(s) dropped", caught.exception.reason)

    def test_registry_required_bearer_header_maps_to_api_key(self):
        remote = {
            "headers": [{
                "name": "Authorization",
                "value": "Bearer {api_key}",
                "description": "Bearer followed by your API key",
                "isRequired": True,
                "isSecret": True,
            }],
        }
        self.assertEqual(crawlers._registry_auth_method(remote),
                         "bearer_api_key")

    def test_registry_optional_headers_do_not_gate_access(self):
        remote = {
            "headers": [{
                "name": "X-Trace-Id",
                "isRequired": False,
            }],
        }
        self.assertIsNone(crawlers._registry_auth_method(remote))

    def test_registry_other_required_headers_are_not_open(self):
        remote = {
            "headers": [{
                "name": "X-API-Key",
                "isRequired": True,
                "isSecret": True,
            }],
        }
        self.assertEqual(crawlers._registry_auth_method(remote),
                         "required_headers")

    def test_removed_mcp_catalog_and_pulsemcp_are_not_sources(self):
        for name, fetcher in (("mcp-catalog", "fetch_mcp_catalog"), ("pulsemcp", "fetch_pulsemcp")):
            self.assertNotIn(name, crawlers.MCP_CRAWLERS)
            self.assertFalse(hasattr(crawlers, fetcher))

    def test_smithery_is_not_a_source_and_its_key_is_not_sent(self):
        # Smithery retired its API and hosted gateway (smithery.ai/future); registry.smithery.ai
        # and server.smithery.ai lost their DNS records on 2026-12-17.
        from directory import notices, public_http
        self.assertNotIn("smithery", crawlers.MCP_CRAWLERS)
        self.assertFalse(hasattr(crawlers, "fetch_smithery"))
        self.assertIn("mcp:smithery", notices.RETIRED_CRAWL_SOURCES)
        addresses = ["https://server.smithery.ai/acme/tool/mcp", "https://tool.run.tools/mcp"]
        asked = []

        def handle(request):
            asked.append(str(request.url))
            return crawlers.httpx.Response(401, request=request)

        def factory(**kwargs):
            return crawlers.httpx.Client(transport=crawlers.httpx.MockTransport(handle), **kwargs)

        with patch.dict("os.environ", {"SMITHERY_API_KEY": "a-key-that-stays-here"}), \
                patch.object(public_http, "client", side_effect=factory):
            for address in addresses:
                self.assertEqual(crawlers.probe_mcp_health(address)["http_status"], 401)
        self.assertEqual(asked, addresses)

    def test_a_hosting_platforms_suspension_notice_is_not_a_payment_challenge(self):
        # 2026-12-28: 457 MCP servers and about 350 x402 APIs were online on the strength of a 402 that their
        # hosting platform answers for a deployment it has switched off over the operator's billing.
        from directory import public_http
        terms = {"x402Version": 2, "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": "1000",
                                                "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
                                                "payTo": "0x37239DF5f8ffE8541657624726e0ffc517B38C57"}]}
        answers = {
            "https://off.example.test/mcp": ({"x-vercel-error": "DEPLOYMENT_DISABLED"},
                                             {"error": {"code": "402", "message": "Payment required"}}),
            "https://quota.example.test/mcp": ({}, {"code": "functions_free_tier_allowance_exhausted",
                                                    "message": "This account has used its Free plan Functions allowance."}),
            "https://paid.example.test/mcp": ({}, terms),
        }

        def handle(request):
            headers, body = answers[str(request.url)]
            return crawlers.httpx.Response(402, headers=headers, json=body if request.method != "HEAD" else None,
                                           request=request)

        def factory(**kwargs):
            return crawlers.httpx.Client(transport=crawlers.httpx.MockTransport(handle), **kwargs)

        with patch.object(public_http, "client", side_effect=factory):
            mcp = {url: crawlers.probe_mcp_health(url) for url in answers}
            by_get = {url: crawlers.probe_health(url, method_hint="GET") for url in answers}
            by_post = {url: crawlers.probe_health(url, method_hint="POST", post_body={"q": "tea"}) for url in answers}
            by_head = {url: crawlers.probe_health(url, inspect_payment=False) for url in answers}
        off, quota, paid = answers
        self.assertEqual([(mcp[u]["status"], mcp[u]["http_status"], mcp[u]["conformance"]) for u in answers],
                         [("down", 402, None), ("down", 402, None), ("ok", 402, "fail")])
        for probes in (by_get, by_post):
            self.assertEqual([(probes[u]["status"], probes[u]["x402"]) for u in answers],
                             [("down", False), ("down", False), ("ok", True)])
        # HEAD carries no body: the platform that says it in a header is still recognised.
        self.assertEqual([(by_head[u]["status"], by_head[u]["x402"]) for u in (off, paid)],
                         [("down", False), ("ok", True)])

    def test_retired_chiark_is_not_scheduled(self):
        self.assertNotIn("chiark", crawlers.MCP_CRAWLERS)

    def test_payment_requirements_descriptor_advertises_its_resource(self):
        descriptor = {"x402Version": 2, "accepts": [
            {"scheme": "exact", "network": "eip155:8453", "payTo": "0x" + "ab" * 20,
             "price": "$0.01", "resource": "https://shop.example.test/report"},
            {"scheme": "exact", "network": "eip155:8453", "payTo": "0x" + "ab" * 20}]}
        urls = [crawlers._entry_url(e, "https://shop.example.test")
                for e in crawlers._advertised_entries(descriptor)]
        self.assertEqual(urls, ["https://shop.example.test/report", ""])

    def test_probe_health_uses_descriptor_advertised_post(self):
        endpoint = "https://api.example.test/v1/x402/services/check"
        descriptor = {
            "x402Version": 2,
            "endpoints": [{
                "resource": endpoint,
                "method": "POST",
                "probe_body": {},
            }],
        }

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                if url.endswith("/.well-known/x402"):
                    return _Response(200, descriptor)
                return _Response(404)

            def post(self, url, json):
                self.posted = (url, json)
                return _Response(402)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["http_status"], 402)
        self.assertTrue(result["x402"])
        self.assertEqual(client.posted, (endpoint, {}))

    def test_well_known_200_does_not_hide_post_402(self):
        endpoint = "https://api.example.test/v1/x402/services/check"
        well_known = "https://api.example.test/.well-known/x402"
        descriptor = {
            "x402Version": 2,
            "endpoints": [{
                "resource": endpoint,
                "method": "POST",
                "probe_body": {},
            }],
        }

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                return _Response(200 if url == well_known else 405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                if url == well_known:
                    return _Response(200, descriptor)
                return _Response(404)

            def post(self, url, json):
                self.posted = (url, json)
                return _Response(402)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint, well_known)
        self.assertEqual(result["http_status"], 402)
        self.assertTrue(result["x402"])
        self.assertEqual(client.posted, (endpoint, {}))

    def test_probe_health_gets_manifest_advertised_get_after_head_200(self):
        endpoint = "https://head200-get402.example.test/x402/agent-check"
        descriptor = {
            "x402Version": 2,
            "resources": [{
                "endpoint": endpoint,
                "method": "GET",
                "accepts": [{
                    "scheme": "exact",
                    "network": "eip155:8453",
                    "asset": "0x" + "1" * 40,
                    "amount": "1000",
                    "payTo": "0x" + "2" * 40,
                }],
            }],
        }

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                return _Response(200 if url == endpoint else 404)

            def get(self, url):
                if url == endpoint:
                    return _Response(402)
                if url.endswith("/.well-known/x402"):
                    return _Response(200, descriptor)
                return _Response(404)

            def post(self, _url, json):
                raise AssertionError(f"unexpected POST with {json!r}")

        crawlers._WK_CACHE.clear()
        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(endpoint)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["http_status"], 402)
        self.assertTrue(result["x402"])

    def test_probe_health_missing_endpoint_is_asked_once_by_post_and_stays_down(self):
        endpoint = "https://api.example.test/v1/x402/services/check"

        class Client:
            posted = []

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(404)

            def get(self, url):
                if url == endpoint:
                    return _Response(404)
                return _Response(200, {"x402Version": 2, "endpoints": []})

            def post(self, url, json):
                self.posted.append((url, json))
                return _Response(404)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint)
        self.assertEqual(result["status"], "down")
        self.assertEqual(client.posted, [(endpoint, {})])

    def test_probe_health_asks_a_post_only_resource_by_post(self):
        endpoint = "https://api.example.test/v1/x402/services/check"
        descriptor = {
            "x402Version": 2,
            "endpoints": [{"resource": endpoint, "method": "POST"}],
        }
        challenge = {"x402Version": 2, "resource": {"url": endpoint}, "accepts": [{
            "scheme": "exact", "network": "eip155:8453", "amount": "10000",
            "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
            "payTo": "0x95de884E9eb3F90E496200693d94a636942a130D"}]}

        class Client:
            posted = []

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                return _Response(200, descriptor)

            def post(self, url, json):
                self.posted.append((url, json))
                return _Response(402, challenge)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint)
        self.assertEqual(result["status"], "ok")
        self.assertTrue(result["x402"])
        self.assertEqual(client.posted, [(endpoint, {})])

    def test_probe_health_asks_again_by_get_when_head_is_called_a_bad_request(self):
        endpoint = "https://api.example.test/v1/convert"
        challenge = {"x402Version": 2, "resource": {"url": endpoint}, "accepts": [{
            "scheme": "exact", "network": "eip155:8453", "amount": "10000",
            "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
            "payTo": "0x95de884E9eb3F90E496200693d94a636942a130D"}]}
        for get_status, expected in ((402, ("ok", 402, True)), (400, ("degraded", 400, False)),
                                     (200, ("degraded", 400, False)), (500, ("degraded", 400, False))):
            class Client:
                def __enter__(self):
                    return self

                def __exit__(self, *_args):
                    return False

                def head(self, _url):
                    return _Response(400)

                def get(self, _url, status=get_status):
                    return _Response(status, challenge if status == 402 else None)

            with self.subTest(get_status=get_status), patch.object(crawlers.httpx, "Client", return_value=Client()):
                result = crawlers.probe_health(endpoint, inspect_payment=False)
                self.assertEqual((result["status"], result["http_status"], result["x402"]), expected)

    _QUOTE = {"x402Version": 2, "resource": {"url": "https://api.example.test/v1/quote"}, "accepts": [{
        "scheme": "exact", "network": "eip155:8453", "amount": "10000",
        "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
        "payTo": "0x95de884E9eb3F90E496200693d94a636942a130D"}]}

    def _head_then_get(self, head, get, well_known=None):
        """probe_health against a stub: `head` and `get` map a URL to a status, an exception to raise,
        or None for "no answer" on GET. Returns the verdict and the URLs asked by GET."""
        quote, asked = self._QUOTE, []

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                answer = head(url)
                if isinstance(answer, Exception):
                    raise answer
                return _Response(answer)

            def get(self, url):
                asked.append(url)
                answer = get(url)
                if answer is None:
                    raise crawlers.httpx.ReadTimeout("no answer")
                return _Response(answer, quote if answer == 402 else None)

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health("https://api.example.test/v1/quote", well_known, inspect_payment=False)
        return (result["status"], result["http_status"], result["x402"]), asked

    def test_probe_health_asks_again_by_get_when_head_is_answered_with_an_error(self):
        # A paid resource may answer HEAD with 401, 403 or a 5xx and quote on GET. The quote decides;
        # any other GET answer, or none, leaves HEAD's verdict standing.
        standing = {401: "degraded", 403: "degraded", 409: "down", 422: "degraded",
                    500: "down", 502: "down", 503: "down"}
        for head_status, verdict in standing.items():
            for get_answer in (402, head_status, 200, None):
                with self.subTest(head=head_status, get=get_answer):
                    result, asked = self._head_then_get(lambda _url: head_status, lambda _url: get_answer)
                    self.assertEqual(result, ("ok", 402, True) if get_answer == 402
                                     else (verdict, head_status, False))
                    self.assertEqual(asked, ["https://api.example.test/v1/quote"])

    def test_probe_health_does_not_ask_again_after_a_rate_limit(self):
        result, asked = self._head_then_get(lambda _url: 429, lambda _url: 402)
        self.assertEqual(result, ("degraded", 429, False))
        self.assertEqual(asked, [])

    def test_probe_health_asks_by_get_when_head_gets_no_answer(self):
        http = crawlers.httpx
        for error, get_answer, expected, gets in (
                (http.ReadTimeout("hangs"), 402, ("ok", 402, True), 1),
                (http.RemoteProtocolError("closed"), 402, ("ok", 402, True), 1),
                (http.ReadTimeout("hangs"), 200, ("down", None, False), 1),
                (http.ReadTimeout("hangs"), None, ("down", None, False), 1),
                # the host was not reached: GET would not reach it either
                (http.ConnectError("refused"), 402, ("down", None, False), 0),
                (http.ConnectTimeout("no route"), 402, ("down", None, False), 0)):
            with self.subTest(error=type(error).__name__, get=get_answer):
                result, asked = self._head_then_get(lambda _url: error, lambda _url: get_answer)
                self.assertEqual(result, expected)
                self.assertEqual(len(asked), gets)

    def test_probe_health_a_failing_head_on_the_descriptor_is_not_asked_again(self):
        well_known = "https://api.example.test/.well-known/x402"
        for descriptor_head in (500, crawlers.httpx.ReadTimeout("hangs")):
            with self.subTest(descriptor_head=descriptor_head):
                result, asked = self._head_then_get(
                    lambda url: descriptor_head if url == well_known else 402, lambda _url: 402, well_known)
                self.assertEqual(result, ("ok", 402, True))
                self.assertEqual(asked, [])

    def test_probe_health_empty_post_input_error_is_degraded(self):
        endpoint = "https://api.example.test/v1/scan"

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(404)

            def get(self, _url):
                return _Response(404)

            def post(self, _url, json):
                return _Response(422, {"error": "address is required"})

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(endpoint, inspect_payment=False)
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["http_status"], 422)

    def test_probe_health_web_page_refusing_the_post_stays_down(self):
        endpoint = "https://code-host.example.test/someone/deleted-repo"

        class Page(_Response):
            content = b"<html><body>Unprocessable Entity</body></html>"

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(404)

            def get(self, _url):
                return _Response(404)

            def post(self, _url, json):
                return Page(422)

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(endpoint, inspect_payment=False)
        self.assertEqual((result["status"], result["http_status"]), ("down", 404))

    def test_probe_health_input_error_asks_the_way_the_seller_publishes(self):
        endpoint = "https://api.example.test/v1/quote"
        quote, example = self._QUOTE, {"table": "sku\n001", "format": "csv"}
        paid = {"paths": {"/v1/quote": {"post": {"responses": {"402": {}}, "requestBody": {"content": {
            "application/json": {"example": example}}}}}}}
        unpaid = {"paths": {"/v1/quote": {"post": {"responses": {"200": {}}, "requestBody": {"content": {
            "application/json": {"example": example}}}}}}}
        cases = (  # GET answer, /openapi.json -> verdict, bodies POSTed
            (402, None, ("ok", 402), [{}]),
            (405, paid, ("ok", 402), [{}, example]),
            # a route that is not declared as paid is never sent the example
            (405, unpaid, ("degraded", 400), [{}]),
        )
        for get_answer, document, expected, posted in cases:
            with self.subTest(get=get_answer, paid=document is paid):
                crawlers._WK_CACHE.clear()
                sent = []

                class Client:
                    def __enter__(self):
                        return self

                    def __exit__(self, *_args):
                        return False

                    def head(self, _url):
                        return _Response(405)

                    def get(self, url):
                        if url.endswith("/openapi.json"):
                            return _Response(200, document) if document else _Response(404)
                        if url == endpoint:
                            return _Response(get_answer, quote if get_answer == 402 else None)
                        return _Response(404)

                    def post(self, _url, json):
                        sent.append(json)
                        return _Response(402, quote) if json == example else _Response(400, {"error": "missing fields"})

                with patch.object(crawlers.httpx, "Client", return_value=Client()):
                    result = crawlers.probe_health(endpoint, method_hint="POST")
                self.assertEqual((result["status"], result["http_status"]), expected)
                self.assertEqual(sent, posted)

    def test_probe_health_input_required_is_degraded_not_down(self):
        for code in (400, 422):
            endpoint = "https://api.example.test/ask"

            class Client:
                def __enter__(self):
                    return self

                def __exit__(self, *_args):
                    return False

                def head(self, _url):
                    return _Response(code)

                def get(self, url):
                    return _Response(code if url == endpoint else 404)

                def post(self, _url, json):
                    raise AssertionError(f"unexpected POST with {json!r}")

            with patch.object(crawlers.httpx, "Client", return_value=Client()):
                result = crawlers.probe_health(endpoint, inspect_payment=False)
            self.assertEqual(result["status"], "degraded", code)
            self.assertEqual(result["http_status"], code)

    def test_probe_health_missing_path_stays_down(self):
        endpoint = "https://api.example.test/gone"

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(404)

            def get(self, _url):
                return _Response(404)

            def post(self, _url, json):
                return _Response(404)

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(endpoint, inspect_payment=False)
        self.assertEqual(result["status"], "down")

    def test_probe_health_rejects_cross_origin_descriptor_for_post(self):
        endpoint = "https://victim.example.test/pay"
        descriptor = "https://attacker.example.test/.well-known/x402"

        class Client:
            posted = False

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                if url == descriptor:
                    return _Response(200, {"endpoints": [{
                        "resource": endpoint, "method": "POST",
                        "probe_body": {"action": "mutate"},
                    }]})
                return _Response(404)

            def post(self, _url, json):
                self.posted = json
                return _Response(405)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint, descriptor)
        # Never proven callable; asked by an empty POST, never with the
        # foreign descriptor's body.
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(client.posted, {})

    def test_probe_health_rejects_cross_origin_descriptor_redirect(self):
        endpoint = "https://victim.example.test/pay"
        descriptor = "https://victim.example.test/.well-known/x402"

        class Client:
            posted = False

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                if url == descriptor:
                    response = _Response(200, {"endpoints": [{
                        "resource": endpoint, "method": "POST",
                        "probe_body": {"action": "mutate"},
                    }]})
                    response.url = "https://attacker.example.test/x402.json"
                    return response
                return _Response(404)

            def post(self, _url, json):
                self.posted = True
                raise AssertionError(f"unexpected POST with {json!r}")

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint, descriptor)
        self.assertEqual(result["status"], "down")
        self.assertFalse(client.posted)

    def test_probe_health_preserves_network_scoped_probe_body(self):
        endpoint = "https://api.example.test/paid"
        descriptor = {
            "base": {
                "network": "eip155:8453",
                "resources": [{
                    "url": endpoint, "method": "POST",
                    "probe_body": {"query": "health"},
                }],
            },
        }

        class Client:
            posted = None

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                return _Response(405)

            def get(self, url):
                if url == endpoint:
                    return _Response(405)
                if url.endswith("/.well-known/x402"):
                    return _Response(200, descriptor)
                return _Response(404)

            def post(self, url, json):
                self.posted = (url, json)
                return _Response(402)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(endpoint)
        self.assertTrue(result["x402"])
        self.assertEqual(client.posted, (endpoint, {"query": "health"}))

    def test_probe_health_canonical_get_500_overrides_descriptor_200(self):
        endpoint = "https://api.example.test/paid"
        descriptor = {
            "resources": [{"endpoint": endpoint, "method": "GET"}],
        }

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                return _Response(200 if url == endpoint else 404)

            def get(self, url):
                if url == endpoint:
                    return _Response(500)
                if url.endswith("/.well-known/x402"):
                    return _Response(200, descriptor)
                return _Response(404)

            def post(self, _url, json):
                raise AssertionError(f"unexpected POST with {json!r}")

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(endpoint)
        self.assertEqual(result["status"], "down")
        self.assertEqual(result["http_status"], 500)

    def test_probe_health_endpoint_500_overrides_unrelated_descriptor_200(self):
        endpoint = "https://api.example.test/paid"

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                return _Response(200 if url.endswith("/.well-known/x402") else 500)

            def get(self, url):
                if url.endswith("/.well-known/x402"):
                    return _Response(200, {"resources": []})
                return _Response(404)

            def post(self, _url, json):
                raise AssertionError(f"unexpected POST with {json!r}")

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(
                endpoint, "https://api.example.test/.well-known/x402",
            )
        self.assertEqual(result["status"], "down")
        self.assertEqual(result["http_status"], 500)

    def test_probe_health_skips_manifest_inspection_when_x402_is_known(self):
        endpoint = "https://known-x402.example.test/pay"

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, url):
                if url != endpoint:
                    raise AssertionError(f"unexpected HEAD {url}")
                return _Response(200)

            def get(self, url):
                raise AssertionError(f"unexpected GET {url}")

            def post(self, url, json):
                raise AssertionError(f"unexpected POST {url} {json!r}")

        with patch.object(crawlers.httpx, "Client", return_value=Client()):
            result = crawlers.probe_health(
                endpoint, inspect_payment=False,
            )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["http_status"], 200)
        self.assertFalse(result["x402"])

    def test_known_post_is_asked_with_an_empty_body(self):
        endpoint = "https://known-x402.example.test/pay"

        class Client:
            posted = []

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def head(self, _url):
                raise AssertionError("unexpected HEAD")

            def get(self, _url):
                raise AssertionError("unexpected GET")

            def post(self, url, json):
                self.posted.append((url, json))
                return _Response(405)

        client = Client()
        with patch.object(crawlers.httpx, "Client", return_value=client):
            result = crawlers.probe_health(
                endpoint, inspect_payment=False, method_hint="POST",
            )
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["http_status"], 405)
        self.assertEqual(client.posted, [(endpoint, {})])

    def test_health_job_uses_stored_method_for_known_x402(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "directory.db")
            db.init_db(db_path)
            with db.writer(db_path) as conn:
                for slug, x402_ok in (("unknown-x402", 0), ("known-x402", 1)):
                    _, service_id = db.upsert_service(conn, {
                        "slug": slug, "name": slug,
                        "url": f"https://{slug}.example.test/pay",
                        "source": "test", "source_id": slug,
                        "health": "unknown",
                    })
                    conn.execute(
                        "UPDATE services SET x402_ok=?, resource_samples=? WHERE id=?",
                        (x402_ok, json.dumps([{
                            "url": f"https://{slug}.example.test/pay",
                            "method": "GET",
                        }]), service_id),
                    )

            real_connect, real_writer = db.connect, db.writer
            inspected = {}

            def probe(url, _well_known, inspect_payment=True, method_hint=None):
                inspected[url] = (inspect_payment, method_hint)
                return {
                    "status": "ok", "latency_ms": 1,
                    "http_status": 200, "x402": False,
                }

            with (
                patch.object(
                    jobs.db, "connect",
                    side_effect=lambda *_args, **kwargs: real_connect(
                        db_path, read_only=kwargs.get("read_only", False)
                    ),
                ),
                patch.object(
                    jobs.db, "writer",
                    side_effect=lambda *_args, **kwargs: real_writer(
                        db_path, immediate=kwargs.get("immediate", False)
                    ),
                ),
                patch.object(jobs.crawlers, "probe_health", side_effect=probe),
                patch.object(jobs, "cmd_ownership_recheck"),
                patch.object(jobs, "cmd_rescore"),
                patch.object(jobs, "_maintain_down_since"),
            ):
                self.assertEqual(jobs.cmd_health(only_unknown=True), 0)

            self.assertEqual(inspected, {
                "https://unknown-x402.example.test/pay": (True, None),
                "https://known-x402.example.test/pay": (False, "GET"),
            })
            with real_connect(db_path, read_only=True) as conn:
                known = conn.execute(
                    "SELECT x402_ok FROM services WHERE slug='known-x402'"
                ).fetchone()
                self.assertEqual(known["x402_ok"], 1)

    def test_health_job_asks_resources_declared_post_by_post(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "directory.db")
            db.init_db(db_path)
            with db.writer(db_path) as conn:
                for slug, method in (("declared-post", "POST"), ("declared-get", "GET")):
                    url = f"https://{slug}.example.test/pay"
                    _, service_id = db.upsert_service(conn, {
                        "slug": slug, "name": slug, "url": url,
                        "source": "test", "source_id": slug, "health": "unknown",
                    })
                    conn.execute(
                        "UPDATE services SET resource_samples=? WHERE id=?",
                        (json.dumps([{"url": url, "method": method}]), service_id),
                    )

            real_connect, real_writer = db.connect, db.writer
            seen = {}

            def probe(url, _well_known, inspect_payment=True, method_hint=None):
                seen[url] = method_hint
                return {"status": "ok", "latency_ms": 1,
                        "http_status": 402, "x402": True}

            with (
                patch.object(
                    jobs.db, "connect",
                    side_effect=lambda *_args, **kwargs: real_connect(
                        db_path, read_only=kwargs.get("read_only", False)
                    ),
                ),
                patch.object(
                    jobs.db, "writer",
                    side_effect=lambda *_args, **kwargs: real_writer(
                        db_path, immediate=kwargs.get("immediate", False)
                    ),
                ),
                patch.object(jobs.crawlers, "probe_health", side_effect=probe),
                patch.object(jobs, "cmd_ownership_recheck"),
                patch.object(jobs, "cmd_rescore"),
                patch.object(jobs, "_maintain_down_since"),
            ):
                self.assertEqual(jobs.cmd_health(only_unknown=True), 0)

            self.assertEqual(seen, {
                "https://declared-post.example.test/pay": "POST",
                "https://declared-get.example.test/pay": None,
            })

    def test_health_job_takes_a_listing_that_quotes_as_up_whatever_its_mcp_link_answers(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "directory.db")
            db.init_db(db_path)
            with db.writer(db_path) as conn:
                for slug in ("quotes", "free", "served"):
                    db.upsert_service(conn, {
                        "slug": slug, "name": slug, "url": f"https://{slug}.example.test/pay",
                        "mcp_url": f"https://{slug}.example.test/mcp",
                        "source": "test", "source_id": slug, "health": "unknown",
                    })

            real_connect, real_writer = db.connect, db.writer
            asked = []

            def handshake(url):
                served = "served" in url
                return {"status": "ok" if served else "degraded", "latency_ms": 1,
                        "http_status": 200 if served else 404}

            def probe(url, _well_known, inspect_payment=True, method_hint=None):
                asked.append(url)
                quotes = "quotes" in url
                return {"status": "ok", "latency_ms": 1,
                        "http_status": 402 if quotes else 200, "x402": quotes}

            with (
                patch.object(
                    jobs.db, "connect",
                    side_effect=lambda *_args, **kwargs: real_connect(
                        db_path, read_only=kwargs.get("read_only", False)
                    ),
                ),
                patch.object(
                    jobs.db, "writer",
                    side_effect=lambda *_args, **kwargs: real_writer(
                        db_path, immediate=kwargs.get("immediate", False)
                    ),
                ),
                patch.object(jobs.crawlers, "probe_mcp_health", side_effect=handshake),
                patch.object(jobs.crawlers, "probe_health", side_effect=probe),
                patch.object(jobs, "cmd_address_check"),
                patch.object(jobs, "cmd_ownership_recheck"),
                patch.object(jobs, "cmd_rescore"),
                patch.object(jobs, "_maintain_down_since"),
            ):
                self.assertEqual(jobs.cmd_health(only_unknown=True), 0)

            with real_connect(db_path, read_only=True) as conn:
                found = {row["slug"]: (row["health"], row["http_status"], row["x402_ok"]) for row in
                         conn.execute("SELECT slug, health, http_status, x402_ok FROM services")}
            self.assertEqual(found, {
                "quotes": ("ok", 402, 1), "free": ("degraded", 404, 0), "served": ("ok", 200, 0)})
            self.assertEqual(sorted(asked), [
                "https://free.example.test/pay", "https://quotes.example.test/pay"])


if __name__ == "__main__":
    unittest.main()