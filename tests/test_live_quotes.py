"""Live 402 quotes outrank directory copies.

A seller pricing per task (Hermes, 2026-11-27) states its prices only in the
402s its POST endpoints answer, and those name a sibling resource
(/task?task=sentiment). x402scan kept a three-week-old copy and overwrote our
listing with it every night. Now:
- verify_x402 asks every advertised resource (POST with the descriptor's
  probe_body, or an empty one when it declares none) and accepts a same-origin
  resource in the challenge;
- reverify prices the listing from those quotes and stamps live_quote_at;
- upsert_service keeps the quoted fields unless the incoming copy is newer.
"""

import base64
import json
import time
import unittest
from contextlib import closing, contextmanager
from unittest.mock import patch

import httpx

from directory import bazaar, crawlers, db, public_http, reverify_x402
from test_ingestion_pipeline import TemporaryDatabaseTestCase

ORIGIN = "https://seller.example"
PAY_TO = "0x37239DF5f8ffE8541657624726e0ffc517B38C57"
ASSET = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
PRICES = {"summarize": "5000", "code_review": "30000", "csv_to_json": "10000"}

DESCRIPTOR = {
    "x402Version": 2,
    "resources": [ORIGIN + "/task"],
    "endpoints": [
        {"path": "/task", "method": "POST",
         "probe_body": {"task": "summarize", "prompt": "test"}},
        {"path": "/code_review", "method": "POST", "probe_body": {"prompt": "test"}},
        {"path": "/csv_to_json", "method": "POST", "probe_body": {"prompt": "test"}},
        {"path": "/no_body", "method": "POST"},
    ],
}


def _challenge(task, resource_host=ORIGIN):
    obj = {"x402Version": 2,
           "resource": {"url": f"{resource_host}/task?task={task}"},
           "accepts": [{"scheme": "exact", "network": "eip155:8453",
                        "amount": PRICES[task], "asset": ASSET, "payTo": PAY_TO,
                        "maxTimeoutSeconds": 60,
                        "extra": {"name": "USD Coin", "version": "2"}}]}
    return {"PAYMENT-REQUIRED": base64.b64encode(json.dumps(obj).encode()).decode()}


def _handler(resource_host=ORIGIN, seen=None):
    def handle(request):
        path = request.url.path
        if seen is not None:
            seen.append((request.method, path, request.content))
        if path in ("/.well-known/x402", "/.well-known/x402.json"):
            return httpx.Response(200, json=DESCRIPTOR)
        if request.method == "GET":
            return httpx.Response(405)
        task = path.strip("/")
        if task == "task":
            task = json.loads(request.content).get("task")
        if task not in PRICES:
            return httpx.Response(404)
        return httpx.Response(402, headers=_challenge(task, resource_host), json={})
    return handle


@contextmanager
def _online(handler):
    def client_factory(**kwargs):
        kwargs["transport"] = public_http.PublicTransport(
            resolver=lambda host, port: ["93.184.216.34"],
            inner=httpx.MockTransport(handler))
        return httpx.Client(**kwargs)
    crawlers._QUOTE_CACHE.clear()
    crawlers._WK_CACHE.clear()
    with patch("directory.crawlers.public_http.client", side_effect=client_factory), \
         patch("directory.crawlers._host_safety", return_value="public"):
        yield


def _verify(handler):
    with _online(handler):
        return crawlers.verify_x402(ORIGIN + "/task")


# A seller whose listing sits at a free address (/a2a) and whose paid POST routes say, in
# their own 402, what they are and how to call them. Its catalogue promises more than
# /clean does and says more than /count's 402 does (HumanMirror Clean JSON, 2026-12-18).
OWN = {"/clean": "Repairs trailing commas in JSON; rejects other malformed syntax.",
       "/count": "Counts the words of a text."}
CATALOGUE = {"/clean": "Fix invalid JSON and malformed agent responses.",
             "/count": "Counts the words of a text. Returns the number and the ten most frequent words."}


def _describing_site(own=OWN, catalogue=CATALOGUE):
    descriptor = {"x402Version": 2, "resources": [
        {"url": ORIGIN + path, "method": "POST", "description": catalogue.get(path)} for path in own]}

    def handle(request):
        path = request.url.path
        if path in ("/.well-known/x402", "/.well-known/x402.json"):
            return httpx.Response(200, json=descriptor)
        if request.method != "POST" or path not in own:
            return httpx.Response(200, json={"name": "free"})
        return httpx.Response(402, json={
            "x402Version": 2, "resource": {"url": ORIGIN + path, "description": own[path]},
            "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": "10000",
                         "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}],
            "extensions": {"bazaar": {"info": {"input": {
                "type": "http", "method": "POST", "bodyType": "json", "body": {"input": path}}}}}})
    return handle


# A seller whose descriptor lists bare addresses, without methods (Hidden Price, 2026-12-19). /report
# takes GET; /plan takes only POST and says so in its 405; /strict checks its input before it quotes;
# /gone answers nothing; /put-only allows another method.
BARE_PRICES = {"/report": "9000", "/plan": "3000000"}
BARE_WORDS = {"/report": "One filing report.", "/plan": "Plans orders across suppliers."}


def _bare_site(paths=("/report", "/plan", "/strict", "/gone", "/put-only"), seen=None, entries=None):
    descriptor = {"version": 1, "resources": entries if entries is not None else [ORIGIN + p for p in paths]}

    def quote(path):
        return httpx.Response(402, json={
            "x402Version": 2, "resource": {"url": ORIGIN + path, "description": BARE_WORDS[path]},
            "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": BARE_PRICES[path],
                         "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]})

    def handle(request):
        path, method = request.url.path, request.method
        if seen is not None:
            seen.append((method, path, request.content))
        if path in ("/.well-known/x402", "/.well-known/x402.json"):
            return httpx.Response(200, json=descriptor) if path.endswith("x402") else httpx.Response(404)
        if path == "/report":
            return quote(path) if method == "GET" else httpx.Response(405, headers={"Allow": "GET"})
        if path == "/plan":
            return quote(path) if method == "POST" else httpx.Response(405, headers={"Allow": "POST, HEAD"})
        if path == "/strict":
            return httpx.Response(400, json={"error": "lines is required"}) if method == "POST" else httpx.Response(404)
        if path == "/put-only":
            return httpx.Response(405, headers={"Allow": "PUT"})
        return httpx.Response(404)
    return handle


# A seller whose descriptor lists its two paid POST routes twice: bare addresses under `resources`, the
# same two under `endpoints` with method, description and probe_body (Plutonus, 2026-12-21). /search is
# metered (x402 `upto`), wants its declared body before it quotes and says nothing of itself in its 402;
# /check has a fixed price and describes itself.
TWICE_WORDS = {"/search": "Search public posts across up to 20 keywords.", "/check": "Verify a redirect."}
CHECK_402_WORDS = "Follows redirects and compares the final URL with the expected target."


def _twice_site(entries=None):
    descriptor = {"version": 1, "resources": [ORIGIN + "/search", ORIGIN + "/check"], "endpoints": [
        {"path": "/search", "method": "POST", "description": TWICE_WORDS["/search"],
         "probe_body": {"keyword": "tea", "max_results": 1}},
        {"path": "/check", "method": "POST", "description": TWICE_WORDS["/check"],
         "probe_body": {"source_url": "https://example.com/"}}]}
    if entries is not None:
        descriptor = {"version": 1, "resources": entries}

    def quote(path, scheme, amount, words):
        return httpx.Response(402, json={
            "x402Version": 2, "resource": {"url": ORIGIN + path, "description": words},
            "accepts": [{"scheme": scheme, "network": "eip155:8453", "amount": amount,
                         "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]})

    def handle(request):
        path, method = request.url.path, request.method
        if path in ("/.well-known/x402", "/.well-known/x402.json"):
            return httpx.Response(200, json=descriptor) if path.endswith("x402") else httpx.Response(404)
        if path == "/search":
            if method != "POST":
                return httpx.Response(404)
            if not json.loads(request.content or b"{}").get("keyword"):
                return httpx.Response(400, json={"error": "INVALID_BODY"})
            return quote(path, "upto", "2500", "")
        if path == "/check":
            return (quote(path, "exact", "3000", CHECK_402_WORDS) if method == "POST"
                    else httpx.Response(405, headers={"Allow": "POST"}))
        return httpx.Response(200, json={"name": "free"})
    return handle


class VerifyLiveQuotesTests(unittest.TestCase):
    def test_the_address_being_verified_is_the_verified_one_wherever_the_descriptor_lists_it(self):
        def read(path):
            with _online(_twice_site()):
                return crawlers.verify_x402(ORIGIN + path)

        for path, verified, amount in (("/check", "/check", 0.003),    # listed second: its own terms, not /search's
                                       ("/search", "/search", 0.0025),
                                       ("/a2a", "/search", 0.0025)):    # a free address: the first route that quotes
            with self.subTest(path=path):
                out = read(path)
                self.assertEqual((out["status"], out["verified_url"]), ("verified", ORIGIN + verified))
                self.assertEqual(out["payment"]["max_amount_usdc"], amount)
                self.assertEqual(sorted(q["amount_usdc"] for q in out["live_quotes"]), [0.0025, 0.003])
                self.assertTrue(out["live_quotes_complete"])

    def test_every_advertised_post_is_quoted(self):
        seen = []
        out = _verify(_handler(seen=seen))
        self.assertEqual(out["status"], "verified")
        self.assertEqual(out["verified_url"], ORIGIN + "/task")
        amounts = sorted(q["amount_usdc"] for q in out["live_quotes"])
        self.assertEqual(amounts, [0.005, 0.01, 0.03])
        posts = [(m, p, b) for m, p, b in seen if m == "POST"]
        self.assertIn(("POST", "/code_review"), [(m, p) for m, p, _ in posts])
        self.assertIn(("POST", "/no_body", b"{}"), posts)  # no probe_body: an empty one
        self.assertFalse(out["live_quotes_complete"])   # /no_body quoted nothing: the span only widens

    def test_named_methods_beyond_the_allowance_are_asked_when_the_guessed_gets_quote_nothing(self):
        # One descriptor lists bare addresses, the other the same addresses as POST.
        paths = ["/tool/%d" % i for i in range(crawlers.LIVE_QUOTE_MAX + 1)]
        challenge = {"accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": "5000",
                                  "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]}

        def site(get_quotes, seen):
            def handle(request):
                path = request.url.path
                seen.append((request.method, path))
                if path == "/.well-known/x402":
                    return httpx.Response(200, json={"version": 1, "resources": [ORIGIN + p for p in paths]})
                if path == "/.well-known/x402.json":
                    return httpx.Response(200, json={"x402Version": 2, "resources": [
                        {"url": ORIGIN + p, "method": "POST"} for p in paths]})
                if request.method == "GET" and not (get_quotes and path.startswith("/tool/")):
                    return httpx.Response(200, json={"name": "a tool", "method": "POST"})
                return httpx.Response(402, json={"x402Version": 2, "resource": {"url": ORIGIN + path}, **challenge})
            return handle

        asked = lambda seen: [m for m, p in seen if p.startswith("/tool/")]  # noqa: E731
        seen = []
        out = _verify(site(False, seen))  # every GET answers 200 with a description: the POSTs get their turn
        self.assertEqual((out["status"], out["verified_url"]), ("verified", ORIGIN + "/tool/0"))
        self.assertEqual(len(out["live_quotes"]), crawlers.LIVE_QUOTE_MAX)
        self.assertEqual(asked(seen), ["GET"] * crawlers.LIVE_QUOTE_MAX + ["POST"] * crawlers.LIVE_QUOTE_MAX)
        self.assertFalse(out["live_quotes_complete"])
        seen = []
        out = _verify(site(True, seen))  # the GETs quote: nothing more is asked, as before
        self.assertEqual((out["status"], out["verified_url"]), ("verified", ORIGIN + "/tool/0"))
        self.assertEqual(asked(seen), ["GET"] * crawlers.LIVE_QUOTE_MAX)

    def test_a_bare_address_that_refuses_get_is_asked_once_by_post(self):
        def read(handler):
            with _online(handler):
                return crawlers.verify_x402(ORIGIN + "/report")

        seen = []
        out = read(_bare_site(seen=seen))
        self.assertEqual((out["status"], out["verified_url"]), ("verified", ORIGIN + "/report"))
        self.assertEqual([(q["url"], q["method"], q["amount_usdc"]) for q in out["live_quotes"]],
                         [(ORIGIN + "/report", "GET", 0.009), (ORIGIN + "/plan", "POST", 3.0)])
        self.assertEqual(out["live_quotes"][1]["description"], BARE_WORDS["/plan"])
        self.assertEqual([a["amount"] for a in out["live_quotes"][1]["accepts"]], ["3000000"])
        # One empty POST each for the addresses that refused GET with 404/405; none where GET quoted,
        # none where the 405 allows only another method.
        self.assertEqual(sorted((p, b) for m, p, b in seen if m == "POST"),
                         [("/gone", b"{}"), ("/plan", b"{}"), ("/strict", b"{}")])
        # /strict exists and wants input first: its price is not known, so the span may only widen.
        self.assertFalse(out["live_quotes_complete"])
        self.assertIn(f"advertised resource {ORIGIN}/strict answers an unpaid POST with 400: "
                      f"it checks its input before asking for payment", out["evidence"])
        # Without it every advertised resource that answers was quoted: /gone and /put-only change nothing.
        out = read(_bare_site(paths=("/report", "/plan", "/gone", "/put-only")))
        self.assertTrue(out["live_quotes_complete"])
        self.assertEqual(sorted(q["amount_usdc"] for q in out["live_quotes"]), [0.009, 3.0])

    def test_a_route_that_describes_itself_to_get_and_charges_on_post_is_verified(self):
        # Satport, 2026-12-29: its four routes answer GET with a free description and an unpaid POST with a 402, and
        # its descriptor lists the bare addresses. Its submission was refused: "no 402 challenge from endpoint".
        def site(listed, seen):
            def handle(request):
                path, method = request.url.path, request.method
                seen.append((method, path))
                if path == "/.well-known/x402" and listed:
                    return httpx.Response(200, json={"version": 1, "resources": [ORIGIN + p for p in listed]})
                if path.startswith("/.well-known/"):
                    return httpx.Response(404)
                if method == "GET":
                    return httpx.Response(200, json={"method": "POST", "price": "0.01"})
                if path == "/down":
                    raise httpx.ConnectError("refused")
                if path not in BARE_PRICES:
                    return httpx.Response(405)
                return httpx.Response(402, json={
                    "x402Version": 2, "resource": {"url": ORIGIN + path, "description": BARE_WORDS[path]},
                    "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": BARE_PRICES[path],
                                 "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]})
            return handle

        def read(path, listed=(), **kwargs):
            seen = []
            with _online(site(listed, seen)):
                return crawlers.verify_x402(ORIGIN + path, **kwargs), [p for m, p in seen if m == "POST"]

        out, posts = read("/plan", listed=("/report", "/plan", "/free"))
        self.assertEqual((out["status"], out["verified_url"]), ("verified", ORIGIN + "/plan"))
        self.assertEqual([(q["url"], q["method"], q["amount_usdc"]) for q in out["live_quotes"]],
                         [(ORIGIN + "/report", "POST", 0.009), (ORIGIN + "/plan", "POST", 3.0)])
        self.assertTrue(out["live_quotes_complete"])
        self.assertEqual(posts, ["/report", "/plan", "/free"])  # once each, and the address itself not again
        out, posts = read("/plan")  # no descriptor: the address itself is asked
        self.assertEqual((out["status"], out["verified_url"], out["endpoint_http"]),
                         ("verified", ORIGIN + "/plan", {"get": 200, "post": 402}))
        for path in ("/free", "/down"):  # nothing to pay there: the finding is the one it was
            out, posts = read(path)
            self.assertEqual((out["status"], out["evidence"], out["endpoint_http"], posts),
                             ("rejected", ["no /.well-known/x402 and no 402 challenge from endpoint"], {"get": 200}, [path]))
        # The daily pass over MCP and A2A endpoints does not ask those for a price.
        for table, asked in (("mcp_servers", []), ("a2a_agents", []), ("services", ["/plan"])):
            seen = []
            with _online(site((), seen)):
                verdict = reverify_x402._probe({"table": table, "endpoint": ORIGIN + "/plan"})["verdict"]
            self.assertEqual((verdict["status"], [p for m, p in seen if m == "POST"]),
                             ("verified" if asked else "rejected", asked))

    def test_an_address_that_refuses_get_is_asked_by_post(self):
        """2027-01-01: 38 listings wanted a login or an input on GET, or answered it with a 402 without terms, and quoted on POST."""
        terms = {"x402Version": 2, "resource": {"url": ORIGIN + "/task"}, "accepts": [
            {"scheme": "exact", "network": "eip155:8453", "amount": "5000", "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]}

        def site(get, post, posts, headers=None):
            def handle(request):
                if request.url.path != "/task":
                    return httpx.Response(404)
                if request.method == "POST":
                    posts.append(request.content)
                    return httpx.Response(post, json=terms if post == 402 else {"error": "no"})
                return httpx.Response(get, json={"error": "Use POST /task"}, headers=headers)
            return handle

        for get in (400, 401, 402, 403, 422):
            with self.subTest(get=get):
                posts = []
                out = _verify(site(get, 402, posts))
                self.assertEqual((out["status"], out["verified_url"], out["endpoint_http"], out["payment"]["method"], posts),
                                 ("verified", ORIGIN + "/task", {"get": get, "post": 402}, "POST", [b"{}"]))
                # What POST is refused as well says nothing new: the finding is the one it was.
                with _online(site(get, 401, posts)):
                    asked, unasked = (crawlers.verify_x402(ORIGIN + "/task", ask_post=ask) for ask in (True, False))
                self.assertEqual((asked, len(posts)), (unasked, 2))
        posts = []   # a hosting platform's notice that the site is switched off is not a refusal of GET
        _verify(site(402, 402, posts, {"x-vercel-error": "DEPLOYMENT_DISABLED"}))
        self.assertEqual(posts, [])

    def test_a_bare_address_also_listed_with_its_method_is_not_asked_twice(self):
        seen = []
        entries = [ORIGIN + "/plan", {"url": ORIGIN + "/plan", "method": "POST"}]
        with _online(_bare_site(seen=seen, entries=entries)):
            out = crawlers.verify_x402(ORIGIN + "/plan")
        self.assertEqual([(q["url"], q["method"]) for q in out["live_quotes"]], [(ORIGIN + "/plan", "POST")])
        self.assertEqual(len([1 for m, p, _ in seen if (m, p) == ("POST", "/plan")]), 1)

    def test_a_route_template_is_the_verified_address_only_when_nothing_else_quotes(self):
        template, plain = "/score/{address}", "/trending"

        def site(advertised, quoting):
            descriptor = {"x402Version": 2,
                          "endpoints": [{"path": path, "method": "GET"} for path in advertised]}

            def handle(request):
                path = request.url.path
                if path in ("/.well-known/x402", "/.well-known/x402.json"):
                    return httpx.Response(200, json=descriptor)
                if request.method != "GET" or path not in quoting:
                    return httpx.Response(404)
                return httpx.Response(402, json={
                    "x402Version": 2, "resource": {"url": ORIGIN + path},
                    "accepts": [{"scheme": "exact", "network": "eip155:8453", "amount": "5000",
                                 "asset": ASSET, "payTo": PAY_TO, "maxTimeoutSeconds": 60}]})
            return handle

        for advertised, quoting, expected in (
                ((template, plain), (template, plain), plain),
                ((plain, template), (template, plain), plain),
                ((template, plain), (template,), template)):
            with self.subTest(advertised=advertised, quoting=quoting):
                out = _verify(site(advertised, quoting))
                self.assertEqual(out["status"], "verified")
                self.assertEqual(out["verified_url"], ORIGIN + expected)
                self.assertEqual(len(out["live_quotes"]), len(quoting))

    def test_the_result_says_what_the_address_itself_answered(self):
        def site(get, post=None, down=False):
            def handle(request):
                if down:
                    raise httpx.ConnectError("refused")
                if request.url.path != "/task":
                    return httpx.Response(404)
                return httpx.Response(get if request.method == "GET" else post)
            return handle

        gone = _verify(site(404, 404))
        self.assertEqual((gone["status"], gone["endpoint_http"]), ("uncertain", {"get": 404, "post": 404}))
        self.assertEqual(gone["evidence"],
                         [f"endpoint {ORIGIN}/task answers GET with 404 and an unpaid empty POST with 404"])
        for get in (200, 502):  # the sentence is the same for a web page and for a broken server
            out = _verify(site(get))
            self.assertEqual((out["status"], out["endpoint_http"]), ("rejected", {"get": get}))
            self.assertEqual(out["evidence"], ["no /.well-known/x402 and no 402 challenge from endpoint"])
        down = _verify(site(0, down=True))
        self.assertEqual(down["evidence"], ["no x402 evidence; network errors during probe"])
        self.assertNotIn("endpoint_http", down)

    def test_foreign_resource_in_challenge_is_refused(self):
        out = _verify(_handler(resource_host="https://relay.example"))
        self.assertNotEqual(out["status"], "verified")
        self.assertFalse(out.get("live_quotes"))

    def test_strict_matching_unchanged_by_default(self):
        obj = {"resource": {"url": ORIGIN + "/task?task=x"}}
        self.assertFalse(crawlers._challenge_matches_url(obj, ORIGIN + "/sentiment"))
        self.assertTrue(crawlers._challenge_matches_url(obj, ORIGIN + "/sentiment", True))
        rel = {"resource": {"url": "/task?task=x"}}
        self.assertTrue(crawlers._challenge_matches_url(rel, ORIGIN + "/sentiment", True))

    def test_the_same_resource_written_over_plain_http_or_relatively_matches(self):
        url = ORIGIN + "/sentiment"
        plain = "http://seller.example/sentiment"
        for resource in (plain, "/sentiment", "sentiment"):
            for obj in ({"resource": {"url": resource}}, {"accepts": [{"resource": resource}]}):
                with self.subTest(resource=resource, obj=obj):
                    self.assertTrue(crawlers._challenge_matches_url(obj, url))
                    self.assertTrue(crawlers._challenge_matches_url(obj, url, True))
        for resource in ("http://relay.example/sentiment", "http://seller.example:8080/sentiment",
                         "http://seller.example/other", "/other", "http://[bad/sentiment"):
            with self.subTest(resource=resource):
                self.assertFalse(crawlers._challenge_matches_url({"resource": {"url": resource}}, url))
        # Asked over plain HTTP, a challenge naming https is another address.
        self.assertFalse(crawlers._challenge_matches_url({"resource": {"url": url}}, plain))

    def test_a_challenge_may_leave_out_or_add_the_query(self):
        url = ORIGIN + "/pay"
        for resource, asked in ((url, url + "?server=1"), (url + "?request_id=9", url), (url + "/", url)):
            with self.subTest(resource=resource, asked=asked):
                self.assertTrue(crawlers._challenge_matches_url({"resource": {"url": resource}}, asked))
        for resource in (url + "?server=2", ORIGIN + "/pay2", "https://relay.example/pay"):
            with self.subTest(resource=resource):
                self.assertFalse(crawlers._challenge_matches_url({"resource": {"url": resource}}, url + "?server=1"))

    def test_quotes_are_memoised_only_within_a_pass(self):
        seen = []
        with crawlers.memoised_quotes():
            _verify(_handler(seen=seen))
            before = len(seen)
            crawlers._WK_CACHE.clear()
            with patch("directory.crawlers.public_http.client",
                       side_effect=lambda **k: httpx.Client(
                           transport=httpx.MockTransport(_handler(seen=seen)), **k)), \
                 patch("directory.crawlers._host_safety", return_value="public"):
                crawlers.verify_x402(ORIGIN + "/task")
            self.assertEqual([x for x in seen[before:] if x[0] == "POST"], [])
        self.assertEqual(crawlers._QUOTE_CACHE, {})
        before = len(seen)
        _verify(_handler(seen=seen))
        self.assertTrue([x for x in seen[before:] if x[0] == "POST"])

    def test_a_bazaar_example_is_sent_where_a_post_route_wants_input_before_it_quotes(self):
        # Ferryman (2026-12-25): no probe_body; the entry shows its input in a bazaar extension.
        example = {"payTo": "0x1111111111111111111111111111111111111111", "amount": "1.00"}
        terms = {"scheme": "exact", "network": "eip155:8453", "asset": ASSET}

        def entry(path, accepts=True):
            out = {"url": ORIGIN + path, "method": "POST", "extensions": {"bazaar": {"info": {"input": {
                "type": "http", "method": "POST", "bodyType": "json", "body": example}}}}}
            return dict(out, accepts=[terms]) if accepts else out

        seen = []

        def handle(request):
            path = request.url.path
            if path == "/.well-known/x402":
                return httpx.Response(200, json={"resources": [
                    entry("/pay"), entry("/no-terms", accepts=False), entry("/open")]})
            if request.method != "POST":
                return httpx.Response(404)
            body = json.loads(request.content or b"{}")
            seen.append((path, body))
            if path != "/open" and not body:
                return httpx.Response(400, json={"error": "payTo must be an EVM address"})
            return httpx.Response(402, json={"x402Version": 2, "resource": {"url": ORIGIN + path},
                                             "accepts": [dict(terms, amount="1010000", payTo=PAY_TO)]})

        with _online(handle):
            verdict = crawlers.verify_x402(ORIGIN + "/pay")
            quoted = list(seen)
            samples = crawlers.fetch_wellknown_resources(
                ORIGIN + "/pay", live_quotes=verdict["live_quotes"])["resource_samples"]
            health = crawlers.probe_health(ORIGIN + "/pay", ORIGIN + "/.well-known/x402")
        self.assertEqual((verdict["status"], verdict["verified_url"]), ("verified", ORIGIN + "/pay"))
        self.assertEqual(samples[0]["probe_body"], example)
        self.assertEqual((health["status"], health["x402"]), ("ok", True))
        # An entry without payment terms is not sent its example; a route that quotes an empty POST is asked once.
        self.assertEqual([body for path, body in quoted if path == "/no-terms"], [{}])
        self.assertEqual([body for path, body in quoted if path == "/open"], [{}])


class OwnWordsTests(unittest.TestCase):
    def _read(self, handler):
        with _online(handler):
            verdict = crawlers.verify_x402(ORIGIN + "/a2a")
            return verdict, crawlers.fetch_wellknown_resources(
                ORIGIN + "/a2a", live_quotes=verdict.get("live_quotes"))

    def test_every_quoted_resource_says_what_it_is_and_how_to_call_it(self):
        verdict, _ = self._read(_describing_site())
        self.assertEqual((verdict["status"], verdict["verified_url"]), ("verified", ORIGIN + "/clean"))
        self.assertEqual({q["url"]: q["description"] for q in verdict["live_quotes"]},
                         {ORIGIN + path: text for path, text in OWN.items()})
        # Not only the resource that became the verified address.
        self.assertEqual({key: decl["body"] for key, decl in verdict["declared"].items()},
                         {bazaar.key(ORIGIN + path): {"input": path} for path in OWN})

    def test_a_resource_is_described_in_the_words_of_its_own_402(self):
        _, res = self._read(_describing_site())
        clean, count = res["resource_samples"]
        # The catalogue promises more than the route does: the route's words are shown.
        self.assertEqual((clean["description"], clean.get("description_source")), (OWN["/clean"], "402"))
        # The catalogue says what the 402 says, and more: it stays.
        self.assertEqual((count["description"], count.get("description_source")), (CATALOGUE["/count"], None))
        text = res["resources_text"].lower()
        self.assertIn("repairs trailing commas", text)
        self.assertNotIn("malformed agent responses", text)

    def test_a_resource_the_descriptor_does_not_describe_gets_its_402_words(self):
        _, res = self._read(_describing_site(catalogue={}))
        self.assertEqual([(s["description"], s["description_source"]) for s in res["resource_samples"]],
                         [(text, "402") for text in OWN.values()])

    def test_the_descriptor_stays_when_the_402_words_are_not_the_route_s_own(self):
        catalogue = list(CATALOGUE.values())
        described = lambda res: [s.get("description") for s in res["resource_samples"]]  # noqa: E731
        # One text on every route describes the seller, not the route.
        _, res = self._read(_describing_site(own=dict.fromkeys(OWN, "Seller x402 data endpoint")))
        self.assertEqual(described(res), catalogue)
        self.assertFalse(any("description_source" in s for s in res["resource_samples"]))
        with _online(_describing_site()):
            # No quotes at hand (a fold, an owner's descriptor): the descriptor alone, as before.
            self.assertEqual(described(crawlers.fetch_wellknown_resources(ORIGIN + "/a2a")), catalogue)
            # The same address asked by another method is another resource.
            self.assertEqual(described(crawlers.fetch_wellknown_resources(ORIGIN + "/a2a", live_quotes=[
                {"url": ORIGIN + "/clean", "method": "GET", "description": "Lists earlier cleanings."}])),
                catalogue)


    def test_a_bare_address_quoted_by_post_shows_its_method_its_words_and_its_price(self):
        priced = {"scheme": "exact", "network": "eip155:8453", "amount": "7000", "asset": ASSET, "payTo": PAY_TO}
        entries = [ORIGIN + "/report", ORIGIN + "/plan", ORIGIN + "/gone",
                   {"url": ORIGIN + "/report?depth=full", "accepts": [priced]}]
        with _online(_bare_site(entries=entries)):
            verdict = crawlers.verify_x402(ORIGIN + "/report")
            res = crawlers.fetch_wellknown_resources(ORIGIN + "/report", live_quotes=verdict["live_quotes"])
            unread = crawlers.fetch_wellknown_resources(ORIGIN + "/report")
        report, plan, gone, full = res["resource_samples"]
        self.assertEqual((plan["method"], plan["description"], plan["description_source"]),
                         ("POST", BARE_WORDS["/plan"], "402"))
        self.assertEqual(([a["amount"] for a in plan["accepts"]], plan["accepts_source"]), (["3000000"], "402"))
        # GET was the guess and it quoted: no method is claimed for it, its terms are its 402's.
        self.assertNotIn("method", report)
        self.assertEqual(([a["amount"] for a in report["accepts"]], report["accepts_source"]), (["9000"], "402"))
        # Nothing quoted: nothing is added. Terms the descriptor states itself stay as they are.
        self.assertEqual(gone, {"url": ORIGIN + "/gone", "kind": "x402-resource"})
        self.assertEqual((full["accepts"], full.get("accepts_source")), ([priced], None))
        # Without quotes at hand (a fold, an owner's descriptor) the list is the descriptor alone, as before.
        self.assertEqual(unread["resource_samples"][:3],
                         [{"url": ORIGIN + path, "kind": "x402-resource"} for path in ("/report", "/plan", "/gone")])
        from directory.db import _apply_resource_prices
        listing = {"resource_samples": res["resource_samples"], "price_min": 0.009, "price_max": 0.009}
        _apply_resource_prices(listing)
        self.assertEqual([s.get("price_usd") for s in listing["resource_samples"]], [0.009, 3.0, None, 0.007])


class ListedTwiceTests(unittest.TestCase):
    def _read(self, handler, quotes=True):
        with _online(handler):
            verdict = crawlers.verify_x402(ORIGIN + "/check") if quotes else {}
            return crawlers.fetch_wellknown_resources(ORIGIN + "/check", live_quotes=verdict.get("live_quotes"))

    def test_an_address_listed_twice_keeps_what_its_fuller_entry_says(self):
        res = self._read(_twice_site())
        self.assertEqual(res["resource_count"], 2)
        search, check = res["resource_samples"]
        # /search says nothing of itself in its 402: the descriptor's words, from the second entry.
        self.assertEqual((search["url"], search["method"], search["description"], search.get("description_source")),
                         (ORIGIN + "/search", "POST", TWICE_WORDS["/search"], None))
        self.assertEqual([(a["scheme"], a["amount"]) for a in search["accepts"]], [("upto", "2500")])
        # /check does: its 402 still outranks the descriptor.
        self.assertEqual((check["method"], check["description"], check["description_source"]),
                         ("POST", CHECK_402_WORDS, "402"))
        self.assertIn("up to 20 keywords", res["resources_text"])
        # Read without quotes, both carry the method and the words their fuller entries give.
        self.assertEqual([(s["method"], s["description"]) for s in self._read(_twice_site(), quotes=False)["resource_samples"]],
                         [("POST", TWICE_WORDS["/search"]), ("POST", TWICE_WORDS["/check"])])

    def test_a_post_route_keeps_the_declared_body_it_quoted_for(self):
        with _online(_twice_site()):
            verdict = crawlers.verify_x402(ORIGIN + "/check")
        self.assertEqual({q["url"]: q.get("probe_body") for q in verdict["live_quotes"]},
                         {ORIGIN + "/search": {"keyword": "tea", "max_results": 1},
                          ORIGIN + "/check": {"source_url": "https://example.com/"}})
        search, check = self._read(_twice_site())["resource_samples"]
        # /search answers 400 without this body: the call shown for it needs it.
        self.assertEqual(search["probe_body"], {"keyword": "tea", "max_results": 1})
        self.assertEqual(check["probe_body"], {"source_url": "https://example.com/"})
        # Read without quotes, nothing shows that the body gets a 402: it is not kept.
        self.assertEqual([s.get("probe_body") for s in self._read(_twice_site(), quotes=False)["resource_samples"]],
                         [None, None])

    def test_a_body_is_kept_only_where_it_was_declared_sent_and_answered(self):
        big = {"text": "x" * crawlers.EXAMPLE_BODY_MAX}
        entries = [{"url": ORIGIN + "/check", "method": "POST", "probe_body": big},     # too large to show
                   {"url": ORIGIN + "/plain", "method": "POST"},                        # declares none
                   {"url": ORIGIN + "/empty", "method": "POST", "probe_body": {}},      # declares an empty one
                   {"url": ORIGIN + "/search", "method": "POST", "probe_body": {"max_results": 1}}]  # not answered
        site = _twice_site(entries=entries)

        def handle(request):
            if request.url.path in ("/plain", "/empty"):
                request = httpx.Request(request.method, ORIGIN + "/check", content=request.content)
            return site(request)
        by_path = {s["url"][len(ORIGIN):]: s for s in self._read(handle)["resource_samples"]}
        self.assertEqual({path: s.get("probe_body", "none") for path, s in by_path.items()},
                         {"/check": "none", "/plain": "none", "/empty": {}, "/search": "none"})
        self.assertEqual([by_path[p]["accepts_source"] for p in ("/check", "/plain", "/empty")], ["402"] * 3)

    def test_two_methods_of_one_address_are_not_merged(self):
        entries = [{"url": ORIGIN + "/check", "method": "GET"},
                   {"url": ORIGIN + "/check", "method": "POST", "description": "The POST call."}]
        sample, = self._read(_twice_site(entries=entries), quotes=False)["resource_samples"]
        self.assertEqual((sample["method"], sample.get("description")), ("GET", None))


class ReverifyOwnWordsTests(TemporaryDatabaseTestCase):
    COPY = {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/a2a",
            "source": "x402scan", "source_id": "o1", "resource_count": 2, "resources_text": "gone | an old copy",
            "resource_samples": [{"url": ORIGIN + "/clean", "description": "an old copy"},
                                 {"url": ORIGIN + "/gone"}]}

    def _row(self):
        with closing(db.connect()) as c:
            return dict(c.execute("SELECT * FROM services WHERE slug='seller-scan'").fetchone())

    def test_a_listing_at_a_free_address_follows_its_origin_and_keeps_what_was_read(self):
        from directory import reverify_x402
        clean, count = bazaar.key(ORIGIN + "/clean"), bazaar.key(ORIGIN + "/count")
        with db.writer() as c:
            db.upsert_service(c, json.loads(json.dumps(self.COPY)))
            listing = c.execute("SELECT id FROM services WHERE slug='seller-scan'").fetchone()[0]
            c.execute("UPDATE services SET health='ok' WHERE id=?", (listing,))
            db.merge_service_declarations(c, listing, {clean: {
                "type": "http", "method": "POST", "body_type": "json",
                "body": {"example": "replace with task input"}}}, "cdp-bazaar")
        with _online(_describing_site()):
            reverify_x402.reverify(targets=("services",), workers=1)
        row = self._row()
        # Verified through /clean, not at its own address: the list is refreshed all the same.
        self.assertEqual([(s["url"], s["description"]) for s in json.loads(row["resource_samples"])],
                         [(ORIGIN + "/clean", OWN["/clean"]), (ORIGIN + "/count", CATALOGUE["/count"])])
        self.assertIn("repairs trailing commas", row["resources_text"].lower())
        # Each route's own example replaces the feed's copy of it.
        self.assertEqual({key: (entry["source"], entry["decl"]["body"])
                          for key, entry in json.loads(row["declared"]).items()},
                         {clean: ("challenge", {"input": "/clean"}), count: ("challenge", {"input": "/count"})})
        # The directory's nightly copy does not put its own list back.
        with db.writer() as c:
            db.upsert_service(c, json.loads(json.dumps(self.COPY)))
        after = self._row()
        self.assertEqual((after["resource_samples"], after["resources_text"]),
                         (row["resource_samples"], row["resources_text"]))


    def test_the_span_and_the_list_include_a_bare_address_that_only_takes_post(self):
        from directory import reverify_x402
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/report",
                                  "source": "x402scan", "source_id": "o1", "price_min": 0.009, "price_max": 0.009,
                                  "payment": {"pay_to": PAY_TO, "max_amount_usdc": 0.009}})
            c.execute("UPDATE services SET health='ok' WHERE slug='seller-scan'")
        with _online(_bare_site(paths=("/report", "/plan", "/gone"))):
            reverify_x402.reverify(targets=("services",), workers=1)
        row = self._row()
        self.assertEqual((row["price_min"], row["price_max"]), (0.009, 3.0))
        self.assertEqual([(s["url"], s.get("method"), s.get("description")) for s in json.loads(row["resource_samples"])],
                         [(ORIGIN + "/report", None, BARE_WORDS["/report"]), (ORIGIN + "/plan", "POST", BARE_WORDS["/plan"]),
                          (ORIGIN + "/gone", None, None)])

    def test_a_listing_at_the_second_paid_route_keeps_its_own_terms_and_the_span_of_both(self):
        from directory import reverify_x402
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/check",
                                  "source": "x402scan", "source_id": "o1", "price_min": 0.003, "price_max": 0.003,
                                  "payment": {"pay_to": PAY_TO, "max_amount_usdc": 0.003}})
            c.execute("UPDATE services SET health='ok' WHERE slug='seller-scan'")
        with _online(_twice_site()):
            reverify_x402.reverify(targets=("services",), workers=1)
        row = self._row()
        self.assertEqual((row["price_min"], row["price_max"]), (0.0025, 0.003))
        self.assertEqual((json.loads(row["payment"])["scheme"], json.loads(row["payment"])["max_amount_usdc"]),
                         ("exact", 0.003))
        self.assertIsNotNone(row["live_quote_at"])
        self.assertIn("up to 20 keywords", row["resources_text"])
        # On the page the metered route is a ceiling and the fixed one is not.
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from directory import routes
        app = FastAPI()
        app.include_router(routes.router)
        page = " ".join(TestClient(app).get("/services/seller-scan").text.split())
        self.assertIn("$0.0025–$0.003 USDC", page)
        self.assertIn("Includes metered prices", page)
        self.assertIn("up to $0.0025 / call · metered", page)
        self.assertIn("> $0.003 / call <", page)
        # Each route shows the body its descriptor declares: /search answers 400 without it.
        import html
        page = html.unescape(page)
        self.assertIn('example input: <code class="mono break-all text-slate-700">{"keyword": "tea", "max_results": 1}</code>', page)
        self.assertIn('--data \'{"source_url":"https://example.com/"}\'', page)
        self.assertIn("declares for an unpaid request to this address", page)
        self.assertEqual([s.get("probe_body") for s in json.loads(row["resource_samples"])],
                         [{"keyword": "tea", "max_results": 1}, {"source_url": "https://example.com/"}])

    def test_a_listing_read_when_yesterday_s_pass_ended_is_read_again_today(self):
        from directory import reverify_x402
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/task",
                                  "source": "x402scan", "source_id": "o1",
                                  "payment": {"pay_to": PAY_TO, "max_amount_usdc": 0.005}})
            c.execute("UPDATE services SET health='ok', x402_ok=1, descriptor_checked_at=? "
                      "WHERE slug='seller-scan'", (int(time.time()) - 21 * 3600,))
        with closing(db.connect()) as c:
            self.assertEqual([t["slug"] for t in reverify_x402._gather(c, ("services",), None, False)],
                             ["seller-scan"])


class SitePriceTests(TemporaryDatabaseTestCase):
    """A listing at a free address of its site costs what the site's own menu says, not what a directory said."""
    FORMER, PARTNER = "0x" + "cd" * 20, "0x" + "ab" * 20

    def copy(self, path):
        """A directory's copy of the listing at `path`."""
        return {"slug": "seller" + path.replace("/", "-"), "name": "Seller", "url": ORIGIN + path, "source": "x402scan",
                "source_id": path, "price_min": 0.25, "price_max": 0.25,
                "payment": {"pay_to": self.FORMER, "network": "eip155:8453", "max_amount_usdc": 0.25}}

    def after_the_pass(self, paths, payees=(PAY_TO, PAY_TO)):
        menu = {"/a": ("10000", payees[0]), "/b": ("50000", payees[1])}

        def handle(request):
            if request.url.path == "/.well-known/x402":
                return httpx.Response(200, json={"x402Version": 2, "resources": [ORIGIN + p for p in menu]})
            if request.url.path not in menu:
                return httpx.Response(200, json={"name": "free"})
            amount, payee = menu[request.url.path]
            return httpx.Response(402, json={"x402Version": 2, "accepts": [_accept(amount, payTo=payee)]})

        with db.writer() as c:
            for path in paths:
                db.upsert_service(c, self.copy(path))
            c.execute("UPDATE services SET health='ok'")
        with _online(handle):
            reverify_x402.reverify(targets=("services",), workers=1)
        with db.writer() as c:
            for path in paths:      # the directory's next nightly copy
                db.upsert_service(c, self.copy(path))
            rows = {r["url"][len(ORIGIN):]: (r["price_min"], r["price_max"], json.loads(r["payment"])["pay_to"])
                    for r in c.execute("SELECT * FROM services")}
        return {path: rows[path] for path in paths}

    def test_the_home_page_and_the_only_listing_of_a_site_follow_its_menu(self):
        self.assertEqual(self.after_the_pass(["/"]), {"/": (0.01, 0.05, PAY_TO)})
        with db.writer() as c:
            c.execute("DELETE FROM services")
        self.assertEqual(self.after_the_pass(["/docs"]), {"/docs": (0.01, 0.05, PAY_TO)})

    def test_one_of_several_listings_of_a_site_does_not(self):
        self.assertEqual(self.after_the_pass(["/", "/docs"]),
                         {"/": (0.01, 0.05, PAY_TO), "/docs": (0.25, 0.25, self.FORMER)})

    def test_a_menu_that_pays_several_sellers_sets_the_price_only(self):
        self.assertEqual(self.after_the_pass(["/"], payees=(PAY_TO, self.PARTNER)), {"/": (0.01, 0.05, self.FORMER)})


def _accept(amount, **over):
    return {"scheme": "exact", "network": "eip155:8453", "amount": str(amount), "asset": ASSET,
            "payTo": PAY_TO, "maxTimeoutSeconds": 60, **over}


def _own_site(accepts, descriptor=None):
    """/pay asks for `accepts`; nothing else answers, and the descriptor is there only when given."""
    def handle(request):
        if request.url.path == "/pay":
            return httpx.Response(402, json={"x402Version": 2, "accepts": accepts})
        if request.url.path == "/.well-known/x402" and descriptor is not None:
            return httpx.Response(200, json=descriptor)
        return httpx.Response(404)
    return handle


class OwnQuotePriceTests(TemporaryDatabaseTestCase):
    """12-29: a listing whose site has no descriptor had its own 402 kept as payment terms and not as its
    price. 559 showed no price at all, 141 one a directory had copied (cheaptokens.ai: $1 shown, $5 charged)."""

    def _list(self, **row):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/pay",
                                  "source": "x402scan", "source_id": "o1", **json.loads(json.dumps(row))})
            c.execute("UPDATE services SET health='ok' WHERE slug='seller-scan'")

    def _read(self, handler):
        with _online(handler):
            reverify_x402.reverify(targets=("services",), workers=1)
        return self._row()

    def _row(self):
        with closing(db.connect()) as c:
            return dict(c.execute("SELECT * FROM services WHERE slug='seller-scan'").fetchone())

    def test_the_only_address_of_a_site_without_a_descriptor_costs_what_its_402_says(self):
        copy = {"price_min": 0.01, "price_max": 0.01, "resource_count": 1, "resource_samples": [
            {"url": ORIGIN + "/pay", "kind": "x402-resource", "accepts": [_accept(10000)]}]}
        for listed in ({}, copy):
            with self.subTest(listed=listed):
                self._list(**listed)
                row = self._read(_own_site([_accept(50000)]))
                self.assertEqual((row["price_min"], row["price_max"]), (0.05, 0.05))
                self.assertIsNotNone(row["live_quote_at"])
                self._list(**copy)   # the directory's nightly copy does not put its price back
                shown = db.row_to_dict(self._row())
                self.assertEqual((shown["price_min"], shown["price_max"]), (0.05, 0.05))
                self.assertEqual([s["price_usd"] for s in shown["resource_samples"]], [0.05])
                with db.writer() as c:
                    c.execute("DELETE FROM services")

    def test_other_resources_a_directory_lists_keep_what_it_says_they_cost(self):
        own = {"url": ORIGIN + "/pay", "kind": "x402-resource", "accepts": [_accept(20000)]}
        other = {"url": ORIGIN + "/other", "kind": "x402-resource"}
        priced = {**other, "accepts": [_accept(5000)]}
        for samples, count, on_file, read in (
                ([own, priced], 2, (0.005, 0.02), (0.005, 0.1)),
                ([other], 47, (0.15, 0.15), (0.1, 0.15)),
                ([other], 47, (None, None), (0.1, 0.1))):
            with self.subTest(on_file=on_file):
                self._list(price_min=on_file[0], price_max=on_file[1], resource_count=count, resource_samples=samples)
                row = self._read(_own_site([_accept(100000)]))
                self.assertEqual((row["price_min"], row["price_max"]), read)
                with db.writer() as c:
                    c.execute("DELETE FROM services")

    def test_a_directory_goes_on_pricing_the_other_resources_and_not_the_listing_s_own_address(self):
        samples = [{"url": ORIGIN + path, "kind": "x402-resource", "accepts": [_accept(amount)]}
                   for path, amount in (("/pay", 20000), ("/other", 5000))]
        self._list(price_min=0.005, price_max=0.02, resource_count=2, resource_samples=samples)
        self._read(_own_site([_accept(100000)]))
        samples[1]["accepts"] = [_accept(7000)]
        self._list(price_min=0.007, price_max=0.02, resource_count=2, resource_samples=samples)
        self.assertEqual((self._row()["price_min"], self._row()["price_max"]), (0.007, 0.1))
        shown = db.row_to_dict(self._row())
        self.assertEqual([s["price_usd"] for s in shown["resource_samples"]], [0.1, 0.007])
        self.assertEqual((shown["price_min"], shown["price_max"]), (0.007, 0.1))

    def test_a_directory_does_not_price_a_token_that_has_no_dollar_price(self):
        """12-30: a testnet token and a mistyped contract, "$0.25" from x402scan every night, none after noon."""
        copy = {"price_min": 0.25, "price_max": 0.25}
        menu = {"x402Version": 2, "resources": [{"url": ORIGIN + "/pay", "method": "GET"}]}
        self._list(**copy)
        self._read(_own_site([_accept(250000, asset="0x036CbD53842c5426634e7929541eC2318f3dCF7e")], menu))
        self._list(**copy)
        self.assertEqual((self._row()["price_min"], self._row()["price_max"]), (None, None))
        with db.writer() as c:
            c.execute("UPDATE services SET descriptor_checked_at=NULL")   # a day later the contract is put right
        self._read(_own_site([_accept(250000)], menu))
        self._list(**copy)
        self.assertEqual((self._row()["price_min"], self._row()["price_max"]), (0.25, 0.25))

    def test_what_noon_wrote_stays_when_a_directory_writes_the_same_copy_again(self):
        """12-30: the price of such a listing, and its currency, went back and forth between the two every day."""
        own = {"url": ORIGIN + "/pay", "kind": "x402-resource", "accepts": [_accept(20000)]}
        other = {"url": ORIGIN + "/other", "kind": "x402-resource"}
        fields = ("price_min", "price_max", "currency", "payment", "live_quote_at")
        priced = {"price_min": 0.005, "price_max": 0.02, "resource_count": 2,
                  "resource_samples": [own, {**other, "accepts": [_accept(5000)]}]}
        unasked = {"price_min": 0.15, "price_max": 0.15, "resource_count": 47, "resource_samples": [other]}
        for copy, span in ((priced, (0.005, 0.1)), (unasked, (0.1, 0.15)),
                           ({**unasked, "price_min": None, "price_max": None}, (0.1, 0.1)),
                           # awesome-x402 states no prices: on 2026-12-31 its crawl ended at the first such row
                           ({k: v for k, v in unasked.items() if "price" not in k}, (0.1, 0.1)),
                           ({**priced, "source_updated_at": 2 ** 33}, (0.005, 0.1))):
            with self.subTest(copy=copy):
                self._list(**copy)
                noon = self._read(_own_site([_accept(100000)]))
                self.assertEqual((noon["price_min"], noon["price_max"], noon["currency"]), (*span, "USDC"))
                with db.writer() as c:
                    c.execute("DELETE FROM listing_changes")
                    c.execute("UPDATE services SET descriptor_checked_at=NULL")   # a day later
                self._list(**copy)
                self.assertEqual([self._row()[f] for f in fields], [noon[f] for f in fields])
                with closing(db.connect()) as c:
                    self.assertEqual([r[0] for r in c.execute("SELECT field FROM listing_changes")], [])
                self._read(_own_site([_accept(300000)]))   # a new price of its own replaces the old one by the next copy
                self._list(**copy)
                self.assertEqual(self._row()["price_max"], 0.3)
                with db.writer() as c:
                    c.execute("DELETE FROM services")

    def test_the_call_shown_for_an_address_that_quotes_on_post_only_is_a_post(self):
        from directory import cards
        copy = {"resource_count": 1, "resource_samples": [{"url": ORIGIN + "/pay", "kind": "x402-resource"}]}
        for descriptor in (None, {"x402Version": 2, "resources": [ORIGIN + "/pay"]}):
            def site(request):
                if request.url.path == "/pay":
                    if request.method == "POST":
                        return httpx.Response(402, json={"x402Version": 2, "accepts": [_accept(50000)]})
                    return httpx.Response(405)
                if descriptor and request.url.path == "/.well-known/x402":
                    return httpx.Response(200, json=descriptor)
                return httpx.Response(404)

            with self.subTest(descriptor=descriptor):
                self._list(**copy)
                self._read(site)
                with db.writer() as c:   # what names no method, a directory's copy of the resources, is on file
                    c.execute("UPDATE services SET resource_samples=?", (json.dumps(copy["resource_samples"]),))
                row = db.row_to_dict(self._row())
                self.assertEqual(cards.address_request(row), (ORIGIN + "/pay", "POST", "{}"))
                call = cards.build_call_template(row)["http_x402"]
                self.assertIn("curl -sS -i -X POST", call["curl_probe"])
                self.assertIn("names no method", call["method_hint"])
                with db.writer() as c:
                    c.execute("DELETE FROM services")

    def test_a_site_that_sends_other_paths_to_its_docs_is_still_verified_at_the_paid_one(self):
        away = httpx.Response(302, headers={"location": "https://docs.seller.example/"})
        menu = {"x402Version": 2, "resources": [{"url": ORIGIN + "/moved", "method": "GET"}, {"url": ORIGIN + "/pay", "method": "GET"}]}

        def site(paid, descriptor):
            def handle(request):
                path = request.url.path
                if path == "/pay" and paid:
                    return httpx.Response(402, json={"x402Version": 2, "accepts": [_accept(50000)]})
                return httpx.Response(200, json=descriptor) if descriptor and path == "/.well-known/x402" else away
            return handle

        for name, registered, paid, descriptor, status in (
                ("nothing but the paid address is on this host", "/pay", True, None, "verified"),
                ("one advertised route moved away", "/pay", True, menu, "verified"),
                ("a root that moved, its paid route here", "/", True, menu, "verified"),
                ("the registered address itself moved", "/pay", False, None, "rejected")):
            with self.subTest(name), _online(site(paid, descriptor)):
                verdict = crawlers.verify_x402(ORIGIN + registered)
                self.assertEqual((verdict["status"], verdict.get("verified_url"), bool(verdict.get("unsafe_url"))),
                                 (status, ORIGIN + "/pay" if paid else None, not paid))

    def test_a_menu_that_did_not_quote_only_widens(self):
        self._list()
        row = self._read(_own_site([_accept(50000)], {"x402Version": 2, "resources": [
            {"url": ORIGIN + "/report", "method": "GET", "accepts": [_accept(1000000)]}]}))
        self.assertEqual((row["price_min"], row["price_max"]), (0.05, 1.0))

    def test_every_size_one_402_sells_counts(self):
        self._list()
        row = self._read(_own_site([_accept(50000000), _accept(100000000), _accept(300000000)]))
        self.assertEqual((row["price_min"], row["price_max"]), (50.0, 300.0))

    def test_a_call_is_priced_by_whichever_way_to_pay_has_a_known_dollar_value(self):
        token = _accept(10 ** 16, network="eip155:56", asset="0xcE24439F2D9C6a2289F741120FE202248B666666")
        mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
        solana = _accept(8000, network="solana", asset=mint, payTo=mint)
        robinhood = _accept(3300, network="eip155:4663", asset="0x5fc5360D0400a0Fd4f2af552ADD042D716F1d168")
        avalanche = _accept(300000, network="eip155:43114", asset="0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E")
        # Arc's own coin has 18 decimals and its USDC contract 6: a seller wrote 0.01 the first way (10 billion dollars).
        arc = _accept(10 ** 16, network="eip155:5042", asset="0x3600000000000000000000000000000000000000")
        for accepts, usd in (([token, _accept(20000)], 0.02), ([solana], 0.008), ([robinhood], 0.0033),
                             ([avalanche], 0.3), ([arc, _accept(10000)], 0.01), ([token], None)):
            with self.subTest(accepts=accepts):
                payment = crawlers._extract_payment({"x402Version": 2, "accepts": accepts})
                self.assertEqual((payment["network"], payment["max_amount_usdc"]), (accepts[0]["network"], usd))
                shown = {"url": ORIGIN + "/pay", "live_quote_at": 1, "payment": payment}
                db._apply_resource_prices(shown)
                self.assertEqual((shown.get("price_min"), shown.get("price_max")), (usd, usd))
                self.assertTrue(crawlers._valid_payment(payment))


class LiveSpanTests(unittest.TestCase):
    def test_span_only_counts_the_listing_payee(self):
        from directory.reverify_x402 import _live_span
        quotes = [{"amount_usdc": 0.005, "pay_to": PAY_TO.lower()},
                  {"amount_usdc": 0.03, "pay_to": PAY_TO},
                  {"amount_usdc": 9.0, "pay_to": "0xother"},
                  {"amount_usdc": None, "pay_to": PAY_TO}]
        self.assertEqual(_live_span(quotes, PAY_TO), (0.005, 0.03))
        self.assertIsNone(_live_span([], PAY_TO))


class X402scanTimestampTests(unittest.TestCase):
    def test_iso_epoch(self):
        self.assertEqual(crawlers._iso_epoch("2026-11-04T08:12:54.741Z"), 1793779974)
        self.assertIsNone(crawlers._iso_epoch("not a date"))
        self.assertIsNone(crawlers._iso_epoch(None))


class UpsertKeepsLiveQuoteTests(TemporaryDatabaseTestCase):
    LIVE_AT = 1_800_000_000

    def _seed(self):
        with db.writer() as c:
            db.upsert_service(c, {
                "slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/task",
                "source": "x402scan", "source_id": "o1",
                "price_min": 0.005, "price_max": 0.03,
                "payment": {"pay_to": PAY_TO, "max_amount_usdc": 0.005}})
            c.execute("UPDATE services SET live_quote_at=? WHERE slug='seller-scan'",
                      (self.LIVE_AT,))

    def _crawl(self, updated_at):
        with db.writer() as c:
            db.upsert_service(c, {
                "slug": "seller-scan", "name": "Seller (stale title)",
                "url": ORIGIN + "/base64", "source": "x402scan", "source_id": "o1",
                "price_min": 0.02, "price_max": 0.10,
                "payment": {"pay_to": PAY_TO, "price_min_usd": 0.02},
                "source_updated_at": updated_at})
        with closing(db.connect()) as c:
            return dict(c.execute("SELECT * FROM services WHERE slug='seller-scan'"
                                  ).fetchone())

    def test_a_route_template_is_not_kept_as_the_second_address(self):
        def write(mcp_url):
            with db.writer() as c:
                db.upsert_service(c, {"slug": "seller-scan", "name": "Seller", "url": ORIGIN + "/task",
                                      "source": "x402scan", "source_id": "o1", "mcp_url": mcp_url})
            with closing(db.connect()) as c:
                return c.execute("SELECT mcp_url FROM services WHERE slug='seller-scan'").fetchone()[0]

        self.assertEqual(write(ORIGIN + "/mcp"), ORIGIN + "/mcp")
        for template in (ORIGIN + "/x402/screen/:address", ORIGIN + "/api/mcp/{tenant_slug}",
                         ORIGIN + "/mcp/%7Bserver_id%7D"):
            with self.subTest(template=template):
                self.assertIsNone(write(template))  # the listing stays, the field goes
                self.assertEqual(write(ORIGIN + "/mcp"), ORIGIN + "/mcp")

    def test_a_guessed_mcp_address_is_only_the_sites_listed_server(self):
        def write(guess, source_id="o1"):
            with db.writer() as c:
                db.upsert_service(c, {"slug": "seller-" + source_id, "name": "Seller",
                                      "url": ORIGIN + "/task/" + source_id, "source": "x402scan",
                                      "source_id": source_id, "mcp_url": guess, "_mcp_url_guessed": True})
                return c.execute("SELECT mcp_url FROM services WHERE source_id=?", (source_id,)).fetchone()[0]

        def server(path, health):
            with db.writer() as c:
                db.upsert_mcp_server(c, {"slug": path.strip("/").replace("/", "-"), "name": path,
                                         "endpoint_url": ORIGIN + path, "transport": "streamable-http",
                                         "source": "mcp-registry", "source_id": path})
                c.execute("UPDATE mcp_servers SET health=? WHERE source_id=?", (health, path))

        # Neither the site root nor a paid route is an MCP address, and nothing is listed to put there.
        self.assertIsNone(write(ORIGIN))
        self.assertIsNone(write(ORIGIN + "/v1/mcp-safety"))
        server("/old/mcp", "down")
        server("/mcp", "ok")
        self.assertEqual(write(ORIGIN), ORIGIN + "/mcp")
        server("/other/mcp", "ok")
        self.assertEqual(write(ORIGIN + "/other/mcp"), ORIGIN + "/mcp")  # the listing keeps the link it has
        self.assertIsNone(write(ORIGIN, "o2"))  # two servers: which one is not known
        self.assertEqual(write(ORIGIN + "/old/mcp", "o3"), ORIGIN + "/old/mcp")  # a listed server by its address

    def test_older_copy_keeps_live_quote(self):
        self._seed()
        row = self._crawl(self.LIVE_AT - 86400 * 20)
        self.assertEqual((row["price_min"], row["price_max"]), (0.005, 0.03))
        self.assertEqual(row["url"], ORIGIN + "/task")
        self.assertEqual(json.loads(row["payment"])["max_amount_usdc"], 0.005)
        self.assertEqual(row["name"], "Seller (stale title)")   # not a quoted field

    def test_undated_copy_keeps_live_quote(self):
        self._seed()
        row = self._crawl(None)
        self.assertEqual((row["price_min"], row["price_max"]), (0.005, 0.03))

    def test_newer_copy_replaces_it(self):
        self._seed()
        row = self._crawl(self.LIVE_AT + 60)
        self.assertEqual((row["price_min"], row["price_max"]), (0.02, 0.10))
        self.assertEqual(row["url"], ORIGIN + "/base64")

    def test_no_live_quote_behaves_as_before(self):
        with db.writer() as c:
            db.upsert_service(c, {"slug": "seller-scan", "name": "Seller",
                                  "url": ORIGIN + "/task", "source": "x402scan",
                                  "source_id": "o1", "price_min": 0.005})
        row = self._crawl(None)
        self.assertEqual(row["price_min"], 0.02)


if __name__ == "__main__":
    unittest.main()
