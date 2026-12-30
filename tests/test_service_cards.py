import json
import shlex
import time
import unittest

from directory import bazaar, cards


class ServiceCardCurrencyTests(unittest.TestCase):
    def test_call_template_uses_actual_currency(self):
        template = cards.build_call_template({
            "url": "https://example.test/pay",
            "price_min": 0.02,
            "currency": "USDT0",
            "http_status": 402,
        })
        self.assertIn("0.02 USDT0/call", template["http_x402"]["curl_probe"])
        self.assertNotIn("USDC", template["http_x402"]["curl_probe"])

    def test_call_template_uses_advertised_get_method(self):
        template = cards.build_call_template({
            "url": "https://example.test/pay",
            "resource_samples": [{
                "url": "https://example.test/pay", "method": "GET",
            }],
        })
        self.assertEqual(template["http_x402"]["method"], "GET")
        self.assertIn("-X GET", template["http_x402"]["curl_probe"])

    def test_sibling_resource_cannot_replace_primary_url_or_method(self):
        template = cards.build_call_template({
            "url": "https://example.test/v1/ping",
            "resource_samples": [
                {"url": "https://example.test/v1/probe", "method": "GET"},
                {"url": "https://example.test/v1/ping", "method": "POST"},
            ],
        })
        self.assertEqual(template["http_x402"]["url"], "https://example.test/v1/ping")
        self.assertEqual(template["http_x402"]["method"], "POST")

    def test_primary_query_identity_is_not_taken_from_a_sibling(self):
        template = cards.build_call_template({
            "url": "https://example.test/v1/ping?tenant=one",
            "resource_samples": [{"url": "https://example.test/v1/ping?tenant=two", "method": "POST"}],
        })
        self.assertEqual(template["http_x402"]["url"], "https://example.test/v1/ping?tenant=one")
        self.assertEqual(template["http_x402"]["method"], "GET")

    def test_explicit_primary_call_info_wins_without_using_sibling_metadata(self):
        template = cards.build_call_template({
            "url": "https://example.test/v1/ping",
            "call_info": {"primary_url": "https://example.test/v1/ping", "method": "POST"},
            "resource_samples": [{"url": "https://example.test/v1/probe", "method": "GET"}],
        })
        self.assertEqual(template["http_x402"]["url"], "https://example.test/v1/ping")
        self.assertEqual(template["http_x402"]["method"], "POST")

    def test_service_card_does_not_invent_usdc_currency(self):
        card = cards.build_service_card({
            "slug": "mixed", "name": "Mixed", "url": "https://example.test",
            "price_min": 0.001, "price_max": 3.0,
            "currency": None, "payment": {},
        })
        self.assertNotIn("currency", card["payment"])

    def test_row_currency_wins_over_stale_payment_currency(self):
        card = cards.build_service_card({
            "slug": "entropy", "name": "Entropy",
            "url": "https://example.test/signal",
            "price_min": 0.02, "price_max": 0.02,
            "currency": "USDT0", "payment": {"currency": None},
        })
        self.assertEqual(card["payment"]["currency"], "USDT0")

    def test_fresh_call_fields_win_over_stale_call_info(self):
        card = cards.build_service_card({
            "slug": "entropy", "name": "Entropy",
            "url": "https://example.test/signal",
            "resource_count": 1,
            "resource_samples": [{
                "url": "https://example.test/signal", "method": "GET",
            }],
            "call_info": {"resource_count": 0},
        })
        self.assertEqual(card["call"]["resource_count"], 1)
        self.assertEqual(card["call"]["template"]["http_x402"]["method"], "GET")

    def test_nested_resource_count_is_fallback_when_top_level_missing(self):
        card = cards.build_service_card({
            "slug": "nested", "name": "Nested", "url": "https://example.test",
            "resource_count": None,
            "call_info": {"resource_count": 3},
        })
        self.assertEqual(card["call"]["resource_count"], 3)

    def test_payment_falls_back_to_nested_chains_and_facilitator(self):
        card = cards.build_service_card({
            "slug": "nested", "name": "Nested", "url": "https://example.test",
            "payment": {"chains": ["base"], "facilitator": "https://fac.example"},
        })
        self.assertEqual(card["payment"]["chains"], ["base"])
        self.assertEqual(card["payment"]["facilitator"], "https://fac.example")

    def test_pending_owner_fields_are_not_active_call_information(self):
        card = cards.build_service_card({
            'url': 'https://example.test/ping',
            'owner_declaration': {'version': 1, 'revision': 'private-revision', 'status': 'pending',
                'primary_url': 'https://example.test/ping', 'fields': {'method': 'POST', 'price_usdc': 0.003}},
        })
        self.assertEqual(card['call']['template']['http_x402']['method'], 'GET')
        self.assertEqual(card['interface_declaration']['status'], 'pending')
        self.assertNotIn('owner_declaration', card)
        self.assertNotIn('fields', card['interface_declaration'])
        self.assertNotIn('private-revision', str(card))

    def test_matching_empty_post_probe_has_json_body_but_sibling_does_not(self):
        row = {'url': 'https://example.test/ping', 'http_status': 402, 'resource_samples': [
            {'url': 'https://example.test/ping', 'method': 'POST', 'probe_body': {}},
        ]}
        self.assertIn("--data '{}'", cards.build_call_template(row)['http_x402']['curl_probe'])
        row['resource_samples'][0]['url'] = 'https://example.test/sibling'
        self.assertNotIn('--data', cards.build_call_template(row)['http_x402']['curl_probe'])

    def test_primary_alias_order_does_not_choose_an_arbitrary_method(self):
        samples = [{'url': 'https://example.test/ping', 'method': value} for value in ('GET', 'POST')]
        row = {'url': 'https://example.test/ping', 'resource_samples': samples}
        first = cards.build_call_template(row)
        row['resource_samples'] = list(reversed(samples))
        self.assertEqual(cards.build_call_template(row), first)
        self.assertIn('fallback', first['http_x402']['method_hint'])

    def test_probe_url_is_shell_quoted_not_double_quote_interpolated(self):
        probe = cards.build_call_template({'url': 'https://example.test/ping?q=$(touch+bad)'})['http_x402']['curl_probe']
        self.assertIn("'https://example.test/ping?q=$(touch+bad)'", probe)

    def test_nonempty_primary_post_body_is_in_curl_without_enabling_health_probe(self):
        body = {'intent': 'Compare document extraction APIs', 'country': 'US'}
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/pay', 'method': 'POST',
            'probe_body': body, 'input_example': dict(reversed(list(body.items()))),
        }}
        probe = cards.build_call_template(row)['http_x402']['curl_probe']
        tokens = shlex.split(probe, comments=True)
        self.assertEqual(json.loads(tokens[tokens.index('--data') + 1]), body)
        self.assertEqual(tokens[tokens.index('-H') + 1], 'Content-Type: application/json')
        self.assertEqual(cards.primary_http_request(row), {
            'url': row['url'], 'method': 'POST', 'method_known': True, 'empty_post_probe': False,
            'quoted_empty_post': False, 'declared': None,
        })

    def test_matching_resource_post_example_is_used(self):
        body = {'intent': 'Find a provider', 'constraints': {'minAlternatives': 1}}
        row = {'url': 'https://example.test/pay', 'resource_samples': [
            {'url': 'https://example.test/pay', 'method': 'POST', 'input_example': body},
        ]}
        tokens = shlex.split(cards.build_call_template(row)['http_x402']['curl_probe'], comments=True)
        self.assertEqual(json.loads(tokens[tokens.index('--data') + 1]), body)

    def test_the_descriptors_body_for_a_post_route_is_in_the_example_and_named_as_such(self):
        body = {'keyword': '防晒', 'max_results': 1}
        row = {'url': 'https://example.test/search', 'http_status': 402, 'resource_samples': [
            {'url': 'https://example.test/search', 'method': 'POST', 'probe_body': body},
            {'url': 'https://example.test/check', 'method': 'POST', 'probe_body': {'source_url': 'https://example.com/'}},
        ]}
        tpl = cards.build_call_template(row)['http_x402']
        tokens = shlex.split(tpl['curl_probe'], comments=True)
        self.assertEqual((tokens[tokens.index('-X') + 1], tokens[tokens.index('-X') + 2]), ('POST', row['url']))
        self.assertEqual(json.loads(tokens[tokens.index('--data') + 1]), body)
        self.assertIn("seller's descriptor (/.well-known/x402) declares", tpl['note'])
        self.assertEqual(tpl['example'], {'url': row['url'], 'method': 'POST', 'basis': 'availability_check'})
        # The health probe does not take it for an empty-body probe, and the daily address check does not send it.
        self.assertFalse(cards.primary_http_request(row)['empty_post_probe'])
        self.assertIsNone(cards.unconfirmed_address_request(dict(row, http_status=400)))
        # An empty body is how an owner-verified POST address is asked; it is no example to explain.
        empty = {'url': row['url'], 'http_status': 402,
                 'resource_samples': [{'url': row['url'], 'method': 'POST', 'probe_body': {}}]}
        tpl_empty = cards.build_call_template(empty)['http_x402']
        self.assertIn("--data '{}'", tpl_empty['curl_probe'])
        self.assertNotIn('note', tpl_empty)
        self.assertIsNone(cards.descriptor_probe(empty, row['url']))
        self.assertEqual(cards.descriptor_probe(row, row['url']), body)
        # A body recorded some other way is not called the descriptor's.
        owner = {'url': 'https://example.test/search', 'http_status': 402, 'call_info': {
            'primary_url': 'https://example.test/search', 'method': 'POST', 'input_example': body}}
        self.assertNotIn('note', cards.build_call_template(owner)['http_x402'])
        # A listing at a free address: the route the example moves to brings its body along.
        free = dict(row, url='https://example.test/a2a', http_status=200, health_checked=1797114604)
        tpl = cards.build_call_template(free)['http_x402']
        tokens = shlex.split(tpl['curl_probe'], comments=True)
        self.assertEqual((tokens[tokens.index('-X') + 2], json.loads(tokens[tokens.index('--data') + 1])),
                         ('https://example.test/search', body))
        self.assertIn('calls a paid route this origin advertises instead', tpl['note'])
        # The route quoted for that body when the descriptor was read: the example says what to expect.
        self.assertIn('# expect HTTP 402 Payment Required', tpl['curl_probe'])
        self.assertEqual(tpl['example']['basis'], 'descriptor')

    def test_sibling_and_mismatched_call_info_cannot_supply_post_body(self):
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/other', 'method': 'POST', 'input_example': {'other': True},
        }, 'resource_samples': [
            {'url': 'https://example.test/pay', 'method': 'POST'},
            {'url': 'https://example.test/other', 'method': 'POST', 'input_example': {'other': True}},
        ]}
        self.assertNotIn('--data', cards.build_call_template(row)['http_x402']['curl_probe'])

    def test_get_does_not_receive_recorded_json_body(self):
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/pay', 'method': 'GET', 'input_example': {'intent': 'example'},
        }, 'resource_samples': [
            {'url': 'https://example.test/pay', 'method': 'POST', 'input_example': {'intent': 'example'}},
        ]}
        probe = cards.build_call_template(row)['http_x402']['curl_probe']
        self.assertIn('-X GET', probe)
        self.assertNotIn('--data', probe)

    def test_query_scoped_sibling_body_does_not_match_primary(self):
        row = {'url': 'https://example.test/pay?tenant=one', 'http_status': 402, 'call_info': {
            'primary_url': 'https://example.test/pay?tenant=one', 'method': 'POST',
        }, 'resource_samples': [
            {'url': 'https://example.test/pay?tenant=two', 'method': 'POST', 'input_example': {'intent': 'other tenant'}},
        ]}
        self.assertNotIn('--data', cards.build_call_template(row)['http_x402']['curl_probe'])

    def test_conflicting_primary_examples_are_not_selected_by_order(self):
        samples = [{'url': 'https://example.test/pay', 'method': 'POST', 'input_example': {'intent': value}}
                   for value in ('first', 'second')]
        row = {'url': 'https://example.test/pay', 'resource_samples': samples}
        first = cards.build_call_template(row)
        self.assertNotIn('--data', first['http_x402']['curl_probe'])
        row['resource_samples'] = list(reversed(samples))
        self.assertEqual(cards.build_call_template(row), first)

    def test_json_body_shell_quoting_round_trips_special_characters(self):
        body = {'intent': "Buyer's request; $(touch bad) `bad` \"quoted\"\nnext line", 'items': [False, 0, None]}
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/pay', 'method': 'POST', 'input_example': body,
        }}
        tokens = shlex.split(cards.build_call_template(row)['http_x402']['curl_probe'], comments=True)
        self.assertEqual(json.loads(tokens[tokens.index('--data') + 1]), body)
        self.assertEqual(len(tokens), 10)

    def test_invalid_or_oversized_json_examples_are_not_rendered(self):
        recursive = {}
        recursive['self'] = recursive
        for body in ('already serialized', {'bad': float('nan')}, {'bad': object()}, recursive,
                     {'large': 'value' * 14000}):
            with self.subTest(body_type=type(body).__name__):
                row = {'url': 'https://example.test/pay', 'call_info': {
                    'primary_url': 'https://example.test/pay', 'method': 'POST', 'input_example': body,
                }}
                self.assertNotIn('--data', cards.build_call_template(row)['http_x402']['curl_probe'])

    def test_json_array_examples_are_supported(self):
        body = [{'intent': 'first'}, {'intent': 'second'}]
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/pay', 'method': 'POST', 'input_example': body,
        }}
        tokens = shlex.split(cards.build_call_template(row)['http_x402']['curl_probe'], comments=True)
        self.assertEqual(json.loads(tokens[tokens.index('--data') + 1]), body)

    def test_pending_owner_example_is_not_rendered(self):
        row = {'url': 'https://example.test/pay', 'call_info': {
            'primary_url': 'https://example.test/pay', 'method': 'POST',
        }, 'owner_declaration': {'status': 'pending', 'primary_url': 'https://example.test/pay',
                                 'fields': {'input_example': {'intent': 'unverified'}}}}
        self.assertNotIn('--data', cards.build_call_template(row)['http_x402']['curl_probe'])


LISTING = "https://agent.example.test/api/a2a/"
ROUTE = "https://agent.example.test/api/machine/resolve/"
MCP_ELSEWHERE = "https://agent.example.test/mcp"
ROUTE_DECLARATION = {"type": "http", "method": "POST", "body_type": "json",
                     "body": {"need": "verify this tool call before execution"}}


def _discovery_listing(**changes):
    """A listing whose address is a free endpoint; the paid calls are other routes on the same host."""
    row = {
        "url": LISTING, "http_status": 200, "health_checked": 1797114604,
        "price_min": 0.001, "price_max": 0.001, "currency": "USDC",
        "resource_samples": [
            {"url": ROUTE, "method": "POST"},
            {"url": "https://agent.example.test/api/x402/action-verdict/", "method": "POST"},
        ],
        "declared": {bazaar.key(ROUTE): {"decl": ROUTE_DECLARATION, "source": "challenge", "seen": 1}},
    }
    row.update(changes)
    return row


class CallExampleEvidenceTests(unittest.TestCase):
    """The curl line promises a 402 only where a check or the seller's own declaration shows one."""

    def test_example_moves_to_the_declared_route_when_the_address_did_not_quote(self):
        tpl = cards.build_call_template(_discovery_listing())["http_x402"]
        tokens = shlex.split(tpl["curl_probe"], comments=True)
        self.assertEqual(tokens[tokens.index("-X") + 1], "POST")
        self.assertIn(ROUTE, tokens)
        self.assertNotIn(LISTING, tokens)
        self.assertEqual(json.loads(tokens[tokens.index("--data") + 1]), ROUTE_DECLARATION["body"])
        self.assertIn("# expect HTTP 402 Payment Required (about 0.001 USDC/call)", tpl["curl_probe"])
        self.assertEqual(tpl["example"], {"url": ROUTE, "method": "POST", "basis": "seller_declaration"})
        self.assertEqual(tpl["declared"], ROUTE_DECLARATION)
        self.assertIn("got HTTP 200 at the listing address, not 402", tpl["note"])
        self.assertEqual(tpl["availability_check"], {"http_status": 200, "checked_at": 1797114604})
        self.assertIn("1. Probe " + ROUTE + " ", tpl["flow"][0])
        # the listing address and its method are still what they were
        self.assertEqual((tpl["url"], tpl["method"]), (LISTING, "GET"))

    def test_route_known_only_from_the_descriptor_is_shown_without_the_promise(self):
        tpl = cards.build_call_template(_discovery_listing(declared=None))["http_x402"]
        tokens = shlex.split(tpl["curl_probe"], comments=True)
        self.assertEqual((tokens[tokens.index("-X") + 1], tokens[tokens.index("-X") + 2]), ("POST", ROUTE))
        self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
        self.assertIn("has not confirmed its 402", tpl["curl_probe"])
        self.assertEqual(tpl["example"]["basis"], "descriptor")
        self.assertNotIn("declared", tpl)

    def test_route_price_comes_from_the_route_not_from_the_listing_range(self):
        row = _discovery_listing(price_min=0.001, price_max=0.5)
        self.assertIn("(price advertised in the 402 response)", cards.build_call_template(row)["http_x402"]["curl_probe"])
        row["resource_samples"][0]["price_usd"] = 0.02
        self.assertIn("(about $0.02/call)", cards.build_call_template(row)["http_x402"]["curl_probe"])

    def test_the_listing_address_is_priced_by_itself_when_the_origin_sells_at_several_prices(self):
        row = _discovery_listing(http_status=402, price_min=0.004, price_max=3.0, declared=None, resource_samples=[
            {"url": "https://agent.example.test/plan", "method": "POST", "price_usd": 0.004},
            {"url": LISTING.rstrip("/"), "price_usd": 0.009}])
        probe = lambda: cards.build_call_template(row)["http_x402"]["curl_probe"]  # noqa: E731
        self.assertIn(shlex.quote(LISTING) + "  # expect HTTP 402 Payment Required (about 0.009 USDC/call)", probe())
        # The list gives the address no price of its own: which of the origin's prices it asks is not known.
        del row["resource_samples"][1]["price_usd"]
        self.assertIn("(0.004 to 3.0 USDC/call on this API; the 402 states the price)", probe())
        row["currency"] = None
        self.assertIn("($0.004 to $3.0/call on this API; the 402 states the price)", probe())

    def test_the_listing_address_has_the_price_its_route_is_listed_at_with_an_example_query(self):
        # 2026-12-28: a $9 route listed as /audit?url=... was shown as "about 0.01", the origin's cheapest.
        def probe(url, *samples):
            row = _discovery_listing(url=url, http_status=402, price_min=0.01, price_max=19.0, declared=None,
                                     resource_samples=[{"url": ROUTE, "price_usd": 0.01}] + [
                                         {"url": address, "price_usd": price} for address, price in samples])
            return cards.build_call_template(row)["http_x402"]["curl_probe"]

        audit = "https://agent.example.test/audit"
        several = "(0.01 to 19.0 USDC/call on this API; the 402 states the price)"
        self.assertIn("(about 9.0 USDC/call)", probe(audit, (audit + "?url=https://example.com/docs/", 9.0)))
        self.assertIn("(about 9.0 USDC/call)", probe(audit + "?url=https://a.example/", (audit, 9.0)))
        # Priced by its query: only the very address says which price it asks.
        plans = ((audit + "?plan=pro", 9.0), (audit + "?plan=max", 19.0))
        self.assertIn(several, probe(audit, *plans))
        self.assertIn(several, probe(audit + "?plan=team", plans[0]))
        self.assertIn("(about 19.0 USDC/call)", probe(audit + "?plan=max", *plans))

    def test_a_metered_price_is_named_as_a_ceiling(self):
        probe = lambda row: cards.build_call_template(row)["http_x402"]["curl_probe"]  # noqa: E731
        # A paid route of a listing at a free address.
        row = _discovery_listing(price_min=0.001, price_max=0.5)
        row["resource_samples"][0].update(price_usd=0.0025, price_scheme="upto")
        self.assertIn("(up to $0.0025/call, metered)", probe(row))
        # The listing address itself, where the origin sells at several prices and where it sells at one.
        several = _discovery_listing(http_status=402, price_min=0.0025, price_max=0.003, declared=None, resource_samples=[
            {"url": LISTING.rstrip("/"), "price_usd": 0.0025, "price_scheme": "upto"},
            {"url": "https://agent.example.test/check", "method": "POST", "price_usd": 0.003}])
        self.assertIn("(up to 0.0025 USDC/call, metered)", probe(several))
        one = _discovery_listing(http_status=402, price_min=0.2, price_max=0.2, price_upto="all", declared=None,
                                 resource_samples=[])
        self.assertIn("(up to 0.2 USDC/call, metered)", probe(one))

    def test_address_without_a_usable_route_says_what_the_check_saw(self):
        for samples in ([], [{"url": ROUTE}], [{"url": "https://other.example.test/pay", "method": "POST"}]):
            with self.subTest(samples=samples):
                tpl = cards.build_call_template(_discovery_listing(resource_samples=samples, declared=None))["http_x402"]
                tokens = shlex.split(tpl["curl_probe"], comments=True)
                self.assertEqual(tokens[tokens.index("-X") + 1:], ["GET", LISTING])
                self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
                self.assertIn("# our last availability check got HTTP 200 here, not 402", tpl["curl_probe"])
                self.assertEqual(tpl["example"], {"url": LISTING, "method": "GET", "basis": "not_confirmed"})
                self.assertIn("no other paid route", tpl["note"])

    def test_address_the_seller_advertises_is_not_replaced_by_a_sibling(self):
        row = _discovery_listing()
        row["resource_samples"].insert(0, {"url": LISTING.rstrip("/"), "method": "GET"})
        tpl = cards.build_call_template(row)["http_x402"]
        self.assertIn(shlex.quote(LISTING), tpl["curl_probe"])
        self.assertNotIn(ROUTE, tpl["curl_probe"])
        self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
        self.assertIn("lists this address as a paid resource", tpl["note"])
        self.assertEqual(tpl["example"]["basis"], "not_confirmed")

    def test_evidence_for_the_address_keeps_the_usual_example(self):
        usual = "curl -sS -i -X GET " + shlex.quote(LISTING) + "  # expect HTTP 402 Payment Required (about 0.001 USDC/call)"
        cases = {
            "availability_check": _discovery_listing(http_status=402),
            "live_quote": _discovery_listing(live_quote_at=int(time.time()) - 3600),
            # a live quote also stands for an address our availability check does not request
            "live_quote ": _discovery_listing(live_quote_at=int(time.time()) - 3600, mcp_url=MCP_ELSEWHERE),
        }
        for basis, row in cases.items():
            with self.subTest(basis=basis):
                tpl = cards.build_call_template(row)["http_x402"]
                self.assertEqual(tpl["curl_probe"], usual)
                self.assertEqual(tpl["example"], {"url": LISTING, "method": "GET", "basis": basis.strip()})
                self.assertNotIn("note", tpl)
        declared = {"type": "http", "method": "GET", "query_params": {"q": "btc"}}
        row = _discovery_listing(declared={bazaar.key(LISTING): {"decl": declared, "source": "challenge", "seen": 1}})
        tpl = cards.build_call_template(row)["http_x402"]
        self.assertIn("expect HTTP 402", tpl["curl_probe"])
        self.assertIn(shlex.quote(LISTING + "?q=btc"), tpl["curl_probe"])
        self.assertEqual(tpl["example"]["basis"], "seller_declaration")

    def test_address_we_never_saw_answering_does_not_promise_a_402(self):
        # the availability check of this listing is an MCP handshake at another address
        own = [{"url": LISTING, "method": "GET"}]
        tpl = cards.build_call_template(_discovery_listing(mcp_url=MCP_ELSEWHERE, resource_samples=own, declared=None))["http_x402"]
        self.assertEqual(tpl["curl_probe"], "curl -sS -i -X GET " + shlex.quote(LISTING)
                         + "  # not confirmed: our availability check has not requested this address")
        self.assertEqual(tpl["example"], {"url": LISTING, "method": "GET", "basis": "not_checked"})
        self.assertIn("lists this address as a paid resource", tpl["note"])
        self.assertIn("talks to this listing's MCP endpoint", tpl["note"])
        self.assertNotIn("availability_check", tpl)
        for samples in ([], [{"url": ROUTE}], [{"url": "https://other.example.test/pay", "method": "POST"}]):
            with self.subTest(samples=samples):
                row = _discovery_listing(mcp_url=MCP_ELSEWHERE, resource_samples=samples, declared=None)
                tpl = cards.build_call_template(row)["http_x402"]
                tokens = shlex.split(tpl["curl_probe"], comments=True)
                self.assertEqual(tokens[tokens.index("-X") + 1:], ["GET", LISTING])
                self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
                self.assertEqual(tpl["example"]["basis"], "not_checked")
                self.assertIn("no other paid route", tpl["note"])
        # the same for a check that recorded no HTTP status, and for a listing not checked yet
        no_answer = cards.build_call_template(_discovery_listing(http_status=None, resource_samples=own, declared=None))["http_x402"]
        self.assertIn("# not confirmed: our last availability check recorded no HTTP status here", no_answer["curl_probe"])
        new = cards.build_call_template(_discovery_listing(http_status=None, health_checked=None, resource_samples=own, declared=None))["http_x402"]
        self.assertIn("# not confirmed: our availability check has not requested this address yet", new["curl_probe"])
        self.assertIn("no availability check of the listing address is on record yet", new["note"])

    def test_address_we_never_saw_answering_gives_way_to_a_route_the_seller_lists(self):
        tpl = cards.build_call_template(_discovery_listing(mcp_url=MCP_ELSEWHERE))["http_x402"]
        tokens = shlex.split(tpl["curl_probe"], comments=True)
        self.assertEqual(tokens[tokens.index("-X") + 1:tokens.index("-X") + 3], ["POST", ROUTE])
        self.assertEqual(json.loads(tokens[tokens.index("--data") + 1]), ROUTE_DECLARATION["body"])
        self.assertIn("# expect HTTP 402 Payment Required (about 0.001 USDC/call)", tpl["curl_probe"])
        self.assertEqual(tpl["example"], {"url": ROUTE, "method": "POST", "basis": "seller_declaration"})
        self.assertEqual(tpl["declared"], ROUTE_DECLARATION)
        self.assertIn("We have not seen what the listing address answers", tpl["note"])
        self.assertIn("does not list it as a paid resource", tpl["note"])
        self.assertNotIn("got HTTP", tpl["note"])
        self.assertEqual((tpl["url"], tpl["method"]), (LISTING, "GET"))
        # a route known only by its method is shown without the promise
        tpl = cards.build_call_template(_discovery_listing(mcp_url=MCP_ELSEWHERE, declared=None))["http_x402"]
        self.assertIn(ROUTE, tpl["curl_probe"])
        self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
        self.assertEqual(tpl["example"]["basis"], "descriptor")

    def test_address_the_seller_writes_with_the_other_trailing_slash_is_called_the_sellers_way(self):
        listing = ROUTE.rstrip("/")
        row = _discovery_listing(url=listing, mcp_url=MCP_ELSEWHERE)
        tpl = cards.build_call_template(row)["http_x402"]
        tokens = shlex.split(tpl["curl_probe"], comments=True)
        self.assertEqual(tokens[tokens.index("-X") + 1:tokens.index("-X") + 3], ["POST", ROUTE])
        self.assertEqual(json.loads(tokens[tokens.index("--data") + 1]), ROUTE_DECLARATION["body"])
        self.assertIn("# expect HTTP 402 Payment Required (about 0.001 USDC/call)", tpl["curl_probe"])
        self.assertEqual(tpl["example"], {"url": ROUTE, "method": "POST", "basis": "seller_declaration"})
        self.assertEqual(tpl["declared"], ROUTE_DECLARATION)
        self.assertIn("(" + ROUTE + "); the two differ only by the trailing slash", tpl["note"])
        self.assertEqual((tpl["url"], tpl["method"]), (listing, "GET"))
        # the seller's form known only by its method: called that way, without the promise
        tpl = cards.build_call_template(_discovery_listing(url=listing, mcp_url=MCP_ELSEWHERE, declared=None))["http_x402"]
        self.assertIn("-X POST " + ROUTE + " ", tpl["curl_probe"])
        self.assertNotIn("expect HTTP 402", tpl["curl_probe"])
        # the seller lists the listing's own form too: nothing to replace
        row["resource_samples"].append({"url": listing, "method": "GET"})
        self.assertIsNone(cards.seller_form(row, listing))
        tpl = cards.build_call_template(row)["http_x402"]
        self.assertEqual(tpl["example"], {"url": listing, "method": "GET", "basis": "not_checked"})
        self.assertIn("# not confirmed:", tpl["curl_probe"])
        # an address the check did see is not touched by this rule
        seen = cards.build_call_template(_discovery_listing(url=listing))["http_x402"]
        self.assertEqual(seen["example"]["basis"], "not_confirmed")
        self.assertIn("got HTTP 200 here, not 402", seen["curl_probe"])

    def test_a_redirect_at_an_address_the_seller_writes_with_the_other_slash_gives_way_to_the_sellers_form(self):
        listing = ROUTE.rstrip("/")
        tpl = cards.build_call_template(_discovery_listing(url=listing, http_status=308))["http_x402"]
        tokens = shlex.split(tpl["curl_probe"], comments=True)
        self.assertEqual(tokens[tokens.index("-X") + 1:tokens.index("-X") + 3], ["POST", ROUTE])
        self.assertEqual(tpl["example"], {"url": ROUTE, "method": "POST", "basis": "seller_declaration"})
        self.assertIn("got a redirect (HTTP 308) at the listing address as written", tpl["note"])
        self.assertIn("(" + ROUTE + "), which differs only by the trailing slash", tpl["note"])
        self.assertEqual((tpl["url"], tpl["method"]), (listing, "GET"))

    def test_the_checks_own_request_to_the_address_decides(self):
        usual = "curl -sS -i -X GET " + shlex.quote(LISTING)
        probed = 1797114604      # health_checked of the fixture

        def template(**changes):
            return cards.build_call_template(_discovery_listing(
                mcp_url=MCP_ELSEWHERE, resource_samples=[{"url": LISTING, "method": "GET"}], declared=None,
                **changes))["http_x402"]

        tpl = template(address_status=402, address_checked=probed + 300)
        self.assertEqual(tpl["curl_probe"], usual + "  # expect HTTP 402 Payment Required (about 0.001 USDC/call)")
        self.assertEqual(tpl["example"], {"url": LISTING, "method": "GET", "basis": "availability_check"})
        self.assertEqual(tpl["availability_check"], {"http_status": 402, "checked_at": probed + 300})
        self.assertNotIn("note", tpl)
        tpl = template(address_status=404, address_checked=probed)
        self.assertEqual(tpl["curl_probe"], usual + "  # our last availability check got HTTP 404 here, not 402")
        self.assertEqual(tpl["example"]["basis"], "not_confirmed")
        self.assertEqual(tpl["availability_check"], {"http_status": 404, "checked_at": probed})
        # asked, no HTTP answer
        tpl = template(address_status=None, address_checked=probed + 300)
        self.assertEqual(tpl["curl_probe"], usual + "  # not confirmed: our last availability check got no HTTP answer here")
        self.assertEqual(tpl["example"]["basis"], "not_checked")
        self.assertIn("got no HTTP answer from the listing address", tpl["note"])
        self.assertNotIn("availability_check", tpl)
        # the answer of the round before still stands; an older one does not
        tpl = template(address_status=402, address_checked=probed - 86400)
        self.assertEqual(tpl["example"]["basis"], "availability_check")
        tpl = template(address_status=402, address_checked=probed - cards.ADDRESS_CHECK_FRESH - 1)
        self.assertEqual(tpl["curl_probe"], usual + "  # not confirmed: our availability check has not requested this address")
        # a 402 the health probe got at the address itself outranks an earlier answer
        tpl = cards.build_call_template(_discovery_listing(
            http_status=402, address_status=200, address_checked=probed - 86400))["http_x402"]
        self.assertEqual(tpl["example"]["basis"], "availability_check")
        self.assertEqual(tpl["availability_check"], {"http_status": 402, "checked_at": probed})
        # it also settles what a probe that began with HEAD left open, and brings a moved example home
        tpl = cards.build_call_template(_discovery_listing(
            resource_samples=[], declared=None, address_status=402, address_checked=probed + 300))["http_x402"]
        self.assertEqual(tpl["curl_probe"], usual + "  # expect HTTP 402 Payment Required (about 0.001 USDC/call)")
        self.assertEqual(tpl["availability_check"], {"http_status": 402, "checked_at": probed + 300})
        moved = cards.build_call_template(_discovery_listing(address_status=402, address_checked=probed + 300))["http_x402"]
        self.assertEqual(moved["example"], {"url": LISTING, "method": "GET", "basis": "availability_check"})
        # without an answer of its own the health probe's status stands, with its own time
        tpl = cards.build_call_template(_discovery_listing(
            resource_samples=[], declared=None, address_status=None, address_checked=probed + 300))["http_x402"]
        self.assertEqual(tpl["availability_check"], {"http_status": 200, "checked_at": probed})

    def test_the_address_is_asked_only_where_the_example_has_no_evidence_for_it(self):
        ask = cards.unconfirmed_address_request
        own = [{"url": LISTING, "method": "GET"}]
        # not confirmed in either sense, or an example that moved to another route
        self.assertEqual(ask(_discovery_listing(mcp_url=MCP_ELSEWHERE, resource_samples=own, declared=None)),
                         (LISTING, "GET", None))
        self.assertEqual(ask(_discovery_listing(resource_samples=[], declared=None)), (LISTING, "GET", None))
        self.assertEqual(ask(_discovery_listing()), (LISTING, "GET", None))
        self.assertEqual(ask(_discovery_listing(declared=None)), (LISTING, "GET", None))
        # a known POST is asked by POST, with the body the example shows
        post = _discovery_listing(url=ROUTE, mcp_url=MCP_ELSEWHERE, declared=None,
                                  resource_samples=[{"url": ROUTE, "method": "POST", "probe_body": {}}])
        self.assertEqual(ask(post), (ROUTE, "POST", "{}"))
        # an example input from the descriptor is shown to callers but not sent by us
        post["resource_samples"] = [{"url": ROUTE, "method": "POST", "input_example": {"to": "someone"}}]
        self.assertIn("--data '{\"to\":\"someone\"}'", cards.build_call_template(post)["http_x402"]["curl_probe"])
        self.assertIsNone(ask(post))
        # an example in the seller's way of writing the address: the address as listed is asked
        self.assertEqual(ask(_discovery_listing(url=ROUTE.rstrip("/"), mcp_url=MCP_ELSEWHERE)),
                         (ROUTE.rstrip("/"), "GET", None))
        # evidence at the address: nothing to ask
        self.assertIsNone(ask(_discovery_listing(http_status=402)))
        self.assertIsNone(ask(_discovery_listing(live_quote_at=int(time.time()) - 3600)))
        # an answer of an earlier round is no reason not to ask again
        self.assertEqual(ask(_discovery_listing(address_status=402, address_checked=1797114604)), (LISTING, "GET", None))
        self.assertIsNone(ask({"url": "ftp://agent.example.test/x"}))
        self.assertIsNone(ask({"url": ""}))

    def test_stale_live_quote_is_not_evidence(self):
        row = _discovery_listing(live_quote_at=int(time.time()) - cards.LIVE_QUOTE_FRESH - 60)
        self.assertEqual(cards.build_call_template(row)["http_x402"]["example"]["url"], ROUTE)

    def test_mcp_endpoint_as_the_listing_address_is_judged_by_its_handshake(self):
        # the same address with or without the trailing slash
        row = _discovery_listing(mcp_url=LISTING.rstrip("/"))
        self.assertEqual(cards.last_check_at_address(row), 200)
        self.assertEqual(cards.build_call_template(row)["http_x402"]["example"]["url"], ROUTE)
        self.assertIsNone(cards.last_check_at_address(_discovery_listing(mcp_url="https://agent.example.test/mcp")))

    def test_route_address_is_quoted_for_the_shell(self):
        hostile = "https://agent.example.test/pay?q=$(touch+bad)"
        row = _discovery_listing(resource_samples=[{"url": hostile, "method": "GET"}], declared=None)
        tokens = shlex.split(cards.build_call_template(row)["http_x402"]["curl_probe"], comments=True)
        self.assertEqual(tokens[-1], hostile)

    def test_redirect_and_other_statuses_are_reported_as_seen(self):
        tpl = cards.build_call_template(_discovery_listing(http_status=308, resource_samples=[], declared=None))["http_x402"]
        self.assertIn("got HTTP 308 here, not 402", tpl["curl_probe"])

    def test_owner_example_that_passed_verification_outranks_everything_else(self):
        declaration = {"version": 1, "revision": "0" * 32, "primary_url": LISTING, "status": "verified",
                       "checked_at": 1797120000,
                       "fields": {"call_example": {"url": ROUTE, "method": "POST", "body": {"need": "owner input"}}}}
        for status in (200, 402, None):
            with self.subTest(status=status):
                row = _discovery_listing(http_status=status, owner_verified=1, owner_declaration=declaration)
                tpl = cards.build_call_template(row)["http_x402"]
                tokens = shlex.split(tpl["curl_probe"], comments=True)
                self.assertEqual(tokens[tokens.index("-X") + 1:tokens.index("-X") + 3], ["POST", ROUTE])
                self.assertEqual(json.loads(tokens[tokens.index("--data") + 1]), {"need": "owner input"})
                self.assertEqual(tpl["example"]["basis"], "owner_declaration")
                self.assertIn("got a valid 402 on 2026-12-13.", tpl["note"])
                self.assertNotIn("declared", tpl)
                self.assertEqual((tpl["url"], tpl["method"]), (LISTING, "GET"))
        # not verified, not this listing's address, or no verified ownership: not used
        for change in ({"status": "pending"}, {"status": "blocked"}, {"primary_url": "https://agent.example.test/other"}):
            with self.subTest(change=change):
                row = _discovery_listing(http_status=402, owner_verified=1, owner_declaration=dict(declaration, **change))
                self.assertEqual(cards.build_call_template(row)["http_x402"]["example"]["url"], LISTING)
        row = _discovery_listing(http_status=402, owner_verified=0, owner_declaration=declaration)
        self.assertEqual(cards.build_call_template(row)["http_x402"]["example"]["url"], LISTING)


if __name__ == "__main__":
    unittest.main()
