"""Agent-readable service cards for directory rows."""

from __future__ import annotations

import json
import shlex
import time
from typing import Any
from urllib.parse import urlsplit

from . import bazaar
from .url_identity import exact_endpoint


def _clean(value: Any) -> Any:
    """Recursively drop empty values while preserving false/0."""
    if isinstance(value, dict):
        out = {k: _clean(v) for k, v in value.items()}
        return {k: v for k, v in out.items() if v not in (None, "", [], {})}
    if isinstance(value, list):
        return [_clean(v) for v in value if _clean(v) not in (None, "", [], {})]
    return value


def x402_payment_header(row: dict[str, Any]) -> str | None:
    """Header that carries the signed payment for the x402 version the probe saw."""
    try:
        version = int(row.get("x402_version"))
    except (TypeError, ValueError):
        return None
    return {2: "PAYMENT-SIGNATURE", 1: "X-PAYMENT"}.get(version)


def primary_http_request(row: dict[str, Any]) -> dict[str, Any]:
    info = row.get('call_info') if isinstance(row.get('call_info'), dict) else {}
    samples = row.get('resource_samples') or info.get('resource_samples') or []
    samples = samples if isinstance(samples, list) else []
    url = str(row.get('url') or '').strip()
    matching = [sample for sample in samples if isinstance(sample, dict)
                and exact_endpoint(str(sample.get('url') or sample.get('resource') or '')) == exact_endpoint(url)]
    methods = {str(sample.get('method') or '').upper() for sample in matching} & {'GET', 'POST'}
    known = len(methods) == 1
    method = next(iter(methods)) if known else 'GET'
    info_matches = bool(info.get('primary_url') and exact_endpoint(str(info['primary_url'])) == exact_endpoint(url)
                        and str(info.get('method') or '').upper() in ('GET', 'POST'))
    # The seller's own declaration (x402 bazaar extension, read from its 402
    # or the CDP Bazaar feed) outranks descriptor samples; an owner-verified
    # interface still outranks both.
    declared = bazaar.for_url(row, url)
    if declared and declared.get('type') == 'http' and declared.get('method') in ('GET', 'POST') \
            and not info_matches:
        method = declared['method']
        known = True
    if info_matches:
        method = str(info['method']).upper()
        known = True
    # Where none of them names it: the method its own 402 answered to (crawlers.verify_x402, an empty POST).
    payment = row.get('payment') if isinstance(row.get('payment'), dict) else {}
    quoted_empty = not known and payment.get('method') == 'POST'
    if quoted_empty:
        method, known = 'POST', True
    empty_probe = method == 'POST' and (
        quoted_empty
        or any(str(sample.get('method') or '').upper() == 'POST' and sample.get('probe_body') == {} for sample in matching)
        or info_matches and str(info['method']).upper() == 'POST' and info.get('probe_body') == {})
    return {'url': url, 'method': method, 'method_known': known, 'empty_post_probe': empty_probe,
            'quoted_empty_post': quoted_empty, 'declared': declared}


# A live 402 quote this recent (the daily re-verification writes live_quote_at) still says that the
# listing address quotes, whatever status the lighter availability check recorded since.
LIVE_QUOTE_FRESH = 3 * 86400


def _address(url: str) -> str:
    """Endpoint identity that also ignores one trailing slash: /mcp and /mcp/ are one address to a caller."""
    identity = exact_endpoint(url)
    return identity if '?' in identity else identity.rstrip('/')


def _whole(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def address_request(row: dict[str, Any]) -> tuple[str, str, str | None] | None:
    """The request the call example makes when it calls the listing address itself: URL, method, JSON body.

    The daily check sends exactly this, unpaid, where its health probe leaves open what the address
    answers (jobs.cmd_address_check)."""
    request = primary_http_request(row)
    url, method = request['url'], request['method']
    if not url:
        return None
    declared = request.get('declared')
    body = ('{}' if request['empty_post_probe'] else primary_json_body(row, url)) if method == 'POST' else None
    target = url
    if declared and declared.get('type') == 'http' and declared.get('method') == method:
        if method == 'POST' and body is None and bazaar.probe_body(declared) is not None:
            body = json.dumps(declared['body'], ensure_ascii=False, separators=(',', ':'))
        if method == 'GET':
            target = bazaar.query_url(url, declared)
    return target, method, body


# The daily request to the listing address is made right after the health probes of the same round.
# An answer of this round or the one before stands; an older one says nothing any more.
ADDRESS_CHECK_FRESH = 36 * 3600


def address_check(row: dict[str, Any]) -> tuple[int | None, int] | None:
    """What the daily check's own request to the listing address got: (HTTP status, time).

    The status is None when there was no HTTP answer. None when no such request was made in the
    last check rounds."""
    at = row.get('address_checked')
    if not _whole(at):
        return None
    last = row.get('health_checked')
    if _whole(last) and at < last - ADDRESS_CHECK_FRESH:
        return None
    status = row.get('address_status')
    return (status if _whole(status) else None), at


def checked_at_address(row: dict[str, Any]) -> tuple[int | None, int | None]:
    """(HTTP status, time) of what our availability check last got at the listing address.

    A 402 the health probe got there itself stands. Otherwise the check's own request to the address
    decides (address_check), and without one the health probe's status."""
    probe = _probe_status(row)
    asked = address_check(row)
    if probe != 402 and asked and asked[0] is not None:
        return asked
    return probe, (row.get('health_checked') if probe is not None else None)


def last_check_at_address(row: dict[str, Any]) -> int | None:
    """HTTP status our availability check last got at the listing address, when it asked there."""
    return checked_at_address(row)[0]


def _probe_status(row: dict[str, Any]) -> int | None:
    """HTTP status of the health probe, unless that probe was an MCP handshake at another address:
    it says nothing about the listing address."""
    status = row.get('http_status')
    if isinstance(status, bool) or not isinstance(status, int):
        return None
    url = str(row.get('url') or '').strip()
    mcp_url = str(row.get('mcp_url') or '').strip()
    if mcp_url and _address(mcp_url) != _address(url):
        from . import owner_declarations
        if not owner_declarations.has_verified_interface(row):
            return None
    return status


def _host(url: str) -> str:
    try:
        return (urlsplit(url).hostname or '').lower().rstrip('.')
    except ValueError:
        return ''


def _samples(row: dict[str, Any]) -> list:
    info = row.get('call_info') if isinstance(row.get('call_info'), dict) else {}
    samples = row.get('resource_samples') or info.get('resource_samples') or []
    return [sample for sample in samples if isinstance(sample, dict)] if isinstance(samples, list) else []


def address_advertised(row: dict[str, Any], url: str) -> bool:
    """The seller's own resource list names the listing address."""
    here = _address(url)
    return any(_address(str(sample.get('url') or sample.get('resource') or '')) == here for sample in _samples(row))


def paid_route(row: dict[str, Any], url: str) -> dict[str, Any] | None:
    """Another paid route on the listing's host that a call example can show.

    The first route the seller itself declared how to call (its own 402 or the Bazaar feed: an
    unpaid request made that way answered 402 for 67 of 70 sampled listings, 2026-12-13), else the
    first whose method its descriptor gives (54 of 70: the rest check their input first)."""
    here, host = _address(url), _host(url)
    by_descriptor = None
    for sample in _samples(row):
        target = str(sample.get('url') or sample.get('resource') or '').strip()
        identity = _address(target)
        if not identity or identity == here or not host or _host(target) != host:
            continue
        declared = bazaar.for_url(row, target)
        if declared and declared.get('type') == 'http' and declared.get('method') in ('GET', 'POST'):
            return {'url': target, 'method': declared['method'], 'declared': declared, 'sample': sample}
        method = str(sample.get('method') or '').upper()
        if by_descriptor is None and method in ('GET', 'POST'):
            by_descriptor = {'url': target, 'method': method, 'declared': None, 'sample': sample}
    return by_descriptor


def seller_form(row: dict[str, Any], url: str) -> dict[str, Any] | None:
    """The listing address the way the seller's own resource list writes it, as a route to call.

    Only when the two differ by the trailing slash alone and the seller's form comes with a
    declaration or a method. A caller of the other form gets a redirect, and a redirect drops a POST
    body (2026-12-15: a listing at .../resolve answered 308; the seller lists POST .../resolve/)."""
    here, exact = _address(url), exact_endpoint(url)
    if not here:
        return None
    found = None
    for sample in _samples(row):
        target = str(sample.get('url') or sample.get('resource') or '').strip()
        if not target or _address(target) != here:
            continue
        if exact_endpoint(target) == exact:
            return None
        if found is None:
            declared = bazaar.for_url(row, target)
            if declared and declared.get('type') == 'http' and declared.get('method') in ('GET', 'POST'):
                found = {'url': target, 'method': declared['method'], 'declared': declared, 'sample': sample}
            else:
                method = str(sample.get('method') or '').upper()
                if method in ('GET', 'POST'):
                    found = {'url': target, 'method': method, 'declared': None, 'sample': sample}
    return found


def _own_price(row: dict[str, Any], url: str) -> tuple[float | None, bool]:
    """The price the listing's resource list gives for `url` itself, None when it gives none, and
    whether that price is a ceiling (x402 `upto`: the seller settles what the call used).

    A list may write the address with an example query (/audit?url=https://example.com/) or without the
    one the listing has. That is the same route, and its price counts unless the list prices the route by
    its query (?plan=pro)."""
    here = _address(url)
    route, _, query = here.partition('?')
    route, at_route = route.rstrip('/'), set()
    for sample in _samples(row):
        price = sample.get('price_usd')
        if not isinstance(price, (int, float)) or isinstance(price, bool) or price <= 0:
            continue
        priced = (price, sample.get('price_scheme') == 'upto')
        there = _address(str(sample.get('url') or ''))
        if there == here:
            return priced
        other, _, other_query = there.partition('?')
        if other.rstrip('/') == route and not (query and other_query):
            at_route.add(priced)
    return at_route.pop() if len(at_route) == 1 else (None, False)


def _route_example(row: dict[str, Any], route: dict[str, Any], price_hint: str) -> tuple:
    """Example, command, shown declaration and comment for a paid route the seller lists."""
    declared = route['declared']
    body = primary_json_body(row, route['url']) if route['method'] == 'POST' else None
    target = route['url']
    if declared:
        if route['method'] == 'POST' and body is None and bazaar.probe_body(declared) is not None:
            body = json.dumps(declared['body'], ensure_ascii=False, separators=(',', ':'))
        if route['method'] == 'GET':
            target = bazaar.query_url(route['url'], declared)
    price = route['sample'].get('price_usd')
    price_min = row.get("price_min")
    hint = (
        (f"(up to ${price}/call, metered)" if route['sample'].get('price_scheme') == 'upto'
         else f"(about ${price}/call)")
        if isinstance(price, (int, float)) and not isinstance(price, bool)
        else price_hint if price_min is not None and price_min == row.get("price_max")
        else "(price advertised in the 402 response)")
    example = {'url': route['url'], 'method': route['method'],
               'basis': 'seller_declaration' if declared else 'descriptor'}
    # The descriptor's body is kept with a route only where the route answered it with its 402.
    quoted = body is not None and body == descriptor_body(row, route['url'])
    comment = ("# expect HTTP 402 Payment Required " + hint if declared or quoted
               else "# a paid route this origin advertises; our check has not confirmed its 402")
    return example, (target, route['method'], body), declared, comment


def unconfirmed_address_request(row: dict[str, Any]) -> tuple[str, str, str | None] | None:
    """address_request(row) when the call example has no evidence for the listing address as written:
    it says "not confirmed" or what a probe saw instead of a 402, or it calls another address (another
    route, or the seller's way of writing this one)."""
    url = str(row.get('url') or '').strip()
    if not url.lower().startswith(('http://', 'https://')):
        return None
    # Judged without the answers of earlier rounds: every round asks again.
    bare = dict(row, address_status=None, address_checked=None)
    example = (build_call_template(bare).get('http_x402') or {}).get('example') or {}
    basis = example.get('basis')
    moved = exact_endpoint(str(example.get('url') or '')) != exact_endpoint(url)
    if not (basis in ('not_checked', 'not_confirmed') or (moved and basis in ('seller_declaration', 'descriptor'))):
        return None
    target, method, body = address_request(row)
    if method == 'POST' and body not in (None, '{}'):
        # An example input taken from the descriptor is shown to callers, not sent by us every day:
        # an address that turns out not to be gated would act on it.
        return None
    return target, method, body


def descriptor_probe(row: dict[str, Any], url: str) -> dict[str, Any] | None:
    """The request body the seller's descriptor declares for an unpaid POST to `url`.

    The daily read keeps it with the route only where the request that carried it was answered
    with the route's 402 (crawlers.fetch_wellknown_resources)."""
    for sample in _samples(row):
        body = sample.get('probe_body')
        if (isinstance(body, dict) and body and str(sample.get('method') or '').upper() == 'POST'
                and exact_endpoint(str(sample.get('url') or '')) == exact_endpoint(url)):
            return body
    return None


def descriptor_body(row: dict[str, Any], url: str) -> str | None:
    """descriptor_probe(row, url), encoded as the call example shows it."""
    body = descriptor_probe(row, url)
    if body is None:
        return None
    try:
        return json.dumps(body, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(',', ':'))
    except (TypeError, ValueError, RecursionError):
        return None


def primary_json_body(row: dict[str, Any], url: str) -> str | None:
    info = row.get('call_info') if isinstance(row.get('call_info'), dict) else {}
    samples = row.get('resource_samples') or info.get('resource_samples') or []
    sources = [sample for sample in samples if isinstance(sample, dict)
               and str(sample.get('method') or '').upper() == 'POST'
               and exact_endpoint(str(sample.get('url') or sample.get('resource') or '')) == exact_endpoint(url)] if isinstance(samples, list) else []
    if (str(info.get('method') or '').upper() == 'POST'
            and info.get('primary_url')
            and exact_endpoint(str(info['primary_url'])) == exact_endpoint(url)):
        sources.append(info)
    bodies = set()
    for source in sources:
        for field in ('probe_body', 'input_example'):
            if field not in source:
                continue
            value = source[field]
            if not isinstance(value, (dict, list)):
                return None
            try:
                encoded = json.dumps(value, ensure_ascii=True, allow_nan=False,
                                     sort_keys=True, separators=(',', ':'))
            except (TypeError, ValueError, RecursionError):
                return None
            if len(encoded) > 64 * 1024:
                return None
            bodies.add(encoded)
    return next(iter(bodies)) if len(bodies) == 1 else None


def build_call_template(row: dict[str, Any]) -> dict[str, Any]:
    """Return ready-to-use call hints for MCP and x402 HTTP modes."""
    out: dict[str, Any] = {}
    mcp_url = (row.get("mcp_url") or "").strip()
    if mcp_url:
        out["mcp"] = {
            "transport": "streamable-http",
            "url": mcp_url,
            "python": (
                "from mcp import ClientSession\n"
                "from mcp.client.streamable_http import streamablehttp_client\n"
                "async with streamablehttp_client(\n"
                f"    {mcp_url!r}\n"
                ") as (r, w, _):\n"
                "    async with ClientSession(r, w) as s:\n"
                "        await s.initialize()\n"
                "        tools = await s.list_tools()\n"
                "        # await s.call_tool('<tool_name>', { ... })"
            ),
            "inspector_cli": (
                f"npx @modelcontextprotocol/inspector --transport http {mcp_url}"
            ),
            "claude_desktop_config": {
                row.get("slug") or "service": {
                    "type": "streamable-http",
                    "url": mcp_url,
                }
            },
        }

    request = primary_http_request(row)
    url, primary_method = request['url'], request['method']
    method_known = request['method_known']
    declared = request.get('declared')
    declared_here = bool(declared and declared.get('type') == 'http'
                         and declared.get('method') == primary_method)
    shown_declaration = declared
    if url:
        probe_url, _, json_body = address_request(row)
        price_min = row.get("price_min")
        payment = row.get("payment") if isinstance(row.get("payment"), dict) else {}
        currency = row.get("currency") or payment.get("currency")
        # The call shown is the listing address. Where the origin sells at several prices its
        # cheapest may be another resource's (Hidden Price, 2026-12-19: "about 0.008" on a route
        # that quotes 0.009; 2026-12-28: "about 0.01" on one that quotes 9), so the address's own
        # price is named, and the range where the listing does not know it.
        price_max = row.get("price_max")
        several = price_min is not None and price_max is not None and price_min != price_max
        own, own_ceiling = _own_price(row, url)
        about = own if several and own is not None else price_min
        ceiling = own_ceiling if own is not None and own == about else row.get("price_upto") == "all"
        money = lambda value: f"{value} {currency}" if currency else f"${value}"  # noqa: E731
        if about is None:
            price_hint = "(price advertised in the 402 response)"
        elif several and own is None:
            lowest = price_min if currency else money(price_min)
            price_hint = (f"(up to {money(price_max)}/call, metered)" if ceiling
                          else f"({lowest} to {money(price_max)}/call on this API; the 402 states the price)")
        else:
            price_hint = f"(up to {money(about)}/call, metered)" if ceiling else f"(about {money(about)}/call)"
        header = x402_payment_header(row)

        # The example promises a 402 only where something shows one: the last availability check at
        # this address, the seller's own declaration for it, a verified owner interface, or a live
        # quote read in the last days. An address that answered otherwise is not presented as the
        # paid call (2026-12-13: a free A2A endpoint was shown with "expect HTTP 402"; sampling put
        # about a third of the healthy listings in the same position).
        example = {'url': url, 'method': primary_method}
        command = (probe_url, primary_method, json_body)
        comment = "# expect HTTP 402 Payment Required " + price_hint
        note = None
        asked = address_check(row)
        checked, checked_at = checked_at_address(row)
        quoted = row.get('live_quote_at')
        from . import owner_declarations
        owner_example = owner_declarations.verified_call_example(row)
        if owner_example:
            # The owner named the paid call and it answered 402 when we tried it: that outranks
            # everything read from the outside.
            owner_body = None
            if owner_example['method'] == 'POST':
                owner_body = ('{}' if owner_example['body'] is None else
                              json.dumps(owner_example['body'], ensure_ascii=False, separators=(',', ':')))
            example = {'url': owner_example['url'], 'method': owner_example['method'], 'basis': 'owner_declaration'}
            command = (owner_example['url'], owner_example['method'], owner_body)
            shown_declaration = None
            comment = "# expect HTTP 402 Payment Required " + (
                price_hint if price_min is not None and price_min == row.get("price_max")
                else "(price advertised in the 402 response)")
            verified_on = owner_example.get('checked_at')
            note = ("The owner of this listing declared this call; we sent it once without payment and got a valid 402"
                    + (time.strftime(" on %Y-%m-%d", time.gmtime(verified_on))
                       if isinstance(verified_on, int) and not isinstance(verified_on, bool) else "") + ".")
        elif checked == 402:
            example['basis'] = 'availability_check'
        elif declared:
            example['basis'] = 'seller_declaration'
        elif owner_declarations.has_verified_interface(row):
            example['basis'] = 'owner_declaration'
        elif (isinstance(quoted, int) and not isinstance(quoted, bool)
              and 0 <= time.time() - quoted < LIVE_QUOTE_FRESH):
            example['basis'] = 'live_quote'
        elif checked is None:
            # No request of ours has shown what this address answers: the daily request to the address
            # (jobs.cmd_address_check) got no HTTP answer or has not been made in this round, and the
            # health probe says nothing about it (an MCP handshake elsewhere, no status, no check
            # yet). That is no ground for promising a 402 (2026-12-15: of the 163 healthy listings
            # then in this position, 67 answered 402 to the example as it was shown).
            example['basis'] = 'not_checked'
            if asked:
                unseen = "our last availability check got no HTTP answer from the listing address"
                comment = "# not confirmed: our last availability check got no HTTP answer here"
            elif mcp_url and _address(mcp_url) != _address(url):
                unseen = "our availability check talks to this listing's MCP endpoint, not to the listing address"
                comment = "# not confirmed: our availability check has not requested this address"
            elif row.get('health_checked'):
                unseen = "our last availability check recorded no HTTP status for the listing address"
                comment = "# not confirmed: our last availability check recorded no HTTP status here"
            else:
                unseen = "no availability check of the listing address is on record yet"
                comment = "# not confirmed: our availability check has not requested this address yet"
            advertised = address_advertised(row, url)
            own_form = seller_form(row, url)
            route = own_form or (None if advertised else paid_route(row, url))
            if route:
                example, command, shown_declaration, comment = _route_example(row, route, price_hint)
                note = ("The example uses the listing address the way the seller's descriptor writes it "
                        f"({route['url']}); the two differ only by the trailing slash." if own_form
                        else f"We have not seen what the listing address answers ({unseen}), and the "
                             "seller's descriptor does not list it as a paid resource, so the example "
                             "calls a paid route this origin advertises instead.")
            else:
                note = ("The seller's descriptor lists this address as a paid resource, but we have not "
                        f"seen what it answers: {unseen}." if advertised
                        else f"We have not seen what this address answers ({unseen}), and no other paid "
                             "route with a known method is on record.")
        else:
            advertised = address_advertised(row, url)
            # A redirect from an address the seller writes with the other trailing slash: the seller's
            # form is the one to call.
            own_form = seller_form(row, url) if checked in (301, 302, 303, 307, 308) else None
            route = own_form or (None if advertised else paid_route(row, url))
            if route:
                example, command, shown_declaration, comment = _route_example(row, route, price_hint)
                note = (f"Our last availability check got a redirect (HTTP {checked}) at the listing address as "
                        "written; the example uses it the way the seller's descriptor writes it "
                        f"({route['url']}), which differs only by the trailing slash." if own_form
                        else f"Our last availability check got HTTP {checked} at the listing address, not 402, "
                             "so the example calls a paid route this origin advertises instead.")
            else:
                example['basis'] = 'not_confirmed'
                comment = f"# our last availability check got HTTP {checked} here, not 402"
                note = (
                    "The seller's descriptor lists this address as a paid resource, but our last "
                    f"availability check got HTTP {checked} here, not 402." if advertised
                    else f"Our last availability check got HTTP {checked} at the listing address, not 402, "
                         "and no other paid route with a known method is on record.")
        if note is None and command[2] is not None and command[2] == descriptor_body(row, command[0]):
            # Without this body the address answers with an input error, not its 402 (Plutonus,
            # 2026-12-21): say where the example's input comes from.
            note = ("The request body is the one the seller's descriptor (/.well-known/x402) declares for an "
                    "unpaid request to this address; the address answered it with its 402 when we last read "
                    "the descriptor.")
        out["http_x402"] = {
            "url": url,
            "method": primary_method,
            "method_hint": (
                f"The seller declares {primary_method} with the example input below "
                "(x402 Bazaar extension of its 402 response)." if declared_here
                else "The seller names no method; this address asked for payment on an unpaid POST with an empty "
                     "JSON body, not on GET." if request['quoted_empty_post']
                else f"Use the {primary_method} method advertised for the primary endpoint." if method_known
                else "No unambiguous primary method is recorded; GET is a fallback. Check the linked request schema."),
            "flow": [
                f"1. Probe {example['url']} and expect HTTP 402 + accepts[] if it is gated"
                + (" (x402 v2 sends them base64-encoded in the `PAYMENT-REQUIRED` header)."
                   if header == "PAYMENT-SIGNATURE" else "."),
                "2. Pick an accepts[] option matching your network and budget.",
                "3. Sign the required x402 payment payload.",
                (f"4. Retry with header `{header}: <base64 payload>`." if header
                 else "4. Retry with header `PAYMENT-SIGNATURE: <base64 payload>` if the 402 says "
                      "x402Version 2, or `X-PAYMENT: <base64 payload>` for version 1."),
                "5. Parse the service response; if the probe returned docs-only JSON, follow its request schema.",
            ],
            # The request the curl line makes and what stands behind its comment. `url` and `method`
            # above always describe the listing address itself.
            "example": example,
            "curl_probe": (
                f'curl -sS -i -X {command[1]} {shlex.quote(command[0])}'
                + (" -H 'Content-Type: application/json' --data " + shlex.quote(command[2])
                   if command[2] is not None else "")
                + "  " + comment
            ),
            "note": note,
            "availability_check": ({"http_status": checked, "checked_at": checked_at}
                                   if checked is not None else None),
            "well_known": row.get("well_known_url"),
            "openapi": row.get("openapi_url"),
            "chains": row.get("chains") or payment.get("chains") or [],
            "facilitator": row.get("facilitator") or payment.get("facilitator"),
        }

    if not out:
        out["note"] = "Service has no callable endpoint registered yet."
    out = _clean(out)
    # Added after _clean: the seller's example values (empty lists, "" etc.)
    # are shown exactly as declared.
    if "http_x402" in out and shown_declaration:
        out["http_x402"]["declared"] = bazaar.public(shown_declaration)
    return out


def public_service_row(row: dict[str, Any]) -> dict[str, Any]:
    base = dict(row)
    base.pop("owner_declaration", None)
    # Shown through call.template.http_x402.declared, not as the raw map.
    base.pop("declared", None)
    if isinstance(base.get("call_info"), dict):
        base["call_info"] = dict(base["call_info"])
        base["call_info"].pop("owner_declaration_revision", None)
    from . import owner_declarations
    state = owner_declarations.public_state(row)
    if state:
        state.pop("fields", None)
        base["interface_declaration"] = state
    return base


def build_service_card(row: dict[str, Any]) -> dict[str, Any]:
    """Build an agent-readable card while preserving legacy top-level fields."""
    base = public_service_row(row)
    # Our intake keys, not listing locations (those are in known_listings).
    base.pop("source", None)
    base.pop("source_id", None)
    payment = row.get("payment") if isinstance(row.get("payment"), dict) else {}
    call_info = dict(row.get("call_info")) if isinstance(row.get("call_info"), dict) else {}
    call_info.pop("owner_declaration_revision", None)
    if "call_info" in base:
        base["call_info"] = call_info
    quality = row.get("quality") if isinstance(row.get("quality"), dict) else {}
    resource_samples = row.get("resource_samples") or call_info.get("resource_samples") or []
    accepts = payment.get("accepts") if isinstance(payment.get("accepts"), list) else []

    base["service"] = _clean({
        "slug": row.get("slug"),
        "name": row.get("name"),
        "description": row.get("description"),
        "url": row.get("url"),
        "category": row.get("category"),
        "tags": row.get("tags") or [],
    })
    base["payment"] = _clean({
        **{k: v for k, v in payment.items() if k != "accepts"},
        "currency": row.get("currency") or payment.get("currency"),
        "price_min_usd": row.get("price_min"),
        "price_max_usd": row.get("price_max"),
        "price_upto": row.get("price_upto"),
        "chains": row.get("chains") or payment.get("chains") or [],
        "facilitator": row.get("facilitator") or payment.get("facilitator"),
        "accepts": accepts[:10],
    })
    base["call"] = _clean({
        **{k: v for k, v in call_info.items() if k != "resource_samples"},
        "primary_url": row.get("url"),
        "mcp_url": row.get("mcp_url"),
        "openapi_url": row.get("openapi_url"),
        "well_known_url": row.get("well_known_url"),
        "resource_count": (row.get("resource_count")
                   if row.get("resource_count") is not None
                   else call_info.get("resource_count")),
        # Origin-aggregated listings may publish dozens of canonical resources.
        # The database ingestion cap is 50; expose the same bounded set so an
        # agent can discover every advertised endpoint from the canonical card.
        "resource_samples": resource_samples[:50] if isinstance(resource_samples, list) else [],
        "template": build_call_template(row),
    })
    base["quality"] = _clean({
        "health": row.get("health"),
        "health_checked": row.get("health_checked"),
        "confidence": row.get("confidence"),
        "tx_30d": row.get("tx_30d"),
        **quality,
    })
    return _clean(base)


def brief_for_llm(card: dict[str, Any]) -> dict[str, Any]:
    """Small candidate representation for LLM ranking prompts."""
    return _clean({
        "slug": card.get("slug"),
        "name": card.get("name"),
        "description": card.get("description"),
        "url": card.get("url"),
        "category": card.get("category"),
        "chains": card.get("chains"),
        "price_min_usd": card.get("price_min"),
        "price_max_usd": card.get("price_max"),
        "health": card.get("health"),
        "confidence": card.get("confidence"),
        "tx_30d": card.get("tx_30d"),
        "resource_count": card.get("resource_count"),
        "resources": (card.get("call") or {}).get("resource_samples", [])[:5],
        "payment_accepts": (card.get("payment") or {}).get("accepts", [])[:3],
    })