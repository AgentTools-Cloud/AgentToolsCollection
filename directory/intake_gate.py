"""Review of a proposed listing before it is written (2026-12-01).

Crawls and submissions first apply the directory's fixed address rules in code (ingestion.validate_endpoint
and the crawlers: local, private and test hosts, bare IPs, free tunnels that expire within an hour,
placeholders, credentials); what fails them is dropped and not recorded. A new listing, or a new address
for a listed one, that passes is checked for duplicates and held in intake_candidates (db.intake_hold),
where every proposed address keeps one row and its outcome. This job decides the held ones:

- the directory's own probe confirms the protocol (MCP initialize, A2A answer, x402 verifier): written,
  no model call;
- otherwise two model reviewers judge one thing only, whether the address is an endpoint of its kind:
  yes -> written; both say no -> "rejected", not written; a crawl proposing the address again is skipped (an
  x402 one for a month), a submission of it is reviewed again; nothing answered -> "unreachable", looked at
  again when proposed after a week; anything else -> "manual", counted in Notice and decided with
  `jobs intake-resolve`,
  except (2026-12-17) when nothing answers at the address and the second reviewer did not find the service
  there either: "unreachable" too, unless it was submitted.
- an "unreachable" one looked at again (2026-12-10): when the probe still gets no answer for a service
  (no connection, the address gone, a server error) it stays "unreachable" without a model call; the
  reviewers are asked only when something answers. New proposals are reviewed before these.
- a host that resolves to a private, local or reserved address (2026-12-17): "unreachable" without a model
  call, first time or not. The directory sends nothing there, so the reviewers would have nothing to read.
- an "unreachable" one looked at again where something does answer (2026-12-18): when the probe sees what
  it saw at the last look, it stays "unreachable" without a model call; when it sees something else the
  reviewers are asked, and unless the second one finds the service it stays "unreachable" as well, not
  "manual". A person had put every such row back by hand on 12-10 and again on 12-18.

- an x402 site whose registered address the verifier does not confirm (2026-12-19): the paid resources its
  source recorded on that site are asked as well, and when one verifies the listing is written at that
  address, no model call (recorded_resource). Sources that name single resources are kept one row per site,
  registered at the site root; a free root without a descriptor was refused although the site sells.
- an x402 site whose registered address is not what it sells (2027-01-01): the second reviewer probes the paid
  address the site names, and when the verifier confirms it there the listing is written at that address
  (found_resource). Before, 57 such sites had been refused and others waited for a person.
- what neither reviewer settles is probed once more when they are done, minutes later (2027-01-01): confirmed,
  it is written. Otherwise, unless one of them did take it for the service or someone submitted it, it is set
  aside as "unreachable" for a week, or refused when the second one is certain that it is not MCP or A2A (decide).
- an x402 site refused a month or more ago that a crawl names again (2027-01-01) is asked once more, also at the
  addresses where the reviewer of then had read a payment requirement, without a model call. Nothing asks for a
  payment: refused for another month.
- a verified x402 proposal is listed once per business (2026-12-19; the owner's rule the same day: different
  businesses are listed separately). It is refused, without a model call, only when a listing on another host
  is seen to be the same business: the same seller, the same path, the same words about itself in its 402
  and the same front page of the site (same_business). Anything less is another business and is written.

What a run writes gets its first health probe when the run ends (probe_written, 2026-12-17). The day's
token figure in Notice is what the day's runs spent (2026-12-18), not what the rows reviewed that day
have cost since they were first proposed.

It runs when a crawl job ends (crawl, crawl-code, m8ven-leads, reverify) and as soon as a submission is queued
(db.request_intake_review, agent-tools-intake-review.path); 2026-12-02, in place of the hourly timer.
"""
from __future__ import annotations

import hashlib
import json
import logging
import random
import re
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from urllib.parse import urljoin, urlsplit

from . import agent_review as ar
from . import bazaar, crawlers, db, ingestion, notices, popularity, public_http, source_lifecycle

log = logging.getLogger(__name__)
ACTOR = "agent:intake"
UPSERT = {"x402": db.upsert_service, "mcp": db.upsert_mcp_server, "a2a": db.upsert_a2a_agent}

JUDGE_ONLY = """Judge one thing only: whether this address is %s endpoint. The directory has already applied its address rules and its duplicate check; do not judge the address, the publisher or the quality. Being gated (401/402/403, an API key, OAuth, payment) is not a reason to say no. ADDRESS holds facts about the host, such as what its name resolves to."""

INTRO = {
    "a2a": ("You review one NEW listing proposed to a public directory of A2A (Agent2Agent protocol) agents; it "
            "is not listed yet. You get the Agent Card facts, facts about its address (ADDRESS), who proposed it "
            "(PROPOSAL) and the raw replies to harmless probes: JSON-RPC \"tasks/get\" (A2A 0.3) and \"GetTask\" "
            "with header A2A-Version: 1.0 for a random task id that does not exist, REST GET <address>/v1/tasks/<id> "
            "and /tasks/<id> when relevant; when those show no A2A answer, an empty \"message/send\" (0.3) and then "
            "\"SendMessage\" (1.0) that carry no message, so a compliant agent rejects them as invalid params without "
            "doing any work (for a REST address, POST <address>/message:send with an empty body), with the same empty "
            "call to an unknown method as a control when one is rejected; an MCP \"initialize\" when no A2A answer was "
            "seen; and the same A2A probes against up to two other addresses the card declares. Decide whether the "
            "directory may list it as a callable A2A agent at its address."),
    "mcp": ("You review one NEW listing proposed to a public directory of remote MCP (Model Context Protocol) "
            "servers; it is not listed yet. You get the listing facts, facts about its address (ADDRESS), who "
            "proposed it (PROPOSAL) and the raw replies to harmless read-only probes: an MCP \"initialize\" POST to "
            "the address, a GET asking for an SSE stream when that POST is refused, and the OAuth discovery facts "
            "when it answers 401. Decide whether the directory may list it as a callable MCP server at its address."),
    "x402": ("You review one NEW listing proposed to a public directory of x402 services (HTTP resources paid per "
             "request with the x402 protocol); it is not listed yet. You get the listing facts, facts about its "
             "address (ADDRESS), who proposed it (PROPOSAL) and the result of the directory's verifier, which "
             "requests the URL without paying (GET, and an empty-body POST when GET is refused) and reads the x402 "
             "descriptors of its site. Decide whether the "
             "directory may list it as a callable x402-paid resource at its URL."),
}
READING = {"a2a": ar.READING, "mcp": ar.MCP_READING, "x402": ar.X402_READING}
UNREACHABLE = ("- unreachable: nothing answered at the address (it does not resolve, the connection is refused or "
               "times out, TLS fails).\n- undecidable: the evidence does not settle it.")
VERDICTS = {
    "a2a": "Verdicts:\n- a2a: the address answers as A2A, or the publisher documents it as an authenticated A2A "
           "endpoint.\n- not_a2a: it is not an A2A agent at this address (an MCP server, a website, docs, a generic "
           "API, another protocol, shut down).\n" + UNREACHABLE,
    "mcp": "Verdicts:\n- mcp: the address answers as an MCP server, or it is gated and the publisher documents it as "
           "its MCP endpoint.\n- not_mcp: it is not an MCP server at this address (a website, docs, a plain REST "
           "API, another protocol, shut down).\n" + UNREACHABLE,
    "x402": "Verdicts:\n- x402: the URL answers with a valid x402 payment requirement, or the publisher documents "
            "it as an x402-paid endpoint that is temporarily failing.\n- not_x402: it is not an x402-paid resource "
            "at this URL (a free API, a website, docs, another payment scheme, shut down).\n" + UNREACHABLE +
            "\nNever answer not_x402 for a resource that takes POST (its GET answers 404/405, or its documentation "
            "or descriptor says POST) until it has been asked by POST, with the inputs it names when it answers "
            "400/422.",
}
ENUM = {k: '"%s" | "not_%s" | "unreachable" | "undecidable"' % (k, k) for k in ("a2a", "mcp", "x402")}
FIRST_REPLY = """Reply with exactly one JSON object:
{"verdict": %s, "confidence": "high" | "medium" | "low", "evidence": ["<reply ids such as %s>"], "reason": "<one short sentence in Simplified Chinese, at most 60 characters>"}"""
SECOND_REPLY = """When you are done, reply without a tool call, with exactly one JSON object:
{"verdict": %s, "confidence": "high" | "medium" | "low", "agree": true | false, "problem": "<if the first reviewer's verdict or reasoning is wrong: one short sentence in Simplified Chinese; else an empty string>", "evidence": ["<reply ids and tool result ids T1..T6>"], "reason": "<one or two short sentences in Simplified Chinese, at most 80 characters>"}
agree is true only when your final verdict equals the first reviewer's."""
REPLY_IDS = {"a2a": "S1, S-MCP, A1.2, CARD, ADDRESS", "mcp": "S1, S2, AUTH, ADDRESS", "x402": "VERIFIER, ADDRESS"}
TOOL_TEXT = {
    "a2a": """- fetch_page(url): GET a page on the listing's own sites, its source registry page, or GitHub.
- probe_a2a(url): the same harmless A2A probes against a URL.
- probe_mcp(url): an MCP initialize against a URL.
Worth checking: the publisher's documentation naming this address as its A2A endpoint or as an authenticated A2A endpoint; whether it is an MCP server instead. Do not repeat probes that are already in the input.""",
    "mcp": """- fetch_page(url): GET a page on the listing's own sites, its source registry page, or GitHub.
- probe_mcp(url): an MCP initialize against a URL.
Worth checking: the publisher's documentation naming this address as its MCP endpoint. Do not repeat probes that are already in the input.""",
    "x402": """- fetch_page(url): GET a page on the listing's own sites, its source registry page, or GitHub.
- probe_x402(url, body?): the directory's x402 verifier on a URL; with body, one unpaid POST of that JSON object instead.
Worth checking: the publisher's documentation naming this URL's method and inputs. When this URL is a free page of a site (a home page, an index, a description) and the page, its documentation or its descriptor names a paid address on the same site, call probe_x402 on one such address too, with the inputs it asks for: the verdict is still about this URL, and the directory lists the site at the address you saw asking for payment. Do not repeat checks that are already in the input.""",
}
NAME = {"a2a": "an A2A", "mcp": "an MCP", "x402": "an x402-paid"}


def _first_system(kind):
    return "\n\n".join((INTRO[kind], JUDGE_ONLY % NAME[kind], READING[kind],
                        FIRST_REPLY % (ENUM[kind], REPLY_IDS[kind]), VERDICTS[kind]))


def _second_system(kind):
    head = "You are the second reviewer. " + INTRO[kind] + "\n\n" + ar.SECOND_STEPS + TOOL_TEXT[kind]
    return "\n\n".join((head, JUDGE_ONLY % NAME[kind], READING[kind], SECOND_REPLY % ENUM[kind], VERDICTS[kind]))


PROMPTS = {k: (_first_system(k), _second_system(k), ar.PROMPTS[k][2]) for k in ("a2a", "mcp", "x402")}
PROMPT_VERSIONS = {k: "intake-" + hashlib.sha256("".join(v[0:2]).encode()).hexdigest()[:10]
                   for k, v in PROMPTS.items()}


# ---------------------------------------------------------------- evidence

DNS_FACT = {"public": "resolves to public addresses", "private": "resolves to a private or local address",
            "unresolvable": "does not resolve"}


def address_facts(url):
    try:
        host = (urlsplit(url or "").hostname or "").rstrip(".").lower()
    except ValueError:
        host = ""
    facts = {"host": host}
    ip = public_http.ip_literal(host) if host else None
    if ip is not None:
        facts.update(ip_literal=True, ip_is_public=ip.is_global)
    elif host:
        facts["dns"] = DNS_FACT[crawlers._host_safety(host)]
    blocked = public_http.static_block_reason(url or "")
    if blocked:
        facts["directory_probe_refused"] = blocked
    elif ip is not None:
        facts["directory_probe_refused"] = "ip_literal_host"
    return facts


def _sources(cand):
    out = []
    for item in json.loads(cand.get("sources_json") or "[]"):
        if isinstance(item, list) and item and item[0]:
            out.append({"source": item[0], "page": item[2] if len(item) > 2 else None})
    return out[:6]


def _review_row(cand):
    row = json.loads(cand["row_json"])
    row["id"] = cand["id"]
    return row


def collect(cand):
    """Probe one candidate (one probe per host at a time). Returns (row, rec, confirmed)."""
    kind, row = cand["kind"], _review_row(cand)
    with ar._host_lock(cand["address"]):
        if kind == "a2a":
            rec = ar.collect_a2a(row)
            confirmed = ar.answers_a2a((rec.get("stored") or {}).get("probes") or [])
        else:
            rec = ar.COLLECT[kind](row)
            confirmed = ar.CONFIRMED[kind](rec)
            if kind == "x402":
                confirmed = _place(cand, row, rec, confirmed)
    return row, rec, bool(confirmed)


def evidence(cand, row, rec):
    kind = cand["kind"]
    payload = ar.evidence(rec, row) if kind == "a2a" else ar.EVIDENCE[kind](rec, row)
    if "HEALTH" in payload:
        payload["HEALTH"] = {"new_listing": "not listed yet; no daily checks"}
    payload["ADDRESS"] = address_facts(cand["address"])
    payload["PROPOSAL"] = {"proposed_by": _sources(cand), "times_seen": cand.get("seen"),
                           "moves_listed_entry": bool(cand.get("listing_id"))}
    return payload


# ---------------------------------------------------------------- recorded resources

RECORDED_MAX = 3  # how many of the resources a source recorded are asked for one candidate
RECORDED_WRITE = "登记的地址没有确认是 x402；来源记录的付费资源回了合规的 402，按这个地址收录：%s"
FOUND_WRITE = "登记的地址不是付费接口；审查在同一站点探到的付费资源回了合规的 402，按这个地址收录：%s"
DESCRIPTOR_WRITE = "登记的地址自己不通（GET 回 %s）；站点描述文件里的付费资源回了合规的 402，按这个地址收录：%s"
_NOT_REACHED = ("host did not resolve", "no x402 evidence; network errors during probe")


def _site(url):
    """The host without a leading "www.": a root that redirects to its www host is still one site."""
    try:
        host = (urlsplit(url or "").hostname or "").rstrip(".").lower()
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def _not_reached(verify):
    lines = [str(e) for e in (verify or {}).get("evidence") or []]
    return bool(lines) and all(line.startswith(_NOT_REACHED) for line in lines)


def _own_site_address(cand, url):
    """`url` as another address of the candidate's own site. None for the registered address itself, another
    site, and anything an address rule refuses (a template, a tunnel, a private host ...)."""
    if not isinstance(url, str) or not url.strip():
        return None
    try:
        ingestion.validate_endpoint(url.strip())
        key = db._exact_endpoint(url.strip())
    except ValueError:  # MetadataValidationError is one
        return None
    if not key or _site(key) != _site(cand["address"]) or key.rstrip("/") == cand["address"].rstrip("/"):
        return None
    return key


def _recorded_addresses(cand, row):
    """The paid resources the proposing source recorded on the candidate's own site, in its order, at most
    RECORDED_MAX."""
    out = []
    samples = row.get("resource_samples")
    if isinstance(samples, str):  # the stored row keeps them the way the listing does, as JSON text
        try:
            samples = json.loads(samples)
        except ValueError:
            samples = None
    for sample in samples if isinstance(samples, list) else []:
        key = _own_site_address(cand, sample.get("url") if isinstance(sample, dict) else sample)
        if key is None or key in out:
            continue
        out.append(key)
        if len(out) == RECORDED_MAX:
            break
    return out


def _found_addresses(cand, trace):
    """The addresses of the candidate's own site where a probe of the second reviewer read a valid payment
    requirement, in its order, at most RECORDED_MAX: {address: the body it had sent, or None}."""
    out = {}
    for step in trace or []:
        seen = step.get("result") or {}
        if step.get("tool") != "probe_x402" or not (seen.get("status") == "verified" or seen.get("x402_valid")):
            continue
        key = _own_site_address(cand, seen.get("verified_url") or step.get("url"))
        if key is not None and len(out) < RECORDED_MAX:
            out.setdefault(key, step.get("body"))
    return out


def _listed_on(conn, site):
    """Whether an x402 listing already sits on this site, under either host form."""
    for origin in ("https://" + site, "https://www." + site, "http://" + site, "http://www." + site):
        clause, params = db._authority_prefix("url", origin)
        if any(_site(r[0]) == site for r in conn.execute("SELECT url FROM services WHERE " + clause, params)):
            return True
    return False


def recorded_resource(cand, row, rec):
    """An x402 site whose registered address did not verify, asked at the paid resources its source recorded.

    cdp-bazaar and similar sources name each paid resource. The crawlers keep one row per site, registered at
    the site root, with those resources as samples, and the review looked at the registered address only: a
    free root without a descriptor failed the verifier and the reviewers, asked whether the root is an x402
    endpoint, said no. 12-19: 227 sites refused or set aside had a recorded resource that answered with a
    valid payment requirement and no x402 listing.

    The resource is confirmed by the verifier that confirms a registered address and re-reads every listing
    each day, so what is written here is what that daily pass confirms. Not asked: a candidate that moves a
    listed entry, a submission (its own approval lists it and writes to the submitter), a host the first probe
    did not reach, a site that already has an x402 listing.

    Returns None when there is nothing to ask, else {"asked": [...], "address": the verified address or None}.
    The verifier's result for that address is left in rec["recorded_verify"]; rec itself is not kept."""
    if (cand["kind"] != "x402" or cand.get("listing_id") or _submitted(cand)
            or _not_reached(rec.get("verify"))):
        return None
    return _ask_for_payment(cand, row, rec, dict.fromkeys(_recorded_addresses(cand, row)))


def found_resource(cand, row, rec, trace):
    """An x402 site nobody recorded a paid resource of, asked at the addresses the second reviewer came across.

    Asked whether a site's free front page is an x402 endpoint, the reviewer rightly says no, and the site was
    refused or left for a person although that reviewer had read a valid payment requirement at another
    address of it (2026-12-02 to 2027-01-01: 57 refused sites still without a listing, 42 of them copies of one
    clock). The verifier is asked at that address, under the same exceptions as recorded_resource, and returns in
    the same form.

    An address that checks its input before it quotes does not show its price to the verifier's empty request.
    The reviewer's input got a quote, which names the seller's own example of a call: when that example gets
    one too it is kept with the listing ("declared"), for the daily checks to send."""
    if cand["kind"] != "x402" or cand.get("listing_id") or _submitted(cand):
        return None
    return _ask_for_payment(cand, row, rec, _found_addresses(cand, trace))


def _quoted_with_example(url, body):
    """(payment, what the seller declares of the call) of an address that quotes once its input is right."""
    sp = urlsplit(url)

    def post(client, content):
        r = crawlers._request_same_origin(client, "POST", url, "%s://%s" % (sp.scheme, sp.netloc),
                                          json_body=content)
        payment = crawlers._challenge_payment(r, url) if r.status_code == 402 else None
        return (payment if crawlers._valid_payment(payment) else None), crawlers.challenge_facts(r).get("bazaar")

    try:
        with public_http.client(timeout=crawlers._VERIFY_TIMEOUT, follow_redirects=False,
                                headers={"User-Agent": crawlers.UA, "Accept": "application/json"}) as client:
            example = bazaar.probe_body(post(client, body)[1])
            if example is None:
                return None, None
            return post(client, example)
    except Exception as exc:  # noqa: BLE001 - not confirmed
        log.info("x402 example not asked at %s: %s", sp.netloc, type(exc).__name__)
        return None, None


def _ask_for_payment(cand, row, rec, urls):
    """`urls`: {address: an input that got a quote there, or None}, asked in order until one is confirmed."""
    if not urls:
        return None
    site = _site(cand["address"])
    with closing(db.connect(read_only=True)) as conn:
        if _listed_on(conn, site):
            return None
    out = {"asked": [], "address": None}
    for url, body in urls.items():
        verify = ar._verify(url)
        out["asked"].append({"url": url, "status": verify.get("status"),
                             "checked": [str(e)[:200] for e in (verify.get("evidence") or [])[:4]]})
        if _not_reached(verify):
            break  # the host stopped answering: the other resources would wait for the same timeouts
        address = verify.get("verified_url") if verify.get("status") == "verified" else None
        declared = None
        if address is None and isinstance(body, dict):
            payment, declared = _quoted_with_example(url, body)
            if payment:
                address, verify = url, {"payment": payment}
        if not address or _site(address) != site or not _writable(row, address):
            continue
        if declared:
            out["declared"] = {bazaar.key(url): declared}
        out["address"] = db._exact_endpoint(address)
        out["payment"] = _terms(verify.get("payment"))
        rec["recorded_verify"] = verify
        break
    return out


def _terms(payment):
    """The payment terms kept with a review record: who is paid, on which network, how much."""
    payment = payment if isinstance(payment, dict) else {}
    return {key: payment.get(key) for key in ("pay_to", "network", "max_amount_usdc")}


def _writable(row, address):
    """Whether a listing may be written at `address`: no address rule refuses it (a template, a tunnel, a
    private host ...) and it was not taken down."""
    try:
        ingestion.validate_endpoint(address)
    except ValueError:
        return False
    with closing(db.connect(read_only=True)) as conn:
        try:
            db.assert_listing_not_retired(conn, "x402", dict(row, url=address))
        except db.RetiredListingError:
            return False
    return True


# What an address in service answers to an unpaid request without input: it wants input, a login, payment, or
# fewer requests. The health check reads these as reachable.
_IN_SERVICE = (400, 401, 402, 403, 422, 429)


def _broken(http):
    """Whether the registered address answered the verifier the way the health check reads as failing: an
    error to GET, and, where the verifier then asked by an empty POST (404, 405, 501), an error to that too."""
    get, post = (http or {}).get("get"), (http or {}).get("post")
    if not isinstance(get, int) or get < 400 or get in _IN_SERVICE:
        return False
    if get in (404, 405, 501):
        return isinstance(post, int) and post >= 400 and post not in _IN_SERVICE
    return True


def _place(cand, row, rec, confirmed):
    """Where a verified x402 proposal is to be written. Returns whether it is verified, at its registered
    address or at a paid resource its source recorded, and leaves in rec["place"]:
      paid            the address that asked for payment;
      address         where the listing goes when that is not the registered address: a recorded resource, or
                      the paid resource the verifier found through the site's descriptor when the registered
                      address itself answers with an error (_broken; the health check asks the listing's own
                      address: 12-19, two listings written at a root answering 404 and 406 read as failing
                      from their first probe);
      payment         the payment terms the verifier read there;
      registered_get  what the registered address answered to GET.
    A submission and a proposal that moves a listed entry get no place: they are written as before."""
    if cand.get("listing_id") or _submitted(cand):
        return confirmed
    verify, registered = rec.get("verify") or {}, cand["address"]
    status = (verify.get("endpoint_http") or {}).get("get")
    if confirmed:
        paid = db._exact_endpoint(verify.get("verified_url") or "") or registered
        elsewhere = (paid.rstrip("/") != registered.rstrip("/") and _site(paid) == _site(registered)
                     and _broken(verify.get("endpoint_http")) and _writable(row, paid))
        rec["place"] = {"paid": paid, "address": paid if elsewhere else None,
                        "payment": verify.get("payment"), "registered_get": status}
        return True
    recorded = recorded_resource(cand, row, rec)
    if not recorded:
        return False
    rec["recorded"] = recorded
    if not recorded["address"]:
        return False
    rec["place"] = {"paid": recorded["address"], "address": recorded["address"],
                    "payment": (rec.get("recorded_verify") or {}).get("payment"), "registered_get": status}
    return True


def _place_found(cand, row, rec, trace):
    """The same for what the second reviewer came across (found_resource)."""
    found = found_resource(cand, row, rec, trace)
    if not found:
        return False
    rec["found"] = found
    if not found["address"]:
        return False
    rec["place"] = {"paid": found["address"], "address": found["address"], "declared": found.get("declared"),
                    "payment": (rec.get("recorded_verify") or {}).get("payment"),
                    "registered_get": ((rec.get("verify") or {}).get("endpoint_http") or {}).get("get")}
    return True


# ---------------------------------------------------------------- one site, one listing

SAME_SITE = "同一个站点上同一个卖家已有条目 #%d（%s），收款地址相同；这个地址记在那条条目上，不另收一条"
SAMPLES_MAX = 50  # how many resources a listing shows: the crawlers and a fold keep as many


def site_listing(cand, place):
    """The listing a verified x402 proposal belongs to: the same seller's, on the proposal's own site
    (2026-12-20). None when the site has none, and the proposal is listed as before.

    A site is one listing and its paid addresses are that listing's resources. A person's submission of
    another address joins the site's listing (jobs.approve, 12-18) and so does a paid address the daily pass
    finds (reverify_x402._same_origin_seller). A proposal a source brought was written as a listing of its
    own: another source registering another address of a listed site made a second listing of it (in the week
    to 12-19, 8 to 62 a day; on 12-20, 1,029 sites held 2,304 listings and were folded by hand, for the third
    time). The seller is told as there: the same origin and the payee the verifier read just now
    (db.find_same_origin_service).

    Listed on its own, as before: an address paid to another payee, or on a site whose listing names none; an
    address on a host that several operators share or may share (reviewed as shared, or found to hold many
    paths and not reviewed yet); a copy of an MCP server or an A2A agent on a gateway, which keeps one x402
    listing for each server it hosts; an address an owner-verified listing does not declare among its
    resources (its owner decides what it lists); an address of a site whose listing the health check reads as
    down (the listing's own address stopped answering: a working address is not put behind it)."""
    paid = place["paid"]
    with closing(db.connect(read_only=True)) as conn:
        if db.is_shared_host(conn, (urlsplit(paid).hostname or "").lower()):
            return None
        if cand.get("source") in ("mcp", "a2a") and db.is_gateway_origin(conn, db._endpoint_authority(paid)):
            return None
        for payee in _payees(place.get("payment")):
            found = db.find_same_origin_service(conn, paid, payee)
            if found is None:
                continue
            if found.get("health") == "down" or (
                    found.get("owner_verified") and db.without_scheme(paid) not in _declared(found)):
                return None
            return found
    return None


def _samples(listing):
    samples = listing["resource_samples"]
    if isinstance(samples, str):
        try:
            samples = json.loads(samples)
        except ValueError:
            samples = None
    return [sample for sample in samples or [] if isinstance(sample, dict)]


def _declared(listing):
    """The addresses a listing names as its resources, without their scheme."""
    return {db.without_scheme(sample.get("url")) for sample in _samples(listing)}


def join_candidate(cand_id, listing_id, verdict, reason, review=None, usage=None, address=None):
    """A verified address of a site whose seller is listed: no second listing is written. The candidate points
    at that listing ("redirected": a source naming the address again vouches for the listing), its sources are
    recorded there and the listing is confirmed (its seller asked for an x402 payment just now).

    The address becomes one of the listing's resources and what the proposal says of it stays in the listing's
    search text, as when listings of one site are folded (fold_origin). Not where the list is someone else's
    to state: an owner-verified listing, and one whose list the daily pass read from the site's own descriptor
    (the next pass reads it again). A list that is full (SAMPLES_MAX) stays as it is and the address is kept
    in the search text only.

    Returns False, with nothing changed, when the listing is gone by now (taken off or folded into another
    since it was looked up): the candidate stays pending and the next run places it anew."""
    usage = usage or {}

    def op():
        with db.writer() as conn:
            cand = dict(conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone())
            listing = conn.execute("SELECT * FROM services WHERE id=?", (listing_id,)).fetchone()
            if listing is None:
                return False
            db.set_change_source(conn, ACTOR)
            for src in json.loads(cand["sources_json"] or "[]"):
                if isinstance(src, list) and src and src[0]:
                    db._record_source(conn, "x402", int(listing_id), tuple((src + [None, None])[:3]))
            values = {"x402_ok": 1}
            try:
                official = set(json.loads(listing["official_fields"] or "[]"))
            except ValueError:
                official = set()
            paid = address or cand["address"]
            row = json.loads(cand["row_json"])
            if not listing["owner_verified"]:
                # The source that came first may have known only the host.
                told = db.known_words(row, listing)
                values.update({k: v for k, v in told.items() if '"%s"' % k not in (listing["owner_edited"] or "")})
            if not listing["owner_verified"] and "resource_samples" not in official:
                values["resources_text"] = db.resources_text(
                    (listing["resources_text"] or "").splitlines()
                    + [{"url": paid, "description": " ".join(
                        x for x in (row.get("name"), row.get("description")) if x)}])
                # Without a list of its own the listing's address is its one resource; this is the next.
                samples = _samples(listing) or [{"url": listing["url"], "kind": "x402-resource"}]
                if (len(samples) < SAMPLES_MAX
                        and db.without_scheme(paid) not in {db.without_scheme(s.get("url")) for s in samples}):
                    samples.append({"url": paid, "kind": "x402-resource"})
                    values["resource_samples"] = json.dumps(samples, ensure_ascii=False)
                    values["resource_count"] = max(int(listing["resource_count"] or 0), len(samples))
            conn.execute("UPDATE services SET %s WHERE id=?" % ", ".join(k + "=?" for k in values),
                         [*values.values(), int(listing_id)])
            _mark(conn, cand_id, "redirected", verdict, reason, review, usage, int(listing_id))
            return True
    joined = db.with_retry(op)
    if joined:
        _settle_attached(cand_id)
    return joined


# ---------------------------------------------------------------- one business, one listing

TWINS_MAX = 3  # how many listings that could be the same business are asked for their words
SAME_BUSINESS_VERDICT = "same_business"  # it is an x402 endpoint; "not_x402" would say otherwise
PAID_ALIKE, SAME_DOMAIN = "收款地址相同", "在同一个可注册域名下"
SAME_BUSINESS = ("不重复收录：同一个业务已按 #%d 收录（%s）。两个地址%s，路径相同，"
                 "在 402 里对自己的说明相同，站点首页也相同")
_FRONT_TEXT = 2000  # how much of a front page without a title or a name is compared
_PLACING = threading.Lock()
# What a payment requirement says about the payment itself. A description of nothing else ("Protected resource",
# "Payment required", "You must pay", "Payment of 0.01 USDC on Base to 0x...") names nothing that is sold.
_STOCK = frozenset("""a an and access api base by call calls content cost endpoint ethereum fee for in is mainnet
micropayment must network of on one or paid pay payment payments pays per premium price protected request requests
required requires resource resources service solana the this to usd usdc via with x402 you your""".split())


def _names_nothing(words):
    """Whether a 402's description says only that payment is asked: stock words, amounts, addresses."""
    return not [word for word in re.findall(r"\w+", words.lower())
                if word not in _STOCK and not word.isdigit() and not re.fullmatch(r"0x[0-9a-f]{6,}", word)]


def _offer(payment):
    """What a payment requirement asks: (the networks it takes payment on, the amount in USDC)."""
    if isinstance(payment, str):
        try:
            payment = json.loads(payment)
        except ValueError:
            payment = None
    if not isinstance(payment, dict):
        return frozenset(), None
    accepts = payment.get("accepts")
    networks = set()
    for entry in [payment] + [a for a in (accepts if isinstance(accepts, list) else []) if isinstance(a, dict)]:
        listed = entry.get("networks")
        for network in [entry.get("network"), entry.get("chain")] + (listed if isinstance(listed, list) else []):
            family = crawlers._mainnet_family(db.network_id(network)) if network else None
            if family:
                networks.add(family)
    amount = payment.get("max_amount_usdc")
    return frozenset(networks), round(float(amount), 6) if isinstance(amount, (int, float)) else None


def _another_offer(mine, theirs):
    """Whether two payment requirements are seen to differ: both name networks and not the same ones, or both
    name an amount and not the same one. What either leaves out is not compared."""
    (my_networks, my_amount), (their_networks, their_amount) = _offer(mine), _offer(theirs)
    return bool(my_networks and their_networks and my_networks != their_networks) or (
        my_amount is not None and their_amount is not None and my_amount != their_amount)


def _payees(payment):
    """The addresses a stored or a verified payment names as payee."""
    if isinstance(payment, str):
        try:
            payment = json.loads(payment)
        except ValueError:
            return []
    if not isinstance(payment, dict):
        return []
    accepts = payment.get("accepts")
    out = []
    for entry in [payment] + [a for a in (accepts if isinstance(accepts, list) else []) if isinstance(a, dict)]:
        payee = str(entry.get("pay_to") or entry.get("payTo") or "").strip()
        if payee and payee not in out:
            out.append(payee)
    return out


def _sells_at(url, samples, path):
    """Where a listing sells at `path`: its own address, or one of its resources on its own site; else None.
    2027-01-01: one seller's 21 deployments of a listed service, each registered at its front page, were seen
    to be that service only by hand, the listing standing at another of its 269 paid paths."""
    if urlsplit(url or "").path.rstrip("/") == path:
        return url
    for sample in _samples({"resource_samples": samples}):
        other = sample.get("url")
        if isinstance(other, str) and _site(other) == _site(url) and urlsplit(other).path.rstrip("/") == path:
            return other
    return None


def _twins(conn, address, payment, site):
    """Listings on other hosts that could be the business at `address`, listed already: selling at the same
    path, and by the same seller, which is one paid to the same address or one under the same registrable domain
    (one hosting account: 78 hosts of one Cloudflare account, each paid to an address of its own).
    [(listing id, url, PAID_ALIKE or SAME_DOMAIN, the words the daily pass last read in its 402)]: first those
    the daily pass confirmed and the health check reads as up, which are the ones that can be asked."""
    path = urlsplit(address).path.rstrip("/")
    if not path:
        return []
    found = {}

    def add(rows, how, same):
        for listing_id, url, stored, confirmed, health, words, samples in rows:
            if listing_id in found or _site(url) == site or not same(url, stored):
                continue
            sells_at = _sells_at(url, samples, path)
            if sells_at:
                found[listing_id] = ((not confirmed, health != "ok", how != PAID_ALIKE, int(listing_id)),
                                     (int(listing_id), sells_at, how, words or ""))

    def fold(payee):
        return payee.lower() if payee.startswith("0x") else payee

    columns = ("SELECT id, url, payment, x402_ok, health, challenge_description, resource_samples FROM services "
               "WHERE ")
    for payee in _payees(payment):
        if len(payee) < 20 or "%" in payee or "_" in payee:
            continue
        add(conn.execute(columns + "payment LIKE ?", ("%" + payee + "%",)), PAID_ALIKE,
            lambda url, stored, payee=payee: fold(payee) in {fold(p) for p in _payees(stored)})
    owner = popularity.site(address)
    # A platform that hosts anyone under its own domain is not one seller: unrelated apps under railway.app
    # and IP hosts under sslip.io had been taken for one owner.
    if owner and owner not in popularity.DENY_SITES:
        add(conn.execute(columns + "url LIKE ?", ("%" + owner + "%",)), SAME_DOMAIN,
            lambda url, stored: popularity.site(url) == owner)
    return [twin for _order, twin in sorted(found.values())]


def _said(url):
    """What a paid address says about itself in its 402, asked unpaid the way the verifier asks a registered
    address: GET, then an empty POST when GET answers 404, 405 or 501. None when it does not ask for an x402
    payment now, "" when it does and describes nothing."""
    parts = urlsplit(url)
    origin = "%s://%s" % (parts.scheme, parts.netloc)
    try:
        with public_http.client(timeout=crawlers._VERIFY_TIMEOUT, follow_redirects=False,
                                headers={"User-Agent": crawlers.UA, "Accept": "application/json"}) as client:
            response = crawlers._request_same_origin(client, "GET", url, origin)
            if response.status_code in (404, 405, 501):
                response = crawlers._request_same_origin(client, "POST", url, origin, json_body={})
            if response.status_code != 402 or not crawlers._valid_payment(
                    crawlers._challenge_payment(response, url, same_origin=True)):
                return None
            return crawlers.challenge_facts(response).get("description") or ""
    except Exception:  # noqa: BLE001 - an address that cannot be asked says nothing
        return None


def _front(url):
    """What the site of `url` shows on its free front page, to tell two sites apart: the status, then the page
    title; for a JSON page its name; for a redirect to another site where it leads; else the start of the
    page. Case and spacing aside, the site's own host name left out (a canonical link, an example call).

    None when the page cannot be read, and where what the root answers is the same on unrelated sites
    (12-20): an error, since hosts that serve only an API answer "404 not found" alike whatever each sells;
    a redirect that stays on the site (to /login, to /docs, to the www host) is followed once, and the page
    it leads to is the front page."""
    parts = urlsplit(url)
    origin = "%s://%s" % (parts.scheme, parts.netloc)
    try:
        with public_http.client(timeout=crawlers._VERIFY_TIMEOUT, follow_redirects=False,
                                headers={"User-Agent": crawlers.UA, "Accept": "application/json"}) as client:
            response = crawlers._bounded_stream_request(client, "GET", origin + "/")
            if 300 <= response.status_code < 400:
                landed = urljoin(origin + "/", str(response.headers.get("location") or ""))
                if _site(landed) == _site(url) and landed.rstrip("/") != origin:
                    response = crawlers._bounded_stream_request(client, "GET", landed)
        status, text = response.status_code, response.content.decode("utf-8", "replace")
        if status >= 400:
            return None
        if 300 <= status < 400:
            shown = "to " + str(response.headers.get("location") or "")
        else:
            title = re.search(r"<title[^>]*>(.*?)</title>", text, re.I | re.S)
            try:
                page = json.loads(text) if not title else None
            except ValueError:
                page = None
            page = page if isinstance(page, dict) else {}
            name = next((page[key] for key in ("name", "service", "title")
                         if isinstance(page.get(key), str) and page[key].strip()), None)
            shown = ("title " + title.group(1) if title and title.group(1).strip() else
                     "name " + name if name else text[:_FRONT_TEXT])
    except Exception:  # noqa: BLE001 - a page that cannot be read shows nothing
        return None
    shown, site = _words(shown), _site(url)
    for own in ("www." + site, site) if site else ():
        shown = shown.replace(own, "{host}")
    return "%d %s" % (status, shown)


def _words(text):
    """A text for comparing two addresses: case and spacing aside, nothing else. A host name in a 402's
    description is part of what it says: six hosts of one seller said "One paid call on <host> ..." and
    nothing else that differed, and each sells the market data of another country."""
    return " ".join(str(text or "").lower().split())


def same_business(address, twins):
    """Whether the business at a verified `address` is listed already on another host (2026-12-19).

    A listing is a business, not a host name. One Cloudflare account had a clock at /now on 78 hosts, each
    paid to an address of its own; a service answers on its own domain and on the host it is deployed to: one
    business each. Another seller has 306 hosts with one small API each, another answers /verify on three
    hosts for three different checks, a third /api on six hosts for six countries, a fourth sells "all pages
    of this site" on seven sites: those are different businesses and are listed separately, whoever is paid.

    So a twin (_twins: the same seller, the same path) is the same business only when both show it: each
    address says the same words about itself while asking for payment, and the two sites show the same front
    page (_front). Words alone are not enough: a listing stands for its site, and three sites of one seller,
    a lookup, a document tool and an extractor, sell the same prepaid credits at the same path in the same
    words. Where either cannot be seen (no description in the 402, or one that says only that payment is
    asked; a twin that asks for no payment now; a front page that cannot be read or is an error page) nothing
    shows it is the same business, and it is listed. 12-20: two search services of one seller, 0.01 and 0.003
    USDC a call, both say "Protected resource" at /batch; a test deployment and the service it tests both
    answer their root with the framework's 404 page.

    Returns {"same": listing id or None, "url", "how", "compared": [[listing id, what was seen], ...]}."""
    out = {"same": None, "compared": []}
    mine = _words(_said(address))
    if not mine or _names_nothing(mine):
        out["compared"].append([None, "this address states no description in its 402" if not mine else
                                "this address's 402 says only that payment is asked"])
        return out
    front = None
    # Asked first: those whose words, as the daily pass last read them, are these words.
    for listing_id, url, how, stored in sorted(twins, key=lambda twin: _words(twin[3]) != mine)[:TWINS_MAX]:
        theirs = _said(url)
        if theirs is None:
            seen = "asks for no payment now"
        elif not theirs:
            seen = "states no description in its 402"
        elif _words(theirs) != mine:
            seen = "other words in its 402"
        else:
            if front is None:
                front = _front(address) or ""
            other = _front(url)
            if front and other == front:
                out.update(same=listing_id, url=url, how=how)
                out["compared"].append([listing_id, "same words, same front page"])
                return out
            seen = "same words, %s" % ("another front page" if front and other else "a front page that cannot be read")
        out["compared"].append([listing_id, seen])
    return out


def business_hold(cand, place):
    """same_business() for a proposal about to be written at place["paid"]; None when no listing on another
    host is by the same seller at the same path.

    A twin that asks another price, or takes payment on other networks, is another offer and is not compared
    (12-20: one chat service on two hosts, one of them taking payment on Solana only; one tool at 0.001 and
    at 0.003 USDC). The proposal's terms are the ones the verifier read just now, the twin's the ones the
    daily pass stored with its listing."""
    with closing(db.connect(read_only=True)) as conn:
        twins = _twins(conn, place["paid"], place.get("payment"), _site(cand["address"]))
        other = [twin for twin in twins if _another_offer(place.get("payment"), conn.execute(
            "SELECT payment FROM services WHERE id=?", (twin[0],)).fetchone()[0])]
    if not twins:
        return None
    alike = [twin for twin in twins if twin not in other]
    held = same_business(place["paid"], alike) if alike else {"same": None, "compared": []}
    held["compared"] += [[twin[0], "another price or another payment network"] for twin in other]
    return held


# ---------------------------------------------------------------- model steps

def full_review(cand, row, rec, payload):
    kind = cand["kind"]
    first_system, second_system, tools = PROMPTS[kind]
    first, u1 = ar.first_review(payload, first_system)
    pages = [s["page"] for s in _sources(cand) if s.get("page")]
    scope = ar.Scope(ar._scope_urls(kind, row, rec), [urlsplit(u).hostname for u in pages])
    extra = ({"more_card_fields": {k: row.get(k) for k in ("provider_url", "homepage_url", "documentation_url")}}
             if kind == "a2a" else {})
    second, trace, u2, turns = ar.second_review(
        {"evidence": payload, "first_review": first, **extra, "source_pages": pages,
         "allowed_domains": scope.describe()}, scope, second_system, tools)
    return {"first": first, "second": second, "trace": trace, "turns": turns,
            "problem": ar.claim_problem(second, rec, trace),
            "usage": {"prompt_tokens": u1["prompt_tokens"] + u2["prompt_tokens"],
                      "completion_tokens": u1["completion_tokens"] + u2["completion_tokens"]}}


def decide(kind, first, second, problem, quiet=None, parked=False):
    """`quiet`: what silent() saw at the address, None when something answered there. `parked`: the candidate
    waited as not answering and is being looked at again (_parked)."""
    v2, v1 = (second or {}).get("verdict"), (first or {}).get("verdict")
    sure = (second or {}).get("confidence") in ("high", "medium") and not problem
    if sure and v2 == kind:
        # An MCP address is listed because it answers as one or is gated; one that is gone or does not connect
        # does neither, whatever another path on its host does (12-10: a root address answering 404 was written
        # because /mcp beside it worked). x402 differs: VERDICTS lets a documented endpoint be failing for now.
        return "manual" if quiet and kind == "mcp" else "write"
    if sure and v2 == "unreachable":
        return "unreachable"
    if sure and v2 == v1 == "not_" + kind:
        return "refuse"
    # The first reviewer, who has no tools, could not tell; the second looked it up and is certain. On 19
    # mornings to 2026-12-30 a person settled 34 such MCP and A2A rows and listed none. An x402 site is set
    # aside instead: asked again in a week without the model, and it may sell by then.
    if (sure and v2 == "not_" + kind and v1 == "undecidable" and second["confidence"] == "high"
            and kind != "x402" and not parked):
        return "refuse"
    # The reviewers did not settle it. When nothing answers at the address and the second reviewer did not find
    # the service there either, a person has nothing more to go on: it waits as unreachable and is looked at
    # again in a week (12-17: 19 of the day's 31 unsettled proposals on a public address, all set aside by hand,
    # as on the days before). One the reviewer did find stays for a person, who may know the right address.
    # The same goes for one that waited as unreachable and is looked at again, whatever answers at the address
    # now: a notice that the product was withdrawn beside a descriptor the site still serves, a parked domain,
    # a hosting platform's "no such app" page (12-18: 121 such rows came back for a person in one night and all
    # went back to unreachable, as 123 had on 12-10).
    # And for one that neither reviewer took for the service (2027-01-01), mostly a host that turns programs
    # away or a site whose front page is free. Those a person did list had answered when asked again or sold at
    # another address, and the run looks for both itself now before it sets a row aside. Where the first one
    # did take it for the service, a person looks: of 47 such MCP rows 28 were listed.
    unfound = {v1, v2} <= {"not_" + kind, "unreachable", "undecidable"}
    return "unreachable" if v2 != kind and (quiet or parked or unfound) else "manual"


# ---------------------------------------------------------------- nothing answers

PARKED = ("unreachable", "discontinued")  # the verdict a candidate keeps while it waits in state "unreachable"
GONE = (404, 410)
STILL_SILENT = "一周后重查，地址上仍然没有服务应答（%s）；不交模型审，继续按连不上保留"
NOTHING_THERE = "地址上没有服务应答（%s），审查也没有认定它是这类端点，按连不上保留。审查意见：%s"
STILL_NOT_IT = "一周后重查，地址上有应答，但审查仍没有认定它是这类端点；继续按连不上保留。审查意见：%s"
UNSETTLED = "地址上有应答，审查没有认定它是这类端点，目录再探一次也没有确认；先放着，一周后来源再报时重查。审查意见：%s"
AGAIN_WRITE = "目录自己的探测已确认（审查之后再探的一次；第一次没有确认）"
UNCHANGED = "一周后重查，探测看到的和上次一样；不交模型审，继续按连不上保留。上次的理由："
_X402_NOTHING = re.compile(r"host did not resolve|no x402 evidence; network errors during probe$|"
                           r"no /\.well-known/x402 and no 402 challenge from endpoint$|"
                           r"endpoint \S+ answers GET with \d+ and an unpaid empty POST with \d+$")


STILL_REFUSED = "一个月后重查，地址上仍然没有 x402 付款要求；不交模型审，继续不收录。上次的理由："


def _refused(cand):
    """An x402 proposal refused before for want of a payment requirement; db.intake_hold made it pending again
    when a crawl named the address a month or more later."""
    return (cand["kind"] == "x402" and bool(cand.get("reviewed_at")) and cand.get("verdict") in db.INTAKE_NO_PAYMENT
            and not _submitted(cand))


def _parked(cand):
    """Reviewed before and left as not answering; db.intake_hold made it pending again when a source proposed
    the address a week or more later."""
    return bool(cand.get("reviewed_at")) and cand.get("verdict") in PARKED


def _reply(http, err=None):
    return "回 %s" % http if http is not None else "没有连上（%s）" % (err or "无应答")


def _no_service(http):
    return http is None or http in GONE or http >= 500


def silent(kind, rec):
    """What the directory's own probe saw when nothing at the address answers for a service: no connection,
    the address gone (404, 410) or a server error. None when something answered, and for A2A, whose probes
    are not summarised here. Any other reply (200, 400, 401, 402, 403, 405 ...) is for the reviewers."""
    if kind == "mcp":
        init, sse = rec.get("init") or {}, rec.get("sse")
        if not _no_service(init.get("http")):
            return None
        seen = "initialize " + _reply(init.get("http"), init.get("err"))
        if sse is not None:  # asked when initialize got 404: an SSE-only server answers the GET
            if not _no_service(sse.get("http")):
                return None
            seen += "，GET " + _reply(sse.get("http"), sse.get("err"))
        return seen
    if kind == "x402":
        verify = rec.get("verify") or {}
        lines = [str(e) for e in verify.get("evidence") or []]
        if verify.get("status") == "verified" or not lines or not all(_X402_NOTHING.match(e) for e in lines):
            return None  # a descriptor, a 402 of any kind, an input check, a redirect: something is there
        asked = verify.get("endpoint_http") or {}
        codes = [asked[k] for k in ("get", "post") if asked.get(k) is not None]
        if not all(_no_service(code) for code in codes):
            return None
        if not codes:
            return "域名不解析" if lines[0].startswith("host did not resolve") else "没有连上"
        return "GET " + _reply(asked.get("get")) + ("，空 POST " + _reply(asked["post"]) if "post" in asked else "")
    return None


def glimpse(kind, rec):
    """What the directory's own probe saw at the address, kept with a candidate that is left "unreachable" and
    compared at its next look: statuses and the verifier's findings, which stay the same while nothing changes
    there; no bodies, headers or timings. None for A2A, whose probes are not summarised here.

    12-18: of the 96 x402 rows of that night's weekly batch whose 12-10 record survives, 94 showed the probe
    exactly what they had shown a week before; each still got both reviewers (about 30,000 input tokens a row)."""
    if kind == "mcp":
        def reply(p):
            return None if p is None else [p.get("http"), p.get("err"), p.get("ct"), p.get("code")]
        return {"init": reply(rec.get("init") or {}), "sse": reply(rec.get("sse"))}
    if kind == "x402":
        verify = rec.get("verify") or {}
        return {"status": verify.get("status"), "evidence": [str(e) for e in verify.get("evidence") or []],
                "endpoint_http": verify.get("endpoint_http") or {}}
    return None


def _last_review(cand):
    try:
        review = json.loads(cand.get("review_json") or "{}")
    except ValueError:
        return {}
    return review if isinstance(review, dict) else {}


UNROUTABLE = "主机名解析到私有、本地或保留地址，公网上连不到；目录不向这类地址发请求，不交模型审，按连不上保留"


def unroutable(payload):
    """The host resolves, but to an address nobody reaches over the public internet (private, loopback,
    link-local, reserved such as the discard prefix 100::). The probe and the reviewers' tools refuse to send
    there, so a review has nothing to read. 2026-12-17: one source proposed 871 such addresses in a night
    (workers.dev names answering AAAA 100:: only); each got both reviewers, 122 were left for a person."""
    return (payload.get("ADDRESS") or {}).get("dns") == DNS_FACT["private"]


# ---------------------------------------------------------------- Apify Actors

APIFY_MCP = ("Apify Actor 的定义声明了 MCP 端点（latest build 的 webServerMcpPath=%s），standby 已启用、未弃用；"
             "收录在 standby 地址加这个路径上，调用需 Apify API Token")
APIFY_MCP_ROOT = ("Apify Actor 的定义声明了 MCP 端点（latest build 的 webServerMcpPath=%s），standby 已启用、未弃用；"
                  "声明的路径就是根或不是普通路径，收录 standby 根地址，调用需 Apify API Token")
APIFY_NO_MCP = ("Apify Actor 的定义没有声明 MCP 端点（latest build 无 webServerMcpPath），standby 地址只是普通 HTTP 接口，"
                "只回 Apify 通用的缺 Token 401；商店的 MCP 分类不等于 MCP 端点，按规则不收录")


_APIFY_PATH_RE = re.compile(r"(?:/[A-Za-z0-9._~-]+)+/?\Z")


def apify_mcp_address(facts) -> str | None:
    """Where the build says its MCP interface is: the standby address plus webServerMcpPath. Apify's
    actor.json reference: "This path becomes part of the Actor's stable URL". The Store only gives the standby
    root, and until 2026-12-15 the listing was written there: 1,696 listings, each with a call example aimed
    at the root. None when the declared path is the root itself or is not a plain path."""
    base, path = (facts.get("standby_url") or "").rstrip("/"), facts.get("mcp_path") or ""
    if not base or not _APIFY_PATH_RE.match(path) or any(part in (".", "..") for part in path.split("/")):
        return None
    return base + path


def apify_decision(cand):
    """An Apify Store Actor the probe could not confirm is settled by its own build definition (2026-12-09).
    Its standby address answers a missing token with Apify's generic 401 whether or not it serves MCP, and the
    Store's MCP category is self-assigned, so the reviewers cannot tell and it ended up "manual" every day.
    Returns (decision, verdict object, facts); None for any other candidate, and when the definition cannot be
    read or does not belong to this address: those are reviewed as usual. For "write", facts["mcp_address"] is
    the address to write it at (None: the candidate's own, the standby root)."""
    if cand["kind"] != "mcp" or cand.get("source") != "apify":
        return None
    facts = crawlers.apify_mcp_declaration(cand.get("source_id"))
    if facts is None or not db.same_listing_address(facts["standby_url"] or "", cand["address"]):
        return None
    if not facts["mcp_path"]:
        return "refuse", {"verdict": "not_mcp", "reason": APIFY_NO_MCP}, facts
    if facts["standby"] and facts["public"] and not facts["deprecated"]:
        facts["mcp_address"] = apify_mcp_address(facts)
        reason = (APIFY_MCP if facts["mcp_address"] else APIFY_MCP_ROOT) % facts["mcp_path"]
        return "write", {"verdict": "mcp", "reason": reason}, facts
    return None


# ---------------------------------------------------------------- outcomes

def _submission_id(cand):
    sid = str(cand.get("source_id") or "")
    if cand["kind"] == "x402" and cand.get("source") == "submission" and sid.startswith("sub:") and sid[4:].isdigit():
        return int(sid[4:])
    return None


def _settle_attached(cand_id, refused=None):
    """Finish the submissions that came in for the address while another source's proposal of it was waiting.

    db.intake_hold keeps them among the sources of the candidate and the submission says "queued"; the review
    finished only the submission a candidate was made from. 2026-12-29: a seller submitted an MCP server and, 29
    seconds later, the x402 address that server had named. The address was listed, the submission stayed queued
    and the seller was told nothing. Listed now: its own approval finds the listing and writes to the submitter.
    `refused`: the reason, when the address is not listed."""
    with closing(db.connect(read_only=True)) as conn:
        cand = dict(conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone())
        waiting = []
        for src in json.loads(cand["sources_json"] or "[]"):
            sub_id = _submission_id(dict(cand, source=src[0], source_id=src[1])) if len(src) > 1 else None
            if sub_id is not None and conn.execute("SELECT 1 FROM submissions WHERE id=? AND status='queued'",
                                                   (sub_id,)).fetchone():
                waiting.append(sub_id)
    for sub_id in waiting:
        def op(sub_id=sub_id):
            with db.writer() as conn:
                db.mark_submission(conn, sub_id, "rejected" if refused else "pending",
                                   note=refused or "intake review approved")
        db.with_retry(op)
        if not refused:
            from . import jobs
            jobs.review_submission(sub_id, "intake-review")


def _mark(conn, cand_id, state, verdict, reason, review, usage, listing_id=None):
    conn.execute(
        "UPDATE intake_candidates SET state=?,verdict=?,reason=?,review_json=?,tokens_in=COALESCE(tokens_in,0)+?,"
        "tokens_out=COALESCE(tokens_out,0)+?,reviewed_at=?,listing_id=COALESCE(?,listing_id) WHERE id=?",
        (state, verdict, (reason or "")[:300] or None, json.dumps(review, ensure_ascii=False, default=str),
         int(usage.get("prompt_tokens") or 0), int(usage.get("completion_tokens") or 0), int(time.time()),
         listing_id, cand_id))


def write_candidate(cand_id, *, address=None, verdict=None, reason=None, review=None, usage=None,
                    actor=ACTOR, model=None, payment=None, declared=None):
    """Write an approved candidate, at `address` when the review found the service there.
    Returns the listing id (None for an x402 submission, which its own approval finishes).

    `payment`: the terms the verifier read at the paid address. They are kept with a new x402 listing whose
    source names no payee (only one source does): the daily pass tells the same seller on a site by the payee
    stored with the listing, and until it has written one itself it took the paid address of a listing at a
    site root for a new service and proposed it (427 such pairs by 12-19); same_business looks there too.

    `declared`: how the seller's 402 says its address is called ({address: declaration}). The daily checks
    send its example to an address that checks its input before it quotes."""
    usage = usage or {}
    sub_id = None

    def op():
        nonlocal sub_id
        with db.writer() as conn:
            cand = dict(conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone())
            kind = cand["kind"]
            moved = bool(address) and db._exact_endpoint(address) != cand["address"]
            sub_id = _submission_id(cand)
            if sub_id is not None and not moved:
                _mark(conn, cand_id, "approved", verdict, reason, review, usage)
                db.mark_submission(conn, sub_id, "pending", note="intake review approved")
                return None
            row = json.loads(cand["row_json"])
            # The receipt that waited with the proposal: the move it vouches for is recorded as a transition,
            # so a source that still names the old address is stale, not held for a person.
            receipt = source_lifecycle.receipt_from_payload(row.pop("_endpoint_observation", None))
            if receipt is not None:
                row["_endpoint_observation"] = receipt
            if address:
                row[db.INTAKE_ADDRESS[kind]] = address
            if kind == "x402" and _payees(payment) and not _payees(row.get("payment")):
                row["payment"] = payment
            row["_intake_approved"] = True
            _created, listing_id = UPSERT[kind](conn, row)
            if declared:
                db.merge_service_declarations(conn, int(listing_id), declared, "challenge")
            for src in json.loads(cand["sources_json"] or "[]"):
                if isinstance(src, list) and src and src[0]:
                    db._record_source(conn, kind, int(listing_id), tuple((src + [None, None])[:3]))
            _mark(conn, cand_id, "redirected" if moved else "approved", verdict, reason, review, usage, listing_id)
            if sub_id is not None:
                db.mark_submission(conn, sub_id, "approved", note="intake review listed it at %s" % address)
                sub_id = None
            table, col = ar.LISTING[kind]
            stored = conn.execute(f"SELECT {col} FROM {table} WHERE id=?", (listing_id,)).fetchone()
            conn.execute(
                "INSERT OR REPLACE INTO agent_reviews (kind,listing_id,endpoint,mode,action,verdict,first_json,"
                "second_json,trace_json,evidence_json,problem,model,prompt_version,tokens_in,tokens_out,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (kind, listing_id, (stored[0] if stored else "") or "", "intake", "keep", verdict,
                 json.dumps((review or {}).get("first"), ensure_ascii=False),
                 json.dumps((review or {}).get("second") or (review or {}).get("screen"), ensure_ascii=False),
                 json.dumps((review or {}).get("trace") or [], ensure_ascii=False),
                 json.dumps((review or {}).get("evidence"), ensure_ascii=False, default=str), None,
                 model or actor, PROMPT_VERSIONS[kind], int(usage.get("prompt_tokens") or 0),
                 int(usage.get("completion_tokens") or 0), int(time.time())))
            return int(listing_id)
    listing_id = db.with_retry(op)
    if sub_id is not None and listing_id is None:
        from . import jobs  # the submission's own approval lists it and sends its confirmation
        jobs.review_submission(sub_id, "intake-review")
    _settle_attached(cand_id)
    return listing_id


def refuse_candidate(cand_id, verdict, reason, review=None, usage=None):
    """Not written; the candidate stays "rejected", so the same address is skipped when proposed again."""
    usage = usage or {}

    def op():
        with db.writer() as conn:
            cand = dict(conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone())
            _mark(conn, cand_id, "rejected", verdict, reason, review, usage)
            sub_id = _submission_id(cand)
            if sub_id is not None:
                db.mark_submission(conn, sub_id, "rejected", note=note)
    note = ("收录前审查不收录：%s" % (reason or verdict))[:500]
    db.with_retry(op)
    _settle_attached(cand_id, refused=note)


def drop_candidate(cand_id, rule):
    """A proposal that breaks a fixed address rule (queued before the rule applied): not kept."""
    def op():
        with db.writer() as conn:
            cand = conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone()
            if cand is None:
                return
            conn.execute("DELETE FROM intake_candidates WHERE id=?", (cand_id,))
            sub_id = _submission_id(dict(cand))
            if sub_id is not None:
                db.mark_submission(conn, sub_id, "rejected", note="address rule: %s" % rule)
    db.with_retry(op)


def set_state(cand_id, state, verdict, reason, review, usage):
    def op():
        with db.writer() as conn:
            _mark(conn, cand_id, state, verdict, reason, review, usage)
    db.with_retry(op)


# ---------------------------------------------------------------- run

def _still_pending(cand_id):
    with closing(db.connect(read_only=True)) as conn:
        row = conn.execute("SELECT state FROM intake_candidates WHERE id=?", (cand_id,)).fetchone()
    return row is not None and row[0] == "pending"


def _breaks_rule(cand):
    try:
        ingestion.validate_endpoint(cand["address"])
    except db.MetadataValidationError as exc:
        return str(exc)
    return None


def _submitted(cand):
    return cand.get("source") == "submission" or '"submission"' in (cand.get("sources_json") or "")


def _next_batch(taken, limit):
    """Pending candidates this run has not taken yet. Submissions go first, in a batch of their own; then
    proposals never reviewed, oldest first; then the ones reviewed before and reopened, longest-waiting first
    (12-10: about 5,400 "unreachable" ones came due on one night and, being the oldest rows, held that day's
    new proposals back until the evening)."""
    with closing(db.connect(read_only=True)) as conn:
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM intake_candidates WHERE state='pending' "
            "ORDER BY reviewed_at IS NOT NULL, COALESCE(reviewed_at, first_seen), first_seen, id")]
    rows = [r for r in rows if r["id"] not in taken]
    return ([r for r in rows if _submitted(r)] or rows)[:limit]


def run(limit=300, workers=4):
    """Review everything pending, `limit` at a time, including what is queued while it runs (2026-12-02: started
    after each crawl job and on each submission instead of hourly)."""
    model = ar.config()[2]
    counts = Counter()
    written = {"x402": [], "mcp": [], "a2a": []}
    lock = threading.Lock()

    def count(key, n=1):
        with lock:
            counts[key] += n

    def tokens(usage):
        count("tokens_in", int(usage.get("prompt_tokens") or 0))
        count("tokens_out", int(usage.get("completion_tokens") or 0))

    def probe(cand):
        try:
            row, rec, confirmed = collect(cand)
            return cand, row, rec, confirmed, evidence(cand, row, rec)
        except Exception as exc:  # noqa: BLE001 - retried next run
            log.warning("intake probe failed for #%s: %s", cand["id"], type(exc).__name__)
            count("errors")
            return None

    def apply(cand, decision, verdict_obj, review, usage, address=None, payment=None, listing=None,
              declared=None):
        verdict = (verdict_obj or {}).get("verdict")
        reason = (verdict_obj or {}).get("reason")
        if not _still_pending(cand["id"]):
            return
        try:
            if decision == "join":
                if not join_candidate(cand["id"], listing, verdict, reason, review, usage, address=address):
                    count("errors")  # the listing went away meanwhile: asked again next run
                    return
            elif decision == "write":
                listing_id = write_candidate(cand["id"], address=address, verdict=verdict, reason=reason,
                                             review=review, usage=usage, model=model if usage else None,
                                             payment=payment, declared=declared)
                if listing_id is not None:  # None: an x402 submission, probed by its own approval
                    with lock:
                        written[cand["kind"]].append(listing_id)
            elif decision == "refuse":
                refuse_candidate(cand["id"], verdict, reason, review, usage)
            else:
                set_state(cand["id"], decision, verdict, reason, review, usage)
        except (db.RetiredListingError, db.MetadataValidationError, ValueError) as exc:
            set_state(cand["id"], "error", verdict, "%s: %s" % (type(exc).__name__, exc), review, usage)
            decision = "error"
        count(decision)

    def settle(cand, rec, payload, said=None, usage=None):
        """Write what the directory's own probe confirmed. `said`: the reviewers' record when it was confirmed
        only after they were asked, with the `usage` of asking them."""
        said, usage = said or {}, usage or {}
        confirmed = AGAIN_WRITE if said else "目录自己的探测已确认"
        place = rec.get("place")
        if place is None:  # MCP, A2A; an x402 submission or one that moves a listed entry
            apply(cand, "write", {"verdict": cand["kind"], "reason": confirmed}, dict(said, evidence=payload), usage)
            return
        found, recorded = rec.get("found"), rec.get("recorded")
        seen = {"FOUND": found} if found else {"RECORDED": recorded} if recorded else {}
        with _PLACING:  # one x402 listing at a time: the next proposal is compared with what this one wrote
            try:
                site = site_listing(cand, place)
                held = None if site else business_hold(cand, place)
            except Exception as exc:  # noqa: BLE001 - retried next run
                log.warning("intake business check failed for #%s: %s", cand["id"], type(exc).__name__)
                count("errors")
                return
            if site:  # another address of a site whose seller is listed: recorded there, not listed twice
                count("same_site")
                seen["SITE"] = {"listing": int(site["id"]), "listed_at": site["url"], "address": place["paid"],
                                "payment": _terms(place["payment"])}
                apply(cand, "join", {"verdict": cand["kind"], "reason": SAME_SITE % (int(site["id"]), site["url"])},
                      dict(said, evidence=dict(payload, **seen)), usage, address=place["paid"],
                      listing=int(site["id"]))
                return
            if held:
                seen["BUSINESS"] = dict(held, address=place["paid"], payment=_terms(place["payment"]))
            if not (held or {}).get("same"):
                reason = confirmed
                if found:  # the registered address is not what is paid for; the reviewer came across what is
                    count("found")
                    reason = FOUND_WRITE % place["paid"]
                elif recorded:  # the registered address did not verify, a recorded resource did
                    count("recorded")
                    reason = RECORDED_WRITE % place["paid"]
                elif place["address"]:  # verified through the descriptor, and the registered address is broken
                    count("descriptor")
                    reason = DESCRIPTOR_WRITE % (place["registered_get"], place["paid"])
                    seen["PLACED"] = {"address": place["paid"], "registered_get": place["registered_get"],
                                      "payment": _terms(place["payment"])}
                apply(cand, "write", {"verdict": cand["kind"], "reason": reason},
                      dict(said, evidence=dict(payload, **seen)), usage, address=place["address"],
                      payment=place["payment"], declared=place.get("declared"))
                return
        count("same_business")  # the same business on another host: not listed a second time
        apply(cand, "refuse", {"verdict": SAME_BUSINESS_VERDICT, "reason": SAME_BUSINESS % (
            held["same"], held["url"], held["how"])}, dict(said, evidence=dict(payload, **seen)), usage)

    def review(item):
        cand, row, rec, confirmed, payload = item
        if confirmed:
            count("confirmed")
            settle(cand, rec, payload)
            return
        settled = apify_decision(cand)
        if settled:
            decision, verdict_obj, facts = settled
            count("apify")
            apply(cand, decision, verdict_obj, {"evidence": dict(payload, APIFY=facts)}, {},
                  address=facts.get("mcp_address") if decision == "write" else None)
            return
        if _refused(cand):
            last = _last_review(cand)
            if _place_found(cand, row, rec, last.get("trace")):
                settle(cand, rec, payload, {k: last[k] for k in ("first", "second", "trace") if k in last})
                return
            count("still_refused")
            reason = cand.get("reason") or "无"
            if not reason.startswith(STILL_REFUSED):
                reason = STILL_REFUSED + reason
            apply(cand, "refuse", {"verdict": cand["verdict"], "reason": reason}, dict(last, evidence=payload), {})
            return
        quiet = silent(cand["kind"], rec)
        parked = _parked(cand)
        if quiet and parked:
            count("silent")
            apply(cand, "unreachable", {"verdict": cand["verdict"], "reason": STILL_SILENT % quiet},
                  {"evidence": payload}, {})
            return
        if unroutable(payload):
            count("unroutable")
            apply(cand, "unreachable", {"verdict": "unreachable", "reason": UNROUTABLE}, {"evidence": payload}, {})
            return
        seen = glimpse(cand["kind"], rec)
        last = _last_review(cand) if parked else {}
        if seen is not None and seen == last.get("seen") and not _submitted(cand):
            count("unchanged")  # the last look's record stays, with what the probe returned this time
            reason = cand.get("reason") or "无"
            if not reason.startswith(UNCHANGED):
                reason = UNCHANGED + reason
            apply(cand, "unreachable", {"verdict": cand["verdict"], "reason": reason}, dict(last, evidence=payload), {})
            return
        try:
            result = full_review(cand, row, rec, payload)
        except Exception as exc:  # noqa: BLE001 - retried next run
            log.warning("intake review failed for #%s: %s", cand["id"], type(exc).__name__)
            count("errors")
            return
        tokens(result["usage"])
        decision = decide(cand["kind"], result["first"], result["second"], result["problem"], quiet, parked)
        verdict_obj = result["second"]
        record = {"evidence": payload, "first": result["first"], "second": result["second"],
                  "trace": result["trace"], "problem": result["problem"]}
        if decision != "write" and _place_found(cand, row, rec, result["trace"]):
            settle(cand, rec, payload, record, result["usage"])
            return
        if decision == "manual" or decision == "unreachable" and not (quiet or parked):
            # Asked once more, minutes after the first time, before it is set aside or left for a person: a
            # host that was asleep, overloaded or limiting requests then is what most of them were.
            again = probe(cand)
            if again and again[3]:
                count("again")
                settle(cand, again[2], again[4], record, result["usage"])
                return
        if decision == "refuse" and rec.get("found"):
            decision = "unreachable"  # it asked the reviewer for a payment, and not the verifier just now
        unsettled = decision == "unreachable" and (verdict_obj or {}).get("verdict") != "unreachable"
        if _submitted(cand) and (unsettled or decision == "refuse"
                                 and (result["first"] or {}).get("verdict") != verdict_obj["verdict"]):
            decision = "manual"  # someone asked for this listing: a person looks before it is turned down
        elif unsettled:
            said = (verdict_obj or {}).get("reason") or "无"
            if quiet:  # kept under the verdict the weekly look without the model goes by (_parked)
                verdict_obj = {"verdict": "unreachable", "reason": NOTHING_THERE % (quiet, said)}
            elif parked:  # looked at again and not found: it keeps the verdict it waited under
                verdict_obj = {"verdict": cand["verdict"], "reason": STILL_NOT_IT % said}
            else:
                verdict_obj = {"verdict": "unreachable", "reason": UNSETTLED % said}
        if decision == "unreachable" and seen is not None:
            record["seen"] = seen
        apply(cand, decision, verdict_obj, record, result["usage"])

    taken = set()
    try:
        while True:
            cands = _next_batch(taken, limit)
            if not cands:
                break
            taken.update(c["id"] for c in cands)  # one try per run: what stays pending waits for the next run
            random.shuffle(cands)  # spreads one host's candidates over the batch
            kept = []
            for cand in cands:
                rule = _breaks_rule(cand)
                if rule:
                    drop_candidate(cand["id"], rule)
                    count("dropped")
                else:
                    kept.append(cand)
            with ThreadPoolExecutor(max(1, workers)) as pool:
                list(pool.map(review, [p for p in pool.map(probe, kept) if p]))
    finally:  # a run that stops early has spent its tokens all the same
        try:
            _add_day_tokens(counts["tokens_in"], counts["tokens_out"])
        except Exception as exc:  # noqa: BLE001 - the figure is shown in Notice, nothing depends on it
            log.warning("intake review tokens not counted: %s", type(exc).__name__)
    summary = dict(counts, selected=len(taken))
    if any(written.values()):
        summary["probed"] = probe_written(written)
    if taken:
        _publish_day()
    return summary


def probe_written(written):
    """First health probe, by id, for the listings a run wrote. Without it they show no status until the
    daily health job: up to a day for what is written after it (12-16 and 12-17: the afternoon's x402
    proposals, 58 and 36 listings). A pass that fails is logged and left to that job."""
    from . import jobs  # jobs imports this module for its CLI
    probed = 0
    for kind, check in (("x402", jobs.cmd_health), ("mcp", jobs.cmd_health_mcp), ("a2a", jobs.cmd_health_a2a)):
        ids = sorted(set(written.get(kind) or []))
        if not ids:
            continue
        try:
            check(ids=ids)
            probed += len(ids)
        except Exception as exc:  # noqa: BLE001
            log.warning("first health probe failed for %d %s listing(s): %s", len(ids), kind, type(exc).__name__)
    return probed


DAY_TOKENS = "intake_review:day_tokens"  # meta: {"day": start of the Beijing day, "in": n, "out": n}


def _day_start():
    return int(time.time() + 8 * 3600) // 86400 * 86400 - 8 * 3600  # Beijing day


def _day_tokens(conn, day_start):
    try:
        kept = json.loads(db.get_meta(conn, DAY_TOKENS) or "{}")
    except ValueError:
        kept = {}
    if not isinstance(kept, dict) or kept.get("day") != day_start:
        return 0, 0
    return int(kept.get("in") or 0), int(kept.get("out") or 0)


def _add_day_tokens(tokens_in, tokens_out):
    """What the runs of a day spent. A candidate's own tokens_in/tokens_out add up over every look at it, so
    their sum over the rows reviewed today also holds what those rows cost in earlier weeks (12-18: Notice
    showed 35.7 million input tokens for a day whose runs had used 4.4 million)."""
    if not (tokens_in or tokens_out):
        return
    day = _day_start()

    def op():
        with db.writer() as conn:
            had_in, had_out = _day_tokens(conn, day)
            db.set_meta(conn, DAY_TOKENS,
                        json.dumps({"day": day, "in": had_in + tokens_in, "out": had_out + tokens_out}))
    db.with_retry(op)


def _publish_day():
    day_start = _day_start()
    with closing(db.connect(read_only=True)) as conn:
        states = Counter(dict(conn.execute(
            "SELECT state, COUNT(*) FROM intake_candidates WHERE reviewed_at>=? GROUP BY state", (day_start,))))
        waiting = conn.execute("SELECT COUNT(*) FROM intake_candidates WHERE state='pending'").fetchone()[0]
        manual = conn.execute("SELECT COUNT(*) FROM intake_candidates WHERE state='manual'").fetchone()[0]
        tin, tout = _day_tokens(conn, day_start)
        # Another address of a listed site is recorded on that listing ("redirected" too): not a listing written.
        joined = conn.execute("SELECT COUNT(*) FROM intake_candidates WHERE reviewed_at>=? AND state='redirected' "
                              "AND reason LIKE ?", (day_start, SAME_SITE.split("%d")[0] + "%")).fetchone()[0]
    written = states["approved"] + states["redirected"] - joined
    notices.store("intake_review", "info", "收录前审查（模型）",
                  f"今天审了 {sum(states.values())} 条：写库 {written}，"
                  + (f"并入同站已有条目 {joined}，" if joined else "") +
                  f"不收录 {states['rejected']}（记在队列里，再报跳过），连不上暂不写 {states['unreachable']}，"
                  f"判不准进 Notice {states['manual']}，出错 {states['error']}。"
                  f"现待审 {waiting}，待人工 {manual}。今天模型 token：输入 {tin}，输出 {tout}。",
                  event_key=notices.routine_day_key("intake_review"),
                  data={"written": written, "joined": int(joined), "rejected": states["rejected"],
                        "unreachable": states["unreachable"],
                        "manual": states["manual"], "errors": states["error"], "waiting": waiting,
                        "tokens_in": int(tin), "tokens_out": int(tout)})


# ---------------------------------------------------------------- people

def resolve(cand_id, write, *, address=None, reason=None, actor="staff:intake"):
    """A person's decision on a candidate in any state."""
    with closing(db.connect(read_only=True)) as conn:
        cand = conn.execute("SELECT * FROM intake_candidates WHERE id=?", (cand_id,)).fetchone()
    if cand is None:
        raise ValueError("no intake candidate #%d" % cand_id)
    if not write:
        refuse_candidate(cand_id, "not_" + cand["kind"], reason or "人工确认不收录", {"resolved_by": actor}, {})
        return None
    return write_candidate(cand_id, address=address, verdict="resolved", reason=reason or "人工确认收录",
                           review={"resolved_by": actor}, actor=actor)


def cli(args):
    if args.cmd == "intake-gate":
        with db.writer() as conn:
            if args.state != "status":
                db.set_meta(conn, "intake_gate", args.state)
            print("intake gate:", "on" if db.intake_gate_on(conn) else "off")
        return 0
    if args.cmd == "intake-review":
        print(json.dumps(run(limit=args.limit, workers=args.workers), sort_keys=True))
        return 0
    if args.cmd == "intake-list":
        with closing(db.connect(read_only=True)) as conn:
            for r in conn.execute("SELECT id,kind,address,state,verdict,reason,source,seen,first_seen FROM "
                                  "intake_candidates WHERE state=? ORDER BY first_seen LIMIT ?",
                                  (args.state, args.limit)):
                print(json.dumps(dict(r), ensure_ascii=False))
        return 0
    listing_id = resolve(args.candidate_id, args.write, address=args.address, reason=args.reason)
    print(json.dumps({"candidate": args.candidate_id, "written": bool(args.write), "listing_id": listing_id}))
    return 0
