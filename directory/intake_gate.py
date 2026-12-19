"""Review of a proposed listing before it is written (2026-12-01).

Crawls and submissions first apply the directory's fixed address rules in code (ingestion.validate_endpoint
and the crawlers: local, private and test hosts, bare IPs, free tunnels that expire within an hour,
placeholders, credentials); what fails them is dropped and not recorded. A new listing, or a new address
for a listed one, that passes is checked for duplicates and held in intake_candidates (db.intake_hold),
where every proposed address keeps one row and its outcome. This job decides the held ones:

- the directory's own probe confirms the protocol (MCP initialize, A2A answer, x402 verifier): written,
  no model call;
- otherwise two model reviewers judge one thing only, whether the address is an endpoint of its kind:
  yes -> written; both say no -> "rejected", not written; a crawl proposing the address again is skipped,
  a submission of it is reviewed again; nothing answered -> "unreachable", looked at again when proposed
  after a week; anything else -> "manual", counted in Notice and decided with `jobs intake-resolve`,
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
from urllib.parse import urlsplit

from . import agent_review as ar
from . import crawlers, db, ingestion, notices, popularity, public_http, source_lifecycle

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
Worth checking: the publisher's documentation naming this URL's method and inputs. Do not repeat checks that are already in the input.""",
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
            if kind == "x402" and not confirmed:
                recorded = recorded_resource(cand, row, rec)
                if recorded:
                    rec["recorded"] = recorded
                    confirmed = bool(recorded["address"])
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


def _recorded_addresses(cand, row):
    """The paid resources the proposing source recorded on the candidate's own site, in its order: not the
    registered address, nothing an address rule refuses, at most RECORDED_MAX."""
    site, registered, out = _site(cand["address"]), cand["address"].rstrip("/"), []
    samples = row.get("resource_samples")
    if isinstance(samples, str):  # the stored row keeps them the way the listing does, as JSON text
        try:
            samples = json.loads(samples)
        except ValueError:
            samples = None
    for sample in samples if isinstance(samples, list) else []:
        url = sample.get("url") if isinstance(sample, dict) else sample
        if not isinstance(url, str) or not url.strip():
            continue
        try:
            ingestion.validate_endpoint(url.strip())
            key = db._exact_endpoint(url.strip())
        except ValueError:  # MetadataValidationError is one: a template, a tunnel, a private host ...
            continue
        if not key or _site(key) != site or key.rstrip("/") == registered or key in out:
            continue
        out.append(key)
        if len(out) == RECORDED_MAX:
            break
    return out


def _listed_on(conn, site):
    """Whether an x402 listing already sits on this site, under either host form."""
    for origin in ("https://" + site, "https://www." + site, "http://" + site, "http://www." + site):
        clause, params = db._authority_prefix("url", origin)
        if any(_site(r[0]) == site for r in conn.execute("SELECT url FROM services WHERE " + clause, params)):
            return True
    return False


def _same_product(conn, address, payment, site):
    """A listing on another host that is the same product as `address`, which is then not listed again
    (2026-12-19). Either it is paid to the same address at the same path: six regional hosts of one service,
    a vanity domain beside the host the listing uses, a redeployed app. Or it has the same path under the same
    registrable domain: one Cloudflare account held 45 hosts named world-clock-*, each answering /now and each
    paid to an address of its own. Returns that listing's id."""
    path = urlsplit(address).path.rstrip("/")
    if not path:
        return None

    def twin(rows, same):
        for listing_id, url, stored in rows:
            if _site(url) != site and urlsplit(url or "").path.rstrip("/") == path and same(url, stored):
                return int(listing_id)
        return None

    pay_to = str((payment or {}).get("pay_to") or "").strip()
    if pay_to:
        fold = (lambda v: v.lower()) if pay_to.startswith("0x") else (lambda v: v)

        def paid_alike(url, stored):
            try:
                return fold(str((json.loads(stored) or {}).get("pay_to") or "")) == fold(pay_to)
            except (ValueError, AttributeError):
                return False

        found = twin(conn.execute("SELECT id, url, payment FROM services WHERE payment LIKE ?",
                                  ("%" + pay_to + "%",)), paid_alike)
        if found:
            return found
    owner = popularity.site(address)
    if not owner:
        return None
    return twin(conn.execute("SELECT id, url, payment FROM services WHERE url LIKE ?", ("%" + owner + "%",)),
                lambda url, stored: popularity.site(url) == owner)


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

    Returns None when there is nothing to ask, else {"asked": [...], "address": the verified address or None}
    with "same_product": a listing id when the resource verified but that listing is the same product on
    another host (_same_product); such a candidate goes to the reviewers as before."""
    if (cand["kind"] != "x402" or cand.get("listing_id") or _submitted(cand)
            or _not_reached(rec.get("verify"))):
        return None
    urls = _recorded_addresses(cand, row)
    if not urls:
        return None
    site = _site(cand["address"])
    with closing(db.connect(read_only=True)) as conn:
        if _listed_on(conn, site):
            return None
    out = {"asked": [], "address": None}
    for url in urls:
        verify = ar._verify(url)
        out["asked"].append({"url": url, "status": verify.get("status"),
                             "checked": [str(e)[:200] for e in (verify.get("evidence") or [])[:4]]})
        if _not_reached(verify):
            break  # the host stopped answering: the other resources would wait for the same timeouts
        address = verify.get("verified_url") if verify.get("status") == "verified" else None
        if not address or _site(address) != site:
            continue
        try:
            ingestion.validate_endpoint(address)
        except ValueError:
            continue
        with closing(db.connect(read_only=True)) as conn:
            try:
                db.assert_listing_not_retired(conn, "x402", dict(row, url=address))
            except db.RetiredListingError:
                continue  # taken down: the write would be refused
            twin = _same_product(conn, address, verify.get("payment"), site)
        if twin:
            out["same_product"] = twin
            break
        out["address"] = address
        out["payment"] = ar._verify_view(verify)["payment"]
        break
    return out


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
    # The reviewers did not settle it. When nothing answers at the address and the second reviewer did not find
    # the service there either, a person has nothing more to go on: it waits as unreachable and is looked at
    # again in a week (12-17: 19 of the day's 31 unsettled proposals on a public address, all set aside by hand,
    # as on the days before). One the reviewer did find stays for a person, who may know the right address.
    # The same goes for one that waited as unreachable and is looked at again, whatever answers at the address
    # now: a notice that the product was withdrawn beside a descriptor the site still serves, a parked domain,
    # a hosting platform's "no such app" page (12-18: 121 such rows came back for a person in one night and all
    # went back to unreachable, as 123 had on 12-10).
    return "unreachable" if (quiet or parked) and v2 != kind else "manual"


# ---------------------------------------------------------------- nothing answers

PARKED = ("unreachable", "discontinued")  # the verdict a candidate keeps while it waits in state "unreachable"
GONE = (404, 410)
STILL_SILENT = "一周后重查，地址上仍然没有服务应答（%s）；不交模型审，继续按连不上保留"
NOTHING_THERE = "地址上没有服务应答（%s），审查也没有认定它是这类端点，按连不上保留。审查意见：%s"
STILL_NOT_IT = "一周后重查，地址上有应答，但审查仍没有认定它是这类端点；继续按连不上保留。审查意见：%s"
UNCHANGED = "一周后重查，探测看到的和上次一样；不交模型审，继续按连不上保留。上次的理由："
_X402_NOTHING = re.compile(r"host did not resolve|no x402 evidence; network errors during probe$|"
                           r"no /\.well-known/x402 and no 402 challenge from endpoint$|"
                           r"endpoint \S+ answers GET with \d+ and an unpaid empty POST with \d+$")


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


def _mark(conn, cand_id, state, verdict, reason, review, usage, listing_id=None):
    conn.execute(
        "UPDATE intake_candidates SET state=?,verdict=?,reason=?,review_json=?,tokens_in=COALESCE(tokens_in,0)+?,"
        "tokens_out=COALESCE(tokens_out,0)+?,reviewed_at=?,listing_id=COALESCE(?,listing_id) WHERE id=?",
        (state, verdict, (reason or "")[:300] or None, json.dumps(review, ensure_ascii=False, default=str),
         int(usage.get("prompt_tokens") or 0), int(usage.get("completion_tokens") or 0), int(time.time()),
         listing_id, cand_id))


def write_candidate(cand_id, *, address=None, verdict=None, reason=None, review=None, usage=None,
                    actor=ACTOR, model=None):
    """Write an approved candidate, at `address` when the review found the service there.
    Returns the listing id (None for an x402 submission, which its own approval finishes)."""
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
            row["_intake_approved"] = True
            _created, listing_id = UPSERT[kind](conn, row)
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
                db.mark_submission(conn, sub_id, "rejected", note=("收录前审查不收录：%s" % (reason or verdict))[:500])
    db.with_retry(op)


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

    def apply(cand, decision, verdict_obj, review, usage, address=None):
        verdict = (verdict_obj or {}).get("verdict")
        reason = (verdict_obj or {}).get("reason")
        if not _still_pending(cand["id"]):
            return
        try:
            if decision == "write":
                listing_id = write_candidate(cand["id"], address=address, verdict=verdict, reason=reason,
                                             review=review, usage=usage, model=model if usage else None)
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

    def review(item):
        cand, row, rec, confirmed, payload = item
        if confirmed:
            count("confirmed")
            recorded = rec.get("recorded") or {}
            if recorded.get("address"):  # the registered address did not verify, a recorded resource did
                count("recorded")
                apply(cand, "write", {"verdict": cand["kind"], "reason": RECORDED_WRITE % recorded["address"]},
                      {"evidence": dict(payload, RECORDED=recorded)}, {}, address=recorded["address"])
                return
            apply(cand, "write", {"verdict": cand["kind"], "reason": "目录自己的探测已确认"}, {"evidence": payload}, {})
            return
        settled = apify_decision(cand)
        if settled:
            decision, verdict_obj, facts = settled
            count("apify")
            apply(cand, decision, verdict_obj, {"evidence": dict(payload, APIFY=facts)}, {},
                  address=facts.get("mcp_address") if decision == "write" else None)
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
        if decision == "unreachable" and (verdict_obj or {}).get("verdict") != "unreachable":
            said = (verdict_obj or {}).get("reason") or "无"
            if _submitted(cand):
                decision = "manual"  # someone asked for this listing: a person looks before it is set aside
            elif quiet:  # kept under the verdict the weekly look without the model goes by (_parked)
                verdict_obj = {"verdict": "unreachable", "reason": NOTHING_THERE % (quiet, said)}
            else:  # looked at again and not found: it keeps the verdict it waited under
                verdict_obj = {"verdict": cand["verdict"], "reason": STILL_NOT_IT % said}
        record = {"evidence": payload, "first": result["first"], "second": result["second"],
                  "trace": result["trace"], "problem": result["problem"]}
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
    written = states["approved"] + states["redirected"]
    notices.store("intake_review", "info", "收录前审查（模型）",
                  f"今天审了 {sum(states.values())} 条：写库 {written}，"
                  f"不收录 {states['rejected']}（记在队列里，再报跳过），连不上暂不写 {states['unreachable']}，"
                  f"判不准进 Notice {states['manual']}，出错 {states['error']}。"
                  f"现待审 {waiting}，待人工 {manual}。今天模型 token：输入 {tin}，输出 {tout}。",
                  event_key=notices.routine_day_key("intake_review"),
                  data={"written": written, "rejected": states["rejected"], "unreachable": states["unreachable"],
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
