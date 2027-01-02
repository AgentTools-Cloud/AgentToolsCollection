"""A2A (Agent-to-Agent) support for the agent-tools directory.

Two roles:
  1. agent-tools.cloud is *itself* an A2A agent. `own_agent_card()` returns the
     Agent Card served at /.well-known/agent-card.json, and `handle_jsonrpc()`
     answers JSON-RPC `message/send` / `SendMessage` with research reports on the
     agent-tool ecosystem (see a2a_research); search lives on the MCP server.
  2. agent-tools.cloud *indexes* external A2A agents. `fetch_agent_card()` pulls
     a remote Agent Card and `card_to_row()` normalises it into an a2a_agents row.

Streaming, push notifications and the full task lifecycle are intentionally out
of scope for P0 -- we only need synchronous message/send.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import re
import time
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx

from . import a2a_research, crawlers, db, ownership, public_http

log = logging.getLogger("directory.a2a")

SITE = "https://agent-tools.cloud"
PROTOCOL_VERSION = "0.3.0"  # legacy top-level field kept for 0.3 clients
SUPPORTED_A2A_VERSIONS = ("1.0", "0.3")  # preference order, Major.Minor
AGENT_VERSION = "0.10.0"

UA = "agent-tools.cloud-a2a/0.1 (+https://agent-tools.cloud/bot)"
TIMEOUT = httpx.Timeout(connect=10.0, read=20.0, write=10.0, pool=10.0)

# Card path variants seen across A2A directories / frameworks. Tried in order
# when only a homepage/base URL is known.
CARD_PATHS = (
    "/.well-known/agent-card.json",
    "/.well-known/agent.json",
    "/well_known/agent_json",
    "/.well-known/agent-card",
)


def _upsert_rows(rows: list[dict]) -> tuple[int, int]:
    """Write in short transactions while treating operator-retired agents as normal skips."""
    inserted = updated = 0
    warnings = 0
    for batch in db.write_batches(rows):
        def op(batch=batch):
            counts = [0, 0, 0]
            with db.writer() as conn:
                for row in batch:
                    try:
                        is_new, _ = db.upsert_a2a_agent(conn, row)
                    except db.RetiredListingError:
                        log.info("skip retired A2A listing: %s", row.get("slug"))
                        continue
                    except db.IntakeHeld:
                        continue  # waits for the intake review
                    counts[0] += int(is_new)
                    counts[1] += int(not is_new)
                    counts[2] += row.get('_stale_warning_count', 0)
            return counts
        ins, upd, warn = db.with_retry(op)
        inserted += ins
        updated += upd
        warnings += warn
    if warnings:
        log.warning('source endpoint mismatch: %d new endpoint pair(s); current primary retained', warnings)
    return inserted, updated


# ---------------------------------------------------------------------------
# Role 1: our own Agent Card + JSON-RPC endpoint
# ---------------------------------------------------------------------------

def card_skills() -> list[dict]:
    """Every skill the endpoint answers, each with what it returns and how to
    call it, so a client can pick one from the card alone.

    Two families: the analyst (an LLM writes an answer from our data; rate
    limited) and the data reports (computed JSON, no LLM, instant). Searching
    or calling listings is not an A2A skill; that is the MCP server / REST API.
    """
    def s(sid, name, desc, example, tags):
        return {"id": sid, "name": name, "description": desc, "tags": ["research", *tags], "examples": [example]}

    def analyst(sid, name, what, example, tags):
        how = "Plain text." if sid == "ask_analyst" else f'Data part {{"skill":"{sid}","question":"..."}}.'
        return s(sid, name, f"LLM analyst: {what} {how}", example, ["llm", *tags])

    skills = [
        analyst("ask_analyst", "Ask the analyst",
                "any question on x402 APIs, MCP servers or A2A agents (counts, reliability, prices, demand).",
                "what share of MCP servers actually work?", ["question"]),
        analyst("research_report", "Research report",
                "a report on a topic you name: findings with numbers, method, limits.",
                "report on payment tools across x402, MCP and A2A", ["report"]),
        analyst("market_scan", "Market scan",
                "topics people search for where working supply is thin.",
                "where are the gaps worth building in?", ["opportunity"]),
        analyst("compare", "Compare", "two protocols, topics or periods on the same metrics.",
                "compare x402 and MCP on readiness", ["compare"]),
        analyst("listing_audit", "Listing audit", "one listing (URL or slug) vs its peers, with fixes.",
                "audit https://agent-tools.cloud/mcp/servers/<slug>", ["benchmark"]),
    ]
    for r in a2a_research.SKILLS:
        skills.append({**r, "description": "Data report (JSON, no LLM): " + r["description"],
                       "tags": ["data", *r["tags"][1:]]})
    return skills


def own_agent_card(base_url: str = SITE) -> dict:
    """The A2A Agent Card describing agent-tools.cloud itself."""
    base = base_url.rstrip("/")
    endpoint = f"{base}/a2a"
    return {
        # A2A 1.0: interfaces are the normative declaration (first = preferred).
        # Both versions are served on the same JSON-RPC URL and selected by the
        # A2A-Version header (empty header = 0.3, per spec section 3.6.2).
        "supportedInterfaces": [
            {"url": endpoint, "protocolBinding": "JSONRPC", "protocolVersion": v}
            for v in SUPPORTED_A2A_VERSIONS
        ],
        # Legacy 0.3 top-level fields; 1.0 clients ignore unknown fields.
        "protocolVersion": PROTOCOL_VERSION,
        "name": "Agent Tools Research",
        "description": (
            "LLM research analyst for the agent-tool economy (x402 paid APIs, MCP servers, "
            "A2A agents). Ask in plain language; it queries our daily probe data, writes the "
            "analysis and checks its numbers against the data, flagging any it cannot match (CC BY 4.0). Multi-turn: send back "
            "the contextId we return; to choose your own contextId, send an API key "
            "(Authorization: Bearer). Plain text goes to ask_analyst; for another analyst skill send a data "
            "part {\"skill\": <id>, \"question\": ...}. Data-report skills return JSON without the LLM "
            "and do not count toward its limits; add \"detail\":\"full\" for the whole report. "
            f"Limits per client IP: 20 answers/hour (3 reports) and 100/day; errors carry "
            f"retryAfterSeconds ({base}/about#a2a-agent). "
            f"To search or safety-scan tools use our MCP server: {base}/mcp-discovery/"
        ),
        "url": endpoint,
        "preferredTransport": "JSONRPC",
        "provider": {
            "organization": "agent-tools.cloud",
            "url": base,
        },
        "version": AGENT_VERSION,
        "documentationUrl": f"{base}/about",
        "capabilities": {
            "streaming": False,
            "pushNotifications": False,
            "extendedAgentCard": False,
        },
        "defaultInputModes": ["text/plain", "application/json"],
        "defaultOutputModes": ["text/plain", "application/json"],
        "skills": card_skills(),
    }


def _jsonrpc_error(req_id, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _jsonrpc_result(req_id, result: dict) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _extract_text(message: dict) -> str:
    parts = message.get("parts") or []
    chunks: list[str] = []
    for p in parts:
        if not isinstance(p, dict):
            continue
        if p.get("kind") == "text" or "text" in p:
            t = p.get("text")
            if t:
                chunks.append(str(t))
    return " ".join(chunks).strip()


def _agent_message(text: str, data: Any = None, context_id: str | None = None) -> dict:
    parts: list[dict] = [{"kind": "text", "text": text}]
    if data is not None:
        parts.append({"kind": "data", "data": data})
    msg = {
        "role": "agent",
        "parts": parts,
        "messageId": f"atc-{int(time.time() * 1000)}",
        "kind": "message",
    }
    if context_id:
        msg["contextId"] = context_id
    return msg


_V1_METHODS = frozenset({
    "SendMessage", "SendStreamingMessage", "GetTask", "ListTasks", "CancelTask",
    "SubscribeToTask", "CreateTaskPushNotificationConfig",
    "GetTaskPushNotificationConfig", "ListTaskPushNotificationConfigs",
    "DeleteTaskPushNotificationConfig", "GetExtendedAgentCard",
})
_V1_PUSH_METHODS = frozenset({
    "CreateTaskPushNotificationConfig", "GetTaskPushNotificationConfig",
    "ListTaskPushNotificationConfigs", "DeleteTaskPushNotificationConfig",
})
_VERSION_HEADER_RE = re.compile(r"^v?(\d+)(?:\.(\d+))?(?:\.\d+)?$", re.I)


def negotiate_version(header: str | None, method: Any = None) -> str | None:
    """Map an A2A-Version service parameter to a supported Major.Minor.

    Empty means 0.3 (spec 3.6.2). As a lenient exception, a request without
    the header that uses a 1.0-only PascalCase method is served as 1.0 because
    that method name does not exist in 0.3. Returns None when unsupported.
    """
    raw = (header or "").strip()
    if not raw:
        return "1.0" if method in _V1_METHODS else "0.3"
    m = _VERSION_HEADER_RE.match(raw)
    if not m:
        return None
    major_minor = f"{int(m.group(1))}.{int(m.group(2) or 0)}"
    return major_minor if major_minor in SUPPORTED_A2A_VERSIONS else None


def _a2a_error(req_id, code: int, message: str, reason: str,
               metadata: dict | None = None) -> dict:
    info = {"@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": reason, "domain": "a2a-protocol.org"}
    if metadata:
        info["metadata"] = {str(k): str(v) for k, v in metadata.items()}
    return {"jsonrpc": "2.0", "id": req_id,
            "error": {"code": code, "message": message, "data": [info]}}


def _outcome_error(req_id, err) -> dict:
    """(code, message) or (code, message, reason, metadata) -> JSON-RPC error."""
    if len(err) >= 4:
        return _a2a_error(req_id, err[0], err[1], err[2], err[3])
    return _jsonrpc_error(req_id, err[0], err[1])


def _agent_message_v1(text: str, data: Any = None,
                      context_id: Any = None) -> dict:
    import uuid
    parts: list[dict] = [{"text": text, "mediaType": "text/plain"}]
    if data is not None:
        parts.append({"data": data, "mediaType": "application/json"})
    return {
        "messageId": str(uuid.uuid4()),
        "contextId": (context_id if isinstance(context_id, str) and context_id.strip()
                      else str(uuid.uuid4())),
        "role": "ROLE_AGENT",
        "parts": parts,
    }


_CLIENT_IP: contextvars.ContextVar[str | None] = contextvars.ContextVar("a2a_client_ip", default=None)
_API_KEY: contextvars.ContextVar[str | None] = contextvars.ContextVar("a2a_api_key", default=None)


def handle_jsonrpc(payload: dict, a2a_version: str | None = None, client_ip: str | None = None,
                   api_key: str | None = None) -> dict:
    """A2A JSON-RPC handler serving 0.3 (`message/send`) and 1.0 (`SendMessage`).

    The version comes from the A2A-Version header; this agent answers with a
    direct Message and never creates tasks.
    """
    _CLIENT_IP.set(client_ip)
    _API_KEY.set(api_key)
    if not isinstance(payload, dict):
        return _jsonrpc_error(None, -32600, "Invalid Request")
    req_id = payload.get("id")
    method = payload.get("method")
    version = negotiate_version(a2a_version, method)
    if version is None:
        return _a2a_error(
            req_id, -32009,
            f"A2A version {str(a2a_version)[:20]!r} is not supported",
            "VERSION_NOT_SUPPORTED",
            {"supportedVersions": ",".join(SUPPORTED_A2A_VERSIONS)})
    params = payload.get("params")
    params = params if isinstance(params, dict) else {}
    if version == "1.0":
        return _handle_v1(req_id, method, params)

    if method not in ("message/send", "message/stream"):
        return _jsonrpc_error(req_id, -32601, f"Method not found: {str(method)[:80]}")
    message = params.get("message") or {}
    outcome = _answer(message if isinstance(message, dict) else {}, _accepted_modes(params))
    if "error" in outcome:
        return _outcome_error(req_id, outcome["error"])
    return _jsonrpc_result(req_id, _agent_message(outcome["text"], data=outcome.get("data"),
                                                  context_id=outcome.get("context_id")))


def _handle_v1(req_id, method, params: dict) -> dict:
    if method == "SendMessage":
        message = params.get("message")
        if not isinstance(message, dict):
            return _jsonrpc_error(req_id, -32602, "params.message is required")
        if message.get("taskId"):
            return _a2a_error(req_id, -32001, "Task not found", "TASK_NOT_FOUND",
                              {"taskId": str(message.get("taskId"))[:120]})
        outcome = _answer(message, _accepted_modes(params))
        if "error" in outcome:
            return _outcome_error(req_id, outcome["error"])
        return _jsonrpc_result(req_id, {"message": _agent_message_v1(
            outcome["text"], outcome.get("data"), outcome.get("context_id") or message.get("contextId"))})
    if method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
        return _a2a_error(req_id, -32004, f"{method} is not supported by this agent",
                          "UNSUPPORTED_OPERATION")
    if method in ("GetTask", "CancelTask"):
        return _a2a_error(req_id, -32001, "Task not found", "TASK_NOT_FOUND",
                          {"taskId": str(params.get("id") or "")[:120]})
    if method == "ListTasks":
        size = params.get("pageSize", 50)
        if isinstance(size, bool) or not isinstance(size, int) or not 1 <= size <= 100:
            return _jsonrpc_error(req_id, -32602, "pageSize must be an integer from 1 to 100")
        return _jsonrpc_result(req_id, {"tasks": [], "nextPageToken": "",
                                        "pageSize": size, "totalSize": 0})
    if method in _V1_PUSH_METHODS:
        return _a2a_error(req_id, -32003, "Push notifications are not supported",
                          "PUSH_NOTIFICATION_NOT_SUPPORTED")
    return _jsonrpc_error(req_id, -32601, f"Method not found: {str(method)[:80]}")


def _answer(message: dict, accepted: list | None = None) -> dict:
    """Version-neutral core: returns {text, data} or {error: (code, message)}.

    Our A2A agent answers with research reports; tool search, cards and
    safety scans live on the MCP server so the two surfaces do not overlap.
    """
    text = _extract_text(message)
    req = a2a_research.parse_request(message, text)
    if req is None:
        return {"error": (-32602, "params.message must contain a text or data part")}
    data_part = next((p["data"] for p in (message.get("parts") or [])
                      if isinstance(p, dict) and isinstance(p.get("data"), dict)), {})
    named = any(data_part.get(k) for k in ("skill", "id", "intent"))
    question = text or str(data_part.get("question") or "")
    from . import a2a_agent
    # A data part naming a raw report (or a legacy alias of one) gets that report
    # without the LLM; everything else is answered by the LLM analyst, and limits
    # and model failures are errors.
    raw = named and (req.get("skill") in a2a_research.SKILL_IDS or req.get("skill") == "tool_request")
    if named and not raw and not question and str(data_part.get("skill") or "").lower() in a2a_agent.SKILLS:
        return a2a_agent.error("empty_question")
    out = None
    if question and not raw:
        cid = message.get("contextId")
        out = a2a_agent.run(
            question, skill=a2a_agent.pick_skill(text, data_part),
            context_id=cid if isinstance(cid, str) else None, ip=_CLIENT_IP.get(),
            account=a2a_agent.account_for_key(_API_KEY.get()),
            detail=data_part.get("detail") or req.get("detail"))
        if out is not None and "error" in out:
            return out
    if out is None:
        out = a2a_research.respond(req)
    if accepted is not None and not _wants_json(accepted):
        out = {k: v for k, v in out.items() if k != "data"}
    return out


def _accepted_modes(params: dict) -> list | None:
    cfg = params.get("configuration")
    modes = cfg.get("acceptedOutputModes") if isinstance(cfg, dict) else None
    return [str(m).lower() for m in modes] if isinstance(modes, list) and modes else None


def _wants_json(modes: list) -> bool:
    return any(m in ("application/json", "*/*", "application/*", "data") for m in modes)


# ---------------------------------------------------------------------------
# Role 2: indexing external A2A agents
# ---------------------------------------------------------------------------

def _slugify(text: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")
    return s or "agent"


def _host_slug(url: str) -> str:
    try:
        host = urlparse(url).hostname or url
    except Exception:
        host = url
    return _slugify((host or "agent").replace(".", "-"))


def fetch_agent_card(url: str, client: httpx.Client | None = None,
                     reject_unsafe: bool = False, *,
                     include_invalid_for_audit: bool = False,
                     homepage: bool | None = None) -> tuple[dict | None, str | None]:
    """Fetch a remote Agent Card.

    `homepage=True` explicitly identifies a path/query-bearing homepage;
    `homepage=False` keeps a direct card isolated. Origin URLs are discovered
    automatically. Invalid cards are returned only for a validating ingestion
    caller that opts into `include_invalid_for_audit`.
    """
    own = client or public_http.client(
        timeout=TIMEOUT, follow_redirects=True,
        headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        from .ingestion import validate_endpoint

        parsed = urlparse(url)
        # A supplied resource/card path (including its query) is direct-only:
        # never substitute another tenant's root card. For an origin, prefer
        # genuine card paths before considering a card served at the homepage.
        direct = (not homepage if homepage is not None else
              parsed.path not in ("", "/") or bool(parsed.query))
        origin = f"{parsed.scheme}://{parsed.netloc}/"
        candidates = ([url] if direct else
                  [urljoin(origin, p) for p in CARD_PATHS] + [url])
        fallback: tuple[dict | None, str | None] = (None, None)
        for cand in candidates:
            try:
                r = own.get(cand)
            except public_http.UnsafeURL:
                if reject_unsafe:
                    raise
                continue
            except httpx.HTTPError:
                continue
            if r.status_code != 200:
                continue
            try:
                card = r.json()
            except (ValueError, json.JSONDecodeError):
                continue
            if not isinstance(card, dict) or not (card.get("name") or card.get("skills")):
                continue
            resolved_url = str(r.url)
            try:
                validate_endpoint(_card_endpoint(card, resolved_url))
            except db.MetadataValidationError:
                # An invalid genuine card remains available to the ingestion
                # audit if no better card exists. Name/skills-only homepage
                # JSON is ordinary site metadata, not an Agent Card.
                declared_endpoint = any(key in card for key in (
                    "url", "endpoint", "endpointUrl", "supportedInterfaces",
                    "additionalInterfaces", "interfaces",
                ))
                if fallback[0] is None and (direct or cand != url or declared_endpoint):
                    fallback = (card, resolved_url)
                continue
            from .source_lifecycle import ObservedAgentCard
            if crawlers._same_origin(cand, resolved_url):
                return ObservedAgentCard(card, cand, resolved_url,
                                         db._exact_endpoint(_card_endpoint(card, resolved_url))), resolved_url
            # Cross-origin public cards remain discoverable, but are not
            # authoritative evidence for same-entity endpoint transitions.
            return card, resolved_url
        return fallback if include_invalid_for_audit else (None, None)
    finally:
        if client is None:
            own.close()


def _card_endpoint(card: dict, card_url: str) -> str | None:
    url = card.get("url") or card.get("endpoint") or card.get("endpointUrl")
    if url:
        # A root-relative endpoint is unambiguous within the fetched card's
        # origin. Never reinterpret method strings or scheme-relative hosts.
        if isinstance(url, str) and url.startswith('/') and not url.startswith('//'):
            return urljoin(card_url, url)
        return str(url)
    interfaces = (card.get("supportedInterfaces")
                  or card.get("additionalInterfaces")
                  or card.get("interfaces"))
    if isinstance(interfaces, list):
        for itf in interfaces:
            if isinstance(itf, dict) and itf.get("url"):
                return str(itf["url"])
    return None


def _detect_x402(card: dict) -> tuple[bool, str | None]:
    payto = None
    sec = card.get("securitySchemes") or {}
    supported = False
    if isinstance(sec, dict):
        schemes = [(name, value) for name, value in sec.items()]
    elif isinstance(sec, list):
        schemes = [(None, value) for value in sec]
    else:
        schemes = []
    for name, value in schemes:
        if not isinstance(value, dict):
            continue
        labels = (
            value.get("type"), value.get("scheme"),
            value.get("name"), name,
        )
        if not any("x402" in str(label or "").lower() for label in labels):
            continue
        supported = True
        addr = value.get("payTo") or value.get("payto") or value.get("address")
        if addr:
            payto = str(addr)
    security = card.get("security") or []
    if isinstance(security, dict):
        security = [security]
    if isinstance(security, list):
        supported = supported or any(
            isinstance(item, dict)
            and any("x402" in str(name).lower() for name in item)
            for item in security
        )
    return supported, payto


def _auth_scheme_names(card: dict) -> list[str] | None:
    """Scheme labels from an Agent Card.

    The spec says securitySchemes is a name->scheme object, but some agents
    publish a bare list of scheme objects instead.
    """
    sec = card.get("securitySchemes")
    if isinstance(sec, dict):
        names = [str(k) for k in sec.keys()]
    elif isinstance(sec, list):
        names = []
        for item in sec:
            if isinstance(item, dict):
                label = item.get("type") or item.get("scheme") or item.get("name")
                if label:
                    names.append(str(label))
            elif isinstance(item, str) and item.strip():
                names.append(item.strip())
    else:
        return None
    return names or None


def _text(v) -> str | None:
    """Coerce a card field the spec types as a string into one.

    Cards in the wild nest an object here (sputnikx.xyz ships
    provider.organization as {"name": ...}); sqlite refuses to bind it.
    """
    if isinstance(v, dict):
        v = v.get("name") or v.get("organization") or v.get("title")
    if v is None or isinstance(v, (dict, list)):
        return None
    return str(v).strip() or None


_A2A_VERSION_RE = re.compile(r"^v?(\d+)(?:\.(\d+))?(?:\.(\d+))?$", re.I)
_CARD_INTERFACE_KEYS = ("supportedInterfaces", "additionalInterfaces", "interfaces")


def _card_interfaces(card: dict) -> list[dict]:
    out: list[dict] = []
    for key in _CARD_INTERFACE_KEYS:
        items = card.get(key)
        if isinstance(items, list):
            out.extend(item for item in items if isinstance(item, dict))
    return out


def _card_protocol_version(card: dict) -> str | None:
    """Return the A2A *protocol* version a card declares.

    A2A 1.0 moved ``protocolVersion`` from the card into each entry of
    ``supportedInterfaces``; 0.3 keeps it at the top level. The card's own
    ``version`` is the agent's release version and is never a protocol
    version. When several A2A versions are declared (dual 1.0 + 0.3
    interfaces), the highest one is recorded.
    """
    declared: list[str] = []
    for itf in _card_interfaces(card):
        value = _text(itf.get("protocolVersion"))
        if value:
            declared.append(value[:80])
    top = _text(card.get("protocolVersion"))
    if top:
        declared.append(top[:80])
    numeric = []
    for value in declared:
        m = _A2A_VERSION_RE.match(value)
        if m:
            numeric.append((tuple(int(g or 0) for g in m.groups()), value))
    if numeric:
        return max(numeric, key=lambda item: item[0])[1]
    return declared[0] if declared else None


def _card_transport(card: dict) -> str | None:
    top = _text(card.get("preferredTransport"))
    if top:
        return top
    for itf in _card_interfaces(card):
        binding = _text(itf.get("protocolBinding")) or _text(itf.get("transport"))
        if binding:
            return binding[:40]
    return None


def _without_token(text):
    """A claim token kept in an agent's description (ownership.py) is not part of what the agent says."""
    return ownership.TOKEN_IN_TEXT.sub("", text) if isinstance(text, str) else text


def card_to_row(card: dict, card_url: str, source: str = "manual",
                source_id: str | None = None, slug: str | None = None) -> dict:
    """Normalise an A2A Agent Card into an a2a_agents row dict."""
    name = str(card.get("name") or "Unnamed agent").strip()
    endpoint = _card_endpoint(card, card_url)
    provider = card.get("provider") or {}
    if not isinstance(provider, dict):
        provider = {}
    x402_supported, payto = _detect_x402(card)
    skills = [{**s, "description": _without_token(s["description"])} if isinstance(s, dict) and "description" in s else s
              for s in card["skills"]] if isinstance(card.get("skills"), list) else []
    caps = card.get("capabilities") if isinstance(card.get("capabilities"), dict) else {}

    if not slug:
        slug = _slugify(name)
        if not slug or slug == "agent":
            slug = _host_slug(endpoint or card_url)

    row = {
        "slug": slug,
        "name": name,
        "description": _text(_without_token(card.get("description"))),
        "provider_name": _text(provider.get("organization")) or _text(provider.get("name")),
        "provider_url": _text(provider.get("url")),
        "card_url": card_url,
        "endpoint_url": endpoint,
        "homepage_url": _text(provider.get("url")),
        "documentation_url": (_text(card.get("documentationUrl"))
                              or _text(card.get("documentationURL"))),
        "protocol_version": _card_protocol_version(card),
        "preferred_transport": _card_transport(card),
        "skills": skills,
        "capabilities": caps,
        "default_input_modes": card.get("defaultInputModes"),
        "default_output_modes": card.get("defaultOutputModes"),
        "auth_schemes": _auth_scheme_names(card),
        "x402_supported": x402_supported,
        "price_hint_usd": None,
        "payto": payto,
        "source": source,
        "source_id": source_id or card_url,
        "confidence": 0.6,
    }
    from .source_lifecycle import card_observation
    observation = card_observation(card, source, row["source_id"])
    if observation is not None:
        row["_endpoint_observation"] = observation
    return row


def public_agent(row: dict) -> dict:
    """Public, agent-readable view of an indexed A2A agent."""
    d = dict(row)
    d.pop("source", None)
    d.pop("source_id", None)
    d.pop("search_rank", None)
    d.pop("search_priority", None)
    skills = d.get("skills")
    if isinstance(skills, list):
        d["skills"] = [
            {
                "id": s.get("id"),
                "name": s.get("name"),
                "description": s.get("description"),
                "tags": s.get("tags"),
            }
            for s in skills
            if isinstance(s, dict)
        ]
    d["card_view_url"] = f"{SITE}/api/v1/a2a/agents/{d.get('slug')}"
    # "Card is reachable" is not "callable over A2A": only an endpoint the
    # agent card itself declares counts; none is ever inferred.
    d["callable"] = bool(d.get("endpoint_url"))
    if not d["callable"]:
        d["call_note"] = ("The agent card does not declare a callable A2A endpoint "
                          "(url or supportedInterfaces[].url); no call instructions "
                          "are given.")
    return d


def crawl_seeds(seed_path: str) -> dict:
    """Fetch every seed card URL and upsert resolvable agents. Returns stats."""
    with open(seed_path, "r", encoding="utf-8") as f:
        seed = json.load(f)
    entries = seed.get("agents") or []
    inserted = updated = failed = 0
    failures: list[str] = []
    client = public_http.client(
        timeout=TIMEOUT, follow_redirects=True,
        headers={"User-Agent": UA, "Accept": "application/json"})
    rows: list[dict] = []
    try:
        for entry in entries:
            url = entry.get("url")
            if not url:
                continue
            source = entry.get("source") or "manual"
            # Existing direct card seeds remain isolated. A seed can explicitly
            # identify a non-root homepage without guessing from its path.
            mode = entry.get("url_kind")
            homepage = True if mode == "homepage" else False if mode == "card" else None
            card, card_url = fetch_agent_card(url, client=client, homepage=homepage)
            if not card or not card_url:
                failed += 1
                failures.append(url)
                continue
            rows.append(card_to_row(card, card_url, source=source))
    finally:
        client.close()

    if rows:
        inserted, updated = _upsert_rows(rows)
    return {
        "seen": len(entries),
        "inserted": inserted,
        "updated": updated,
        "failed": failed,
        "failures": failures,
    }


# ---------------------------------------------------------------------------
# Directory crawlers: discover live Agent Cards from public "awesome-a2a"
# lists. We extract candidate homepages, dedupe by host and probe each for a
# well-known Agent Card. Hit rate is low (most entries are GitHub repos, not
# live endpoints) but every hit is a real, callable A2A agent.
# ---------------------------------------------------------------------------

A2A_DIR_SOURCES = [
    ("awesome-a2a-aiboost",
     "https://raw.githubusercontent.com/ai-boost/awesome-a2a/main/README.md"),
    ("awesome-a2a-pab1it0",
     "https://raw.githubusercontent.com/pab1it0/awesome-a2a/main/README.md"),
]

_MD_LINK_RE = re.compile(r"\((https?://[^)\s]+)\)")
# hosts that never serve an Agent Card -- skip to avoid wasted probes
_SKIP_HOSTS = (
    "github.com", "raw.githubusercontent.com", "gist.github.com",
    "twitter.com", "x.com", "youtube.com", "youtu.be", "medium.com",
    "linkedin.com", "discord.gg", "discord.com", "t.me", "reddit.com",
    "npmjs.com", "pypi.org", "awesome.re", "img.shields.io", "shields.io",
    "google.com", "docs.google.com", "notion.so", "substack.com",
)


def _extract_candidate_homepages(text: str) -> list[str]:
    """Pull non-repo http(s) homepages from a markdown list, deduped by host."""
    out: list[str] = []
    seen_hosts: set[str] = set()
    for m in _MD_LINK_RE.finditer(text):
        url = m.group(1).rstrip(".,);")
        try:
            host = (urlparse(url).hostname or "").lower()
        except Exception:
            continue
        if not host or any(host == h or host.endswith("." + h) for h in _SKIP_HOSTS):
            continue
        # normalise to scheme://host (probe well-known paths from the root)
        base = f"{urlparse(url).scheme}://{host}"
        if host in seen_hosts:
            continue
        seen_hosts.add(host)
        out.append(base)
    return out


def crawl_directories(max_hosts: int = 80) -> dict:
    """Crawl awesome-a2a lists, probe candidate homepages for Agent Cards."""
    client = public_http.client(
        timeout=TIMEOUT, follow_redirects=True,
        headers={"User-Agent": UA, "Accept": "application/json"})
    candidates: list[str] = []
    seen_hosts: set[str] = set()
    try:
        for tag, url in A2A_DIR_SOURCES:
            try:
                r = client.get(url)
                r.raise_for_status()
            except httpx.HTTPError as e:
                log.warning("a2a dir source %s failed: %r", tag, e)
                continue
            for base in _extract_candidate_homepages(r.text):
                host = urlparse(base).hostname or base
                if host in seen_hosts:
                    continue
                seen_hosts.add(host)
                candidates.append(base)

        candidates = candidates[:max_hosts]
        log.info("a2a directories: probing %d candidate hosts", len(candidates))
        rows: list[dict] = []
        for base in candidates:
            try:
                card, card_url = fetch_agent_card(base, client=client)
            except Exception:
                card, card_url = None, None
            if card and card_url:
                rows.append(card_to_row(card, card_url, source="awesome-a2a"))
    finally:
        client.close()

    inserted = updated = 0
    if rows:
        inserted, updated = _upsert_rows(rows)
    return {
        "candidates": len(candidates),
        "resolved": len(rows),
        "inserted": inserted,
        "updated": updated,
    }


A2AREGISTRY_API = "https://a2aregistry.org/api/agents"


def crawl_a2aregistry(page_size: int = 100, max_pages: int = 20) -> dict:
    """Index a2aregistry.org, preferring each agent's live canonical card.

    Registry rows remain the fallback when a publisher is temporarily
    unreachable. This keeps discovery resilient without letting a cached
    ``agent.json`` snapshot overwrite a newer ``agent-card.json``.
    """
    rows: list[dict] = []
    seen_ids: set[str] = set()
    partial_error: str | None = None
    expected_total: int | None = None
    with public_http.client(
            timeout=TIMEOUT, follow_redirects=True,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        for page in range(max_pages):
            offset = page * page_size
            try:
                r = c.get(A2AREGISTRY_API, params={"limit": page_size, "offset": offset})
                r.raise_for_status()
                payload = r.json()
            except (httpx.HTTPError, ValueError) as e:
                log.warning("a2aregistry: fetch error at offset %d: %r", offset, e)
                partial_error = f"fetch error at offset {offset}: {e!r}"
                break
            agents = payload.get("agents") if isinstance(payload, dict) else None
            if not agents:
                if expected_total is not None and offset < expected_total:
                    partial_error = (
                        f"empty page at offset {offset} before total {expected_total}"
                    )
                break
            for a in agents:
                if not isinstance(a, dict) or a.get("hidden"):
                    continue
                aid = str(a.get("id") or a.get("url") or "")
                if not aid or aid in seen_ids:
                    continue
                seen_ids.add(aid)
                card_url = a.get("wellKnownURI") or a.get("url")
                if not card_url:
                    continue
                try:
                    parsed_card_url = urlparse(str(card_url))
                    live_card = live_url = None
                    base_url = (
                        str(card_url)
                        if parsed_card_url.path.endswith(
                            "/.well-known/agent-card.json")
                        else (
                            f"{parsed_card_url.scheme}://{parsed_card_url.netloc}"
                            if parsed_card_url.scheme and parsed_card_url.netloc
                            else str(card_url)
                        )
                    )
                    try:
                        live_card, live_url = fetch_agent_card(
                            base_url, client=c,
                        )
                    except Exception as exc:
                        log.warning(
                            "a2aregistry: live card fetch failed for %s: %r; "
                            "using registry snapshot", aid, exc,
                        )
                    card = live_card or a
                    resolved_url = live_url or card_url
                    row = card_to_row(
                        card, resolved_url,
                        source="a2aregistry", source_id=aid,
                    )
                    if live_card is None:
                        row["_snapshot_fallback"] = True
                except Exception as e:
                    log.warning("a2aregistry: card_to_row failed for %s: %r", aid, e)
                    continue
                rows.append(row)
            total = payload.get("total")
            expected_total = int(total) if isinstance(total, int) and total >= 0 else None
            if ((expected_total is not None
                 and offset + len(agents) >= expected_total)
                    or len(agents) < page_size):
                break
        else:
            if expected_total is None or max_pages * page_size < expected_total:
                partial_error = (
                    f"max_pages={max_pages} exhausted before total {expected_total}"
                )
    log.info("a2aregistry: mapped %d agents", len(rows))

    inserted = updated = 0
    if rows:
        inserted, updated = _upsert_rows(rows)
    result = {"candidates": len(rows), "resolved": len(rows),
              "inserted": inserted, "updated": updated}
    if partial_error:
        raise crawlers.PartialCrawl(result, partial_error)
    return result


A2A_REGISTRY_GLOBAL_API = "https://api.a2a-registry.org/public/agents"


def crawl_a2a_registry_global(page_size: int = 100, max_pages: int = 60) -> dict:
    """Index www.a2a-registry.org (Global A2A Registry, not a2aregistry.org).

    Its public list carries ``manifestUrl`` plus a ``source_agent_card``
    snapshot; the live card wins and the snapshot is only a fallback.
    """
    rows: list[dict] = []
    seen: set[str] = set()
    seen_before: set[str] = set()
    partial_error: str | None = None
    total: int | None = None
    with public_http.client(
            timeout=TIMEOUT, follow_redirects=True,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        for page in range(max_pages):
            offset = page * page_size
            try:
                # offset is ignored upstream; page is 1-based, limit <= 100.
                r = c.get(A2A_REGISTRY_GLOBAL_API,
                          params={"limit": page_size, "page": page + 1})
                r.raise_for_status()
                payload = r.json()
            except (httpx.HTTPError, ValueError) as e:
                partial_error = f"fetch error at offset {offset}: {e!r}"
                break
            agents = payload.get("agents") if isinstance(payload, dict) else None
            if isinstance(payload, dict) and isinstance(payload.get("total"), int):
                total = payload["total"]
            if not agents:
                if total is not None and offset < total:
                    partial_error = f"empty page at offset {offset} before total {total}"
                break
            for a in agents:
                if (not isinstance(a, dict) or a.get("status") != "ACTIVE"
                        or a.get("visibility") not in (None, "public")
                        or (a.get("protocolStd") or "a2a") != "a2a"):
                    continue
                aid = str(a.get("id") or "")
                card_url = a.get("manifestUrl")
                if not aid or not card_url or aid in seen:
                    continue
                seen.add(aid)
                try:
                    snapshot = json.loads(a.get("source_agent_card") or "null")
                except ValueError:
                    snapshot = None
                p = urlparse(str(card_url))
                base = (str(card_url) if p.path.endswith("/.well-known/agent-card.json")
                        else f"{p.scheme}://{p.netloc}")
                live_card = live_url = None
                try:
                    live_card, live_url = fetch_agent_card(base, client=c)
                except Exception as exc:  # noqa: BLE001 -- snapshot fallback below
                    log.warning("a2a-registry: live card failed for %s: %r", aid, exc)
                card = live_card or (snapshot if isinstance(snapshot, dict) else None)
                if not card:
                    continue
                try:
                    row = card_to_row(card, live_url or str(card_url),
                                      source="a2a-registry", source_id=aid)
                except Exception as e:  # noqa: BLE001
                    log.warning("a2a-registry: card_to_row failed for %s: %r", aid, e)
                    continue
                if live_card is None:
                    row["_snapshot_fallback"] = True
                rows.append(row)
            if all(str(x.get("id")) in seen_before for x in agents if isinstance(x, dict)):
                partial_error = f"page {page + 1} repeated earlier ids"
                break
            seen_before.update(str(x.get("id")) for x in agents if isinstance(x, dict))
            if (total is not None and offset + len(agents) >= total) or len(agents) < page_size:
                break
        else:
            partial_error = f"max_pages={max_pages} exhausted before total {total}"
    log.info("a2a-registry: mapped %d agents", len(rows))
    from . import ingestion

    def write(batch):
        with db.writer(immediate=True) as conn:
            return ingestion.ingest_batch(conn, "a2a", "a2a-registry", batch,
                                          db.upsert_a2a_agent)

    inserted = updated = rejected = 0
    for batch in db.write_batches(rows):
        res = db.with_retry(lambda b=batch: write(b))
        inserted += res["added"]; updated += res["updated"]; rejected += res["rejected"]
    result = {"candidates": len(seen), "resolved": len(rows),
              "inserted": inserted, "updated": updated, "rejected": rejected}
    if partial_error:
        raise crawlers.PartialCrawl(result, partial_error)
    return result


# LocalMark (localmark.ai) publishes a daily snapshot of the A2A cards it
# checks. Its observations and compilation are CC BY 4.0 ("Data: LocalMark
# (localmark.ai)"); the card contents belong to each publisher and LocalMark
# grants nothing on them. So the snapshot is only a list of leads: we take the
# card URL, fetch the card from the publisher ourselves and store nothing of
# LocalMark's observations. Only cards we do not hold yet are fetched, and one
# host may contribute at most LOCALMARK_PER_HOST cards per run (one CloudBase
# host alone publishes ~900 generated cards).
LOCALMARK_FEED = "https://localmark.ai/data/latest.jsonl.gz"
LOCALMARK_PER_HOST = 20
LOCALMARK_MAX_NEW = 400
LOCALMARK_WORKERS = 6


def _url_key(url: str | None) -> str:
    return (url or "").strip().rstrip("/").lower()


def localmark_leads(records: list[dict], known: set[str],
                    per_host: int = LOCALMARK_PER_HOST,
                    max_new: int = LOCALMARK_MAX_NEW) -> list[dict]:
    """Card URLs from a LocalMark snapshot that we should try to fetch.

    Skips cards LocalMark's own last check failed, non-https URLs, cards whose
    card or endpoint URL we already index, and anything past the per-host cap.
    """
    out: list[dict] = []
    seen: set[str] = set()
    hosts: dict[str, int] = {}
    for rec in records:
        if len(out) >= max_new:
            break
        if not isinstance(rec, dict):
            continue
        card_url = (rec.get("card_url") or "").strip()
        if not card_url.lower().startswith("https://"):
            continue
        check = ((rec.get("observations") or {}).get("latest_card_check") or {})
        if check.get("passed") is False:
            continue
        key = _url_key(card_url)
        if (key in seen or key in known
                or _url_key(rec.get("endpoint_url")) in known):
            continue
        host = (urlparse(card_url).hostname or "").lower()
        if not host or hosts.get(host, 0) >= per_host:
            continue
        seen.add(key)
        hosts[host] = hosts.get(host, 0) + 1
        out.append({"card_url": card_url,
                    "source_id": str(rec.get("agent_id") or card_url),
                    "source_url": rec.get("profile_url")})
    return out


def _fetch_localmark_feed() -> list[dict]:
    import gzip
    timeout = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)
    with public_http.client(timeout=timeout, follow_redirects=True,
                            headers={"User-Agent": UA}) as c:
        r = c.get(LOCALMARK_FEED)
        r.raise_for_status()
        raw = gzip.decompress(r.content)
    records = []
    for line in raw.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict):
            records.append(rec)
    return records


def _known_a2a_urls() -> set[str]:
    from contextlib import closing
    with closing(db.connect(read_only=True)) as conn:
        rows = conn.execute(
            "SELECT card_url, endpoint_url FROM a2a_agents").fetchall()
    return {_url_key(u) for r in rows for u in r if u}


def crawl_card_leads(source: str, leads: list[dict],
                     workers: int = LOCALMARK_WORKERS) -> dict:
    """Fetch each lead's Agent Card from its publisher and ingest it.

    A lead is ``{"card_url", "source_id", "source_url"}``; ``card_url`` may be a
    direct card URL or a bare origin (``https://host``), in which case the card
    is discovered at the origin's well-known paths. Nothing from the lead's
    directory is stored except where it pointed us.
    """
    from concurrent.futures import ThreadPoolExecutor
    from . import ingestion

    rows: list[dict] = []
    with public_http.client(
            timeout=TIMEOUT, follow_redirects=True,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:

        def fetch(lead):
            url = lead["card_url"]
            origin_only = urlparse(url).path in ("", "/")
            try:
                return lead, fetch_agent_card(
                    url, client=c, homepage=None if origin_only else False)
            except Exception as e:  # noqa: BLE001 -- one bad host is not fatal
                log.info("%s: card fetch failed for %s: %r", source, url, e)
                return lead, (None, None)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for lead, (card, card_url) in pool.map(fetch, leads):
                if not card:
                    continue
                try:
                    row = card_to_row(card, card_url or lead["card_url"],
                                      source=source,
                                      source_id=lead["source_id"])
                except Exception as e:  # noqa: BLE001
                    log.warning("%s: card_to_row failed for %s: %r",
                                source, lead["card_url"], e)
                    continue
                # Slug from name alone would merge same-named agents on
                # different hosts; keep the host in it.
                row["slug"] = f"{_slugify(row['name'])}-{_host_slug(row['card_url'])}"[:80]
                row["source_url"] = lead.get("source_url")
                rows.append(row)

    def write(batch):
        with db.writer(immediate=True) as conn:
            return ingestion.ingest_batch(conn, "a2a", source, batch,
                                          db.upsert_a2a_agent)

    inserted = updated = rejected = 0
    for batch in db.write_batches(rows):
        res = db.with_retry(lambda b=batch: write(b))
        inserted += res["added"]; updated += res["updated"]; rejected += res["rejected"]
    return {"candidates": len(leads), "resolved": len(rows),
            "inserted": inserted, "updated": updated, "rejected": rejected}


def crawl_localmark() -> dict:
    """Use LocalMark's daily snapshot as discovery leads for new A2A cards."""
    records = _fetch_localmark_feed()
    leads = localmark_leads(records, _known_a2a_urls())
    res = crawl_card_leads("localmark", leads)
    log.info("localmark: snapshot=%d leads=%d resolved=%d inserted=%d",
             len(records), len(leads), res["resolved"], res["inserted"])
    return {"snapshot": len(records), **res}


GITHUB_TOPIC_SEARCH = "https://api.github.com/search/repositories"


def crawl_github_topic(topic: str = "a2a-protocol", max_repos: int = 100,
                       max_hosts: int = 120) -> dict:
    """Discover A2A agents from GitHub repos tagged with an A2A topic: take each
    repo's homepage and probe it for a live Agent Card. Uses GITHUB_TOKEN from
    the environment if present (raises the search rate limit), else unauth."""
    headers = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    homepages: list[str] = []
    seen_hosts: set[str] = set()
    per_page = min(100, max_repos)
    pages = max(1, (max_repos + per_page - 1) // per_page)
    with httpx.Client(timeout=TIMEOUT, follow_redirects=True, headers=headers) as c:
        for page in range(1, pages + 1):
            try:
                r = c.get(GITHUB_TOPIC_SEARCH, params={
                    "q": f"topic:{topic}", "per_page": per_page,
                    "page": page, "sort": "stars", "order": "desc"})
                if r.status_code == 403:
                    log.warning("github topic: rate-limited (no token); stopping")
                    break
                r.raise_for_status()
                items = r.json().get("items", [])
            except (httpx.HTTPError, ValueError) as e:
                log.warning("github topic: search error page %d: %r", page, e)
                break
            if not items:
                break
            for it in items:
                hp = (it.get("homepage") or "").strip()
                if not hp or not hp.lower().startswith("http"):
                    continue
                host = urlparse(hp).hostname or hp
                if not host or host in seen_hosts:
                    continue
                # skip docs/spec hubs that are not themselves agents
                if host in ("a2a-protocol.org", "github.com", "github.io"):
                    continue
                seen_hosts.add(host)
                homepages.append(hp)
            if len(items) < per_page:
                break

    homepages = homepages[:max_hosts]
    log.info("github topic %s: probing %d candidate homepages", topic, len(homepages))

    rows: list[dict] = []
    with public_http.client(
            timeout=TIMEOUT, follow_redirects=True,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        for hp in homepages:
            try:
                card, card_url = fetch_agent_card(hp, client=c, homepage=True)
            except Exception:
                card, card_url = None, None
            if card and card_url:
                rows.append(card_to_row(card, card_url, source="github-topic"))
    log.info("github topic %s: resolved %d live cards", topic, len(rows))

    inserted = updated = 0
    if rows:
        inserted, updated = _upsert_rows(rows)
    return {"candidates": len(homepages), "resolved": len(rows),
            "inserted": inserted, "updated": updated}


_CARD_WELL_KNOWN = ("/.well-known/agent-card.json", "/.well-known/agent.json")


def _card_candidates(card_url: str | None) -> list[str]:
    """A2A 0.3 把 Agent Card 从 agent.json 改名为 agent-card.json，两处都要试。

    存库的 card_url 必须排第一：把新位置排前面会对每个仍用旧位置的主机多打
    一次请求，实测会触发部分主机限流，把本来 ok 的记录打成 down。
    """
    if not card_url:
        return []
    out = [card_url]
    for suf in _CARD_WELL_KNOWN:
        if card_url.endswith(suf):
            base = card_url[: -len(suf)]
            out += [base + s for s in _CARD_WELL_KNOWN if base + s not in out]
            break
    return out


def probe_a2a_health(card_url: str | None, endpoint_url: str | None = None) -> dict:
    """Liveness probe for an indexed A2A agent.

    A reachable Agent Card (valid JSON) that declares a callable endpoint
    (``url`` or ``supportedInterfaces[].url``) -> 'ok'. A card that declares no
    endpoint is published but not callable -> 'degraded' with conformance
    'partial' (``callable`` False); we never infer an endpoint from the card or
    homepage URL. A reachable-but-not-a-card response -> 'degraded'.
    Unreachable card with a reachable endpoint -> 'degraded'. Otherwise down.

    Returns the card URL that actually served the card, so callers can correct
    a stale location.
    """
    cards = _card_candidates(card_url)
    targets = cards + ([endpoint_url] if endpoint_url else [])
    if not targets:
        return {"status": "unknown", "latency_ms": None, "http_status": None,
                "conformance": None, "card_url": None}
    last = {"status": "down", "latency_ms": None, "http_status": None,
            "conformance": None, "card_url": None}
    try:
        with public_http.client(
            timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
            follow_redirects=True,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
            for i, t in enumerate(targets):
                try:
                    t0 = time.monotonic()
                    r = c.get(t)
                    dt = int((time.monotonic() - t0) * 1000)
                    sc = r.status_code
                    if i < len(cards) and sc == 200:
                        try:
                            card = r.json()
                            if isinstance(card, dict) and (card.get("name") or card.get("skills")):
                                # Tier-2 conformance: a proper Agent Card declares
                                # both a name and a non-empty skills array.
                                skills = card.get("skills")
                                conf = ("pass" if (card.get("name") and isinstance(skills, list) and skills)
                                        else "partial")
                                endpoint = _card_endpoint(card, t)
                                if not (isinstance(endpoint, str)
                                        and endpoint.startswith(("https://", "http://"))):
                                    return {"status": "degraded", "latency_ms": dt,
                                            "http_status": sc, "conformance": "partial",
                                            "card_url": t, "card": card,
                                            "callable": False, "endpoint": None}
                                return {"status": "ok", "latency_ms": dt,
                                        "http_status": sc, "conformance": conf,
                                        "card_url": t, "card": card,
                                        "callable": True, "endpoint": endpoint}
                        except (ValueError, json.JSONDecodeError):
                            pass
                    if sc < 500:
                        last = {"status": "degraded", "latency_ms": dt,
                                "http_status": sc, "conformance": "fail",
                                "card_url": None}
                except Exception:
                    continue
        return last
    except Exception:
        return {"status": "down", "latency_ms": None, "http_status": None,
                "conformance": None, "card_url": None}
