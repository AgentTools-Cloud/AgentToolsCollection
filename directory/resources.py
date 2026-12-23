"""Unified resource search (P1) and paid-service broker (P2).

Sits on top of the per-protocol stores and presents one normalised shape
across the three agent-capability entry points:

  - x402 service  -> `services` table (payable HTTP API)
  - mcp server    -> standalone `mcp_servers` table (PulseMCP / official MCP
                     registry import), unioned with `services` rows that also
                     carry an `mcp_url` (an x402 API that is MCP-callable).
  - a2a agent     -> `a2a_agents` table

The broker (P2) does *discovery + scoring only*. It never moves money; it
returns a ranked shortlist of payable endpoints with call/pay hints so an
agent (or a later automated facade) can settle via the facilitator.
"""

from __future__ import annotations

import json
import math
from typing import Any

from . import cards, db

_HEALTH_RANK = {"ok": 0, "degraded": 1, "unknown": 2, "down": 3}


def _price_hint(price_min, price_max, currency: str | None = "USDC") -> dict | None:
    if price_min is None and price_max is None:
        return None
    cur = currency or "USDC"
    if price_min is not None and price_max is not None and price_min != price_max:
        return {"min_usd": price_min, "max_usd": price_max, "currency": cur}
    val = price_min if price_min is not None else price_max
    return {"usd": val, "currency": cur}


# Raw auth strings that don't actually gate access.
_OPEN_AUTH = {"", "none", "open", "public", "public-discovery", "[]", "null"}
# The ones that say so in words; the rest say nothing.
_STATED_OPEN = {"none", "open", "public", "public-discovery"}
# cost_hint values that mean "no charge".
_FREE_COST = {"free", "free_tier", "free_trial"}
_PAID_COST = {"paid", "pay-per-event", "pay_per_event", "subscription", "per-event"}


def _access_model(x402, auth=None, cost_hint=None, price_hint: dict | None = None,
                  anon_open: bool = False) -> dict:
    """Who provisions access + whether/how it costs — the discovery facts an
    agent needs before calling. Mirrors db._access_case() for the tier.

      model: 'open' | 'human_key' | 'agent_pays' | 'self_hosted' (code-only MCP: no endpoint)
      registration_required: must a human sign up / provision a credential?
      agent_can_self_serve: can an agent use it with no human in the loop?
      paid: True / False / None(unknown)
      billing: 'x402-per-call' | 'per-event' | 'subscription' | 'paid'
               | 'per-call-usd' | 'free' | None(unknown)
    """
    _a = str(auth).lower() if auth else ""
    has_x402 = bool(x402) or ("x402" in _a)
    key_optional = bool(auth) and _a.strip() not in _OPEN_AUTH and bool(anon_open)
    key_gated = bool(auth) and _a.strip() not in _OPEN_AUTH and not key_optional
    cost = str(cost_hint).strip().lower() if cost_hint else ""

    if has_x402:
        model, label = "agent_pays", "Agent-pays — settles each call on-chain (x402); no human account needed"
    elif key_optional:
        model, label = "open", ("Open, key optional — an unsigned message got a real reply; "
                                "a declared key may unlock more")
    elif key_gated:
        model, label = "human_key", "Human key — a person must provision an API key / OAuth first"
    else:
        model, label = "open", "Open — no credentials, an agent can call directly"

    if has_x402:
        paid = True
    elif cost in _FREE_COST:
        paid = False
    elif cost in _PAID_COST or price_hint:
        paid = True
    else:
        paid = None

    if has_x402:
        billing = "x402-per-call"
    elif cost in ("pay-per-event", "pay_per_event", "per-event"):
        billing = "per-event"
    elif cost == "subscription":
        billing = "subscription"
    elif cost == "paid":
        billing = "paid"
    elif cost in _FREE_COST:
        billing = "free"
    elif price_hint:
        billing = "per-call-usd"
    else:
        billing = None

    return {
        "model": model,
        "label": label,
        "registration_required": model == "human_key",
        "agent_can_self_serve": model in ("open", "agent_pays"),
        "paid": paid,
        "billing": billing,
        "auth": auth if auth else None,
        "price_hint": price_hint,
    }


def _short_call_hint(template: dict) -> dict:
    """Trim cards.build_call_template down to a compact discovery hint."""
    hint: dict[str, Any] = {}
    mcp = template.get("mcp")
    if isinstance(mcp, dict) and mcp.get("url"):
        hint["mcp"] = {"transport": "streamable-http", "url": mcp["url"]}
    http = template.get("http_x402")
    if isinstance(http, dict) and http.get("url"):
        hint["http_x402"] = {
            "url": http["url"],
            "chains": http.get("chains") or [],
            "facilitator": http.get("facilitator"),
        }
    return hint


def _name_matched_route(item: dict, row: dict) -> None:
    """Point a search result at the paid route its query singled out (db.matched_routes).

    The listing address answers for the whole site; the query was about one of its routes, so
    that route is the address to call. The listing's own address stays in `listing_endpoint_url`.
    A route written as a template (/pools/{id}) is listed but is not an address to call as it
    stands: the listing address then stays where it is.
    """
    routes = row.get("matched_resources")
    if not routes:
        return
    first = routes[0]
    item["matched_resources"] = routes
    if first.get("url_template"):
        return
    if "endpoint_url" in item:
        item["listing_endpoint_url"] = item["endpoint_url"]
        item["endpoint_url"] = first["url"]
    hint = (item.get("call_hint") or {}).get("http_x402")
    if isinstance(hint, dict):
        hint["url"] = first["url"]
        if first.get("method"):
            hint["method"] = first["method"]


# ---------------------------------------------------------------------------
# Normalisers -> unified resource shape
# ---------------------------------------------------------------------------

def normalize_service(row: dict, as_mcp: bool = False,
                      include_sort_meta: bool = False) -> dict:
    mcp_url = (row.get("mcp_url") or "").strip()
    protocols = ["x402"]
    if mcp_url:
        protocols.append("mcp")
    item = {
        "type": "mcp" if as_mcp else "x402",
        "slug": row.get("slug"),
        "name": row.get("name"),
        "description": row.get("description"),
        "protocols": protocols,
        "endpoint_url": (mcp_url if as_mcp else row.get("url")) or row.get("url"),
        "price_hint": _price_hint(row.get("price_min"), row.get("price_max"),
                                  row.get("currency")),
        "access": _access_model(
            True, auth=None, cost_hint=None,
            price_hint=_price_hint(row.get("price_min"), row.get("price_max"),
                                   row.get("currency"))),
        "health_status": row.get("health") or "unknown",
        "confidence": row.get("confidence"),
        "call_hint": _short_call_hint(cards.build_call_template(row)),
        "detail_url": f"https://agent-tools.cloud/api/v1/services/{row.get('slug')}",
    }
    if not as_mcp:
        _name_matched_route(item, row)
    if include_sort_meta:
        item.update({
            "_search_priority": row.get("search_priority"),
            "_search_rank": row.get("search_rank"),
            "_quality_score": row.get("quality_score"),
            "_created_at": row.get("created_at"),
            "_sort_id": row.get("id"),
        })
    return item


_INSTALL_COMMANDS = {
    "npm": "npx -y {pkg}",
    "pypi": "uvx {pkg}",
    "docker": "docker run -i --rm {pkg}",
    "oci": "docker run -i --rm {pkg}",
    "cargo": "cargo install {pkg}",
    "go": "go run {pkg}@latest",
    "nuget": "dnx {pkg} --yes",
    "rubygems": "gem install {pkg}",
}
# These commands only install the package (the binary / client config is
# then run separately); the others start the server directly.
_INSTALL_ONLY = {"cargo", "rubygems"}


def code_install_hint(row: dict) -> dict:
    """Repository / package facts for a code-only MCP server and, when the
    package registry is known, the usual stdio command to start it."""
    registry = (row.get("package_registry") or "").strip().lower() or None
    package = (row.get("package_name") or "").strip() or None
    if not registry and package and row.get("source") == "smithery":
        # Smithery local (stdio) servers: package_name is the qualified name. No command is
        # given: Smithery lists its CLI among what stopped working (https://smithery.ai/future).
        registry = "smithery"
    repo = row.get("source_code_url") or (
        row.get("homepage_url") if "github.com/" in (row.get("homepage_url") or "") else None)
    template = _INSTALL_COMMANDS.get(registry or "")
    return {
        "repository": repo,
        "package_registry": registry,
        "package_name": package,
        "command": template.format(pkg=package) if template and package else None,
        "command_kind": ("install" if registry in _INSTALL_ONLY else "run") if template and package else None,
        "github_stars": row.get("github_stars"),
        "downloads_30d": row.get("package_download_count"),
    }


def _owner_stated(row: dict, field: str) -> bool:
    """Whether the listing's owner set this field by hand (owner_edited, a list or its stored JSON)."""
    edited = row.get("owner_edited")
    if isinstance(edited, str):
        try:
            edited = json.loads(edited)
        except ValueError:
            return False
    return isinstance(edited, list) and field in edited


def _mcp_auth(row: dict):
    """Stated auth method, else what the anonymous probe saw: 401/403 means a credential is needed.

    A method that names a credential stands. "open" or "none" stands against a refused probe only when the
    listing's owner stated it: from a directory it is that directory's reading, and the probe is ours
    (15 listings on 2026-12-22 were "open" by PulseMCP or chiark and answered 401). db._access_case is this
    rule in SQL.
    """
    auth = row.get("auth_method")
    stated = str(auth).strip().lower() if auth else ""
    if (row.get("http_status") not in (401, 403)
            or (stated not in _OPEN_AUTH and stated != "unknown")
            or (stated in _STATED_OPEN and _owner_stated(row, "auth_method"))):
        return auth
    disc = row.get("auth_discovery")
    if disc is None and row.get("auth_discovery_json"):
        try:
            disc = json.loads(row["auth_discovery_json"])
        except (TypeError, ValueError):
            disc = None
    if isinstance(disc, dict) and (disc.get("server_metadata") or disc.get("resource_metadata")):
        return "oauth"
    return "required"


def normalize_mcp_server(row: dict, include_sort_meta: bool = False) -> dict:
    """Normalise a standalone mcp_servers row into the unified shape."""
    from . import mcp_pricing
    protocols = ["mcp"]
    if row.get("x402_supported"):
        protocols.append("x402")
    endpoint = row.get("endpoint_url")
    auth = _mcp_auth(row)
    call_hint: dict[str, Any] = {}
    if endpoint:
        call_hint["mcp"] = {
            "transport": row.get("transport") or "streamable-http",
            "url": endpoint,
            "auth": auth,
            "cost": row.get("cost_hint"),
            # Revision the server settled on when we offered it the newest one
            # we know; null when we have not completed a handshake with it.
            "protocol_version": row.get("protocol_version"),
        }
    item = {
        "type": "mcp",
        "slug": row.get("slug"),
        "name": row.get("name"),
        "description": row.get("description"),
        "protocols": protocols,
        "endpoint_url": endpoint,
        "price_hint": None,
        "access": _access_model(row.get("x402_supported"),
                                auth=auth,
                                cost_hint=row.get("cost_hint")),
        "pricing": row.get("pricing"),
        "kind": row.get("kind") or ("callable" if endpoint else "catalog"),
        "health_status": row.get("health") or "unknown",
        "confidence": row.get("confidence"),
        "call_hint": call_hint,
        "links": db.stored_links(row.get("links")),
        "detail_url": f"https://agent-tools.cloud/api/v1/mcp/servers/{row.get('slug')}",
    }
    if not endpoint:
        # Code-only server: nothing to call remotely; say how to run it.
        item["scope"] = "code"
        item["code"] = code_install_hint(row)
        # Nothing to call remotely: an agent cannot use it without someone
        # installing and running it first.
        item["access"].update({
            "model": "self_hosted",
            "label": "Self-hosted — no remote endpoint; install and run it locally first",
            "registration_required": False,
            "agent_can_self_serve": False,
        })
        item["page_url"] = f"https://agent-tools.cloud/mcp/code/{row.get('slug')}"
    if row.get("pricing"):
        summary = mcp_pricing.access_summary(row["pricing"])
        access = item["access"]
        access["buyer_approval_required"] = summary["buyer_approval_required"]
        if access["model"] != "agent_pays":
            access.update(summary)
        if access["paid"] and summary["buyer_approval_required"] is not False:
            access["agent_can_self_serve"] = False
            label = "Public discovery" if access["model"] == "open" else access["label"]
            approval_hint = "paid operations require buyer approval" if summary["buyer_approval_required"] else "paid-operation approval is unspecified"
            access["label"] = label + "; " + approval_hint
    if include_sort_meta:
        item.update({
            "_search_priority": row.get("search_priority"),
            "_search_rank": row.get("search_rank"),
            "_quality_score": row.get("quality_score"),
            "_created_at": row.get("created_at"),
            "_sort_id": row.get("id"),
        })
    return item


def normalize_a2a(row: dict, include_sort_meta: bool = False) -> dict:
    protocols = ["a2a"]
    if row.get("x402_supported"):
        protocols.append("x402")
    price = row.get("price_hint_usd")
    item = {
        "type": "a2a",
        "slug": row.get("slug"),
        "name": row.get("name"),
        "description": row.get("description"),
        "protocols": protocols,
        "endpoint_url": row.get("endpoint_url"),
        "price_hint": ({"usd": price, "currency": "USDC"} if price is not None else None),
        "access": _access_model(
            row.get("x402_supported"), auth=row.get("auth_schemes"),
            cost_hint=None,
            price_hint=({"usd": price, "currency": "USDC"} if price is not None else None),
            anon_open=row.get("anon_access") == "open"),
        "health_status": row.get("health") or "unknown",
        "confidence": row.get("confidence"),
        "call_hint": {
            "transport": "a2a-jsonrpc",
            "card_url": row.get("card_url"),
            "endpoint": row.get("endpoint_url"),
        },
        "detail_url": f"https://agent-tools.cloud/api/v1/a2a/agents/{row.get('slug')}",
    }
    if include_sort_meta:
        item.update({
            "_search_priority": row.get("search_priority"),
            "_search_rank": row.get("search_rank"),
            "_quality_score": row.get("quality_score"),
            "_created_at": row.get("created_at"),
            "_sort_id": row.get("id"),
        })
    return item


def _exact_name_rows(conn, names) -> dict[str, list[dict]]:
    candidates: dict[str, str] = {}
    for value in names:
        name = str(value or "").strip()
        if name:
            candidates.setdefault(name.lower(), name)
    if not candidates:
        return {}

    placeholders = ",".join("?" for _ in candidates)
    params = tuple(candidates)
    grouped: dict[str, list[dict]] = {key: [] for key in candidates}

    for row in conn.execute(
            "SELECT slug,name,description,url,mcp_url,health FROM services "
            "WHERE lower(trim(name)) IN (%s)" % placeholders, params):
        grouped[row["name"].strip().lower()].append({
            "name": row["name"], "description": row["description"],
            "endpoint_url": row["url"], "card_url": None,
            "protocols": ["x402", "mcp"] if row["mcp_url"] else ["x402"],
            "health_status": row["health"] or "unknown",
            "listing": {
                "type": "x402", "slug": row["slug"],
                "detail_url": "https://agent-tools.cloud/services/%s" % row["slug"],
            },
        })
    for row in conn.execute(
            "SELECT slug,name,description,endpoint_url,health,x402_supported "
            "FROM mcp_servers WHERE COALESCE(endpoint_url,'')!='' AND lower(trim(name)) IN (%s)"
            % placeholders, params):
        grouped[row["name"].strip().lower()].append({
            "name": row["name"], "description": row["description"],
            "endpoint_url": row["endpoint_url"], "card_url": None,
            "protocols": ["mcp", "x402"] if row["x402_supported"] else ["mcp"],
            "health_status": row["health"] or "unknown",
            "listing": {
                "type": "mcp", "slug": row["slug"],
                "detail_url": "https://agent-tools.cloud/mcp/servers/%s" % row["slug"],
            },
        })
    for row in conn.execute(
            "SELECT slug,name,description,endpoint_url,card_url,health,x402_supported "
            "FROM a2a_agents WHERE lower(trim(name)) IN (%s)"
            % placeholders, params):
        grouped[row["name"].strip().lower()].append({
            "name": row["name"], "description": row["description"],
            "endpoint_url": row["endpoint_url"], "card_url": row["card_url"],
            "protocols": ["a2a", "x402"] if row["x402_supported"] else ["a2a"],
            "health_status": row["health"] or "unknown",
            "listing": {
                "type": "a2a", "slug": row["slug"],
                "detail_url": "https://agent-tools.cloud/a2a/agents/%s" % row["slug"],
            },
        })
    return grouped


def _exact_name_group(name: str, raw: list[dict]) -> dict | None:
    products: dict[str, dict] = {}
    for item in raw:
        product_url = (item.get("endpoint_url") or item.get("card_url") or "").strip()
        key = db._norm_endpoint(product_url) if product_url else (
            "%s:%s" % (item["listing"]["type"], item["listing"]["slug"]))
        existing = products.get(key)
        if existing is None:
            host, _ = db._host_and_path(product_url)
            products[key] = {
                "name": item.get("name"),
                "url": product_url or None,
                "host": host or None,
                "endpoint_url": item.get("endpoint_url"),
                "card_url": item.get("card_url"),
                "protocols": sorted(set(item.get("protocols") or [])),
                "description": item.get("description"),
                "health_status": item.get("health_status") or "unknown",
                "listings": [item["listing"]],
            }
            continue
        existing["protocols"] = sorted(
            set(existing["protocols"]) | set(item.get("protocols") or []))
        if item["listing"] not in existing["listings"]:
            existing["listings"].append(item["listing"])
        if not existing.get("endpoint_url") and item.get("endpoint_url"):
            existing["endpoint_url"] = item["endpoint_url"]
        if not existing.get("card_url") and item.get("card_url"):
            existing["card_url"] = item["card_url"]
        if _HEALTH_RANK.get(item.get("health_status"), 4) < _HEALTH_RANK.get(
                existing.get("health_status"), 4):
            existing["health_status"] = item["health_status"]

    if len(products) < 2:
        return None
    matches = sorted(products.values(), key=lambda item: (
        (item.get("host") or "").lower(), (item.get("url") or "").lower()))
    return {
        "name": matches[0].get("name") or name,
        "count": len(matches),
        "listing_count": len(raw),
        "complete": True,
        "deduplicated_by": "normalized_url",
        "scope": "all_protocols",
        "matches": matches,
    }


def exact_name_matches(conn, query: str | None) -> dict | None:
    """Return every distinct URL whose complete display name equals `query`."""
    name = (query or "").strip()
    if not name:
        return None
    grouped = _exact_name_rows(conn, (name,))
    return _exact_name_group(name, grouped.get(name.lower(), []))


def exact_name_groups(conn, query: str | None,
                      result_names) -> list[dict]:
    """Complete exact-name groups touched by a ranked search window."""
    query_name = (query or "").strip()
    if not query_name:
        return []
    candidates: dict[str, str] = {}
    for value in (query_name, *tuple(result_names)):
        name = str(value or "").strip()
        if name:
            candidates.setdefault(name.lower(), name)
    grouped = _exact_name_rows(conn, candidates.values())
    groups: list[dict] = []
    for key, name in candidates.items():
        group = _exact_name_group(name, grouped.get(key, []))
        if group is None:
            continue
        group["query_exact"] = key == query_name.lower()
        groups.append(group)
    groups.sort(key=lambda group: (
        not group["query_exact"], (group.get("name") or "").casefold()))
    return groups


def _sort_key(item: dict) -> tuple:
    health = _HEALTH_RANK.get(item.get("health_status"), 4)
    conf = item.get("confidence")
    return (health, 0 if conf is not None else 1, -(conf or 0.0))


def sort_resources(items: list[dict], sort: str, query: str | None = None) -> None:
    sort = db.effective_search_sort(query, sort)
    if sort == "default":
        items.sort(key=_sort_key)
    elif sort == "relevance":
        items.sort(key=lambda item: (
            item.get("_search_priority") if item.get("_search_priority") is not None else 2,
            item.get("_search_rank") is None,
            item.get("_search_rank") or 0.0,
            _HEALTH_RANK.get(item.get("health_status"), 4),
            -(item.get("_quality_score") if item.get("_quality_score") is not None else -1),
            item.get("_sort_id") or 0,
            item.get("type") or "",
            item.get("slug") or ""))
    elif sort == "quality":
        items.sort(key=lambda item: (
            item.get("_quality_score") is None,
            -(item.get("_quality_score") or 0.0),
            -(item.get("_sort_id") or 0),
            item.get("type") or "",
            item.get("slug") or ""))
    elif sort == "newest":
        items.sort(key=lambda item: (
            -(item.get("_created_at") or 0),
            -(item.get("_sort_id") or 0),
            item.get("type") or "",
            item.get("slug") or ""))
    elif sort == "name":
        items.sort(key=lambda item: (
            (item.get("name") or "").casefold(),
            item.get("_sort_id") or 0,
            item.get("type") or "",
            item.get("slug") or ""))
    else:
        raise ValueError("unsupported search sort: %s" % sort)
    # In every order the listings at the web address typed as the query come before the text matches.
    items.sort(key=lambda item: item.get("_search_priority") != db.AT_ADDRESS)

def strip_sort_metadata(items: list[dict]) -> None:
    for item in items:
        item.pop("_search_priority", None)
        item.pop("_search_rank", None)
        item.pop("_quality_score", None)
        item.pop("_created_at", None)
        item.pop("_sort_id", None)


# ---------------------------------------------------------------------------
# P1: unified resource search
# ---------------------------------------------------------------------------

def unified_search(conn, q: str | None = None, protocol: str | None = None,
                   chain: str | None = None, health: str | None = None,
                   sort: str = "default", limit: int = 20, offset: int = 0) -> dict:
    """Union search across x402 / mcp / a2a, returning normalised rows."""
    protocol = (protocol or "").lower() or None
    effective_sort = db.effective_search_sort(q, sort)
    pull = limit + offset
    items: list[dict] = []

    if protocol in (None, "x402"):
        for r in db.search(conn, q=q, chain=chain, health=health,
                           sort=effective_sort, limit=pull, with_routes=True):
            items.append(normalize_service(r, as_mcp=False, include_sort_meta=effective_sort != "default"))
    if protocol in (None, "mcp"):
        for r in db.search_mcp(conn, q=q, health=health,
                               sort=effective_sort, limit=pull):
            items.append(normalize_mcp_server(r, include_sort_meta=effective_sort != "default"))
        for r in db.search(conn, q=q, chain=chain, health=health,
                           has_mcp=True, sort=effective_sort, limit=pull):
            items.append(normalize_service(r, as_mcp=True, include_sort_meta=effective_sort != "default"))
    if protocol in (None, "a2a"):
        for r in db.search_a2a(conn, q=q, health=health,
                               sort=effective_sort, limit=pull):
            items.append(normalize_a2a(r, include_sort_meta=effective_sort != "default"))

    # When unfiltered, a service that is both x402 and mcp would surface twice
    # (once per protocol pass). Collapse by (type, slug) keeping first seen.
    seen: set[tuple] = set()
    deduped: list[dict] = []
    for it in items:
        key = (it["type"], it["slug"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(it)

    sort_resources(deduped, effective_sort, q)
    window = deduped[offset:offset + limit]
    exact_groups = exact_name_groups(
        conn, q, (item.get("name") for item in window))
    strip_sort_metadata(window)
    return {
        "query": q,
        "protocol": protocol,
        "sort": sort,
        "count": len(window),
        "total_matched": len(deduped),
        "resources": window,
        "exact_name_matches": next(
            (group for group in exact_groups if group["query_exact"]), None),
        "exact_name_groups": exact_groups,
    }


# ---------------------------------------------------------------------------
# P2: paid-service broker (discovery + scoring, no settlement)
# ---------------------------------------------------------------------------

def _score(row: dict, max_price_usd: float | None) -> float:
    """Heuristic 0..1 fitness score for a payable x402 service."""
    score = 0.0
    health = row.get("health")
    score += {"ok": 0.40, "degraded": 0.20, "unknown": 0.10}.get(health, 0.0)
    conf = row.get("confidence")
    if conf is not None:
        score += 0.25 * max(0.0, min(1.0, float(conf)))
    tx = row.get("tx_30d") or 0
    if tx > 0:
        # log-scaled demand signal, saturates ~ tx=10k
        score += 0.20 * min(1.0, math.log10(tx + 1) / 4.0)
    if (row.get("mcp_url") or "").strip():
        score += 0.05
    price = row.get("price_min")
    if max_price_usd is not None and price is not None:
        if price <= max_price_usd:
            score += 0.10
    elif price is not None:
        score += 0.05
    return round(min(1.0, score), 4)


def broker_recommend(conn, q: str, max_price_usd: float | None = None,
                     chain: str | None = None, require_healthy: bool = True,
                     limit: int = 5) -> dict:
    """Recommend payable x402 endpoints for an intent, ranked by fitness."""
    candidates = db.search(
        conn, q=q, chain=chain,
        health="ok" if require_healthy else None,
        limit=max(limit * 4, 20), with_routes=True,
    )
    picks: list[dict] = []
    for row in candidates:
        price = row.get("price_min")
        if max_price_usd is not None and price is not None and price > max_price_usd:
            continue
        template = cards.build_call_template(row)
        picks.append({
            "slug": row.get("slug"),
            "name": row.get("name"),
            "description": row.get("description"),
            "score": _score(row, max_price_usd),
            "price_hint": _price_hint(row.get("price_min"), row.get("price_max"),
                                      row.get("currency")),
            "health_status": row.get("health") or "unknown",
            "confidence": row.get("confidence"),
            "tx_30d": row.get("tx_30d"),
            "chains": row.get("chains") or [],
            "call_hint": _short_call_hint(template),
            "pay_hint": {
                "scheme": "x402",
                "facilitator": row.get("facilitator"),
                "chains": row.get("chains") or [],
                "price_usd": price,
                "flow": (
                    "Probe endpoint -> expect HTTP 402 + accepts[] -> pick an "
                    "accepts option for your chain/budget -> sign payload -> "
                    "retry with header "
                    + (cards.x402_payment_header(row)
                       or "PAYMENT-SIGNATURE (x402 v2) or X-PAYMENT (v1)")
                    + " -> parse response."
                ),
            },
            "detail_url": f"https://agent-tools.cloud/api/v1/services/{row.get('slug')}",
        })
        _name_matched_route(picks[-1], row)
    picks.sort(key=lambda p: p["score"], reverse=True)
    picks = picks[:limit]
    return {
        "query": q,
        "max_price_usd": max_price_usd,
        "count": len(picks),
        "settlement": "not_automated",
        "note": (
            "Broker is discovery-and-scoring only. It does not move funds; "
            "use pay_hint + the facilitator to settle x402 payments yourself."
        ),
        "recommendations": picks,
    }
