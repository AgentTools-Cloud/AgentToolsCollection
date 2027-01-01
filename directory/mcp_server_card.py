"""The MCP server card of a server that needs sign-in (/.well-known/mcp/server-card.json).

Our anonymous probe cannot call tools/list on a server that answers 401, so its listing has
no measured tools. The operator can publish them in a server card, readable without
credentials. The health job reads the card together with the authorization discovery
(mcp_auth_discovery): weekly, and only when that discovery is complete. The listing page shows
the tools as declared by the publisher, and search engines may index such a page
(routes._INDEX_READY). The card adds no readiness points: nothing in it is measured.
"""
from __future__ import annotations

import json
from urllib.parse import urljoin, urlsplit

from . import mcp_auth_discovery, public_http

PATH = "/.well-known/mcp/server-card.json"
_MAX_BODY = 1024 * 1024   # cards that carry every input and output schema reach 570 KB
_PLACES = ("transport", "transports", "remotes", "endpoints")


def address(url) -> tuple | None:
    """(scheme, host, port, path, query) of an MCP endpoint. The query counts: on mcp.apify.com
    `?tools=` alone tells some 3,000 servers apart, behind one card for the whole host."""
    at = mcp_auth_discovery._origin_path(url)
    return (*at, urlsplit(str(url).strip()).query) if at else None


def _tools(raw) -> tuple[list, int]:
    from .crawlers import _summarize_tools
    items = [{"name": t} if isinstance(t, str) else t for t in raw] if isinstance(raw, list) else []
    named = [t for t in items if isinstance(t, dict) and str(t.get("name") or "").strip()]
    return _summarize_tools(named), len(named)


def _reduce(card: dict, origin: str) -> dict:
    """The parts we use: the addresses the card gives, whether it says where its server is,
    and the tools. A top-level `url` is often the website, so it can only confirm."""
    places = []
    for key in _PLACES:
        value = card.get(key)
        places += value if isinstance(value, list) else [value]
    given = [p.get(k) for p in places if isinstance(p, dict) for k in ("endpoint", "url", "uri")]
    given = [g for g in given + [card.get("endpoint")] if isinstance(g, str) and g.strip()]
    loose = [card["url"]] if isinstance(card.get("url"), str) else []
    tools, count = _tools(card.get("tools"))
    return {"at": {address(urljoin(origin + "/", g)) for g in given + loose},
            "placed": bool(given), "tools": tools, "tool_count": count}


def _fetch(origin: str) -> dict | None:
    """The reduced card; an empty one when the origin publishes none, None when it could not be read now."""
    empty = {"at": set(), "placed": False, "tools": [], "tool_count": 0}
    try:
        with public_http.client(timeout=mcp_auth_discovery._TIMEOUT, follow_redirects=True,
                                headers={"User-Agent": mcp_auth_discovery.UA}) as c, \
                c.stream("GET", origin + PATH, headers={"Accept": "application/json"}) as r:
            if r.status_code == 429 or r.status_code >= 500:
                return None
            if r.status_code != 200:
                return empty
            body = bytearray()
            for chunk in r.iter_bytes():
                body += chunk
                if len(body) > _MAX_BODY:
                    return empty
    except Exception:  # noqa: BLE001 - unsafe address or network error: nothing learnt
        return None
    try:
        card = json.loads(bytes(body))
    except ValueError:
        return empty
    return _reduce(card, origin) if isinstance(card, dict) else empty


def read(endpoint: str, *, sole: bool) -> dict | None:
    """What the card declares for this endpoint: {endpoint, url, tools, tool_count}, without tools
    when there is no card or it is about another server; None when it could not be read now.

    One card serves a whole origin, and some origins host thousands of servers: the card has to name
    this endpoint, or name no address while we know no other MCP endpoint on that host (`sole`).
    """
    p = urlsplit(endpoint)
    origin = f"{p.scheme}://{p.netloc}"
    card = _fetch(origin) if sole else mcp_auth_discovery._cached("card " + origin, lambda: _fetch(origin))
    if card is None:
        return None
    ours = address(endpoint) in card["at"] or (sole and not card["placed"])
    return {"endpoint": endpoint, "url": origin + PATH, "tools": card["tools"] if ours else [],
            "tool_count": card["tool_count"] if ours else 0}


def _stored(raw) -> dict:
    try:
        card = json.loads(raw) if raw else None
    except (TypeError, ValueError):
        card = None
    return card if isinstance(card, dict) else {}


def moved(raw, endpoint: str) -> bool:
    """The stored card was read for an address this listing no longer has."""
    return _stored(raw).get("endpoint", endpoint) != endpoint


def described(card: dict) -> int:
    """Tools that say what they do; a page with none of them stays out of search engines."""
    return sum(bool(t.get("description")) for t in card.get("tools") or [])


def text(raw) -> str:
    """Names and descriptions for the static abuse scan."""
    return " ".join(f"{t.get('name', '')} {t.get('description', '')}" for t in _stored(raw).get("tools") or [])


def shown(row) -> dict | None:
    """The declared tools to show on a listing: while its server still answers 401 at the address
    the card was read for."""
    card = _stored(row["server_card_json"])
    if not card.get("tools") or row["http_status"] != 401 or card.get("endpoint") != row["endpoint_url"]:
        return None
    return {k: card.get(k) for k in ("url", "read_at", "tool_count", "tools")}
