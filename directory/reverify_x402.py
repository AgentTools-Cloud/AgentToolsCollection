"""Authoritative x402 tagging for MCP servers and A2A agents.

Instead of flagging x402 support by string-matching "x402" in metadata, this
module probes each endpoint with crawlers.verify_x402() and:
    * sets mcp_servers.x402_supported / a2a_agents.x402_supported only when that
        protocol endpoint itself answers with x402 payment requirements: here to a
        GET, or to the unpaid message the health job sends an A2A agent
    * mirrors every separately verified paid resource into the services table,
    de-duplicated by normalized URL, tagged with its delivery channel
    (mcp / a2a) so the catalog can surface "agent-ready" x402 services.

Run: python -m directory.reverify_x402 [--targets mcp,a2a] [--workers 24]
                                       [--limit N] [--only-unverified]
"""
from __future__ import annotations

import json
import os
import argparse
import re as _re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlsplit, urlparse

from . import crawlers, db

# Map payment network identifiers to friendly chain names.
_NETWORKS = {
    "sui": "sui", "sui:mainnet": "sui",
    "eip155:8453": "base", "8453": "base", "base": "base",
    "eip155:84532": "base-sepolia", "84532": "base-sepolia",
    "eip155:1": "ethereum", "1": "ethereum", "ethereum": "ethereum",
    "eth": "ethereum",
    "eip155:137": "polygon", "137": "polygon", "polygon": "polygon",
    "matic": "polygon",
    "eip155:10": "optimism", "10": "optimism", "optimism": "optimism",
    "op": "optimism",
    "eip155:42161": "arbitrum", "42161": "arbitrum", "arbitrum": "arbitrum",
    "arbitrum-one": "arbitrum",
    "eip155:100": "gnosis", "100": "gnosis", "gnosis": "gnosis",
    "xdai": "gnosis",
    "solana": "solana",
    "solana:mainnet": "solana",
    "solana:5eykt4usfv8p8njdtrepy1vzqkqzkvdp": "solana",
    "mainnet.sui": "sui",
}


# How long a verified listing's descriptor may go unread. Operators fix their
# manifests and nothing here noticed until they emailed. A full daily pass
# costs ~15 minutes because 18.5k listings sit on ~4.5k origins and the
# descriptor fetch is cached per run; a longer window mostly bought the
# thundering herd that follows any full backfill, since one run leaves every
# row with the same timestamp and they all expire on the same night.
# Less than a day: the pass stamps a row when its probes end, two to three hours
# after the timer fired, so with a whole day the next pass found the row "read
# 21 hours ago" and skipped it. Verified listings were read every second day
# (lists refreshed 12-15..12-18: 1,601 / 5,902 / 1,729 / 5,985).
_DESCRIPTOR_TTL = int(os.environ.get("AGENT_TOOLS_DESCRIPTOR_TTL", 20 * 3600))


def _live_span(quotes, pay_to=None):
    """(min, max) USD of the live 402 quotes, those paying `pay_to` when given; None if none. One 402 may sell a
    call in several sizes (a subscription at 50, 100 or 300): each of its accepts counts."""
    amounts = []
    for q in quotes or []:
        if not isinstance(q, dict) or pay_to and str(q.get("pay_to") or "").lower() != str(pay_to).lower():
            continue
        stated = [crawlers._bazaar_price_usd(a) for a in q.get("accepts") or [] if isinstance(a, dict)]
        for amount in [a for a in stated if a] or [q.get("amount_usdc")]:
            try:
                amount = float(amount)
            except (TypeError, ValueError):
                continue
            if amount > 0:
                amounts.append(amount)
    return (min(amounts), max(amounts)) if amounts else None


def _site_terms(verdict, resources):
    """(payment or None, lowest, highest, currency) of what the site of a listing sells, from its descriptor and the
    402s its resources answered today; None where the descriptor was not read or nothing has a dollar price. The
    payment terms only when everything there pays one address: a gateway's menu names several sellers."""
    if not resources.get("descriptor_observed"):
        return None
    quotes, payment = verdict.get("live_quotes") or [], verdict.get("payment") or {}
    lo, hi = resources.get("price_min"), resources.get("price_max")
    live = _live_span(quotes)
    if live and verdict.get("live_quotes_complete"):
        lo, hi = live
    elif live:      # part of the menu did not quote: widen, never narrow, what the descriptor says
        lo, hi = min(x for x in (live[0], lo) if x is not None), max(x for x in (live[1], hi) if x is not None)
    if lo is None:
        return None
    chain = _chain(payment.get("network"))
    menu = {str(a.get("payTo") or a.get("pay_to")).lower() for s in resources.get("resource_samples") or []
            for a in s.get("accepts") or [] if isinstance(a, dict) and _chain(a.get("network")) == chain
            and (a.get("payTo") or a.get("pay_to"))}
    asked = {str(q.get("pay_to")).lower() for q in quotes if q.get("pay_to") and _chain(q.get("network")) == chain}
    return (payment if len(menu) <= 1 and len(asked) == 1 else None), lo, hi, payment.get("currency")


def _stands_for_site(conn, endpoint, on_site) -> bool:
    """A listing at a home page, or the only one on its site (`on_site`: listings per origin)."""
    parts = urlsplit(endpoint)
    if parts.path in ("", "/") and not parts.query:
        return True
    return on_site[db._endpoint_authority(endpoint)] == 1 and not db.is_shared_host(conn, parts.hostname)


def _own_quote_span(row, endpoint, live):
    """((min, max), whether that is all the listing sells) of a listing whose site publishes no
    descriptor and whose own address asks for `live`. `row` is the listing as stored.

    Other resources that directories list for it were not asked. What they are said to cost stays
    in the span; where they are not all priced, the span on file does."""
    try:
        samples = json.loads(row["resource_samples"] or "[]")
    except (TypeError, ValueError):
        samples = []
    own = _endpoint_key(endpoint)
    others = [s for s in samples if isinstance(s, dict) and s.get("url")
              and (s.get("accepts") or s.get("kind") == "x402-resource")
              and _endpoint_key(s["url"]) != own] if isinstance(samples, list) else []
    count = row["resource_count"] or 0
    if not others and count <= 1:
        return live, True
    spans = [_price_span([s]) for s in others]
    if len(others) + 1 < count or any(lo is None for lo, _hi in spans):
        spans = [(row["price_min"], row["price_max"])]
    known = [live, *((lo, hi) for lo, hi in spans if lo is not None and hi is not None)]
    return (min(lo for lo, _hi in known), max(hi for _lo, hi in known)), False


def span_in_directory_copy(row, existing):
    """(min, max) for `row`, what a directory is about to write over a listing whose own address we asked and
    whose other resources only directories price: its span with our quote in it, worked out as the daily pass
    does. None where our quote has no USD price. A directory that states no prices leaves them out of its rows
    (awesome-x402, paygent, x402lint): what is left is our quote."""
    try:
        payment = json.loads(existing["payment"] or "{}")
    except (TypeError, ValueError):
        return None
    live = _live_span([{"pay_to": payment.get("pay_to"), "accepts": (payment.get("accepts") or [])[:5],
                        "amount_usdc": payment.get("max_amount_usdc")}], payment.get("pay_to"))
    return _own_quote_span({"price_min": None, "price_max": None, **row}, existing["url"], live)[0] if live else None


def _price_span(samples):
    """(min, max) USD across a descriptor's advertised resources.

    A multi-tier service declares one amount per tier; the single accept that
    verify_x402 returns only ever sees the first of them.
    """
    if not isinstance(samples, list):
        return None, None
    prices = []
    for s in samples:
        if not isinstance(s, dict):
            continue
        for acc in (s.get("accepts") or []):
            if isinstance(acc, dict):
                v = crawlers._bazaar_price_usd(acc)
                if v is not None:
                    prices.append(v)
    return (min(prices), max(prices)) if prices else (None, None)


def _slugify(text: str) -> str:
    s = _re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")
    return s or "unnamed"


def _endpoint_key(url: str) -> str:
    return crawlers._endpoint_url_key(url)


def _payment_networks(payment: dict) -> list:
    networks = payment.get("networks") or payment.get("network") or []
    return list(networks) if isinstance(networks, (list, tuple)) else [networks]


def _chain(network) -> str:
    net = db.network_id(network)
    return "solana" if net.startswith("solana:") else _NETWORKS.get(net, net)


def _testnet(network) -> bool:
    net = db.network_id(network)
    return net in crawlers._TESTNET_CHAIN_IDS or any(w in net for w in ("sepolia", "devnet", "testnet"))


def _chain_from_payment(payment: dict | None) -> list:
    return list(dict.fromkeys(filter(None, map(_chain, _payment_networks(payment or {})))))


def chains_by_terms(conn, ids=None) -> list:
    """Put the chain an x402 listing's own payment terms are on into its chains. `ids`: only these. Returns the ids
    changed.

    A 402 stores both at once now. A row whose terms were corrected on their own, or whose source names no chain, kept
    what it had: on 2027-01-01, 1,208 listings said Base Sepolia over terms on Base and 201 named no chain. Terms on a
    testnet change nothing."""
    wanted, changed = None if ids is None else {int(i) for i in ids}, []
    for row in conn.execute("SELECT id, chains, payment, official_fields FROM services "
                            "WHERE payment IS NOT NULL").fetchall():
        if wanted is not None and row["id"] not in wanted:
            continue
        try:
            payment, stored = json.loads(row["payment"]), json.loads(row["chains"] or "[]")
        except ValueError:
            continue
        if (not isinstance(payment, dict) or not isinstance(stored, list)
                or any(map(_testnet, _payment_networks(payment)))):
            continue
        known = {_chain(c) for c in stored}
        missing = [c for c in _chain_from_payment(payment) if c not in known]
        if not missing:
            continue
        kept = [] if all(map(_testnet, stored)) else stored
        conn.execute("UPDATE services SET chains=? WHERE id=?", (json.dumps(kept + missing), row["id"]))
        if '"payment"' in (row["official_fields"] or ""):
            db.mark_official(conn, "services", row["id"], ("chains",))
        changed.append(row["id"])
    return changed


def _endpoint_is_x402(task: dict) -> bool:
    verdict = task.get("verdict") or {}
    return (
        verdict.get("status") == "verified"
        and _endpoint_key(verdict.get("verified_url"))
        == _endpoint_key(task.get("endpoint"))
    )


# Friendly catalog category per delivery channel.
_CATEGORY = {"mcp": "model-context-protocol-mcp", "a2a": "a2a-agent"}


def _build_service(t: dict, verdict: dict) -> dict:
    """Turn a probed (verified) endpoint into a services-table row dict."""
    pay = verdict.get("payment") or {}
    paid_url = verdict.get("verified_url") or t["endpoint"]
    host = urlparse(paid_url if "//" in (paid_url or "")
                    else "https://" + (paid_url or "")).hostname or ""
    origin_src = t.get("source") or t["delivery"]
    origin_sid = t.get("source_id") or t.get("slug")
    # Label it MCP/A2A only when the paid resource is that endpoint itself, not
    # another paid path the site's descriptor led us to.
    channel = t["delivery"]
    if channel in _CATEGORY and _endpoint_key(paid_url) != _endpoint_key(t["endpoint"]):
        channel = None
    amount = pay.get("max_amount_usdc")
    fac = pay.get("facilitator")
    if isinstance(fac, dict):
        fac = fac.get("url") or fac.get("name") or None
    elif fac is not None and not isinstance(fac, str):
        fac = str(fac)
    return {
        "slug": _slugify(t.get("slug") or host) + "-x402",
        "name": t.get("name") or host,
        "url": paid_url,
        "description": t.get("description"),
        "category": t.get("category") or (_CATEGORY.get(channel, channel) if channel else "general"),
        "chains": _chain_from_payment(pay),
        "price_min": amount,
        "price_max": amount,
        "currency": pay.get("currency"),
        "facilitator": fac,
        "mcp_url": t["endpoint"] if t["delivery"] == "mcp" else None,
        "well_known_url": (f"https://{host}/.well-known/x402" if host else None),
        "source": t["delivery"],            # "mcp" or "a2a"
        "source_id": f"{origin_src}:{origin_sid}",
        "tags": [channel, "x402"] if channel else ["x402"],
        "region": "global",
        "payment": pay or None,
        "confidence": 0.8,                  # machine-verified
    }


_SOURCE_ENDPOINT_COLUMNS = {
    "services": "url",
    "mcp_servers": "endpoint_url",
    "a2a_agents": "endpoint_url",
}


def _source_guard_matches(conn, source_guard: dict | None) -> bool:
    if not source_guard:
        return True
    table = source_guard.get("table")
    column = _SOURCE_ENDPOINT_COLUMNS.get(table)
    if column is None or source_guard.get("column", column) != column:
        raise ValueError("invalid x402 mirror source guard")
    row = conn.execute(
        f"SELECT {column} FROM {table} WHERE id=?",
        (int(source_guard["id"]),),
    ).fetchone()
    return bool(row) and db._exact_endpoint(row[column] or "") == db._exact_endpoint(
        source_guard.get("endpoint") or ""
    )


def _current_payment_identities(service: dict) -> set[tuple[str, str]]:
    """Current (chain, payTo) identities, excluding historical observations."""
    payment = service.get("payment")
    if isinstance(payment, str):
        try:
            payment = json.loads(payment)
        except (TypeError, json.JSONDecodeError):
            payment = None
    if not isinstance(payment, dict):
        return set()

    accepts = payment.get("accepts")
    entries = ([item for item in accepts if isinstance(item, dict)]
               if isinstance(accepts, list) and accepts else [payment])
    identities: set[tuple[str, str]] = set()
    for entry in entries:
        address = str(
            entry.get("pay_to") or entry.get("payTo") or ""
        ).strip()
        networks = (entry.get("network") or entry.get("chain")
                    or payment.get("network") or payment.get("chain")
                    or payment.get("networks") or payment.get("chains") or [])
        if not isinstance(networks, (list, tuple)):
            networks = [networks]
        if not address:
            continue
        if _re.fullmatch(r"0x[0-9a-fA-F]{40,64}", address):
            address = address.lower()
        for value in networks:
            network = db.network_id(value)
            chain = _NETWORKS.get(network, network)
            if chain:
                identities.add((chain, address))
    return identities


def _canonical_seller_for_resource(conn, service: dict):
    """Owner-verified root listing whose manifest declares this paid URL."""
    if service.get("source") not in ("mcp", "a2a"):
        return None
    paid_url = db._exact_endpoint(service.get("url") or "")
    parsed = urlparse(paid_url or "")
    host = (parsed.hostname or "").lower()
    if not paid_url or not host or db.is_shared_host(conn, host):
        return None
    reviewed = conn.execute(
        "SELECT verdict FROM shared_hosts WHERE host=?", (host,),
    ).fetchone()
    if not reviewed or reviewed["verdict"] != "single_operator":
        paths: set[str] = set()
        for sql in (
            "SELECT url FROM services WHERE lower(url) LIKE ?",
            "SELECT endpoint_url FROM mcp_servers WHERE lower(endpoint_url) LIKE ?",
            "SELECT COALESCE(endpoint_url,card_url) FROM a2a_agents "
            "WHERE lower(COALESCE(endpoint_url,card_url)) LIKE ?",
        ):
            for value in conn.execute(sql, ("%" + host + "%",)):
                parsed_value = urlparse(value[0] or "")
                if (parsed_value.hostname or "").lower() == host:
                    paths.add((parsed_value.path or "/") + (
                        "?" + parsed_value.query if parsed_value.query else ""
                    ))
                    if len(paths) > 1:
                        return None
    owner = conn.execute(
        "SELECT 1 FROM domain_ownership WHERE host=? AND status='verified' "
        "AND scope_path IS NULL LIMIT 1", (host,),
    ).fetchone()
    if owner is None:
        return None

    incoming_identities = _current_payment_identities(service)
    if not incoming_identities:
        return None
    candidates = []
    for candidate in conn.execute(
            "SELECT * FROM services WHERE owner_verified=1 "
            "AND lower(url) LIKE ? ORDER BY id", ("%" + host + "%",)):
        row = dict(candidate)
        root = urlparse(row.get("url") or "")
        if ((root.hostname or "").lower() != host
                or root.path not in ("", "/") or root.query or root.fragment):
            continue
        samples = row.get("resource_samples")
        if isinstance(samples, str):
            try:
                samples = json.loads(samples)
            except (TypeError, json.JSONDecodeError):
                samples = []
        declared = {
            db._exact_endpoint(sample.get("url") or "")
            for sample in (samples or []) if isinstance(sample, dict)
        }
        if paid_url not in declared:
            continue
        canonical_identities = _current_payment_identities(row)
        if not canonical_identities:
            continue
        incoming_by_chain: dict[str, set[str]] = {}
        canonical_by_chain: dict[str, set[str]] = {}
        for chain, address in incoming_identities:
            incoming_by_chain.setdefault(chain, set()).add(address)
        for chain, address in canonical_identities:
            canonical_by_chain.setdefault(chain, set()).add(address)
        if not incoming_by_chain.keys() <= canonical_by_chain.keys():
            continue
        if any(incoming_by_chain[chain] != canonical_by_chain[chain]
               for chain in incoming_by_chain):
            continue
        candidates.append(row)
    return candidates[0] if len(candidates) == 1 else None


def _same_origin_seller(conn, service: dict, found_through: int | None = None):
    """The one listing on this origin that is the same seller as the mirror.

    Same origin and the same payTo on the same chain (2026-11-27), with the
    guards the owner-verified fold keeps (2026-12-03): no join when more than
    one listing qualifies, when another tenant's path is listed on an
    unreviewed host, or when the listing is the owner's and does not declare
    this paid URL.

    `found_through`: the x402 listing the daily pass was reading when it found
    this paid address (2026-12-20). A listing registered at a free address of
    its site (the root, a documentation page) is verified through a paid
    resource of that site, so the paid address is that listing's. It was told
    only by the payTo stored with the listing, and every source but one names
    none: such a listing was not recognised and its paid address was proposed
    as a new listing, a second one on the site (171 such pairs on 12-19, 12 to
    20 new ones a day). A listing that names no payTo is now the same seller
    as the paid address found through it. One that names another payTo is
    left as before.
    """
    paid_url = db._exact_endpoint(service.get("url") or "")
    origin = db._endpoint_authority(paid_url or "")
    incoming = _current_payment_identities(service)
    if not paid_url or not origin or not incoming or db.is_gateway_origin(conn, origin):
        return None
    host = (urlparse(paid_url).hostname or "").lower()
    if db.is_shared_host(conn, host):
        return None
    candidates = []
    for site in db._site_origins(origin):
        if candidates or db.is_gateway_origin(conn, site):
            break
        for row in conn.execute(
                "SELECT * FROM services WHERE (url = ? COLLATE NOCASE OR url LIKE ? "
                "COLLATE NOCASE) ORDER BY id", (site, site + "/%")):
            row = dict(row)
            if db._endpoint_authority(row.get("url") or "") != site:
                continue
            named = _current_payment_identities(row)
            if not incoming <= named and not (
                    found_through is not None and int(row["id"]) == int(found_through) and not named):
                continue
            if row.get("owner_verified"):
                samples = row.get("resource_samples")
                if isinstance(samples, str):
                    try:
                        samples = json.loads(samples)
                    except (TypeError, json.JSONDecodeError):
                        samples = []
                declared = {db.without_scheme(s.get("url"))
                            for s in (samples or []) if isinstance(s, dict)}
                if db.without_scheme(paid_url) not in declared:
                    continue
            candidates.append(row)
    if len(candidates) != 1:
        return None
    reviewed = conn.execute(
        "SELECT verdict FROM shared_hosts WHERE host=?", (host,),
    ).fetchone()
    if not reviewed or reviewed["verdict"] != "single_operator":
        # Paths other listings hold on this host, leaving out the mirror's own
        # paid URL and its delivery endpoint: two of them means tenants.
        own = {paid_url, db._exact_endpoint(service.get("mcp_url") or ""),
               db._exact_endpoint(service.get("a2a_url") or "")}
        paths: set[str] = set()
        for sql in (
            "SELECT url FROM services WHERE lower(url) LIKE ?",
            "SELECT endpoint_url FROM mcp_servers WHERE lower(endpoint_url) LIKE ?",
            "SELECT COALESCE(endpoint_url,card_url) FROM a2a_agents "
            "WHERE lower(COALESCE(endpoint_url,card_url)) LIKE ?",
        ):
            for (value,) in conn.execute(sql, ("%" + host + "%",)):
                parsed = urlparse(value or "")
                if (parsed.hostname or "").lower() != host or db._exact_endpoint(value or "") in own:
                    continue
                paths.add((parsed.path.rstrip("/") or "/") + ("?" + parsed.query if parsed.query else ""))
        if len(paths) > 1:
            return None
    return candidates[0]


def _fold_into_canonical_seller(conn, service: dict):
    canonical = _canonical_seller_for_resource(conn, service)
    if canonical is None:
        return None
    recorded = db._record_source(conn, "x402", canonical["id"], (
        service.get("source"), service.get("source_id"),
        service.get("source_url"),
    ))
    if not recorded:
        return {"identity_conflict": True, "created": False}
    mcp_url = db._exact_endpoint(service.get("mcp_url") or "")
    if (service.get("source") == "mcp" and mcp_url
            and not canonical.get("mcp_url")):
        conn.execute(
            "UPDATE services SET mcp_url=? WHERE id=?",
            (mcp_url, canonical["id"]),
        )
    conn.execute(
        "UPDATE services SET x402_ok=1 WHERE id=?", (canonical["id"],)
    )
    return {
        "canonical_seller": True, "duplicate": True, "created": False,
        "listing_id": int(canonical["id"]), "slug": canonical["slug"],
    }


def _mirror_service_in_tx(conn, service: dict, protect_owner=None,
                          source_guard: dict | None = None):
    """Mirror one verified paid URL using the caller's write transaction."""
    if not _source_guard_matches(conn, source_guard):
        return {"stale_source": True, "created": False}
    db.assert_listing_not_retired(conn, "x402", service)
    if protect_owner:
        locked = db.find_owner_locked_listing(conn, **protect_owner)
        if locked:
            return {
                "owner_locked": locked,
                "locked_kind": protect_owner["kind"],
            }
    locked = db.find_owner_locked_listing(
        conn, "x402", service.get("url"), service.get("slug"),
    )
    if locked:
        return {"owner_locked": locked, "locked_kind": "x402"}
    canonical = _fold_into_canonical_seller(conn, service)
    if canonical is not None:
        return canonical
    source_rows = db._source_identity_rows(
        conn, "x402", service.get("source"), service.get("source_id")
    )
    if len(source_rows) > 1:
        return {"identity_conflict": True, "created": False}
    by_source = source_rows[0] if source_rows else None
    existing = db.find_service_by_primary_url(conn, service.get("url"))
    if (existing is not None
            and db._exact_endpoint(existing.get("url") or "")
            != db._exact_endpoint(service.get("url") or "")):
        # This paid path was folded into its seller's single listing: attach
        # the mirror's provenance there instead of re-minting the path.
        db._record_source(conn, "x402", int(existing["id"]), (
            service.get("source"), service.get("source_id"),
            service.get("source_url"),
        ))
        conn.execute("UPDATE services SET x402_ok=1 WHERE id=?",
                     (int(existing["id"]),))
        return {"duplicate": True, "created": False,
                "listing_id": int(existing["id"]), "slug": existing["slug"]}
    if by_source is None and existing is None:
        # Another paid path of an origin already listed with the same payTo is
        # the same seller: attach the mirror there instead of minting a
        # "<slug>-x402" row per path. Without this, every directory that lists
        # a site's root grew a twin row the night reverify found the paid path
        # (436 such pairs by 2026-11-27, 370 of them since the 11-03 fold).
        found_through = (int(source_guard["id"]) if source_guard
                         and source_guard.get("table") == "services" else None)
        same = _same_origin_seller(conn, service, found_through)
        if same is not None:
            recorded = db._record_source(conn, "x402", int(same["id"]), (
                service.get("source"), service.get("source_id"),
                service.get("source_url"),
            ))
            if not recorded:
                return {"identity_conflict": True, "created": False}
            conn.execute("UPDATE services SET x402_ok=1 WHERE id=?",
                         (int(same["id"]),))
            if service.get("payment") and not _current_payment_identities(same):
                # The listing the address was found through named no payTo: it
                # keeps the one its site asks for, read from the 402 just now, so
                # the next pass and the intake review tell the seller by it.
                conn.execute("UPDATE services SET payment=? WHERE id=?", (
                    db._to_json(service["payment"]), int(same["id"])))
                db.mark_official(conn, "services", int(same["id"]), ("payment",))
            return {"duplicate": True, "same_origin": True, "created": False,
                    "listing_id": int(same["id"]), "slug": same["slug"]}
    if (by_source is not None and existing is not None
            and int(by_source["id"]) != int(existing["id"])):
        return {"identity_conflict": True, "created": False}
    if by_source is None and existing is not None:
        recorded = db._record_source(conn, "x402", int(existing["id"]), (
            service.get("source"), service.get("source_id"),
            service.get("source_url"),
        ))
        if not recorded:
            return {"identity_conflict": True, "created": False}
        conn.execute(
            "UPDATE services SET x402_ok=1 WHERE id=?",
            (int(existing["id"]),),
        )
        return {
            "duplicate": True, "created": False,
            "listing_id": int(existing["id"]),
            "slug": existing["slug"],
        }
    try:
        created, service_id = db.upsert_service(conn, dict(service))
    except db.IntakeHeld:
        return {"held": True, "created": False}
    row = conn.execute(
        "SELECT slug,url FROM services WHERE id=?", (service_id,)
    ).fetchone()
    if (row is None or db._exact_endpoint(row["url"] or "")
            != db._exact_endpoint(service.get("url") or "")):
        return {"identity_conflict": True, "created": False}
    conn.execute("UPDATE services SET x402_ok=1 WHERE id=?", (service_id,))
    return {
        "created": bool(created), "duplicate": not bool(created),
        "listing_id": int(service_id), "slug": row["slug"],
    }


def _mirror_service(service: dict, protect_owner=None, source_guard=None):
    """Mirror a verified paid endpoint in its own immediate transaction."""
    def op(service=service):
        with db.writer(immediate=True) as conn:
            return _mirror_service_in_tx(
                conn, service, protect_owner, source_guard
            )
    return db.with_retry(op)


def verify_and_mirror(endpoint: str, *, slug: str, name: str | None = None,
                      description: str | None = None, homepage: str | None = None,
                      delivery: str = "mcp", source: str | None = None,
                      source_id: str | None = None,
                      verdict: dict | None = None,
                      conn=None,
                      protect_owner_kind: str | None = None,
                      protect_owner_slug: str | None = None,
                      protect_owner_url: str | None = None,
                      protect_owner_alternate_url: str | None = None) -> dict:
    """Probe a single endpoint for x402 and, if verified, mirror it into the
    services (x402) table — the live equivalent of one reverify() iteration.

    Safe to call from a request handler. Pass an existing immediate write
    transaction to commit a source listing and its paid mirror atomically.
    Returns {x402, status, payment, service_slug, created, duplicate}.
    """
    if verdict is None:
        try:
            verdict = crawlers.verify_x402(endpoint)
        except Exception as e:
            verdict = {"status": "error", "evidence": [repr(e)], "payment": None}
    is_ver = verdict.get("status") == "verified"
    paid_resource = bool(is_ver and verdict.get("verified_url"))
    endpoint_is_x402 = _endpoint_is_x402({
        "endpoint": endpoint,
        "verdict": verdict,
    })
    out = {"x402": endpoint_is_x402, "status": verdict.get("status"),
           "payment": verdict.get("payment"), "service_slug": None,
           "created": False, "duplicate": False}
    if not paid_resource:
        return out

    t = {"slug": slug, "name": name, "description": description,
         "endpoint": endpoint, "homepage": homepage, "delivery": delivery,
         "source": source, "source_id": source_id}
    service = _build_service(t, verdict)
    out["service_slug"] = service["slug"]
    protect_owner = None
    if protect_owner_kind:
        protect_owner = {
            "kind": protect_owner_kind,
            "url": protect_owner_url,
            "slug": protect_owner_slug,
            "alternate_url": protect_owner_alternate_url,
        }

    mirrored = (_mirror_service_in_tx(conn, service, protect_owner)
                if conn is not None else _mirror_service(service, protect_owner))
    if mirrored.get("owner_locked"):
        out["owner_locked"] = True
        out["locked_listing"] = mirrored["owner_locked"]
        out["locked_kind"] = mirrored.get("locked_kind")
        if out["locked_kind"] == "x402":
            out["service_slug"] = mirrored["owner_locked"].get("slug") or out["service_slug"]
        return out
    if mirrored.get("identity_conflict"):
        out["identity_conflict"] = True
        return out
    if mirrored.get("held"):
        out["held"] = True
        out["service_slug"] = None
        return out
    out["duplicate"] = bool(mirrored.get("duplicate"))
    out["created"] = bool(mirrored.get("created"))
    out["service_slug"] = mirrored.get("slug") or out["service_slug"]
    return out


def _gather(conn, targets, limit, only_unverified):
    """Return list of probe tasks: dicts with table/id/endpoint + display meta."""
    tasks = []
    if "mcp" in targets:
        sql = ("SELECT id, slug, name, description, endpoint_url, homepage_url, "
               "source, source_id, x402_supported FROM mcp_servers "
               "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''")
        if only_unverified:
            sql += " AND COALESCE(x402_supported,0)=0"
        for r in conn.execute(sql).fetchall():
            tasks.append({
                "table": "mcp_servers", "id": r["id"], "slug": r["slug"],
                "name": r["name"], "description": r["description"],
                "endpoint": r["endpoint_url"], "homepage": r["homepage_url"],
                "source": r["source"], "source_id": r["source_id"],
                "delivery": "mcp", "was": r["x402_supported"] or 0,
            })
    if "a2a" in targets:
        sql = ("SELECT id, slug, name, description, endpoint_url, homepage_url, "
               "card_url, source, source_id, x402_supported, x402_quote FROM a2a_agents "
               "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''")
        if only_unverified:
            sql += " AND COALESCE(x402_supported,0)=0"
        for r in conn.execute(sql).fetchall():
            tasks.append({
                "table": "a2a_agents", "id": r["id"], "slug": r["slug"],
                "name": r["name"], "description": r["description"],
                "endpoint": r["endpoint_url"], "homepage": r["homepage_url"],
                "source": r["source"], "source_id": r["source_id"],
                "delivery": "a2a", "was": r["x402_supported"] or 0,
                "quotes_messages": bool(r["x402_quote"]),
            })
    if "services" in targets:
        # updated_at moves on every crawl upsert, so it cannot tell when the
        # descriptor was last read; descriptor_checked_at is set only here.
        # Native x402 submissions live directly in `services`; the mcp/a2a
        # mirror never touches them, so verify them in place. Three reasons to
        # probe: never verified, no payTo on file, or the descriptor has not
        # been re-read in a while -- operators fix their manifests and nothing
        # here noticed until they emailed.
        stale_before = int(time.time()) - _DESCRIPTOR_TTL
        sql = (
            "SELECT id, slug, name, url, well_known_url, source, source_id, "
            "owner_verified,owner_declaration,call_info "
            "FROM services "
            "WHERE url IS NOT NULL AND url != '' AND health='ok' "
            "AND (COALESCE(x402_ok,0)=0 OR payment IS NULL OR payment='' "
            "     OR COALESCE(descriptor_checked_at,0) < ?) "
            "ORDER BY COALESCE(descriptor_checked_at,0) ASC"
        )
        rows = conn.execute(sql, (stale_before,)).fetchall()
        for r in rows:
            from . import owner_declarations
            if owner_declarations.has_verified_interface(r):
                continue
            explicit_price = False
            source_ids = []
            if r["source"] == "submission":
                source_ids.append(str(r["source_id"] or ""))
            source_ids.extend(
                str(row[0] or "") for row in conn.execute(
                    "SELECT source_id FROM listing_sources "
                    "WHERE kind='x402' AND listing_id=? AND source='submission'",
                    (r["id"],),
                )
            )
            for source_id in source_ids:
                if not source_id.startswith("sub:"):
                    continue
                try:
                    submission_id = int(source_id.split(":", 1)[1])
                except ValueError:
                    continue
                submission = conn.execute(
                    "SELECT payload FROM submissions WHERE id=?",
                    (submission_id,),
                ).fetchone()
                if submission:
                    try:
                        payload = json.loads(submission["payload"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        payload = {}
                    explicit_price = any(payload.get(key) is not None for key in (
                        "price_usdc", "price_min_usdc", "price_max_usdc",
                    ))
                    if explicit_price:
                        break
            tasks.append({
                "table": "services", "id": r["id"], "slug": r["slug"],
                "name": r["name"], "description": None,
                "endpoint": r["url"], "homepage": None,
                "well_known": r["well_known_url"],
                "category": None, "source": None, "source_id": None,
                "delivery": "x402", "was": 0,
                "explicit_price": explicit_price,
            })
    if limit:
        tasks = tasks[:limit]
    return tasks


def _probe(task):
    try:
        verdict = crawlers.verify_x402(task["endpoint"], task.get("well_known"),
                                       ask_post=task["table"] == "services")
    except Exception as e:  # never let one bad host kill the pool
        verdict = {"status": "error", "evidence": [repr(e)], "payment": None}
    task["verdict"] = verdict
    # How many resources a descriptor advertises is independent of whether the
    # payment probe succeeded, and fetch_well_known is memoised, so this costs
    # a cache hit rather than another request.
    if task["table"] == "services":
        try:
            task["resources"] = crawlers.fetch_wellknown_resources(
                task["endpoint"], task.get("well_known"),
                live_quotes=verdict.get("live_quotes")) or {}
        except Exception:
            task["resources"] = {}
    return task


def _owner_interface_current(conn, listing_id, endpoint):
    from . import owner_declarations
    row = conn.execute('SELECT * FROM services WHERE id=? AND url=?', (listing_id, endpoint)).fetchone()
    return row is not None and owner_declarations.has_verified_interface(row)


def _owner_interface_tasks(conn):
    """Healthy listings whose owner verified the interface; _gather leaves them out."""
    from . import owner_declarations
    rows = conn.execute(
        "SELECT * FROM services WHERE owner_verified=1 AND url IS NOT NULL AND url != '' "
        "AND health='ok'").fetchall()
    return [{"id": r["id"], "endpoint": r["url"], "well_known": r["well_known_url"]}
            for r in rows if owner_declarations.has_verified_interface(r)]


def _verified_samples(value):
    """The resources the owner's verification stored: the ones the listing page shows."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return [s for s in value if isinstance(s, dict)] if isinstance(value, list) else []


def _owner_interface_count(advertised, samples):
    """The count the owner's verification itself stores: everything the descriptor advertises,
    and never fewer than the resources that verification sampled."""
    return max(int(advertised), len(_verified_samples(samples)))


def _owner_interface_text(advertised, samples, limit=120000):
    """The search text: the descriptor's routes as the main pass stores them for any other
    listing, plus what the owner's verification stored - its wording for a route the descriptor
    lists bare, and the resources the descriptor does not list - so that every route the
    listing page shows can be found. Without such additions it is the descriptor's text itself."""
    def key(line):
        return line.partition(" | ")[0].strip()
    verified = {key(line): line
                for line in (db.resources_text(_verified_samples(samples)) or "").splitlines()}
    listed = []
    for line in advertised.splitlines():
        mine = verified.pop(key(line), None)
        listed.append(mine if mine and " | " in mine and " | " not in line else line)
    # What only the verification knows goes first: the size limit then cuts the descriptor's tail,
    # as it does for any other listing, and never a route the page shows.
    out, size = [], 0
    for line in [*verified.values(), *listed]:
        if size + len(line) + 1 > limit:
            break
        out.append(line)
        size += len(line) + 1
    return "\n".join(out)


def _read_owner_interface(task):
    try:
        res = crawlers.fetch_wellknown_resources(task["endpoint"], task.get("well_known")) or {}
    except Exception:  # one bad host must not stop the others
        res = {}
    observed = bool(res.get("descriptor_observed"))
    count, text = res.get("resource_count"), res.get("resources_text")
    return dict(task, observed=observed,
                count=count if observed and isinstance(count, int) and not isinstance(count, bool) else None,
                text=text if observed and isinstance(text, str) and text.strip() else None)


def refresh_owner_interfaces(workers=8) -> dict:
    """Follow the descriptor for listings whose owner verified the interface: the resource
    count and the search text.

    The main pass leaves such a listing alone: its payment terms and sampled resources are the
    owner's. That also froze what only the descriptor says. 2026-12-15: three cards of one seller
    said 141 resources while its descriptor listed 1,037 (12 of the 24 such listings differed
    from their descriptor); and resources_text, which neither the owner's verification nor a
    crawl writes for a claimed listing, let a search by route words find that seller for 47 of
    its 233 route families (18 of the 24 lacked routes). Both are read here every day. Nothing
    the owner verified is touched.
    """
    with db.connect(read_only=True) as c:
        tasks = _owner_interface_tasks(c)
    if not tasks:
        return {"read": 0, "unread": 0, "counts": 0, "texts": 0}
    with ThreadPoolExecutor(max_workers=max(1, min(int(workers or 1), 8))) as ex:
        read = list(ex.map(_read_owner_interface, tasks))
    now = int(time.time())
    counts, texts = [], []

    def op():
        counts.clear()
        texts.clear()
        with db.writer() as c:
            db.set_change_source(c, "official:x402-descriptor")
            for t in read:
                # Unverified or moved since the read: the main pass owns the listing again.
                if not _owner_interface_current(c, t["id"], t["endpoint"]):
                    continue
                c.execute("UPDATE services SET descriptor_checked_at=? WHERE id=? AND url=?",
                          (now, t["id"], t["endpoint"]))
                row = c.execute("SELECT resource_count, resource_samples, resources_text FROM services "
                                "WHERE id=? AND url=?", (t["id"], t["endpoint"])).fetchone()
                if t["count"] is not None:
                    count = _owner_interface_count(t["count"], row["resource_samples"])
                    if count != row["resource_count"]:
                        c.execute("UPDATE services SET resource_count=?, updated_at=? WHERE id=? AND url=?",
                                  (count, now, t["id"], t["endpoint"]))
                        db.mark_official(c, "services", t["id"], ("resource_count",))
                        counts.append(t["id"])
                # A descriptor that lists nothing leaves the stored text, as in the main pass.
                if t["text"] is not None:
                    text = _owner_interface_text(t["text"], row["resource_samples"])
                    if text and text != row["resources_text"]:
                        c.execute("UPDATE services SET resources_text=?, updated_at=? WHERE id=? AND url=?",
                                  (text, now, t["id"], t["endpoint"]))
                        texts.append(t["id"])
    db.with_retry(op)
    seen = sum(1 for t in read if t["observed"])
    return {"read": seen, "unread": len(read) - seen, "counts": len(counts), "texts": len(texts)}


def reverify(targets=("mcp", "a2a"), workers=24, limit=None,
             only_unverified=False) -> dict:
    if "services" in targets and not limit:
        # First and on its own: two dozen descriptor reads that neither wait for the long pass
        # below nor fall with it.
        try:
            done = refresh_owner_interfaces(workers)
            print(f"[reverify] owner-verified interfaces: descriptors read={done['read']} "
                  f"unread={done['unread']} resource counts changed={done['counts']} "
                  f"search texts changed={done['texts']}", flush=True)
        except Exception as exc:
            print(f"[reverify] owner_interfaces_failed {type(exc).__name__}: {exc}",
                  flush=True)
    with db.connect(read_only=True) as c:
        tasks = _gather(c, targets, limit, only_unverified)

    total = len(tasks)
    print(f"[reverify] probing {total} endpoints "
          f"(targets={','.join(targets)}, workers={workers})", flush=True)

    verified = []   # mcp/a2a tasks whose verdict == verified (mirrored below)
    flag_updates = {"mcp_servers": [], "a2a_agents": []}
    service_ok_rows = []  # (id, probed endpoint) proven this pass
    service_payments = []  # payment/chains/resource metadata for native rows
    service_resources = []  # descriptor metadata regardless of payment
    service_sites = []      # what a site sells, for the listing at a free address of it
    service_declared = []   # how to call each resource, as its own 402 declares it
    service_texts = []      # descriptor name/description for the listing it pays
    done = 0
    n_ver = 0
    with crawlers.memoised_quotes(), ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_probe, t) for t in tasks]
        for fut in as_completed(futs):
            t = fut.result()
            done += 1
            is_ver = t["verdict"]["status"] == "verified"
            # Taken out of the verdict and kept as text: every task stays in memory until
            # the pass ends, and one origin's declarations come back once per listing on it.
            found = t["verdict"].pop("declared", None)
            if t["table"] == "services":
                same_endpoint = _endpoint_key(t["verdict"].get("verified_url")) == _endpoint_key(
                    t["endpoint"]
                )
                # The resource list and what the resources' 402s declare are read from the
                # origin, whichever of its addresses quoted. A listing at a free address
                # (an A2A or MCP endpoint, a home page) is verified through a paid resource
                # and left this loop before the refresh: 2,411 of the 9,303 listings probed
                # on 2026-12-18 kept the list of the day they were first crawled.
                _res = t.get("resources") or {}
                if (_res.get("descriptor_observed")
                    and _res.get("resource_count") is not None):
                    service_resources.append((
                        _res.get("resource_count"),
                        json.dumps(_res.get("resource_samples"), ensure_ascii=False)
                        if _res.get("resource_samples") else None,
                        _res.get("resources_text"),
                        int(time.time()), t["id"], t["endpoint"]))
                if found:
                    service_declared.append((t["id"], t["endpoint"],
                                             json.dumps(found, ensure_ascii=False)))
                if is_ver and not same_endpoint and t["verdict"].get("verified_url"):
                    terms = _site_terms(t["verdict"], _res)
                    if terms:
                        service_sites.append((*terms, int(time.time()), t["id"], t["endpoint"]))
                    verified.append({**t, "delivery": "x402"})
                    n_ver += 1
                    continue
                # sticky badge: only ever set x402_ok, never revoke
                if is_ver and same_endpoint:
                    service_ok_rows.append((t["id"], t["endpoint"]))
                    n_ver += 1
                pay = (t["verdict"].get("payment") or None) if same_endpoint else None
                if pay and pay.get("pay_to"):
                    res = t.get("resources") or {}
                    observed = bool(res.get("descriptor_observed"))
                    lo = res.get("price_min") if observed else None
                    hi = res.get("price_max") if observed else None
                    if observed and lo is None:
                        # Older cached results carry no span of their own.
                        lo, hi = _price_span(res.get("resource_samples"))
                    if observed and lo is None:
                        lo = hi = pay.get("max_amount_usdc")
                    if (observed and res.get("service_payto")
                            and str(res["service_payto"]).lower() == str(pay["pay_to"]).lower()
                            and (res.get("service_name") or res.get("service_description"))):
                        service_texts.append((res.get("service_name"),
                                              res.get("service_description"),
                                              t["id"], t["endpoint"]))
                    live = _live_span(t["verdict"].get("live_quotes"),
                                      pay.get("pay_to"))
                    if live and not t["verdict"].get("live_quotes_complete"):
                        # Part of the menu went unquoted: widen, never narrow,
                        # what the descriptor says about the rest.
                        lo = min(x for x in (live[0], lo) if x is not None)
                        hi = max(x for x in (live[1], hi) if x is not None)
                    elif live:
                        # The seller's own 402s right now outrank what its
                        # descriptor text or any directory says.
                        lo, hi = live
                    service_payments.append((
                        json.dumps(pay, ensure_ascii=False),
                        json.dumps(_chain_from_payment(pay), ensure_ascii=False),
                        res.get("resource_count") if observed else None,
                        json.dumps(res.get("resource_samples"), ensure_ascii=False)
                        if observed and res.get("resource_samples") else None,
                        lo, hi, pay.get("currency"), observed,
                        bool(t.get("explicit_price")), int(time.time()),
                        int(time.time()) if live else None,
                        t["id"], t["endpoint"]))
            else:
                # An agent that charges for its messages has nothing to quote to the GET sent here; what it asked
                # for when the health job sent it a message (a2a_payment.py) stands.
                flag_updates[t["table"]].append((
                    1 if _endpoint_is_x402(t) or t.get("quotes_messages") else 0,
                    t["id"],
                    t["endpoint"],
                ))
                if is_ver:
                    n_ver += 1
                if is_ver and t["verdict"].get("verified_url"):
                    verified.append(t)
            if done % 500 == 0 or done == total:
                print(f"[reverify] {done}/{total} probed, verified={n_ver}",
                      flush=True)

    # 1. truthful x402_supported flag on source tables
    for table, ups in flag_updates.items():
        if not ups:
            continue
        for chunk in db.write_batches(ups, 500):

            def op(chunk=chunk, table=table):
                with db.writer() as c:
                    db.set_change_source(c, "official:x402-descriptor")
                    c.executemany(
                        f"UPDATE {table} SET x402_supported=? "
                        "WHERE id=? AND endpoint_url=?", chunk)
            db.with_retry(op)
    print(f"[reverify] flags updated: "
          f"mcp={len(flag_updates['mcp_servers'])} "
          f"a2a={len(flag_updates['a2a_agents'])}", flush=True)

    # 1b. native x402 services: sticky x402_ok=1 on verified (set-only)
    for chunk in db.write_batches(service_ok_rows, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                c.executemany(
                    "UPDATE services SET x402_ok=1 WHERE id=? AND url=?",
                    chunk)
        db.with_retry(op)
    if service_ok_rows:
        print(f"[reverify] native x402 services tagged: "
              f"{len(service_ok_rows)}", flush=True)

    # 1b2. descriptor resource counts, independent of payment. Gating this
    # on a payTo left most listings frozen at whatever the first crawl saw.
    for chunk in db.write_batches(service_resources, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                for (resource_count, samples, rtext, updated_at, service_id,
                     probed_endpoint) in chunk:
                    if _owner_interface_current(c, service_id, probed_endpoint):
                        continue
                    written = c.execute(
                        "UPDATE services SET resource_count=?, "
                        "resource_samples=COALESCE(?, resource_samples), "
                        "resources_text=COALESCE(?, resources_text), "
                        "updated_at=? WHERE id=? AND url=?",
                        (resource_count, samples, rtext, updated_at, service_id,
                         probed_endpoint)).rowcount
                    official = ["resource_count"]
                    if written and resource_count:
                        # The list read from the seller is not replaced by a directory's
                        # copy of it. The count alone was kept: x402scan and the CDP feed
                        # put their own list back every night on some 900 listings, until
                        # the next pass here (2026-12-18).
                        official += [field for field, value in (
                            ("resource_samples", samples), ("resources_text", rtext)) if value]
                    db.mark_official(c, "services", service_id, official)
        db.with_retry(op)
    probed_services = [(int(time.time()), t["id"], t["endpoint"]) for t in tasks
                       if t["table"] == "services"]
    for chunk in db.write_batches(probed_services, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                c.executemany(
                    "UPDATE services SET descriptor_checked_at=? "
                    "WHERE id=? AND url=?",
                    chunk)
        db.with_retry(op)
    if service_resources:
        print(f"[reverify] resource counts refreshed: "
              f"{len(service_resources)}", flush=True)

    # 1c. write back what the descriptor says now. This refreshes rather than
    # fills: a listing approved with a mistyped price kept showing it forever,
    # because nothing ever re-read the manifest that contradicted it.
    for chunk in db.write_batches(service_payments, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                for update in chunk:
                    (payment, chains, _count, samples, _lo, _hi, _currency,
                     _observed, _explicit_price, _updated, _live_at,
                     _id, _endpoint) = update
                    if _owner_interface_current(c, _id, _endpoint):
                        continue
                    price_fields = ("price_min", "price_max", "currency")
                    if _live_at and not _observed:
                        on_file = c.execute("SELECT price_min, price_max, resource_count, resource_samples "
                                            "FROM services WHERE id=? AND url=?", (_id, _endpoint)).fetchone()
                        if on_file is not None:
                            (_lo, _hi), sole = _own_quote_span(on_file, _endpoint, (_lo, _hi))
                            price_fields = price_fields if sole else ()
                    # A submitted price outranks descriptor text, but not the
                    # amount the seller's 402 actually charges right now
                    # (Hermes: submitted 0.05 on 11-05, charges 0.005-0.03).
                    if _live_at or (_observed and not _explicit_price):
                        c.execute(
                            "UPDATE services SET payment=?, chains=?, "
                            "resource_count=COALESCE(?, resource_count), "
                            "resource_samples=COALESCE(?, resource_samples), "
                            "price_min=?, price_max=?, currency=?, "
                            "live_quote_at=COALESCE(?, live_quote_at), "
                            "updated_at=? WHERE id=? AND url=?",
                            (payment, chains, _count, samples, _lo, _hi,
                             _currency, _live_at, _updated, _id, _endpoint),
                        )
                        db.mark_official(c, "services", _id, ("payment", "chains", *price_fields))
                    else:
                        c.execute(
                            "UPDATE services SET payment=?, chains=?, "
                            "resource_count=COALESCE(?, resource_count), "
                            "resource_samples=COALESCE(?, resource_samples), "
                            "updated_at=? "
                            "WHERE id=? AND url=?",
                            (payment, chains, _count, samples,
                             _updated, _id, _endpoint),
                        )
        db.with_retry(op)
    if service_payments:
        print(f"[reverify] payment metadata recorded: "
              f"{len(service_payments)}", flush=True)

    # 1c1. A listing at the home page of a site, or the only one on it, stands for all the site sells, and is free
    # itself. Its price and payee stayed what a directory had said: on 2027-01-02, 109 pages showed a price the
    # seller's menu does not have, 736 rows held another span than the menu, and 19 named a former payee.
    with db.connect(read_only=True) as c:
        on_site = Counter(db._endpoint_authority(r[0] or "") for r in c.execute("SELECT url FROM services"))
        service_sites = [s for s in service_sites if _stands_for_site(c, s[-1], on_site)]
    for chunk in db.write_batches(service_sites, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                for payment, lo, hi, currency, updated, _id, _endpoint in chunk:
                    if _owner_interface_current(c, _id, _endpoint):
                        continue
                    written = c.execute(
                        "UPDATE services SET payment=COALESCE(?, payment), price_min=?, price_max=?, "
                        "currency=COALESCE(?, currency), updated_at=? WHERE id=? AND url=?",
                        (json.dumps(payment, ensure_ascii=False) if payment else None, lo, hi, currency, updated,
                         _id, _endpoint)).rowcount
                    if written:
                        db.mark_official(c, "services", _id, ("price_min", "price_max", "currency",
                                                              *(("payment",) if payment else ())))
        db.with_retry(op)
    if service_sites:
        print(f"[reverify] listings priced from their site's menu: {len(service_sites)}", flush=True)

    # 1c2. how to call each resource, as its own 402 declares it today. Only the
    # listing's own address was kept (by the health job), so a resource's example
    # on the page stayed whatever a directory's feed had copied earlier.
    declared_changed = 0
    for chunk in db.write_batches(service_declared, 200):

        def op(chunk=chunk):
            changed = 0
            with db.writer() as c:
                db.set_change_source(c, "official:x402-probe")
                for service_id, probed_endpoint, found in chunk:
                    if _owner_interface_current(c, service_id, probed_endpoint):
                        continue
                    if c.execute("SELECT 1 FROM services WHERE id=? AND url=?",
                                 (service_id, probed_endpoint)).fetchone() is None:
                        continue
                    if db.merge_service_declarations(c, service_id, json.loads(found),
                                                     "challenge"):
                        changed += 1
            return changed
        declared_changed += db.with_retry(op)
    if service_declared:
        print(f"[reverify] declared interfaces read from 402s: listings={len(service_declared)} "
              f"changed={declared_changed}", flush=True)

    # 1d. the descriptor's own name and description, for a listing whose
    # payTo is the descriptor's. A gateway descriptor names the gateway, not
    # each seller behind it, so a different payee is never renamed.
    for chunk in db.write_batches(service_texts, 500):

        def op(chunk=chunk):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-descriptor")
                for name, desc, _id, _endpoint in chunk:
                    if _owner_interface_current(c, _id, _endpoint):
                        continue
                    row = c.execute("SELECT owner_edited FROM services WHERE id=? AND url=?",
                                    (_id, _endpoint)).fetchone()
                    if row is None:
                        continue
                    # One descriptor names the whole origin; a seller listed
                    # per endpoint keeps each endpoint's own name.
                    parts = urlsplit(str(_endpoint or ""))
                    origin = f"{parts.scheme}://{parts.netloc}".lower()
                    siblings = c.execute(
                        "SELECT COUNT(*) FROM services WHERE lower(url)=? OR lower(url) LIKE ?",
                        (origin, origin + "/%")).fetchone()[0]
                    if not parts.netloc or siblings != 1:
                        continue
                    try:
                        edited = set(json.loads(row["owner_edited"] or "[]"))
                    except (TypeError, ValueError):
                        continue
                    values = {k: v for k, v in (("name", db.plain_text(name)),
                                                ("description", db.plain_text(desc)))
                              if v and k not in edited}
                    if not values:
                        continue
                    c.execute("UPDATE services SET " + ", ".join(k + "=?" for k in values)
                              + " WHERE id=?", [*values.values(), _id])
                    db.mark_official(c, "services", _id, values)
        db.with_retry(op)
    if service_texts:
        print(f"[reverify] descriptor name/description recorded: {len(service_texts)}",
              flush=True)

    # 2. mirror verified endpoints into services (x402) table
    svc_new = svc_skip = svc_bad = 0
    for t in verified:
        service = _build_service(t, t["verdict"])
        try:
            mirrored = _mirror_service(service, source_guard={
                "table": t["table"],
                "id": t["id"],
                "endpoint": t["endpoint"],
            })
            if mirrored.get("created"):
                svc_new += 1
            else:
                svc_skip += 1
        except Exception as exc:
            # One malformed descriptor must not discard a step that already
            # spent ~45min of CPU. Report it and keep mirroring the rest.
            svc_bad += 1
            print(f"[reverify] mirror_failed slug={t.get('slug')!r} "
                  f"{type(exc).__name__}: {exc}", flush=True)

    print(f"[reverify] services mirrored: new/updated_paid={len(verified)} "
          f"inserted={svc_new} skipped_dupe={svc_skip} failed={svc_bad}",
          flush=True)

    return {"probed": total, "verified": n_ver,
            "services_inserted": svc_new, "services_skipped": svc_skip,
            "services_failed": svc_bad,
            "native_services_tagged": len(service_ok_rows)}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--targets", default="mcp,a2a")
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--only-unverified", action="store_true")
    args = ap.parse_args(argv)
    targets = tuple(s.strip() for s in args.targets.split(",") if s.strip())
    res = reverify(targets=targets, workers=args.workers, limit=args.limit,
                   only_unverified=args.only_unverified)
    print("[reverify] done:", res, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
