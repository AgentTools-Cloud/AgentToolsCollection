"""Data source crawlers for the agent-tools directory."""

from __future__ import annotations

import base64
import itertools
import json
import logging
import random
import re
import threading
import time
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime, timezone

import yaml
from typing import Any
from urllib.parse import parse_qsl, urljoin, urlparse

import os
import httpx
from . import bazaar as _bazaar_mod
from . import public_http
from .url_identity import exact_endpoint

log = logging.getLogger("directory.crawlers")

UA = "agent-tools.cloud-crawler/0.1 (+https://agent-tools.cloud/bot)"
TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=10.0)


def _endpoint_url_key(url: str) -> str:
    return exact_endpoint(url)


def _slugify(text: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return s or "unnamed"


def _host_slug(url: str) -> str:
    try:
        host = urlparse(url).hostname or url
    except Exception:
        host = url
    return _slugify(host)


def _normalize_chains(raw: Any) -> list:
    if not raw:
        return []
    if isinstance(raw, str):
        parts = re.split(r"[,/|\s]+", raw)
        return [p.lower() for p in parts if p]
    if isinstance(raw, list):
        return [str(c).lower() for c in raw if c]
    return []


AWESOME_SOURCES = [
    ("merit-systems",
     "https://raw.githubusercontent.com/Merit-Systems/awesome-x402/master/README.md"),
    ("xpaysh",
     "https://raw.githubusercontent.com/xpaysh/awesome-x402/main/README.md"),
]

_LINE_RE = re.compile(
    r"^\s*[-*]\s+\[(?P<name>[^\]]+)\]\((?P<url>https?://[^)]+)\)"
    r"\s*(?:[-\u2013\u2014:]\s*(?P<desc>.+))?$"
)
_HEADING_RE = re.compile(r"^\s*#{2,4}\s+(?P<heading>.+?)\s*$")


def _parse_awesome_md(text, source_tag):
    out = []
    current_cat = None
    for raw_line in text.splitlines():
        m_h = _HEADING_RE.match(raw_line)
        if m_h:
            heading = m_h.group("heading").strip()
            if any(k in heading.lower() for k in (
                "contents", "contributing", "license", "table of", "resources", "awesome"
            )):
                current_cat = None
            else:
                current_cat = heading
            continue
        m = _LINE_RE.match(raw_line)
        if not m or current_cat is None:
            continue
        name = m.group("name").strip()
        url = m.group("url").strip()
        desc = (m.group("desc") or "").strip()
        if not url.startswith("http"):
            continue
        # MCP-aware mapping: any entry under a heading mentioning MCP /
        # "model context protocol" is itself an MCP server.
        cat_lower = current_cat.lower()
        is_mcp_section = ("mcp" in cat_lower) or ("model context protocol" in cat_lower)
        mcp_url = url if is_mcp_section else None
        out.append({
            "slug": _host_slug(url) + "-" + _slugify(name)[:32],
            "name": name, "url": url,
            "description": desc or None,
            "category": _slugify(current_cat),
            "mcp_url": mcp_url,
            "_mcp_url_guessed": bool(mcp_url),  # often its repository or home page
            "resource_count": 1,
            "resource_samples": [{"url": url, "kind": "mcp" if mcp_url else "homepage"}],
            "call_info": {"resource_samples": [{"url": url, "kind": "mcp" if mcp_url else "homepage"}]},
            "source": "awesome-x402", "source_id": f"{source_tag}:{url}",
            "tags": [current_cat], "region": "global",
        })
    return out


# CDP Bazaar (Coinbase) public x402 discovery feed. The v2 endpoint is fully
# public (no auth / no KYC); the old v1 path returns 401 and the bazaar.coinbase
# subdomain does not resolve. The feed is resource/path-level (~30k rows) while
# our directory is host-level, so we aggregate by host.
CDP_BAZAAR_V2 = "https://api.cdp.coinbase.com/platform/v2/x402/discovery/resources"

_SOLANA_MAINNET_CAIP2 = "solana:5eykt4usfv8p8njdtrepy1vzqkqzkvdp"
SOLANA_USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"

# Stablecoins need an explicit chain/contract registration before an atomic
# amount can be treated as USD. Tickers in untrusted metadata are display-only.
_BAZAAR_STABLECOINS = {
    ("eip155:8453", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"):
        ("USDC", 6),
    ("eip155:1", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"):
        ("USDC", 6),
    ("eip155:10", "0x0b2c639c533813f4aa9d7837caf62653d097ff85"):
        ("USDC", 6),
    ("eip155:137", "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"):
        ("USDC", 6),
    ("eip155:42161", "0xaf88d065e77c8cc2239327c5edb3a432268e5831"):
        ("USDC", 6),
    ("eip155:196", "0x779ded0c9e1022225f8e0630b35a9b54be713736"):
        ("USDT0", 6),  # X Layer
    ("eip155:4663", "0x5fc5360d0400a0fd4f2af552add042d716f1d168"):
        ("USDG", 6),  # Robinhood Chain (docs.paxos.com/guides/stablecoin/usdg/mainnet)
    # Circle's own USDC on the other chains listings are paid on (developers.circle.com/stablecoins/
    # usdc-contract-addresses); symbol and decimals read from each contract on 2026-12-30.
    ("eip155:43114", "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e"): ("USDC", 6),  # Avalanche
    ("eip155:5042", "0x3600000000000000000000000000000000000000"): ("USDC", 6),  # Arc
    ("eip155:143", "0x754704bc059f8c67012fed69bc8a327a5aafb603"): ("USDC", 6),  # Monad
    ("eip155:480", "0x79a02482a880bce3f13e09da970dc34db4cd24d1"): ("USDC", 6),  # World Chain
    ("eip155:42220", "0xceba9300f2b948710d2653dd7b07f33a8b32118c"): ("USDC", 6),  # Celo
    ("eip155:1329", "0xe15fc38f6d8c56af07bbcbe3baf5708a2bf42392"): ("USDC", 6),  # Sei
    ("eip155:130", "0x078d782b760474a361dda0af3839290b0ef57ad6"): ("USDC", 6),  # Unichain
    ("eip155:146", "0x29219dd400f2bf60e5a23d13be72b486d4038894"): ("USDC", 6),  # Sonic
    ("eip155:196", "0xb6ceceab302e2e4948951ee7843fc24e92933061"): ("USDC", 6),  # X Layer
    ("eip155:8453", "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca"): ("USDbC", 6),  # USDC bridged to Base
    # tether.to/en/supported-protocols
    ("eip155:42220", "0x48065fbbe25f71c9282ddf5e1cd6d6a887483d5e"): ("USDT", 6),  # Celo
    (_SOLANA_MAINNET_CAIP2, "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"): ("USDT", 6),
    (_SOLANA_MAINNET_CAIP2, SOLANA_USDC_MINT): ("USDC", 6),
}

_STABLECOIN_NETWORKS = {
    "base": "eip155:8453", "ethereum": "eip155:1", "eth": "eip155:1",
    "optimism": "eip155:10", "op": "eip155:10",
    "polygon": "eip155:137", "matic": "eip155:137",
    "arbitrum": "eip155:42161", "arbitrum-one": "eip155:42161",
    "solana": _SOLANA_MAINNET_CAIP2, "solana:mainnet": _SOLANA_MAINNET_CAIP2,
}


def _stablecoin_metadata(accept: dict) -> tuple[str, int] | None:
    asset = str(accept.get("asset") or "")
    network = str(accept.get("network") or accept.get("chain") or "").lower()
    if network.isdecimal():
        network = f"eip155:{int(network)}"
    network = _STABLECOIN_NETWORKS.get(network, network)
    if "/erc20:" in asset:  # a CAIP-19 id names the chain as well
        network, _sep, asset = asset.partition("/erc20:")
    # EVM addresses are case-insensitive. Solana mints use case-sensitive base58.
    if network.startswith("eip155:"):
        asset = asset.lower()
    return _BAZAAR_STABLECOINS.get((network, asset))


# More than this for one call is an amount written with the wrong number of decimals, not a price: two
# listings showed 1 and 50 billion dollars (2026-12-30). The dearest real one is a million.
CALL_USD_MAX = 1_000_000


def _bazaar_price_usd(accept: dict):
    """USD price from a registered stablecoin's atomic amount."""
    amt = accept.get("amount")
    if amt in (None, ""):
        amt = accept.get("maxAmountRequired")
    if amt in (None, ""):
        return None
    try:
        amt = float(amt)
    except (TypeError, ValueError):
        return None
    metadata = _stablecoin_metadata(accept)
    if metadata is None:
        return None
    _symbol, decimals = metadata
    usd = amt / (10 ** decimals)
    return usd if 0 < usd <= CALL_USD_MAX else None


_PRICE_NUM = re.compile(r"\d+(?:\.\d+)?")


def _declared_price_usd(*objs):
    """USD price a descriptor states outright, for entries whose atomic amount
    is absent or not USDC-denominated. Only USD-marked strings are taken, so a
    price in another currency is left unparsed rather than mislabelled.
    """
    for o in objs:
        if not isinstance(o, dict):
            continue
        for k in ("price_usd", "priceUsd", "price_usdc", "priceUsdc",
                  "price_min_usd", "priceMinUsd", "estimated_usd"):
            v = o.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
                return float(v)
        v = o.get("price")
        if isinstance(v, str):
            s = v.strip()
            if s.startswith("$") or "usd" in s.lower():
                m = _PRICE_NUM.search(s)
                if m:
                    try:
                        return float(m.group())
                    except ValueError:
                        pass
    return None


def _bazaar_host(url: str) -> str:
    if not url or "://" not in url:
        return ""
    h = (urlparse(url).hostname or "").lower()
    return h[4:] if h.startswith("www.") else h


CDP_BAZAAR_MAX_PAGES = 2000


def _bazaar_fetch_raw(page_sleep: float = 0.3, max_pages: int = 400,
                      since_iso: str | None = None, on_page=None) -> list:
    """Page through the public CDP Bazaar v2 discovery feed.

    The v2 feed has no reliable server-side time filter and its
    ``sortBy=lastUpdated&order=desc`` is NOT monotone across pages (verified
    2026-06-05: deeper offsets can hold newer items), so we cannot early-stop on
    a sorted boundary without skipping recent updates. Instead, when
    ``since_iso`` is given we page through everything in natural order but keep
    only items with ``lastUpdated >= since_iso``. The aggregate/dedup/upsert
    work downstream then only touches the recently-changed tail.

    ``on_page`` (if given) receives each page instead of it being kept, so a
    full pass over the feed does not hold every item in memory.
    """
    items: list = []
    with httpx.Client(timeout=TIMEOUT, headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        offset = 0
        total = 0
        for _ in range(max_pages):
            params = {"limit": 100, "offset": offset}
            last_err: Exception | None = None
            for attempt in range(3):
                try:
                    r = c.get(CDP_BAZAAR_V2, params=params)
                    if r.status_code == 429:
                        time.sleep(2.5)
                        r = c.get(CDP_BAZAAR_V2, params=params)
                    r.raise_for_status()
                    d = r.json()
                    break
                except Exception as e:
                    last_err = e
                    log.warning("cdp-bazaar: offset %d attempt %d failed: %r",
                                offset, attempt + 1, e)
                    time.sleep(2 ** attempt)
            else:
                raise PartialCrawl(
                    items,
                    "offset %d failed after 3 attempts: %r" % (offset, last_err))
            page = d.get("items") or []
            if not page:
                break
            if on_page is not None:
                on_page(page)
            elif since_iso:
                for it in page:
                    if (it.get("lastUpdated") or "") >= since_iso:
                        items.append(it)
            else:
                items.extend(page)
            total = (d.get("pagination") or {}).get("total", 0)
            offset += 100
            if offset >= total:
                break
            time.sleep(page_sleep)
        else:
            if total and offset < total:
                raise PartialCrawl(
                    items,
                    "hit max_pages=%d at offset %d of %d" % (max_pages, offset, total))
    return items


def feed_declarations(raw: list) -> dict[str, dict]:
    """{exact resource URL: declaration} for feed items carrying a valid
    x402 ``bazaar`` extension."""
    out: dict[str, dict] = {}
    for it in raw or []:
        if not isinstance(it, dict):
            continue
        res = it.get("resource")
        if not isinstance(res, str) or not res.startswith(("http://", "https://")):
            continue
        declared = _bazaar_mod.extract(it)
        if declared:
            out[_bazaar_mod.key(res)] = declared
    return out


def apply_feed_declarations(raw: list, batch: int = 200,
                            found: dict[str, dict] | None = None) -> dict[str, int]:
    """Attach CDP Bazaar declarations to every listing that owns the URL,
    whichever source listed it. Returns counters."""
    from . import db
    if found is None:
        found = feed_declarations(raw)
    stats = {"declared": len(found), "listings": 0, "updated": 0}
    if not found:
        return stats
    targets: list[tuple[int, dict]] = []
    with db.connect(read_only=True) as conn:
        for row in conn.execute(
                "SELECT id, url, resource_samples, call_info FROM services "
                "WHERE url IS NOT NULL AND url != ''"):
            owned = _bazaar_mod.listing_keys(dict(row))
            hit = {k: found[k] for k in owned if k in found}
            if hit:
                targets.append((int(row["id"]), hit))
    stats["listings"] = len(targets)
    for start in range(0, len(targets), batch):
        chunk = targets[start:start + batch]

        def op(chunk=chunk):
            changed = 0
            with db.writer() as conn:
                for service_id, hit in chunk:
                    if db.merge_service_declarations(conn, service_id, hit, "cdp-bazaar"):
                        changed += 1
            return changed
        stats["updated"] += db.with_retry(op)
    log.info("cdp-bazaar: declarations %(declared)d, listings matched %(listings)d, "
             "updated %(updated)d", stats)
    return stats


def fetch_cdp_bazaar() -> list:
    """CDP Bazaar x402 discovery -> host-level service entries.

    Aggregates the resource/path-level feed by host. To keep one entry per
    service, a host already listed by a *different* source is skipped here
    (cross-source dedup); hosts new to the directory -- or previously added by
    this same source -- are emitted and upserted normally.

    Incremental: a ``cdp_bazaar:updated_since`` watermark in the meta table
    bounds each run to resources changed since the last crawl (minus a safety
    overlap), so the routine 6h timer pulls only the recent tail. A cold start
    (no watermark) does a full crawl.
    """
    from . import db

    _OVERLAP_S = 12 * 3600  # re-scan a 12h overlap to absorb in-page jitter
    since_iso = None
    try:
        with db.connect(read_only=True) as conn:
            wm = db.get_meta(conn, "cdp_bazaar:updated_since")
        if wm:
            t = time.strptime(wm[:19], "%Y-%m-%dT%H:%M:%S")
            since_iso = time.strftime(
                "%Y-%m-%dT%H:%M:%S.000Z",
                time.gmtime(time.mktime(t) - time.timezone - _OVERLAP_S),
            )
    except Exception as e:
        log.warning("cdp-bazaar: watermark read failed, full crawl: %r", e)
        since_iso = None

    truncated = ""
    try:
        # The feed passed 400 pages (40k items) on 2026-11-25 and kept growing
        # (~890 pages on 11-27); at the cap every run is partial, the watermark
        # never moves and items past the cap are never seen. 2000 pages only
        # guards against a runaway; the loop still stops at pagination.total.
        raw = _bazaar_fetch_raw(since_iso=since_iso, max_pages=CDP_BAZAAR_MAX_PAGES)
    except PartialCrawl as e:
        # The watermark is written below, before anything is upserted; moving it
        # on a short read would skip the offsets we never got to.
        raw, truncated = e.items, e.reason
        log.warning("cdp-bazaar: incomplete feed (%s); keeping %d items, "
                    "watermark held", e.reason, len(raw))
    if not raw:
        return []

    # Advance watermark to the newest lastUpdated seen this run.
    max_seen = ""
    for it in raw:
        lu = (it.get("lastUpdated") or "") if isinstance(it, dict) else ""
        if lu > max_seen:
            max_seen = lu
    if max_seen and not truncated:
        try:
            with db.writer() as conn:
                db.set_meta(conn, "cdp_bazaar:updated_since", max_seen)
        except Exception as e:
            log.warning("cdp-bazaar: watermark write failed: %r", e)

    try:
        apply_feed_declarations(raw)
    except Exception as e:  # noqa: BLE001 - enrichment must not block the crawl
        log.warning("cdp-bazaar: declaration enrichment failed: %r", e)

    by_host: dict = {}
    for it in raw:
        if not isinstance(it, dict):
            continue
        host = _bazaar_host(it.get("resource") or "")
        if host:
            by_host.setdefault(host, []).append(it)

    other_hosts: set = set()
    try:
        from . import db
        with db.connect(read_only=True) as conn:
            for r in conn.execute(
                "SELECT url, source FROM services WHERE url IS NOT NULL AND url != ''"
            ):
                if r["source"] == "cdp-bazaar":
                    continue
                h = _bazaar_host(r["url"] or "")
                if h:
                    other_hosts.add(h)
    except Exception as e:
        log.warning("cdp-bazaar: dedup preload failed, may list dups: %r", e)

    out = []
    for host, resources in sorted(by_host.items()):
        if host in other_hosts:
            continue
        origin = "https://" + host
        chains: set = set()
        prices: list = []
        samples: list = []
        descriptions: list = []
        payto = None
        mcp_url = None
        text_entries = []
        for it in resources:
            res = it.get("resource") or ""
            text_entries.append({"url": res, "description": it.get("description")})
            if it.get("description"):
                descriptions.append(it["description"])
            for a in (it.get("accepts") or []):
                if a.get("network"):
                    chains.update(_normalize_chains(a.get("network")))
                p = _bazaar_price_usd(a)
                if p is not None:
                    prices.append(p)
                if payto is None and a.get("payTo"):
                    payto = a.get("payTo")
            if len(samples) < 12:
                sample = {"url": res, "kind": it.get("type") or "x402-resource"}
                declared = _bazaar_mod.extract(it)
                if declared and declared.get("type") == "http":
                    sample["method"] = declared["method"]
                samples.append(sample)
            low = res.lower()
            if mcp_url is None and re.search(r"(^|[./_-])mcp([./_-]|$)|/sse|/streamable", low):
                mcp_url = res
        description = descriptions[0] if descriptions else None
        if description and len(description) > 400:
            description = description[:397] + "..."
        out.append({
            "slug": _host_slug(origin) + "-bazaar",
            "name": host,
            "url": origin,
            "description": description,
            "category": "general",
            "chains": sorted(chains),
            "price_min": min(prices) if prices else None,
            "price_max": max(prices) if prices else None,
            # The feed names no MCP address: 42 of the 46 paid routes taken for
            # one because of "mcp" in the host or path were none (2026-12-28).
            "mcp_url": mcp_url,
            "_mcp_url_guessed": True,
            "well_known_url": origin + "/.well-known/x402",
            "resource_count": len(resources),
            "resource_samples": samples,
            "resources_text": _db_resources_text(text_entries),
            "payment": {
                "price_min_usd": min(prices) if prices else None,
                "price_max_usd": max(prices) if prices else None,
                "chains": sorted(chains),
                "pay_to": payto,
            },
            "call_info": {"resource_count": len(resources), "resource_samples": samples},
            "source": "cdp-bazaar",
            "source_id": host,
            "tags": [],
            "region": "global",
        })
    log.info("cdp-bazaar: %d resources -> %d hosts, %d new after cross-source dedup",
             len(raw), len(by_host), len(out))
    return out


# x402scan exposes its data via a public tRPC API.
# `public.origins.list.withResources` returns every origin (one row per
# x402-enabled site) with its resources, accepts, response metadata and tags.
# Same feed x402scan.com itself consumes; free + unauthenticated.
# tRPC GET convention: ?input={"json":<payload>} URL-encoded.
X402SCAN_TRPC_URL = (
    "https://www.x402scan.com/api/trpc/public.origins.list.withResources"
)
# withResources takes no pagination and answers with every origin's resources
# at once; that query started timing out on their side in late July. It does
# accept an originIds filter, and the plain origin list is still fast, so page
# it ourselves. 100 ids per call measured fastest overall: 63 calls, ~67s.
X402SCAN_ORIGINS_URL = (
    "https://www.x402scan.com/api/trpc/public.origins.list.origins"
)
X402SCAN_ID_BATCH = 100


def _resource_accepts(res: dict[str, Any]) -> list[dict[str, Any]]:
    accepts: list[dict[str, Any]] = []
    direct = res.get("accepts") or []
    if isinstance(direct, list):
        accepts.extend([a for a in direct if isinstance(a, dict)])
    resolved = (res.get("response") or {}).get("response") or {}
    resolved_accepts = resolved.get("accepts") or []
    if isinstance(resolved_accepts, list):
        accepts.extend([a for a in resolved_accepts if isinstance(a, dict)])
    return accepts


def _accept_summary(accept: dict[str, Any], resource_url: str | None = None) -> dict[str, Any]:
    extra = accept.get("extra") if isinstance(accept.get("extra"), dict) else {}
    return {
        "scheme": accept.get("scheme"),
        "network": str(accept.get("network")).lower() if accept.get("network") else None,
        "asset": accept.get("asset"),
        "pay_to": accept.get("payTo"),
        "max_amount_required": accept.get("maxAmountRequired"),
        "estimated_usd": _bazaar_price_usd(accept),
        "resource": accept.get("resource") or resource_url,
        "description": accept.get("description"),
        "mime_type": accept.get("mimeType"),
        "mcp_server": extra.get("mcpServer"),
    }


def _quality_summary(md: dict[str, Any] | None) -> dict[str, Any]:
    if not md:
        return {}
    confidence = md.get("confidence") or {}
    payment = md.get("paymentAnalytics") or {}
    reliability = md.get("reliability") or {}
    performance = md.get("performance") or {}
    return {
        "confidence": confidence.get("overallScore"),
        "payment_analytics": {
            "transactions_month": payment.get("transactionsMonth"),
            "volume_month_usd": payment.get("volumeMonthUsd"),
        },
        "reliability": {
            "success_rate": reliability.get("successRate"),
            "uptime": reliability.get("uptime"),
        },
        "performance": {
            "p50_ms": performance.get("p50"),
            "p95_ms": performance.get("p95"),
        },
    }


def _first_listable(urls: list) -> str:
    """The first of `urls` the directory's address rule accepts; `urls[0]` when it accepts none.

    Directories and seller descriptors also carry route templates
    (/score/%7Baddress%7D, /patch/:id). A listing's address has to be callable
    as written, so a template is used only when the site offers nothing else;
    the address rule then refuses that row.
    """
    from .db import MetadataValidationError
    from .ingestion import validate_endpoint
    for url in urls:
        try:
            validate_endpoint(url)
        except MetadataValidationError:
            continue
        return url
    return urls[0]


def fetch_x402scan() -> list:
    """Fetch the full x402scan origin list via its public tRPC endpoint.

    One service row per origin; resource accepts aggregated into the row.
    """
    def _query(client, url, payload):
        r = client.get(url, params={"input": json.dumps(
            {"json": payload}, separators=(",", ":"))})
        r.raise_for_status()
        body = r.json()
        if not isinstance(body, dict):
            raise RuntimeError("x402scan returned an unexpected payload shape")
        return body.get("result", {}).get("data", {}).get("json")

    dropped = 0

    def _origins():
        # Stream batch by batch: holding the whole raw feed (every resource and
        # its 402 response) drove the 3.4 GB production host deep into swap.
        nonlocal dropped
        headers = {"User-Agent": UA, "Accept": "application/json"}
        try:
            with httpx.Client(timeout=TIMEOUT, headers=headers) as c:
                listed = _query(c, X402SCAN_ORIGINS_URL, {})
                if not isinstance(listed, list):
                    raise RuntimeError(
                        "x402scan returned an unexpected payload shape")
                ids = [o.get("id") for o in listed
                       if isinstance(o, dict) and o.get("id")]
                for start in range(0, len(ids), X402SCAN_ID_BATCH):
                    chunk = ids[start:start + X402SCAN_ID_BATCH]
                    batch = None
                    for attempt in range(3):
                        try:
                            batch = _query(c, X402SCAN_TRPC_URL,
                                           {"originIds": chunk})
                            break
                        except Exception as e:
                            if attempt == 2:
                                dropped += len(chunk)
                                log.warning("x402scan batch at %d dropped: %r",
                                            start, e)
                            else:
                                time.sleep(2 ** attempt)
                    if isinstance(batch, list):
                        yield from batch
        except Exception as e:
            raise RuntimeError(f"x402scan tRPC fetch failed: {e!r}") from e

    rows = []
    for origin in _origins():
        if not isinstance(origin, dict):
            continue
        origin_url = origin.get("origin")
        if not origin_url:
            continue
        resources = origin.get("resources") or []
        if not resources:
            continue

        chains: set = set()
        prices: list = []
        tag_set: set = set()
        descriptions: list = []
        confidences: list = []
        tx_30d_total = 0
        resource_samples: list[dict[str, Any]] = []
        accept_samples: list[dict[str, Any]] = []
        quality_samples: list[dict[str, Any]] = []
        mcp_server_urls: set = set()
        mcp_resource_urls: set = set()
        paid_resource_urls: set = set()
        updated_at: int | None = None
        for res in resources:
            if not isinstance(res, dict):
                continue
            res_url = res.get("resource") or ""
            accepts = _resource_accepts(res)
            accepts = [accept for accept in accepts if _valid_payment(
                _extract_payment({"accepts": [accept]})
            )]
            if not accepts:
                continue
            seen_at = _iso_epoch(res.get("lastUpdated"))
            if seen_at is not None and (updated_at is None or seen_at > updated_at):
                updated_at = seen_at
            if res_url.startswith(("http://", "https://")):
                paid_resource_urls.add(res_url)
            # Heuristic: any resource path ending with /mcp /sse /streamable
            # is almost certainly an MCP transport endpoint. Trim back to
            # that segment so we keep the server root, not a tool-specific
            # sub-path like /mcp/clean-context/__tool__/foo.
            mm = re.search(r"^(.+?/(mcp|sse|streamable))(/|$)", res_url.lower())
            if mm:
                mcp_resource_urls.add(res_url[: mm.end(1)])
            accept_summaries: list[dict[str, Any]] = []
            local_description = None
            for accept in accepts:
                if not isinstance(accept, dict):
                    continue
                if accept.get("network"):
                    chains.add(str(accept["network"]).lower())
                # Only a known dollar token has a price: until 2026-12-30 the amount of any token
                # was divided by a million, so SOL, euros and testnet coins read as dollars.
                price = _bazaar_price_usd(accept)
                if price is not None:
                    prices.append(price)
                if accept.get("description"):
                    local_description = str(accept["description"]).strip()
                    descriptions.append(local_description)
                summary = _accept_summary(accept, res_url)
                if len(accept_summaries) < 3:
                    accept_summaries.append(summary)
                if len(accept_samples) < 20:
                    accept_samples.append(summary)
            # Higher-fidelity MCP signal: x402scan's resolved response object
            # at response.response.accepts[].extra.mcpServer (explicitly
            # declared by the service in its .well-known).
            rresp = (res.get("response") or {}).get("response") or {}
            for a in rresp.get("accepts") or []:
                if not isinstance(a, dict):
                    continue
                extra = a.get("extra")
                if isinstance(extra, dict) and extra.get("mcpServer"):
                    mcp_server_urls.add(str(extra["mcpServer"]))
            md = res.get("metadata") if isinstance(res.get("metadata"), dict) else None
            if md:
                conf = (md.get("confidence") or {}).get("overallScore")
                if isinstance(conf, (int, float)):
                    confidences.append(float(conf))
                pa = md.get("paymentAnalytics") or {}
                tx30 = pa.get("transactionsMonth")
                if isinstance(tx30, int):
                    tx_30d_total += tx30
                if len(quality_samples) < 10:
                    quality_samples.append(_quality_summary(md))
            for tag_link in res.get("tags") or []:
                tag = (tag_link or {}).get("tag") if isinstance(tag_link, dict) else None
                if isinstance(tag, dict) and tag.get("name"):
                    tag_set.add(str(tag["name"]))
            if len(resource_samples) < 20:
                tags = []
                for tag_link in res.get("tags") or []:
                    tag = (tag_link or {}).get("tag") if isinstance(tag_link, dict) else None
                    if isinstance(tag, dict) and tag.get("name"):
                        tags.append(str(tag["name"]))
                resource_samples.append({
                    "url": res_url,
                    "kind": res.get("type") or "x402-resource",
                    "x402_version": res.get("x402Version"),
                    "description": local_description,
                    "tags": tags[:8],
                    "accepts": accept_summaries,
                    "quality": _quality_summary(md),
                })

        if not paid_resource_urls:
            continue

        name = origin.get("title") or urlparse(origin_url).hostname or origin_url
        description = origin.get("description") or (descriptions[0] if descriptions else None)
        if description and len(description) > 400:
            description = description[:397] + "..."
        category = _slugify(sorted(tag_set)[0]) if tag_set else "general"

        # mcp_url priority:
        #   1. explicit mcpServer from response.response.accepts.extra
        #   2. a resource whose path ends in /mcp /sse /streamable
        #   3. origin hostname contains 'mcp'
        # 2 and 3 are guesses (db.upsert_service checks them): of the links they
        # gave, 50 of 82 and 5 of 87 were MCP servers (2026-12-28).
        mcp_url = None
        if mcp_server_urls:
            mcp_url = sorted(mcp_server_urls)[0]
        elif mcp_resource_urls:
            mcp_url = sorted(mcp_resource_urls)[0]
        elif re.search(r"(^|[./_-])mcp[./_-]|//mcp\.", origin_url.lower()):
            mcp_url = origin_url

        primary_url = _first_listable(sorted(paid_resource_urls))
        rows.append({
            "slug": _host_slug(origin_url) + "-scan",
            "name": name, "url": primary_url,
            "description": description,
            "category": category,
            "chains": sorted(chains),
            "price_min": min(prices) if prices else None,
            "price_max": max(prices) if prices else None,
            "mcp_url": mcp_url,
            "_mcp_url_guessed": bool(mcp_url and not mcp_server_urls),
            "well_known_url": origin_url.rstrip("/") + "/.well-known/x402",
            "confidence": max(confidences) if confidences else None,
            "tx_30d": tx_30d_total if tx_30d_total > 0 else None,
            "resource_count": len(paid_resource_urls),
            "resource_samples": resource_samples,
            "payment": {
                "price_min_usd": min(prices) if prices else None,
                "price_max_usd": max(prices) if prices else None,
                "chains": sorted(chains),
                "accepts": accept_samples,
            },
            "call_info": {
                "resource_count": len(paid_resource_urls),
                "resource_samples": resource_samples,
                "mcp_resource_urls": sorted(mcp_resource_urls),
                "mcp_server_urls": sorted(mcp_server_urls),
            },
            "quality": {
                "confidence_samples": confidences[:10],
                "metadata_samples": quality_samples,
            },
            "source": "x402scan", "source_id": str(origin.get("id") or origin_url),
            "tags": sorted(tag_set), "region": "global",
            # When x402scan last read these resources; upsert_service keeps a
            # newer live quote of ours instead (not a column).
            "source_updated_at": updated_at,
        })
    if dropped:
        # Ingest what came back, but a short answer must not read as a full one.
        raise PartialCrawl(
            rows, "%d origin(s) dropped after retries" % dropped)
    return rows


def _iso_epoch(value: Any) -> int | None:
    """Epoch seconds of an ISO-8601 timestamp (Z or offset); None if unreadable."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def _same_origin(left: str, right: str) -> bool:
    """Whether two HTTP URLs have the same scheme, host and effective port."""
    try:
        a, b = urlparse(str(left)), urlparse(str(right))
        if a.scheme not in ("http", "https") or b.scheme not in ("http", "https"):
            return False
        a_host = public_http.normalize_hostname(a.hostname or "")
        b_host = public_http.normalize_hostname(b.hostname or "")
        a_port = a.port or (443 if a.scheme == "https" else 80)
        b_port = b.port or (443 if b.scheme == "https" else 80)
        return (a.scheme.lower(), a_host, a_port) == (
            b.scheme.lower(), b_host, b_port,
        )
    except (ValueError, public_http.UnsafeURL):
        return False


def _bounded_stream_request(client, method: str, url: str, json_body=None,
                            max_body: int | None = None):
    """Read one response without letting an endless drip hold a worker."""
    max_body = int(max_body or _MAX_BODY)
    kwargs = {"json": json_body} if method == "POST" else {}
    started = time.monotonic()
    with client.stream(method, url, **kwargs) as source:
        chunks: list[bytes] = []
        size = 0
        for chunk in source.iter_bytes():
            if time.monotonic() - started > _MAX_RESPONSE_SECONDS:
                log.warning("response_total_timeout url=%s", str(url)[:200])
                raise RuntimeError("response exceeded total time limit")
            size += len(chunk)
            if size > max_body:
                log.warning("response_too_large bytes>%d url=%s",
                            max_body, str(url)[:200])
                raise RuntimeError("response body exceeds limit")
            chunks.append(chunk)
        # iter_bytes() has already undone Content-Encoding, and the cap above
        # is on the decoded size. Carrying the original gzip/br header into the
        # rebuilt Response made httpx decode the plain bytes a second time, so
        # every compressed descriptor failed with DecodingError and was read as
        # "no descriptor" (resource counts froze from 2026-10-27).
        headers = httpx.Headers(source.headers)
        for name in ("content-encoding", "content-length", "transfer-encoding"):
            headers.pop(name, None)
        return httpx.Response(
            source.status_code,
            headers=headers,
            content=b"".join(chunks),
            request=source.request,
            extensions=dict(source.extensions),
        )


def _request_same_origin(client, method: str, url: str, origin: str,
                         json_body=None, max_redirects: int = 3,
                         max_body: int | None = None):
    """Request an untrusted URL while allowing only same-origin redirects."""
    current = str(url)
    current_method = method.upper()
    body = json_body
    for _ in range(max_redirects + 1):
        if not _same_origin(current, origin):
            raise public_http.UnsafeURL("request URL is not same-origin")
        if callable(getattr(client, "stream", None)):
            response = _bounded_stream_request(
                client, current_method, current, body, max_body=max_body)
        elif current_method == "POST":
            response = client.post(current, json=body)
        elif current_method == "HEAD":
            response = client.head(current)
        else:
            response = client.get(current)
        final_url = str(getattr(response, "url", None) or current)
        if not _same_origin(final_url, origin):
            raise public_http.UnsafeURL("response URL is not same-origin")
        if response.status_code not in (301, 302, 303, 307, 308):
            return response
        location = str(getattr(response, "headers", {}).get("location") or "")
        if not location:
            return response
        current = urljoin(final_url, location)
        if not _same_origin(current, origin):
            raise public_http.UnsafeURL("redirect target is not same-origin")
        if response.status_code in (301, 302, 303) and current_method == "POST":
            current_method, body = "GET", None
    raise public_http.UnsafeURL("too many descriptor redirects")


# A 402 is also what a hosting platform answers once it has switched a deployment off because its operator's
# account is unpaid or over its plan: nobody can call it, paying or not. Read as a payment challenge, such
# listings stayed online (2026-12-28: 457 of the 473 MCP servers that answered 402, 277 of them on one host
# disabled the day before, and about 350 x402 APIs). Only a platform's own words count; any other 402 is read
# as before.
_HOSTING_SUSPENDED = (
    "functions_free_tier_allowance_exhausted",   # Neon: the account has used its free plan allowance
    '"alpic/reason"',                             # Alpic: request limit of the billing period
    "service for this project is restricted",    # Supabase: quota exceeded
    "integration_credits_limit_reached",         # Base44
    "ask the platform admin to grant more",      # Cloudish: the deployment's key is out of credits
    "router_limit_exceeded",                     # "This project has reached its resource limit."
    "apiblaze.com/problems/trial-exhausted",     # APIBlaze: the proxy was never claimed
)


def hosting_suspended(response) -> bool:
    """The answer is a hosting platform's notice that the deployment is switched off, not a request to pay."""
    if response.status_code != 402:
        return False
    headers = getattr(response, "headers", None) or {}
    if str(headers.get("x-vercel-error") or "").upper() == "DEPLOYMENT_DISABLED":
        return True
    try:
        text = bytes(getattr(response, "content", b"") or b"")[:4096].decode("utf-8", "replace").lower()
    except Exception:  # noqa: BLE001 - a body that was not read says nothing
        return False
    return any(mark in text for mark in _HOSTING_SUSPENDED)


def _health_ok(r, dt: int) -> dict[str, Any]:
    if hosting_suspended(r):
        return {"status": "down", "latency_ms": dt, "http_status": r.status_code, "x402": False}
    out = {"status": "ok", "latency_ms": dt, "http_status": r.status_code,
           "x402": r.status_code == 402}
    if r.status_code == 402:
        out.update(challenge_facts(r))
    return out


def _input_error(r) -> bool:
    """A JSON 400/422: an API that checks its input before it quotes (a web page refusing a form POST is not)."""
    return r.status_code in (400, 422) and isinstance(_parse_json_body(r.content), dict)


def _post_health(r, url: str, dt: int) -> dict[str, Any]:
    """Verdict on the reply to an unpaid POST to a paid resource."""
    sc = r.status_code
    if hosting_suspended(r):
        return {"status": "down", "latency_ms": dt, "http_status": sc, "x402": False}
    if sc == 402 and not _valid_payment(_challenge_payment(r, url)):
        return {"status": "degraded", "latency_ms": dt, "http_status": sc, "x402": False}
    if sc < 400 or sc == 402:
        return _health_ok(r, dt)
    # 400/422: it checks its input before quoting; the rest: gated, rate
    # limited or another method. Answered, but not proven callable.
    if sc in (400, 401, 403, 404, 405, 422, 429, 501):
        return {"status": "degraded", "latency_ms": dt, "http_status": sc, "x402": False}
    return {"status": "down", "latency_ms": dt, "http_status": sc, "x402": False}


# HEAD was sent and no answer came back (not: the host could not be reached).
_NO_ANSWER_TO_HEAD = (httpx.ReadTimeout, httpx.ReadError, httpx.RemoteProtocolError)


def _quote_by_get(c, url):
    """(the 402 response, when it was asked) if an unpaid GET is answered with a quote, else None."""
    started = time.monotonic()
    try:
        r = c.get(url)
    except Exception:  # noqa: BLE001 - no answer to GET changes nothing
        return None
    return (r, started) if r.status_code == 402 else None


def _openapi_example(client, url: str, origin: str) -> dict | None:
    """The request example /openapi.json publishes for this POST route, where it declares the route as paid."""
    status, doc = fetch_well_known(client, origin + "/openapi.json", expected_origin=origin)
    if status != 200 or not isinstance(doc, dict):
        return None

    def node_at(node) -> dict:
        for _ in range(5):
            if not (isinstance(node, dict) and str(node.get("$ref") or "").startswith("#/")):
                break
            target = doc
            for part in str(node["$ref"])[2:].split("/"):
                target = target.get(part) if isinstance(target, dict) else None
            node = target
        return node if isinstance(node, dict) else {}

    op = node_at(node_at(node_at(doc.get("paths")).get(urlparse(url).path or "/")).get("post"))
    # Only a route declared as paid is sent an example: on a free one the request would be carried out.
    if not (op.get("x-payment-info") or "402" in node_at(op.get("responses"))):
        return None
    media = node_at(node_at(node_at(op.get("requestBody")).get("content")).get("application/json"))
    examples = media.get("examples")
    named = [node_at(e).get("value") for e in examples.values()] if isinstance(examples, dict) else []
    for body in [media.get("example"), *named, node_at(media.get("schema")).get("example")]:
        if isinstance(body, dict) and body and len(json.dumps(body)) <= 16 * 1024:
            return body
    return None


def _bazaar_example(entry: dict) -> dict | None:
    """The request body a descriptor entry shows in its x402 `bazaar` extension, for an entry that states
    payment terms: on a route not declared as paid the request would be carried out."""
    if not entry.get("accepts"):
        return None
    body = _bazaar_mod.probe_body(_bazaar_mod.extract(entry))
    return body if isinstance(body, dict) and body else None


def _quote_after_input_error(client, url: str, origin: str, example: dict | None = None) -> dict | None:
    """A POST route that checks its input before it quotes answered a bare POST with an input error. Ask it the
    other ways its seller publishes: an unpaid GET, then the request example of its descriptor entry (`example`)
    or else of /openapi.json. Only a usable 402 counts; None leaves the first answer standing (Nexus Data Tools,
    2026-12-24)."""
    started = time.monotonic()
    try:
        r = _request_same_origin(client, "GET", url, origin)
        if not (r.status_code == 402 and _valid_payment(_challenge_payment(r, url))):
            body = example or _openapi_example(client, url, origin)
            if body is None:
                return None
            started = time.monotonic()
            r = _request_same_origin(client, "POST", url, origin, json_body=body)
            if not (r.status_code == 402 and _valid_payment(_challenge_payment(r, url))):
                return None
    except Exception:  # noqa: BLE001 - no answer changes nothing
        return None
    return _health_ok(r, int((time.monotonic() - started) * 1000))


def probe_health(url, well_known=None, inspect_payment=True,
                 method_hint: str | None = None,
                 post_body: dict | list | None = None):
    """Probe an endpoint and return a structured callability signal.

    Returns a dict:
      status      -> "ok" | "degraded" | "down"
      latency_ms  -> int | None   (round-trip of the deciding request)
      http_status -> int | None   (status code that decided the verdict)
      x402        -> bool         (endpoint answered with a proper HTTP 402)
      x402_version, description -> what that 402 challenge states, when it does
    """
    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    well_known = well_known if _same_origin(well_known or "", origin) else None
    targets = [well_known] if well_known else []
    targets.append(url)
    last = {"status": "down", "latency_ms": None, "http_status": None, "x402": False}
    refused_get = False

    def ask_by_post(c):
        # A paid resource that takes only POST answers GET with 404 or 405:
        # ask it once, unpaid, without input.
        t1 = time.monotonic()
        try:
            rp = _request_same_origin(c, "POST", url, origin, json_body={})
        except Exception:
            return None
        if rp.status_code < 400 or rp.status_code == 402 or _input_error(rp):
            dt = int((time.monotonic() - t1) * 1000)
            if _input_error(rp):
                return _quote_after_input_error(c, url, origin) or _post_health(rp, url, dt)
            return _post_health(rp, url, dt)
        return None

    try:
        with public_http.client(
            timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
            hint = str(method_hint or "").upper()
            if hint == "GET":
                t0 = time.monotonic()
                try:
                    r = _request_same_origin(c, "GET", url, origin)
                except Exception:
                    return {"status": "down", "latency_ms": None,
                            "http_status": None, "x402": False}
                dt = int((time.monotonic() - t0) * 1000)
                sc = r.status_code
                if sc < 400 or sc == 402:
                    return _health_ok(r, dt)
                if sc in (401, 403, 429):
                    return {"status": "degraded", "latency_ms": dt,
                            "http_status": sc, "x402": False}
                return {"status": "down", "latency_ms": dt,
                        "http_status": sc, "x402": False}
            if hint == "POST":
                t0 = time.monotonic()
                try:
                    # The seller's own example body (x402 bazaar extension),
                    # else an empty one: unpaid, it only reaches the 402.
                    r = _request_same_origin(c, "POST", url, origin,
                                             json_body={} if post_body is None else post_body)
                except Exception:
                    return {"status": "down", "latency_ms": None,
                            "http_status": None, "x402": False}
                dt = int((time.monotonic() - t0) * 1000)
                if post_body is None and _input_error(r):
                    return _quote_after_input_error(c, url, origin) or _post_health(r, url, dt)
                return _post_health(r, url, dt)
            for t in targets:
                if not t:
                    continue
                try:
                    t0 = time.monotonic()
                    method = "HEAD"
                    quote = None
                    try:
                        r = c.head(t)
                    except _NO_ANSWER_TO_HEAD:
                        # The request went out and nothing came back. Some paid
                        # resources leave HEAD hanging and quote on GET; without
                        # that quote this is the failure it was.
                        quote = _quote_by_get(c, t) if t == url else None
                        if quote is None:
                            raise
                    else:
                        # Plenty of hosts answer HEAD with 404 on a path that GETs
                        # fine, so a bare 404 here is not evidence of anything.
                        if r.status_code in (404, 405, 501):
                            method = "GET"
                            r = c.get(t)
                        elif r.status_code == 400 or (
                                t == url and r.status_code > 400
                                and r.status_code not in (402, 429)):
                            # Some paid resources call HEAD itself a bad request,
                            # or answer it with 401, 403 or a 5xx, and quote on GET
                            # (2026-12-15: 51 listings were degraded or down for
                            # that alone). Any other GET answer leaves HEAD's
                            # standing: it says no more than HEAD did. A 429 is
                            # not asked again.
                            quote = _quote_by_get(c, t)
                    if quote is not None:
                        method = "GET"
                        r, t0 = quote
                    dt = int((time.monotonic() - t0) * 1000)
                    sc = r.status_code
                    if t == url and sc in (404, 405, 501):
                        refused_get = True
                    # A healthy descriptor is useful fallback evidence, but it
                    # must not short-circuit probing the callable resource.
                    # POST-only x402 services commonly expose GET 200 on their
                    # well-known document while the canonical endpoint's
                    # expected health signal is POST 402.
                    if well_known and t == well_known and sc < 400:
                        last = {"status": "ok", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                        continue
                    if sc < 400 or sc == 402:
                        # HEAD proves reachability, not the behavior of a paid
                        # GET resource. Defer a successful endpoint HEAD until
                        # its descriptor can tell us whether GET is canonical.
                        if (inspect_payment and t == url and method == "HEAD"
                            and sc < 400):
                            last = {"status": "ok", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                            continue
                        return _health_ok(r, dt)
                    if sc in (401, 403, 429):
                        last = {"status": "degraded", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    elif t == url and sc >= 500:
                        last = {"status": "down", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    elif t == url and sc in (400, 405, 422):
                        # The endpoint answered: 405 means it wants another
                        # method (POST-only x402 resources), 400/422 that it
                        # wants input before it quotes. Reachable but not
                        # proven callable -- the same verdict a known POST
                        # endpoint without a probe body gets -- not "down".
                        last = {"status": "degraded", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    elif t == url and sc >= 400:
                        last = {"status": "down", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                except Exception:
                    if t == url:
                        last = {"status": "down", "latency_ms": None,
                                "http_status": None, "x402": False}
                    continue

            if not inspect_payment:
                return (ask_by_post(c) if refused_get else None) or last

            # POST-only x402 resources often reject or drop HEAD/GET. The same
            # origin's descriptor says which method this exact resource takes;
            # a POST carries its probe body, else an empty one.
            wk_targets = ([well_known] if well_known else []) + [
                origin + "/.well-known/x402",
                origin + "/.well-known/x402.json",
            ]
            seen_wk = set()
            normalized_url = url.rstrip("/")
            for wk in wk_targets:
                if not wk or wk in seen_wk:
                    continue
                seen_wk.add(wk)
                try:
                    _st, obj = fetch_well_known(c, wk, expected_origin=origin)
                    if _st != 200 or obj is None:
                        continue
                    base = (str(obj.get("baseUrl") or "").strip()
                            if isinstance(obj, dict) else "") or origin
                    advertised = None
                    for entry in _advertised_entries(obj):
                        if isinstance(entry, str):
                            parts = entry.strip().split(None, 1)
                            if len(parts) != 2:
                                continue
                            method, resource = parts[0].upper(), parts[1]
                            if method not in ("GET", "POST"):
                                continue
                            if resource.startswith("/"):
                                resource = base.rstrip("/") + resource
                            entry = {"resource": resource, "method": method}
                        if not isinstance(entry, dict):
                            continue
                        resource = _entry_url(entry, base).rstrip("/")
                        method = str(entry.get("method") or "").upper()
                        if resource == normalized_url and method in ("GET", "POST"):
                            advertised = entry
                            break
                    if advertised is None:
                        continue
                    t0 = time.monotonic()
                    method = str(advertised.get("method") or "").upper()
                    if method == "GET":
                        r = _request_same_origin(c, "GET", url, origin)
                    elif method == "POST":
                        body = advertised.get("probe_body")
                        r = _request_same_origin(
                            c, "POST", url, origin,
                            json_body=body if isinstance(body, dict) else {},
                        )
                    else:
                        continue
                    dt = int((time.monotonic() - t0) * 1000)
                    sc = r.status_code
                    if method == "POST" and not isinstance(advertised.get("probe_body"), dict):
                        if _input_error(r):
                            return (_quote_after_input_error(c, url, origin, _bazaar_example(advertised))
                                    or _post_health(r, url, dt))
                        return _post_health(r, url, dt)
                    if sc == 402:
                        return _health_ok(r, dt)
                    if sc < 400:
                        return {"status": "ok", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    if sc in (401, 403, 429):
                        return {"status": "degraded", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    if sc >= 500:
                        return {"status": "down", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                    if sc >= 400:
                        return {"status": "down", "latency_ms": dt,
                                "http_status": sc, "x402": False}
                except Exception:
                    return {"status": "down", "latency_ms": None,
                            "http_status": None, "x402": False}
            if refused_get:
                return ask_by_post(c) or last
        return last
    except Exception:
        return {"status": "down", "latency_ms": None, "http_status": None, "x402": False}


# ---------------------------------------------------------------------------
# Signal C: real on-chain demand. For each USDC payTo address we count incoming
# USDC transfers + unique payers over a 30d window. Base, Optimism and Gnosis
# are swept in bulk from transfer logs (BULK_LOG_CHAINS); Ethereum, Polygon and
# Arbitrum are queried per address through Etherscan API V2 (its free tier does
# not cover Base/Optimism/Gnosis). This is the hardest signal to fake: spoofing
# it requires actually paying the service on-chain.
# ---------------------------------------------------------------------------

ETHERSCAN_V2_URL = "https://api.etherscan.io/v2/api"
# chain key -> chain id; only chains the Etherscan free tier serves.
ETHERSCAN_FREE_CHAINS = {"ethereum": 1, "polygon": 137, "arbitrum": 42161,
                         "worldchain": 480, "monad": 143, "sei": 1329,
                         "unichain": 130, "sonic": 146}
# Free tier allows 3 calls/second; stay under it.
_ETHERSCAN_MIN_INTERVAL = 0.4
_etherscan_last_call = 0.0


def _etherscan_key():
    return (os.environ.get("ETHERSCAN_API_KEY") or "").strip()


def _etherscan_get(client, params):
    """One throttled Etherscan V2 call. Returns the parsed body or None."""
    global _etherscan_last_call
    for attempt in range(5):
        wait = _ETHERSCAN_MIN_INTERVAL - (time.monotonic() - _etherscan_last_call)
        if wait > 0:
            time.sleep(wait)
        _etherscan_last_call = time.monotonic()
        r = client.get(ETHERSCAN_V2_URL, params={**params, "apikey": _etherscan_key()})
        if r.status_code == 429:
            time.sleep(min(30.0, 2.0 * (2 ** attempt)))
            continue
        if r.status_code >= 400:
            return None
        data = r.json()
        result = data.get("result")
        if isinstance(result, str) and "rate limit" in result.lower():
            time.sleep(min(30.0, 2.0 * (2 ** attempt)))
            continue
        return data
    return None

EVM_USDC_INDEXERS = {
    # chain key -> (Blockscout Etherscan-compatible API base, native USDC).
    # All verified live on 2026-06-05 (getToken -> symbol=USDC, 6 decimals).
    "base":     ("https://base.blockscout.com/api",     "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"),
    "ethereum": ("https://eth.blockscout.com/api",      "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
    "optimism": ("https://optimism.blockscout.com/api", "0x0b2C639c533813f4Aa9D7837CAf62653d097Ff85"),
    "polygon":  ("https://polygon.blockscout.com/api",  "0x3c499c542cEF5E3811e1192ce70d8cc03d5c3359"),
    "arbitrum": ("https://arbitrum.blockscout.com/api", "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"),
    "gnosis":   ("https://gnosis.blockscout.com/api",   "0xDDAfbb505ad214D7b80b1f830fcCc89B60fb7A83"),
    # Reached only through Etherscan V2 (free tier) or BULK_LOG_CHAINS; the URL slot is unused.
    "worldchain": ("", "0x79A02482A880bCE3F13e09Da970dC34db4CD24d1"),
    "monad":      ("", "0x754704Bc059F8C67012fEd69BC8A327a5aafb603"),
    "sei":        ("", "0xe15fC38F6D8c56aF07bbCBe3BAf5708A2Bf42392"),
    "unichain":   ("", "0x078D782b760474a361dDA0AF3839290b0EF57AD6"),
    "sonic":      ("", "0x29219dd400f2Bf60E5a23d13Be72B486D4038894"),
    "hyperevm":   ("", "0xb88339CB7199b77E23DB6E890353E22632Ba630f"),
    "celo":       ("", "0xcebA9300f2b948710d2653dD7B07f33A8B32118C"),
    "arc":        ("", "0x3600000000000000000000000000000000000000"),
}

# Solana USDC transfers are counted through Helius getTransfersByAddress.
HELIUS_RPC_URL = "https://mainnet.helius-rpc.com/"

# payment.accepts[].network identifier -> chain key above.
_NETWORK_CHAIN = {
    "sui": "sui", "sui:mainnet": "sui", "mainnet.sui": "sui",
    "base": "base", "eip155:8453": "base", "8453": "base",
    "ethereum": "ethereum", "eth": "ethereum", "eip155:1": "ethereum", "1": "ethereum",
    "optimism": "optimism", "op": "optimism", "eip155:10": "optimism", "10": "optimism",
    "polygon": "polygon", "matic": "polygon", "eip155:137": "polygon", "137": "polygon",
    "arbitrum": "arbitrum", "arbitrum-one": "arbitrum", "eip155:42161": "arbitrum", "42161": "arbitrum",
    "gnosis": "gnosis", "xdai": "gnosis", "eip155:100": "gnosis", "100": "gnosis",
    "worldchain": "worldchain", "world": "worldchain", "eip155:480": "worldchain", "480": "worldchain",
    "monad": "monad", "eip155:143": "monad", "143": "monad",
    "sei": "sei", "eip155:1329": "sei", "1329": "sei",
    "unichain": "unichain", "eip155:130": "unichain", "130": "unichain",
    "sonic": "sonic", "eip155:146": "sonic", "146": "sonic",
    "hyperevm": "hyperevm", "eip155:999": "hyperevm", "999": "hyperevm",
    "celo": "celo", "eip155:42220": "celo", "42220": "celo",
    "arc": "arc", "eip155:5042": "arc", "5042": "arc",
    "solana": "solana", "solana-mainnet": "solana", "solana:mainnet": "solana",
    _SOLANA_MAINNET_CAIP2: "solana",
}

# Back-compat alias (kept for any external import).
_BASE_USDC = EVM_USDC_INDEXERS["base"][1]


def network_to_chain(network):
    """Map a payment-network identifier to a supported chain key, or None."""
    if not network:
        return None
    return _NETWORK_CHAIN.get(str(network).strip().lower())


_HELIUS_MIN_INTERVAL = 0.6  # free plan: 2 req/s on enhanced methods
_helius_last_call = 0.0


def _helius_solana_activity(payto, days, max_pages):
    global _helius_last_call
    key = (os.environ.get("HELIUS_API_KEY") or "").strip()
    if not key:
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}
    cutoff = int(time.time()) - days * 86400
    tx = 0
    payers = set()
    capped = False
    token = None
    try:
        with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=30.0, write=5.0, pool=5.0),
                          headers={"User-Agent": UA}) as c:
            for page in range(1, max_pages + 1):
                cfg = {"mint": SOLANA_USDC_MINT, "direction": "in", "limit": 100,
                       "filters": {"blockTime": {"gte": cutoff}}}
                if token:
                    cfg["paginationToken"] = token
                for attempt in range(5):
                    wait = _HELIUS_MIN_INTERVAL - (time.monotonic() - _helius_last_call)
                    if wait > 0:
                        time.sleep(wait)
                    _helius_last_call = time.monotonic()
                    r = c.post(HELIUS_RPC_URL, params={"api-key": key},
                               json={"jsonrpc": "2.0", "id": 1, "method": "getTransfersByAddress",
                                     "params": [payto, cfg]})
                    if r.status_code != 429:
                        break
                    time.sleep(min(30.0, 2.0 * (2 ** attempt)))
                else:
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                if r.status_code >= 400:
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                body = r.json()
                result = body.get("result")
                if body.get("error") or not isinstance(result, dict):
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                for row in result.get("data") or []:
                    # Mints arrive with no sender; only wallet-to-wallet payments count.
                    if row.get("type") != "transfer" or row.get("toUserAccount") != payto:
                        continue
                    sender = row.get("fromUserAccount")
                    if sender:
                        tx += 1
                        payers.add(sender)
                token = result.get("paginationToken")
                if not token or not result.get("data"):
                    break
                if page == max_pages:
                    capped = True
        return {"tx": tx, "payers": len(payers), "ok": True,
                "capped": capped, "payer_ids": sorted(payers)}
    except Exception as e:
        log.debug("helius payto fetch failed for %s: %r", payto, e)
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}


def _etherscan_payto_activity(payto, chain, contract, days, max_pages):
    payto_l = payto.lower()
    cutoff = int(time.time()) - days * 86400
    tx = 0
    raw = 0
    payers = set()
    capped = False
    try:
        with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=30.0, write=5.0, pool=5.0),
                          headers={"User-Agent": UA}) as c:
            for page in range(1, max_pages + 1):
                data = _etherscan_get(c, {
                    "chainid": ETHERSCAN_FREE_CHAINS[chain], "module": "account",
                    "action": "tokentx", "contractaddress": contract, "address": payto,
                    "page": page, "offset": 100, "sort": "desc"})
                if data is None:
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                rows = data.get("result")
                if not isinstance(rows, list):
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                if not rows:
                    # status 0 with an empty list is the documented "No transactions found".
                    if str(data.get("message") or "").lower().startswith("no transactions"):
                        break
                    if str(data.get("status")) != "1":
                        return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                    break
                stop = False
                for row in rows:
                    try:
                        ts = int(row.get("timeStamp", 0))
                    except (TypeError, ValueError):
                        continue
                    if ts < cutoff:
                        stop = True
                        break
                    if (row.get("to") or "").lower() == payto_l:
                        mid = _row_method_id(row)
                        if mid is None:
                            # Cannot tell a payment from a plain transfer.
                            return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                        raw += 1
                        if mid not in EIP3009_METHOD_IDS:
                            continue
                        tx += 1
                        frm = (row.get("from") or "").lower()
                        if frm:
                            payers.add(frm)
                if stop or len(rows) < 100:
                    break
                if page == max_pages:
                    capped = True
        return {"tx": tx, "payers": len(payers), "ok": True, "raw_tx": raw,
                "capped": capped, "payer_ids": sorted(payers)}
    except Exception as e:
        log.debug("etherscan payto fetch failed for %s on %s: %r", payto, chain, e)
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}


def fetch_payto_activity(payto, chain="base", days=30, max_pages=8):
    """Count incoming USDC transfers to ``payto`` on ``chain`` over the window.

    ``chain`` is a key of EVM_USDC_INDEXERS. Returns
    {"tx": int, "payers": int, "ok": bool, "capped": bool}. ``ok`` is False on a
    query/network failure or unsupported chain, so callers can skip the write
    instead of recording a false zero.
    """
    if chain == "solana":
        # Solana has no EIP-3009, and Helius transfer rows do not say who paid
        # the fee, so an x402 payment cannot be told from a plain transfer.
        # Reported as unmeasured (NULL), never as zero demand.
        return {"tx": 0, "payers": 0, "ok": True, "capped": False,
                "payer_ids": [], "unmeasured": True}
    indexer = EVM_USDC_INDEXERS.get(chain)
    if indexer is None:
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}
    _api_base, contract = indexer
    if not _api_base and chain not in ETHERSCAN_FREE_CHAINS:
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}
    if chain in ETHERSCAN_FREE_CHAINS and _etherscan_key():
        return _etherscan_payto_activity(payto, chain, contract, days, max_pages)
    payto_l = payto.lower()
    cutoff = int(time.time()) - days * 86400
    tx = 0
    raw = 0
    payers = set()
    capped = False
    try:
        with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=20.0, write=5.0, pool=5.0),
                          headers={"User-Agent": UA}) as c:
            for page in range(1, max_pages + 1):
                params = {
                    "module": "account", "action": "tokentx",
                    "contractaddress": contract, "address": payto,
                    "page": page, "offset": 100, "sort": "desc",
                }
                for attempt in range(5):
                    r = c.get(_api_base, params=params)
                    if r.status_code != 429:
                        break
                    time.sleep(min(30.0, 2.0 * (2 ** attempt)))
                else:
                    # Still throttled after retries. The answer is unknown, not
                    # zero -- returning ok=False makes the caller skip the write.
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                if r.status_code >= 400:
                    return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                data = r.json()
                rows = data.get("result")
                if not isinstance(rows, list):
                    # Rate-limit and error bodies also carry result=null, so an
                    # absent list is only a real zero when the indexer says so.
                    msg = str(data.get("message") or "").lower()
                    if "no transactions found" not in msg:
                        return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                    break
                stop = False
                for row in rows:
                    try:
                        ts = int(row.get("timeStamp", 0))
                    except (TypeError, ValueError):
                        continue
                    if ts < cutoff:
                        stop = True
                        break
                    if (row.get("to") or "").lower() == payto_l:
                        mid = _row_method_id(row)
                        if mid is None:
                            # Cannot tell a payment from a plain transfer.
                            return {"tx": 0, "payers": 0, "ok": False, "capped": False}
                        raw += 1
                        if mid not in EIP3009_METHOD_IDS:
                            continue
                        tx += 1
                        frm = (row.get("from") or "").lower()
                        if frm:
                            payers.add(frm)
                if stop or len(rows) < 100:
                    break
                if page == max_pages:
                    capped = True
        return {"tx": tx, "payers": len(payers), "ok": True, "raw_tx": raw,
                "capped": capped, "payer_ids": sorted(payers)}
    except Exception as e:
        log.debug("payto activity fetch failed for %s: %r", payto, e)
        return {"tx": 0, "payers": 0, "ok": False, "capped": False}


# ---------------------------------------------------------------------------
# Bulk on-chain demand via eth_getLogs
#
# The per-address indexer API throttles our egress hard enough that a full
# sweep never finishes (sustained HTTP 429 even at one query every six
# seconds). Transfer logs answer the same question for the whole catalogue at
# once: a 30-day sweep costs a few hundred RPC calls instead of one call per
# address, and public RPC nodes do not rate-limit us.
# ---------------------------------------------------------------------------

# chain -> (rpc url, usdc contract, seconds per block, max block window, address batch)
# mainnet.base.org answers eth_getLogs with HTTP 429 to our egress since mid-October;
# Tenderly's public gateway serves it with a 1000-block cap (verified 2026-10-21).
BULK_LOG_CHAINS = {
    # Base: 0.2 s blocks since 2026 -> ~13k windows per 30 days. 4000 topic
    # addresses per call is accepted; ~5700 is refused ("not supported", 2026-11-13).
    "base": ("https://base.gateway.tenderly.co",
             "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 0.2, 1000, 4000),
    "optimism": ("https://mainnet.optimism.io",
                 "0x0b2c639c533813f4aa9d7837caf62653d097ff85", 2.0, 10000, 400),
    "gnosis": ("https://rpc.gnosischain.com",
               "0xddafbb505ad214d7b80b1f830fccc89b60fb7a83", 5.0, 10000, 400),
    "celo": ("https://forno.celo.org",
             "0xceba9300f2b948710d2653dd7b07f33a8b32118c", 1.0, 1000, 400),
    "hyperevm": ("https://rpc.hypurrscan.io",
                 "0xb88339cb7199b77e23db6e890353e22632ba630f", 1.0, 1000, 400),
    # Arc mainnet: thirdweb's 5042 gateway answered ~all eth_getLogs with 429
    # even at one call per 2 s and refused 10k-block windows; the 2026-11-02
    # sweep crawled 700/5113 windows in 14 h. The official node (and QuickNode's
    # public one) serve 30-day-old 10k-block windows reliably when paced at
    # 2 s; Blockdaemon has no rate limit but keeps only ~3.6 days of logs.
    "arc": ("https://rpc.mainnet.arc.io",
            "0x3600000000000000000000000000000000000000", 0.5, 10000, 400),
}
# Nodes used besides the one above: calls rotate over them, each at its own pace,
# and a refused call goes to the next. Tenderly alone throttled the whole Base
# sweep of 12-22 and 12-23 before it finished; publicnode returned the same logs
# over 24 windows and took 900 calls without a 429 (2026-12-24).
BULK_LOG_SPARE_RPCS = {"base": ("https://base-rpc.publicnode.com",)}
# Few addresses bring few logs back, so one call can cover more blocks:
# chain -> (blocks per call, for at most this many addresses). Without a key Tenderly's gateway
# takes 10,000 blocks and publicnode 50,000 (asked 2026-12-28). The addresses new on a day, some
# dozens, are read in ~1,300 calls instead of ~13,000; a range that still holds more logs than a
# node returns is halved like any other.
BULK_LOG_WIDE = {"base": (10000, 400)}
# A window refused after all its tries is read once more when the batch is done;
# more than this many means the nodes are down and the sweep stops at once.
BULK_LOG_MAX_FAILED = 20
BULK_LOG_RETRY_PAUSE = 600
# Minimum seconds between eth_getLogs calls for nodes that throttle bursts.
BULK_LOG_MIN_INTERVAL = {"arc": 2.0, "hyperevm": 1.0, "base": 0.2}
# eth_getLogs calls in flight per chain. Each node has its own pace (see _Pacer),
# which widens on 429. publicnode took 1,000 Base calls at 5/s with 4 in flight
# on top of a running sweep (2026-12-24).
BULK_LOG_WORKERS = {"base": 4}
# Attempts per window when the node answers 429 (each waits longer); a 429 is
# never answered by splitting the range, which would only add requests.
BULK_LOG_THROTTLE_TRIES = 10
_TRANSFER_TOPIC = (
    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
# AuthorizationUsed(address indexed authorizer, bytes32 indexed nonce): emitted
# by USDC (FiatTokenV2) for every EIP-3009 transferWithAuthorization /
# receiveWithAuthorization -- the way x402 "exact" payments settle on EVM.
# Only transfers whose own transaction used the payer's authorization are
# counted as payments; plain transfers (treasury moves, exchange withdrawals,
# the owner topping up) are not demand.
_AUTH_USED_TOPIC = (
    "0x98de503528ee59b575ef0c0a2576a82497bfc029a5685b209e9ec333479b10a5")
# Top-level call selectors of USDC's EIP-3009 entry points, for indexers that
# return transfers with the transaction's methodId but no event logs.
EIP3009_METHOD_IDS = frozenset({
    "0xe3ee160e",  # transferWithAuthorization(..., uint8 v, bytes32 r, bytes32 s)
    "0xcf092995",  # transferWithAuthorization(..., bytes signature)
    "0xef55bec6",  # receiveWithAuthorization(..., uint8 v, bytes32 r, bytes32 s)
    "0x88b7ab63",  # receiveWithAuthorization(..., bytes signature)
})
# Most payer topics per AuthorizationUsed query (same limit as payTo batches).
_AUTH_PAYER_BATCH = 1000


def _row_method_id(row):
    """methodId of a tokentx row, or None when the indexer does not give one."""
    mid = (row.get("methodId") or "").strip().lower()
    if not mid:
        inp = (row.get("input") or "").strip().lower()
        if inp.startswith("0x") and len(inp) >= 10 and inp != "deprecated":
            mid = inp[:10]
    return mid or None


class _Pacer:
    """One request pace shared by all worker threads of a sweep.

    `wait()` blocks until the next slot; `throttled()` widens the interval after
    a 429 and `ok()` eases it back towards the base interval.
    """

    def __init__(self, interval: float):
        self.base = max(interval, 0.05)
        self.interval = self.base
        self.next_at = 0.0
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            at = max(now, self.next_at)
            self.next_at = at + self.interval
        if at > now:
            time.sleep(at - now)

    def due(self) -> float:
        """Seconds until this pace allows the next call."""
        with self.lock:
            return max(0.0, self.next_at - time.monotonic())

    def throttled(self):
        with self.lock:
            self.interval = min(self.interval * 2, 10.0)
            self.next_at = time.monotonic() + self.interval

    def ok(self):
        with self.lock:
            self.interval = max(self.base, self.interval * 0.9)


def _topic_addr(addr):
    return "0x" + "0" * 24 + addr[2:].lower()


def _oversized_range(exc):
    """True when the node refused the range for holding too many logs.

    413/500 from an archive node is deterministic: the same request will fail
    again, so backing off before splitting only burns wall clock.
    """
    resp = getattr(exc, "response", None)
    if resp is not None and resp.status_code in (413, 500):
        return True
    # JSON-RPC level refusals are just as deterministic; split instead of
    # sleeping through six back-offs first.
    # ("too many" is deliberately absent: it matches HTTP 429's reason phrase.)
    if resp is not None and resp.status_code == 429:
        return False
    msg = str(exc).lower()
    return any(k in msg for k in ("max results", "response size",
                                  "response is too big", "range too large", "block range"))


def _rpc(client, url, method, params):
    r = client.post(url, json={"jsonrpc": "2.0", "id": 1,
                               "method": method, "params": params})
    r.raise_for_status()
    payload = r.json()
    if "error" in payload:
        raise RuntimeError(str(payload["error"])[:200])
    return payload["result"]


# Distinct payment amounts kept per address; beyond this, amounts count as "other" (-1).
_AMOUNT_KINDS = 64
# Pattern keys a bulk result carries besides tx / payers (see pattern_fields). daily_usd is the USDC paid
# per UTC day and week_payers the payer ids per ISO week: with them a week can be counted on its own
# (payments, amount, distinct payers), not only the 30 days as a whole.
PATTERN_KEYS = ("daily", "max_window_tx", "amount_sum_usd", "amounts", "first_paid_at", "daily_usd", "week_payers")


def iso_week(day: str) -> str:
    """ISO week of a UTC day 'YYYY-MM-DD', as '2026-W52'."""
    year, week, _ = datetime.strptime(day, "%Y-%m-%d").isocalendar()
    return "%d-W%02d" % (year, week)


def merge_pattern(parts: list[dict]) -> dict:
    """Combine pattern keys of one address from several block slices."""
    daily, amounts, daily_usd = Counter(), Counter(), Counter()
    week_payers: dict = {}
    out = {"max_window_tx": 0, "amount_sum_usd": 0.0}
    first = None
    for r in parts:
        daily.update(r.get("daily") or {})
        for day, usd in (r.get("daily_usd") or {}).items():
            daily_usd[day] += float(usd)
        for week, ids in (r.get("week_payers") or {}).items():
            week_payers.setdefault(week, set()).update(ids)
        amounts.update({k: int(n) for k, n in (r.get("amounts") or {}).items()})
        out["max_window_tx"] = max(out["max_window_tx"], int(r.get("max_window_tx") or 0))
        out["amount_sum_usd"] += float(r.get("amount_sum_usd") or 0)
        f = r.get("first_paid_at")
        if f and (first is None or f < first):
            first = f
    out["daily"] = dict(daily)
    if any("daily_usd" in r for r in parts):
        out["daily_usd"] = {day: round(usd, 6) for day, usd in daily_usd.items()}
        out["week_payers"] = {week: sorted(ids) for week, ids in week_payers.items()}
    out["amounts"] = dict(amounts)
    out["amount_sum_usd"] = round(out["amount_sum_usd"], 6)
    if first:
        out["first_paid_at"] = first
    return out


def pattern_fields(res: dict) -> dict:
    """payto_activity pattern columns from one address result (merged or not)."""
    tx = int(res.get("tx") or 0)
    amounts = {int(k): int(n) for k, n in (res.get("amounts") or {}).items()}
    top = max((n for k, n in amounts.items() if k != -1), default=0)
    return {"daily_json": json.dumps(dict(sorted((res.get("daily") or {}).items())),
                                     separators=(",", ":")),
            "max_window_tx": int(res.get("max_window_tx") or 0),
            "amount_sum_usd": res.get("amount_sum_usd"),
            "distinct_amounts": len([k for k in amounts if k != -1]) + (1 if -1 in amounts else 0),
            "top_amount_share": round(top / tx, 4) if tx else None,
            "first_paid_at": res.get("first_paid_at"),
            "daily_usd_json": (json.dumps(dict(sorted(res["daily_usd"].items())), separators=(",", ":"))
                               if "daily_usd" in res else None),
            "weekly_payers_json": (json.dumps({week: len(ids) for week, ids in sorted(res["week_payers"].items())},
                                              separators=(",", ":")) if "week_payers" in res else None)}


def fetch_chain_activity_bulk(paytos, chain="base", days=30, rate=0.15, block_range=None):
    """Count EIP-3009 USDC payments per address over the window in one sweep.

    A transfer to a payTo counts only when its transaction also emitted
    AuthorizationUsed for the sender (see _AUTH_USED_TOPIC). Returns
    ``(results, ok)``. ``results`` maps a lowercased payTo to
    {"tx": int, "payers": int, "raw_tx": int}; every requested address is
    present, so a zero is a confirmed zero rather than a missing lookup.
    ``ok`` is False when any block window could not be read, because a gap
    silently undercounts and must not be written as authoritative.

    ``block_range=(first, last)`` sweeps only those blocks (inclusive), so
    several hosts can each take a slice of one 30-day window and the
    results be merged (sum tx/raw_tx, union payer_ids).
    """
    cfg = BULK_LOG_CHAINS.get(chain)
    if cfg is None or not paytos:
        return {}, False
    rpc_url, contract, block_secs, block_window, addr_batch = cfg
    rate = max(rate, BULK_LOG_MIN_INTERVAL.get(chain, 0.0))
    workers = max(1, BULK_LOG_WORKERS.get(chain, 1))

    wanted = sorted({a.lower() for a in paytos if a})
    # Blocks asked for in one call. block_window stays the unit max_window_tx is counted in.
    wide = BULK_LOG_WIDE.get(chain)
    call_blocks = wide[0] if wide and len(wanted) <= wide[1] else block_window
    counts = {a: {"tx": 0, "raw": 0, "payers": set()} for a in wanted}
    # Payment patterns (EIP-3009 payments only): per UTC day, per block
    # window, amounts (up to _AMOUNT_KINDS distinct values, then "other") and
    # the earliest payment block.
    days_ctr = {a: Counter() for a in wanted}
    days_usd = {a: Counter() for a in wanted}
    week_payers: dict = {a: {} for a in wanted}
    week_of: dict = {}
    window_ctr: Counter = Counter()
    amounts = {a: Counter() for a in wanted}
    amount_sum = Counter()
    first_block = {}
    topic_to_addr = {_topic_addr(a): a for a in wanted}

    try:
        with httpx.Client(timeout=httpx.Timeout(connect=10.0, read=60.0,
                                                write=10.0, pool=10.0),
                          headers={"User-Agent": UA}) as c:
            urls = [rpc_url, *BULK_LOG_SPARE_RPCS.get(chain, ())]
            busy = []
            if block_range:
                head = int(block_range[1])
            else:
                heads = {}
                for url in urls:
                    try:
                        heads[url] = int(_rpc(c, url, "eth_blockNumber", []), 16)
                    except Exception as e:
                        log.warning("onchain bulk %s: %s does not answer: %r", chain, urlparse(url).hostname, e)
                        if getattr(getattr(e, "response", None), "status_code", None) == 429:
                            busy.append(url)
                if not heads:
                    raise RuntimeError("no node answers")
                # End at a block every node has; one more than 10 minutes behind is left out.
                lag = int(600 / block_secs)
                urls = [u for u in heads if heads[u] >= max(heads.values()) - lag]
                head = min(heads[u] for u in urls)
            # Measure the chain's real block time; a stale constant would skew the 30-day window.
            t_head = time.time()
            try:
                probe = min(head, 100000)
                t_head = int(_rpc(c, urls[0], "eth_getBlockByNumber", [hex(head), False])["timestamp"], 16)
                t_old = int(_rpc(c, urls[0], "eth_getBlockByNumber", [hex(head - probe), False])["timestamp"], 16)
                if probe and t_head > t_old:
                    block_secs = (t_head - t_old) / probe
            except Exception as e:
                log.info("onchain bulk %s: block time probe failed (%r), using %.2fs", chain, e, block_secs)
            span = int(days * 86400 / block_secs)
            start = max(0, head - span)
            if block_range:
                start = int(block_range[0])

            batches = [wanted[i:i + addr_batch]
                       for i in range(0, len(wanted), addr_batch)]
            windows = list(range(start, head + 1, call_blocks))
            total = len(batches) * len(windows)
            log.info("onchain bulk %s: %d addresses, %d windows, %d calls",
                     chain, len(wanted), len(windows), total)

            nodes = [(url, _Pacer(rate)) for url in urls]
            # A node that was only throttled at the start stays, slowed down.
            for url in busy:
                nodes.append((url, _Pacer(rate)))
                nodes[-1][1].throttled()
            turn = itertools.count()

            def fetch_window(topics, lo, hi):
                """Transfers for [lo, hi], each marked authorized or not.

                Returns a list of (log, authorized) or None on failure. The
                AuthorizationUsed query covers the same blocks and only the
                senders seen, so it costs one extra call per window that has
                any transfer to us.
                """
                transfers = get_logs(topics, lo, hi)
                if transfers is None:
                    return None
                if not transfers:
                    return []
                senders = sorted({(e.get("topics") or [None, None])[1].lower()
                                  for e in transfers
                                  if len(e.get("topics") or []) >= 3})
                authorized = set()
                for i in range(0, len(senders), _AUTH_PAYER_BATCH):
                    auth = get_logs([_AUTH_USED_TOPIC, senders[i:i + _AUTH_PAYER_BATCH]], lo, hi)
                    if auth is None:
                        return None
                    for e in auth:
                        tp = e.get("topics") or []
                        if len(tp) >= 2:
                            authorized.add(((e.get("transactionHash") or "").lower(), tp[1].lower()))
                return [(e, ((e.get("transactionHash") or "").lower(),
                             (e.get("topics") or [None, ""])[1].lower()) in authorized)
                        for e in transfers]

            def get_logs(topics, lo, hi):
                """All logs for [lo, hi]; halves oversized ranges. None on failure.

                Each call goes to the node whose pace allows it soonest, in turn
                when several do, so a throttled node cools down without holding a
                worker. A refused call moves on to another node; a 429 slows the
                node's pacer and never splits the range.
                """
                stack, out = [(lo, hi)], []
                while stack:
                    a, b = stack.pop()
                    params = [{"fromBlock": hex(a), "toBlock": hex(b),
                               "address": contract, "topics": topics}]
                    logs = None
                    err = None
                    throttles = errors = 0
                    first, refused = next(turn), None
                    while errors < 6 and throttles < BULK_LOG_THROTTLE_TRIES:
                        node = min((i for i in range(len(nodes)) if i != refused or len(nodes) == 1),
                                   key=lambda i: (nodes[i][1].due(), (i - first) % len(nodes)))
                        url, pacer = nodes[node]
                        pacer.wait()
                        try:
                            logs = _rpc(c, url, "eth_getLogs", params)
                            pacer.ok()
                            break
                        except Exception as e:
                            err = e
                            if _oversized_range(e):
                                break
                            refused = node
                            resp = getattr(e, "response", None)
                            # back off only once every node has refused
                            if resp is not None and resp.status_code == 429:
                                pacer.throttled()
                                throttles += 1
                                if throttles % len(nodes) == 0:
                                    time.sleep(min(120.0, 5.0 * (2 ** (throttles // len(nodes) - 1))))
                            else:
                                errors += 1
                                if errors % len(nodes) == 0:
                                    time.sleep(min(30.0, 2 ** (errors // len(nodes) - 1)))
                    if logs is None:
                        resp = getattr(err, "response", None)
                        if resp is not None and resp.status_code == 429:
                            log.warning("onchain bulk %s: still throttled at block %d after %d tries",
                                        chain, a, throttles)
                            return None
                        # Busy ranges return more logs than the node will
                        # serialize. Halving keeps the sweep going instead of
                        # discarding the whole chain's results.
                        if b > a:
                            mid = (a + b) // 2
                            stack.append((mid + 1, b))
                            stack.append((a, mid))
                            continue
                        log.warning("onchain bulk %s: block %d failed: %r",
                                    chain, a, err)
                        return None
                    out.extend(logs)
                return out

            def fold(logs):
                for entry, authorized in logs:
                    tp = entry.get("topics") or []
                    if len(tp) < 3:
                        continue
                    addr = topic_to_addr.get(tp[2].lower())
                    if addr is None:
                        continue
                    counts[addr]["raw"] += 1
                    if authorized:
                        counts[addr]["tx"] += 1
                        payer = tp[1].lower()
                        counts[addr]["payers"].add(payer)
                        try:
                            blk = int(entry.get("blockNumber") or "0x0", 16)
                            amt = int(entry.get("data") or "0x0", 16)
                        except (TypeError, ValueError):
                            continue
                        day = time.strftime("%Y-%m-%d", time.gmtime(
                            t_head - (head - blk) * block_secs))
                        days_ctr[addr][day] += 1
                        days_usd[addr][day] += amt
                        week = week_of.get(day)
                        if week is None:
                            week = week_of[day] = iso_week(day)
                        week_payers[addr].setdefault(week, set()).add(payer)
                        window_ctr[(addr, (blk - start) // block_window)] += 1
                        amount_sum[addr] += amt
                        a_ctr = amounts[addr]
                        if amt in a_ctr or len(a_ctr) < _AMOUNT_KINDS:
                            a_ctr[amt] += 1
                        else:
                            a_ctr[-1] += 1
                        if blk and (addr not in first_block or blk < first_block[addr]):
                            first_block[addr] = blk

            done = 0
            for batch in batches:
                topics = [_TRANSFER_TOPIC, None,
                          [_topic_addr(a) for a in batch]]
                spans = iter([(lo, min(lo + call_blocks - 1, head))
                              for lo in windows])
                failed = []
                # Windows are independent; a few in flight hide node latency.
                # Results are folded in on this thread only. Submission is
                # bounded: a completed future holds its whole log list, so
                # queueing every window at once kept all 13k results alive and
                # the 2026-11-13 run was OOM-killed at 2.6 GB.
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    pending: dict = {}

                    def fill():
                        while len(pending) < workers * 2:
                            nxt = next(spans, None)
                            if nxt is None:
                                return
                            pending[pool.submit(fetch_window, topics, *nxt)] = nxt

                    fill()
                    while pending:
                        finished, _rest = wait(pending, return_when=FIRST_COMPLETED)
                        for fut in finished:
                            span = pending.pop(fut)
                            logs = fut.result()
                            if logs is None:
                                failed.append(span)
                                if len(failed) > BULK_LOG_MAX_FAILED:
                                    for f in pending:
                                        f.cancel()
                                    return {}, False
                                continue
                            fold(logs)
                            done += 1
                            if done % 200 == 0:
                                log.info("onchain bulk %s: %d/%d windows",
                                         chain, done, total)
                        fill()
                if failed:
                    log.warning("onchain bulk %s: %d windows refused, reading them again in %ds",
                                chain, len(failed), BULK_LOG_RETRY_PAUSE)
                    time.sleep(BULK_LOG_RETRY_PAUSE)
                    for span in failed:
                        logs = fetch_window(topics, *span)
                        if logs is None:
                            return {}, False
                        fold(logs)
                        done += 1
    except Exception as e:
        log.warning("onchain bulk %s sweep failed: %r", chain, e)
        return {}, False

    # payer_ids lets a caller union payers across several addresses of the
    # same service instead of adding counts, which would double-count
    # anyone who paid more than one of them.
    raw = sum(v["raw"] for v in counts.values())
    kept = sum(v["tx"] for v in counts.values())
    log.info("onchain bulk %s: %d transfers in, %d with an EIP-3009 authorization",
             chain, raw, kept)
    max_window = Counter()
    for (addr, _w), n in window_ctr.items():
        if n > max_window[addr]:
            max_window[addr] = n
    out = {}
    for a, v in counts.items():
        r = {"tx": v["tx"], "payers": len(v["payers"]), "raw_tx": v["raw"],
             "payer_ids": sorted(v["payers"]),
             "daily": dict(days_ctr[a]), "max_window_tx": max_window.get(a, 0),
             "daily_usd": {day: round(n / 1e6, 6) for day, n in days_usd[a].items()},
             "week_payers": {week: sorted(ids) for week, ids in week_payers[a].items()},
             "amount_sum_usd": round(amount_sum[a] / 1e6, 6),
             "amounts": {str(k): n for k, n in amounts[a].items()}}
        if a in first_block:
            r["first_paid_at"] = int(t_head - (head - first_block[a]) * block_secs)
        out[a] = r
    return out, True


# ---------------------------------------------------------------------------
# x402 verification (automated review)
#
# A submission is a *real* x402 service if we can machine-prove at least one of:
#   1. a /.well-known/x402 descriptor that parses as JSON with x402 markers
#      (accepts / endpoints / x402Version), OR
#   2. a declared endpoint that answers an un-paid request with HTTP 402 and a
#      payment-requirements body (accepts / paymentRequirements / x402Version).
#
# Returns a 3-state verdict so the auto-reviewer never hard-rejects on a flaky
# network: "verified" -> auto-approve, "rejected" -> auto-reject (clearly not
# x402), "uncertain" -> leave pending for a human.
# ---------------------------------------------------------------------------

import ipaddress as _ipaddress
import socket as _socket

_X402_MARKERS = ("accepts", "paymentrequirements", "x402version", "x402_version",
                 "paymentrequired", "maxamountrequired", "payto")
_VERIFY_TIMEOUT = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)
_MAX_BODY = 1024 * 1024  # cap response body we parse
# A .well-known descriptor lists every paid endpoint with its payment terms
# and schemas; a 600-endpoint origin publishes ~2 MB. Descriptors alone get
# a larger (still bounded, still time-limited) cap; every other body keeps 1 MB.
_MAX_DESCRIPTOR_BODY = int(os.environ.get(
    "AGENT_TOOLS_MAX_DESCRIPTOR_BYTES", str(8 * 1024 * 1024)))
_MAX_RESPONSE_SECONDS = float(
    os.environ.get("AGENT_TOOLS_MAX_RESPONSE_SECONDS", "20"))


def _parse_json_body(content: bytes, url: str = "", max_body: int | None = None):
    """Parse a response body, refusing an oversized one outright.

    Slicing to _MAX_BODY and parsing the fragment can only ever raise, so an
    oversized descriptor used to be indistinguishable from malformed JSON.
    """
    if len(content) > int(max_body or _MAX_BODY):
        log.warning("descriptor_too_large bytes=%d url=%s",
                    len(content), str(url)[:200])
        return None
    try:
        return json.loads(content)
    except (ValueError, json.JSONDecodeError):
        return None


def _host_safety(host: str) -> str:
    """SSRF guard. Returns one of:
      "public"       -> resolves to public addresses, safe to probe
      "private"      -> resolves to loopback/private/link-local (reject: SSRF)
      "unresolvable" -> empty host or DNS resolution failed (uncertain, not reject)
    """
    if not host:
        return "private"
    try:
        infos = _socket.getaddrinfo(host, None)
    except Exception:
        return "unresolvable"
    if not infos:
        return "unresolvable"
    for info in infos:
        ip = info[4][0]
        try:
            addr = _ipaddress.ip_address(ip.split("%")[0])
        except ValueError:
            return "private"
        if (addr.is_private or addr.is_loopback or addr.is_link_local
                or addr.is_multicast or addr.is_reserved or addr.is_unspecified):
            return "private"
    return "public"


# Fast-path filter for active operator retirements. The three upsert functions
# enforce the same rule transactionally; this avoids doing unnecessary parser
# and SQLite work for rows that cannot be re-created.
def url_retired(url: str) -> bool:
    try:
        from . import db
        # SQLite's connection context manages transactions, not connection
        # lifetime. Close every lookup before a large crawl exhausts its FDs.
        with closing(db.connect(read_only=True)) as conn:
            return db.find_active_retirement(conn, "x402", urls=(url,)) is not None
    except RuntimeError:
        raise
    except Exception:
        return False

# Free tunnel addresses that are random and close within an hour (pinggy free: 60 min). On 12-01
# none of 7,825 such listings had been up on two checks, so intake refuses them outright.
# LocalTunnel (loca.lt) joined on 12-03: one submitter re-listed /v1/mprices under a new random
# subdomain after every restart (9 listings since 11-16, 7 already degraded).
REJECTED_TUNNEL_SUFFIXES = (".free.pinggy.net", ".run.pinggy-free.link", ".free.pinggy.link",
                            ".lhr.life", ".tunnelmole.net", ".loca.lt")
TEMPORARY_TUNNEL_MESSAGE = ("Temporary tunnel addresses (pinggy free, localhost.run, tunnelmole, "
                            "LocalTunnel loca.lt) "
                            "get a new name when they restart; submit a stable URL.")

# Quick tunnels change name on every restart; listing them only adds dead rows.
EPHEMERAL_SUFFIXES = (".trycloudflare.com", ".ngrok-free.app", ".ngrok-free.dev", ".ngrok.io",
                      ".ngrok.app", ".hostc.app", ".serveo.net",
                      ".serveousercontent.com", ".localhost.run") + REJECTED_TUNNEL_SUFFIXES


def _host_matches(url: str | None, suffixes: tuple) -> bool:
    try:
        host = (urlparse((url or "").strip()).hostname or "").lower().rstrip(".")
    except ValueError:
        return False
    return bool(host) and ("." + host).endswith(suffixes)


def is_ephemeral_host(url: str | None) -> bool:
    return _host_matches(url, EPHEMERAL_SUFFIXES)


def is_rejected_tunnel_host(url: str | None) -> bool:
    return _host_matches(url, REJECTED_TUNNEL_SUFFIXES)


def _url_acceptable(url: str) -> bool:
    """Ingestion gate: reject endpoints with no discoverability value.

    Currently drops bare-IP hosts (no domain = unverifiable, unstable, and
    typically dev/demo leftovers like 127.0.0.1 or ephemeral EC2 IPs) and
    free tunnel addresses that expire within an hour.
    Domained http(s) URLs are kept.
    """
    if url_retired(url):
        return False
    if is_rejected_tunnel_host(url if "//" in (url or "") else "https://" + (url or "")):
        return False
    try:
        host = urlparse(url if "//" in url else "https://" + url).hostname or ""
    except Exception:
        return False
    if not host:
        return False
    try:
        _ipaddress.ip_address(host.strip("[]").split("%")[0])
        return False  # host is a bare IP literal -> reject
    except ValueError:
        return True   # not an IP -> it's a domain, keep


_WK_CACHE_TTL = int(os.environ.get("AGENT_TOOLS_WK_CACHE_TTL", "900"))
_WK_CACHE_MAX = 4096
# url -> (fetched_at, status_code, parsed_json_or_None)
_WK_CACHE: dict[str, tuple[float, int, Any, str]] = {}


def fetch_well_known(client, url: str, expected_origin: str | None = None):
    """GET a .well-known descriptor, memoised per URL for _WK_CACHE_TTL seconds.

    health, verify and resource discovery each walk the same one or two
    descriptor URLs per origin, and several timers run them in the same window;
    without this every listed origin absorbs a multiple of the probes it should.
    Returns (status_code, parsed_json_or_None); status 0 means the fetch failed.
    """
    if expected_origin and not _same_origin(url, expected_origin):
        raise public_http.UnsafeURL("descriptor URL is not same-origin")
    now = time.monotonic()
    hit = _WK_CACHE.get(url)
    if hit is not None and (now - hit[0]) <= _WK_CACHE_TTL:
        if expected_origin and not _same_origin(hit[3], expected_origin):
            raise public_http.UnsafeURL("descriptor redirect is not same-origin")
        return hit[1], hit[2]

    try:
        origin = expected_origin or url
        r = _request_same_origin(client, "GET", url, origin,
                                 max_body=_MAX_DESCRIPTOR_BODY)
        status = r.status_code
        final_url = str(getattr(r, "url", None) or url)
        if expected_origin and not _same_origin(final_url, expected_origin):
            raise public_http.UnsafeURL("descriptor redirect is not same-origin")
        obj = None
        if status == 200:
            obj = _parse_json_body(r.content, url, max_body=_MAX_DESCRIPTOR_BODY)
    except public_http.UnsafeURL:
        raise
    except Exception:
        status, obj, final_url = 0, None, url

    if len(_WK_CACHE) >= _WK_CACHE_MAX:
        cutoff = now - _WK_CACHE_TTL
        for k, v in [(k, v) for k, v in _WK_CACHE.items() if v[0] < cutoff]:
            _WK_CACHE.pop(k, None)
        if len(_WK_CACHE) >= _WK_CACHE_MAX:
            _WK_CACHE.clear()
    _WK_CACHE[url] = (now, status, obj, final_url)
    return status, obj


def _looks_like_x402(obj: Any) -> bool:
    """True if a parsed JSON body carries recognizable x402 markers."""
    try:
        blob = json.dumps(obj).lower()
    except (TypeError, ValueError):
        return False
    return any(m in blob for m in _X402_MARKERS)


def _payment_incomplete(payment) -> bool:
    """True when we still need a live 402 to learn the price.

    A descriptor routinely names payTo, network and asset but no amount, so a
    non-empty record is not necessarily a usable one.
    """
    return not payment or payment.get("max_amount_usdc") is None


_LIVE_EVM_IDS = frozenset({
    1, 10, 56, 100, 130, 137, 143, 146, 196, 480, 999, 1329,
    2741, 3338, 4663, 5042, 8453, 42161, 42220, 42793, 43114,
})
_LEGACY_EVM_IDS = {
    "base": 8453, "ethereum": 1, "eth": 1, "optimism": 10,
    "op": 10, "polygon": 137, "matic": 137, "arbitrum": 42161,
    "arbitrum-one": 42161, "gnosis": 100, "xdai": 100,
}
_SOLANA_MAINNETS = frozenset({
    "solana", "solana:mainnet",
    _SOLANA_MAINNET_CAIP2,
})
_SUI_MAINNETS = frozenset({"sui", "sui:mainnet", "mainnet.sui"})


def _mainnet_family(network) -> tuple[str, int | None] | None:
    value = str(network or "").strip().lower()
    evm_id = _LEGACY_EVM_IDS.get(value)
    if value.startswith("eip155:"):
        value = value.split(":", 1)[1]
    if evm_id is None and value.isdecimal():
        evm_id = int(value)
    if evm_id in _LIVE_EVM_IDS:
        return "evm", evm_id
    if value in _SOLANA_MAINNETS:
        return "solana", None
    if value in _SUI_MAINNETS:
        return "sui", None
    return None


def _valid_payment(payment) -> bool:
    if not isinstance(payment, dict):
        return False
    scheme = str(payment.get("scheme") or "").strip().lower()
    if scheme not in {"exact", "upto", "x402", "eip3009", "exact-onchain"}:
        return False
    family = _mainnet_family(payment.get("network"))
    if family is None:
        return False
    amount = payment.get("amount_raw")
    if amount in (None, ""):
        amount = payment.get("max_amount_usdc")
    try:
        if isinstance(amount, float):
            amount_valid = amount > 0
        else:
            amount_valid = int(str(amount)) > 0
    except (TypeError, ValueError):
        amount_valid = False
    if not amount_valid:
        return False
    pay_to = str(payment.get("pay_to") or "").strip()
    asset = str(payment.get("asset") or "").strip()
    if family[0] == "evm":
        return bool(
            re.fullmatch(r"0x[0-9a-fA-F]{40}", pay_to)
            and re.fullmatch(r"0x[0-9a-fA-F]{40}", asset)
        )
    if family[0] == "solana":
        return _valid_base58_pubkey(pay_to) and _valid_base58_pubkey(asset)
    if family[0] == "sui":
        return bool(
            re.fullmatch(r"0x[0-9a-fA-F]{64}", pay_to)
            and (
                re.fullmatch(r"0x[0-9a-fA-F]{1,128}", asset)
                or re.fullmatch(
                    r"0x[0-9a-fA-F]{1,64}(?:::[A-Za-z_][A-Za-z0-9_]*){2}",
                    asset,
                )
            )
        )
    return False


def _valid_base58_pubkey(value: str) -> bool:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    if not value or any(char not in alphabet for char in value):
        return False
    number = 0
    for char in value:
        number = number * 58 + alphabet.index(char)
    decoded = (b"" if number == 0 else number.to_bytes(
        (number.bit_length() + 7) // 8, "big"
    ))
    decoded = b"\0" * (len(value) - len(value.lstrip("1"))) + decoded
    return len(decoded) == 32


def _merge_payment(base, extra):
    """Fill blanks in ``base`` from ``extra``, keeping ``base``'s values.

    A well-known descriptor advertises coarse terms ("base", "USDC", no
    amount); the endpoint's own 402 challenge carries the exact ones
    ("eip155:8453", the token address, the atomic amount). Taking whichever
    arrived first threw the precise numbers away.
    """
    if not extra:
        return base
    if not base:
        return extra
    out = dict(base)
    for k, v in extra.items():
        if k in ("accepts", "networks") and isinstance(v, list):
            current = out.get(k) if isinstance(out.get(k), list) else []
            if k == "accepts":
                keyed = {
                    json.dumps(item, sort_keys=True, default=str): item
                    for item in current if isinstance(item, dict)
                }
                for item in v:
                    if isinstance(item, dict):
                        keyed.setdefault(
                            json.dumps(item, sort_keys=True, default=str), item
                        )
                    if len(keyed) >= 10:
                        break
                out[k] = list(keyed.values())
            else:
                out[k] = list(dict.fromkeys([*current, *v]))[:10]
            continue
        if out.get(k) in (None, "") and v not in (None, ""):
            out[k] = v
    return out


# Chain ids whose funds are worthless; a descriptor often advertises a testnet
# block alongside the real one, pointing at a burn address.
_TESTNET_CHAIN_IDS = {
    "eip155:84532", "84532", "base-sepolia",
    "eip155:11155111", "11155111", "sepolia",
    "eip155:80002", "80002", "amoy",
    "solana:devnet", "devnet", "solana:etwtrabzayq6imfeykouru166vu2xqa1",
}


# Keys that carry paid resource entries in the wild. There is no spec for the
# well-known descriptor, so this is an observed list, not a standard one.
# `resources`/`endpoints` stay first so probe order does not change; `accepts`
# covers a descriptor shaped like a 402 body, whose entries name their URL in `resource`.
_RESOURCE_CONTAINERS = ("resources", "endpoints", "items", "routes", "tools",
                        "services", "paidTools", "products", "accepts")


def _entry_url(entry: dict, base: str) -> str:
    """Absolute URL for one advertised resource entry.

    x402 v2 turned `resource` into an object ({url, description, mimeType}),
    so stringifying it yielded a dict repr and the entry was dropped whole.
    """
    out = ""
    for key in ("url", "endpoint", "resource", "path"):
        raw = entry.get(key)
        if isinstance(raw, dict):
            raw = raw.get("url") or raw.get("uri")
        raw = str(raw or "").strip()
        if raw:
            out = raw
            break
    if out.startswith("/"):
        out = base.rstrip("/") + "/" + out.lstrip("/")
    return out

def _advertised_entries(doc: Any) -> list:
    """Resource entries a descriptor advertises, top-level or network-scoped.

    Some manifests leave the top level empty and hang the paid endpoints off a
    per-network block instead, so we never learned which URL to probe and the
    listing kept its price and payTo blank. Only a live, non-testnet block is
    read; the address itself still comes from the endpoint's real 402 reply.
    """
    if isinstance(doc, list):
        # Some manifests are a bare array of resource entries.
        return list(doc)
    if not isinstance(doc, dict):
        return []
    # A descriptor may fill both keys with different entries, so picking the
    # first non-empty one silently dropped the other list.
    top: list = []
    for key in _RESOURCE_CONTAINERS:
        block = doc.get(key)
        if isinstance(block, dict):
            block = list(block.values())
        if isinstance(block, list):
            top.extend(block)
    if top:
        return top

    out: list = []
    for block in doc.values():
        # A network block is identified by carrying a chain id, not by its key,
        # so this does not depend on one publisher's naming.
        if not isinstance(block, dict) or not block.get("network"):
            continue
        if block.get("enabled") is False:
            continue
        net = str(block.get("network")).lower()
        if (net in _TESTNET_CHAIN_IDS or "sepolia" in net
                or "devnet" in net or "testnet" in net):
            continue
        items = (block.get("products") or block.get("resources")
                 or block.get("endpoints"))
        if isinstance(items, dict):
            items = list(items.values())
        if not isinstance(items, list):
            continue
        for it in items:
            if isinstance(it, str):
                out.append(it)
            elif isinstance(it, dict):
                url = _entry_url(it, "")
                if url:
                    entry = dict(it)
                    entry["url"] = url
                    out.append(entry)
    return out


def _extract_payment(obj: Any) -> dict[str, Any] | None:
    """Pull asset/network/amount/payTo out of an accepts[] / requirements body."""
    accepts = None
    if isinstance(obj, list):
        # Some descriptors are a bare array of resource entries, each carrying
        # its own accepts[].
        for item in obj:
            got = _extract_payment(item) if isinstance(item, dict) else None
            if got:
                return got
        return None
    if isinstance(obj, dict):
        accepts = (obj.get("accepts") or obj.get("paymentRequirements")
                   or obj.get("payment_requirements"))
        if accepts is None and ("payTo" in obj or "maxAmountRequired" in obj):
            accepts = [obj]
        # well-known descriptors nest accepts[] inside endpoints[]
        if accepts is None and isinstance(obj.get("endpoints"), list):
            for ep in obj["endpoints"]:
                if isinstance(ep, dict) and isinstance(ep.get("accepts"), list) and ep["accepts"]:
                    accepts = ep["accepts"]
                    break
        # Bazaar discovery responses wrap resources in items[]. Each item has
        # its own accepts[] array.
        if accepts is None and isinstance(obj.get("items"), list):
            for item in obj["items"]:
                if isinstance(item, dict) and isinstance(item.get("accepts"), list) and item["accepts"]:
                    accepts = item["accepts"]
                    break
        # A few manifests hang the requirements off a top-level "payment" key.
        if accepts is None and isinstance(obj.get("payment"), (dict, list)):
            got = _extract_payment(obj["payment"])
            if got:
                return got
    if not isinstance(accepts, list) or not accepts:
        return None
    normalized_accepts: list[dict[str, Any]] = []

    def collect(items, depth=0):
        if depth > 3 or len(normalized_accepts) >= 10:
            return
        for item in items:
            if not isinstance(item, dict):
                continue
            nested = item.get("accepts")
            if "scheme" not in item and isinstance(nested, list):
                collect(nested, depth + 1)
            else:
                compact = {
                    key: item.get(key)
                    for key in (
                        "scheme", "network", "chain", "amount",
                        "maxAmountRequired", "price", "asset", "currency",
                        "payTo", "pay_to", "maxTimeoutSeconds", "facilitator",
                    )
                    if item.get(key) not in (None, "")
                }
                extra = item.get("extra")
                if isinstance(extra, dict):
                    compact_extra = {
                        key: extra.get(key)
                        for key in ("name", "version", "feePayer")
                        if extra.get(key) not in (None, "")
                    }
                    if compact_extra:
                        compact["extra"] = compact_extra
                normalized_accepts.append(compact)
            if len(normalized_accepts) >= 10:
                break

    collect(accepts)
    if not normalized_accepts:
        return None

    def from_accept(accept: dict[str, Any]) -> dict[str, Any]:
        amount_raw = (accept.get("maxAmountRequired") or accept.get("amount")
                      or accept.get("price"))
        stablecoin = _stablecoin_metadata(accept)
        price_usdc = _bazaar_price_usd(accept)
        if price_usdc is None:
            price_usdc = _declared_price_usd(accept, obj)
        return {
            "scheme": accept.get("scheme"),
            "network": accept.get("network") or accept.get("chain"),
            "asset": accept.get("asset") or accept.get("currency") or "USDC",
            "amount_raw": amount_raw,
            "max_amount_usdc": price_usdc,
            "currency": stablecoin[0] if stablecoin else None,
            "pay_to": accept.get("payTo") or accept.get("pay_to"),
            "facilitator": accept.get("facilitator"),
        }

    candidates = [from_accept(item) for item in normalized_accepts]
    primary = next((item for item in candidates if _valid_payment(item)),
                   candidates[0])
    if primary["max_amount_usdc"] is None:
        # The accepts are ways to pay for one call: where the first is in a token without a known
        # USD value, another in a stablecoin still says what the call costs.
        primary["max_amount_usdc"] = next(
            (item["max_amount_usdc"] for item in candidates
             if item["max_amount_usdc"] is not None and _valid_payment(item)), None)
    networks: list[Any] = []
    for item in normalized_accepts:
        network = item.get("network") or item.get("chain")
        if (_mainnet_family(network) is not None
                and network not in networks):
            networks.append(network)
    return {
        **primary,
        "networks": networks,
        "accepts": normalized_accepts,
        "facilitator": (primary.get("facilitator")
                        or (obj.get("facilitator")
                            if isinstance(obj, dict) else None)),
    }


def _decode_payment_required_header(headers: Any) -> dict[str, Any] | None:
    """Decode an x402 v2 PAYMENT-REQUIRED header, case-insensitively."""
    value = None
    if headers:
        try:
            value = headers.get("PAYMENT-REQUIRED") or headers.get("payment-required")
        except AttributeError:
            value = None
    if not value:
        return None
    try:
        encoded = str(value).strip()
        encoded += "=" * (-len(encoded) % 4)
        decoded = base64.b64decode(encoded, altchars=b"-_", validate=True)
        obj = json.loads(decoded)
    except (ValueError, TypeError, json.JSONDecodeError):
        return None
    if not isinstance(obj, dict) or obj.get("x402Version") != 2:
        return None
    return obj


def _challenge_payment(response, url: str,
                       same_origin: bool = False) -> dict[str, Any] | None:
    """Payment terms of a 402 challenge for `url`.

    By default the challenge must name `url` itself. With `same_origin` a
    challenge naming another resource of the same origin also counts: sellers
    behind one dispatcher answer POST /sentiment with resource
    /task?task=sentiment. Only used for resources the origin's own descriptor
    advertises, so a relay naming a foreign host is still refused.
    """
    header_obj = _decode_payment_required_header(response.headers)
    header_payment = (_extract_payment(header_obj)
                      if header_obj is not None else None)
    if (_valid_payment(header_payment)
            and _challenge_matches_url(header_obj, url, same_origin)):
        return header_payment
    body = _parse_json_body(response.content, url)
    body_payment = _extract_payment(body) if body is not None else None
    return (body_payment if _valid_payment(body_payment)
            and _challenge_matches_url(body, url, same_origin) else None)


def challenge_facts(response) -> dict[str, Any]:
    """The x402 version, resource description and service name a 402 challenge states:
    the v2 PAYMENT-REQUIRED header first, then a JSON body (v2 `resource.description`
    and `resource.serviceName`, v1 `accepts[].description`). Keys are present only when
    stated."""
    facts: dict[str, Any] = {}
    try:
        header = _decode_payment_required_header(getattr(response, "headers", None))
        content = getattr(response, "content", None) or b""
        body = _parse_json_body(content) if content else None
    except Exception:  # noqa: BLE001 - an extra on a health verdict, never its cause
        return facts
    for obj in (header, body):
        if not isinstance(obj, dict):
            continue
        version = obj.get("x402Version")
        if isinstance(version, str) and version.strip().isdigit():
            version = int(version)
        if "x402_version" not in facts and type(version) is int and 1 <= version <= 9:
            facts["x402_version"] = version
        resource = obj.get("resource")
        text = resource.get("description") if isinstance(resource, dict) else None
        if not (isinstance(text, str) and text.strip()):
            accepts = obj.get("accepts") if isinstance(obj.get("accepts"), list) else []
            text = next((a["description"] for a in accepts if isinstance(a, dict)
                         and isinstance(a.get("description"), str)
                         and a["description"].strip()), None)
        if "description" not in facts and isinstance(text, str) and text.strip():
            facts["description"] = text.strip()[:600]
        name = resource.get("serviceName") if isinstance(resource, dict) else None
        if "service_name" not in facts and isinstance(name, str) and name.strip():
            facts["service_name"] = " ".join(name.split())[:120]
        if "bazaar" not in facts:
            from . import bazaar
            declared = bazaar.extract(obj)
            if declared:
                facts["bazaar"] = declared
    return facts


def _challenge_matches_url(obj: Any, url: str, same_origin: bool = False) -> bool:
    resources: list[str] = []

    def collect(value, depth=0):
        if depth > 3 or len(resources) >= 10:
            return
        if isinstance(value, dict):
            resource = value.get("resource")
            if isinstance(resource, dict):
                resource = resource.get("url") or resource.get("uri")
            if isinstance(resource, str) and resource.strip():
                resources.append(resource.strip())
            for key in ("accepts", "paymentRequirements", "payment_requirements"):
                nested = value.get(key)
                if isinstance(nested, list):
                    collect(nested, depth + 1)
        elif isinstance(value, list):
            for item in value:
                collect(item, depth + 1)

    def named(resource):
        # The resource as the URL that was asked writes it: resolved when
        # relative, and https when the seller, behind a proxy that ends TLS,
        # built it from the plain-HTTP request it saw.
        try:
            resource = urljoin(url, resource)
        except ValueError:
            return resource
        if url[:8].lower() == "https://" and resource[:7].lower() == "http://":
            resource = "https://" + resource[7:]
        return resource

    collect(obj)
    if same_origin:
        return not resources or all(
            _same_origin(named(resource), url) for resource in resources
        )
    return not resources or all(_same_route(named(resource), url) for resource in resources)


def _same_route(resource: str, url: str) -> bool:
    """The address a 402 names is the one asked: same scheme, host, port and path (one trailing slash
    aside), and the same query or none on one side. A seller names /pay for /pay?server=..., or adds its
    own ?request_id= (2026-12-25)."""
    a, b = urlparse(_endpoint_url_key(resource)), urlparse(_endpoint_url_key(url))
    return (bool(a.netloc)
            and (a.scheme, a.netloc, a.path.rstrip("/"), a.params) == (b.scheme, b.netloc, b.path.rstrip("/"), b.params)
            and (a.query == b.query or not a.query or not b.query))


# Live quotes: the 402 an advertised resource answers right now. Many listings
# share one origin and one descriptor, so a reverify pass would send the same
# unpaid probes once per listing; within memoised_quotes() they are memoised.
# Outside it (submissions, owner checks) every probe is fresh.
_QUOTE_CACHE_TTL = _WK_CACHE_TTL
_QUOTE_CACHE_MAX = 4096
# Advertised resources asked per listing. Hermes lists 16; a cap of 10 missed
# its cheapest task and narrowed the span.
LIVE_QUOTE_MAX = 30
_QUOTE_CACHE: dict[str, tuple[float, int, Any, dict | None]] = {}
_QUOTE_CACHE_LOCK = threading.Lock()
_QUOTE_CACHE_ON = 0


class memoised_quotes:
    """Context manager: memoise live quotes for the duration (one pass)."""

    def __enter__(self):
        global _QUOTE_CACHE_ON
        with _QUOTE_CACHE_LOCK:
            _QUOTE_CACHE_ON += 1
        return self

    def __exit__(self, *exc):
        global _QUOTE_CACHE_ON
        with _QUOTE_CACHE_LOCK:
            _QUOTE_CACHE_ON -= 1
            if not _QUOTE_CACHE_ON:
                _QUOTE_CACHE.clear()
        return False


def _live_quote(client, method: str, url: str, origin: str,
                probe_body: Any = None) -> tuple[int, Any, dict | None, dict]:
    """(status, response or None, payment or None, facts) for one advertised resource.

    Unpaid GET, or POST with the descriptor's own probe_body. `facts` is what a
    valid quote states about the resource (challenge_facts), read once so the
    listings of one origin share it within a pass. Raises like
    _request_same_origin (UnsafeURL, transport errors); those are not cached.
    """
    key = json.dumps([method, url, probe_body], sort_keys=True, default=str)
    now = time.monotonic()
    with _QUOTE_CACHE_LOCK:
        cache_on = _QUOTE_CACHE_ON > 0
        hit = _QUOTE_CACHE.get(key) if cache_on else None
        if hit is not None and now - hit[0] <= _QUOTE_CACHE_TTL:
            return hit[1:]
    if method == "GET":
        r = _request_same_origin(client, "GET", url, origin)
    else:
        r = _request_same_origin(client, "POST", url, origin, json_body=probe_body)
    pay = _challenge_payment(r, url, same_origin=True) if r.status_code == 402 else None
    pay = pay if _valid_payment(pay) else None
    facts: dict[str, Any] = {}
    if pay:
        try:
            facts = challenge_facts(r)
        except Exception:  # noqa: BLE001 - an extra on a quote, never a reason to lose it
            facts = {}
    out = (r.status_code, r, pay, facts)
    if not cache_on:
        return out
    with _QUOTE_CACHE_LOCK:
        if len(_QUOTE_CACHE) >= _QUOTE_CACHE_MAX:
            cutoff = now - _QUOTE_CACHE_TTL
            for k in [k for k, v in _QUOTE_CACHE.items() if v[0] < cutoff]:
                _QUOTE_CACHE.pop(k, None)
            if len(_QUOTE_CACHE) >= _QUOTE_CACHE_MAX:
                _QUOTE_CACHE.clear()
        _QUOTE_CACHE[key] = (now, *out)
    return out


def _plain_words(text) -> str:
    return " ".join(str(text or "").lower().split())


def _quoted_descriptions(live_quotes) -> dict[tuple[str, str], str]:
    """What each resource's own 402 says it is: (exact URL, method) -> description.

    From verify_x402's live_quotes. A text that two or more addresses of the
    origin answer with describes the seller, not the route ("NovaForge x402
    data endpoint" on every route), so it is left out.
    """
    said: dict[tuple[str, str], str] = {}
    where: dict[str, set[str]] = {}
    for quote in live_quotes or []:
        text = quote.get("description") if isinstance(quote, dict) else None
        if not (isinstance(text, str) and text.strip()):
            continue
        key = (_bazaar_mod.key(quote.get("url")), str(quote.get("method") or "GET").upper())
        if key[0] and key not in said:
            said[key] = text.strip()
            where.setdefault(_plain_words(text), set()).add(key[0])
    return {key: text for key, text in said.items() if len(where[_plain_words(text)]) == 1}


def _quoted_terms(live_quotes) -> dict[tuple[str, str], list]:
    """The payment terms each resource's own 402 asked for: (exact URL, method) -> accepts.

    From verify_x402's live_quotes; every resource that quoted has an entry, an
    empty list when its terms were not kept.
    """
    terms: dict[tuple[str, str], list] = {}
    for quote in live_quotes or []:
        if not isinstance(quote, dict):
            continue
        key = (_bazaar_mod.key(quote.get("url")), str(quote.get("method") or "GET").upper())
        if key[0] and key not in terms:
            accepts = quote.get("accepts")
            terms[key] = [a for a in accepts if isinstance(a, dict)] if isinstance(accepts, list) else []
    return terms


# A declared request body is kept with its route, and shown as the route's example, up to this size.
EXAMPLE_BODY_MAX = 2048


def _example_body(body):
    """`body` as stored JSON when it is an object small enough to show, else None."""
    if not isinstance(body, dict):
        return None
    try:
        encoded = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError):
        return None
    return json.loads(encoded) if len(encoded.encode("utf-8")) <= EXAMPLE_BODY_MAX else None


def _quoted_bodies(live_quotes) -> dict[tuple[str, str], dict]:
    """The declared body each POST resource quoted for: (exact URL, "POST") -> body.

    From verify_x402's live_quotes: the body its descriptor entry declares (probe_body, or the
    bazaar example), kept only where the unpaid request that carried it was answered with the
    route's 402.
    """
    bodies: dict[tuple[str, str], dict] = {}
    for quote in live_quotes or []:
        if not isinstance(quote, dict) or str(quote.get("method") or "").upper() != "POST":
            continue
        body = _example_body(quote.get("probe_body"))
        key = (_bazaar_mod.key(quote.get("url")), "POST")
        if body is not None and key[0] and key not in bodies:
            bodies[key] = body
    return bodies


def _quoted_by_post(terms: dict) -> dict:
    """Payment terms of the address being verified, marked as the answer to an empty POST.

    Often nothing else names its method: the call example of 156 listings that quote on POST alone
    showed a GET, which their address does not answer with a price (2026-12-30).
    """
    return {**terms, "method": "POST"}


def _may_take_post(response) -> bool:
    """False only when a 405 names the methods it allows and POST is not one of them."""
    if response.status_code != 405:
        return True
    allowed = [m.strip().upper() for m in str(response.headers.get("allow") or "").split(",") if m.strip()]
    return not allowed or "POST" in allowed


def _own_words(descriptor_text, quoted_text):
    """The description to show for a paid resource, and whether it is the 402's.

    The 402 is what the resource states when it asks for payment, read today;
    the descriptor is the seller's catalogue and can lag behind it (HumanMirror,
    2026-12-18: the descriptor still promised general JSON repair, the route's
    402 said trailing commas only). So the 402's words win, unless the
    descriptor already says them: then its fuller text stays.
    """
    if not quoted_text:
        return descriptor_text, False
    said = _plain_words(quoted_text).rstrip(" .")
    if not said or (descriptor_text and said in _plain_words(descriptor_text)):
        return descriptor_text, False
    return quoted_text, True


def fetch_wellknown_resources(url: str, well_known: str | None = None,
                              live_quotes: list | None = None) -> dict[str, Any]:
    """Read an origin's x402 descriptor and list every paid resource it advertises.

    Submitters register one URL, but a manifest routinely advertises several paid
    endpoints. Handles the shapes seen in the wild: `resources` as bare URL
    strings, as objects (`url`/`resource` + optional `method`/`accepts`), and
    manifests with no resource list at all (falls back to the submitted URL).

    `live_quotes` (verify_x402) carries what the resources' own 402s say today;
    a resource quoted there is described in those words (see _own_words) and
    its sample says so with "description_source": "402". A resource whose
    descriptor entry gives no payment terms shows the ones its 402 asked for
    ("accepts_source": "402"), and an entry that names no method shows POST
    when only its POST quoted.

    Returns {"well_known_url", "resource_count", "resource_samples"}.
    """
    parsed = urlparse(url if "//" in url else "https://" + url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    candidates = ([well_known] if well_known and _same_origin(well_known, origin)
                  else []) + [
        origin + "/.well-known/x402",
        origin + "/.well-known/x402.json",
    ]

    doc = None
    wk_url = None
    seen = set()
    try:
        with public_http.client(
            timeout=_VERIFY_TIMEOUT, follow_redirects=False,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
            for wk in candidates:
                if not wk or wk in seen:
                    continue
                seen.add(wk)
                _st, obj = fetch_well_known(c, wk, expected_origin=origin)
                if _st != 200 or obj is None:
                    continue
                if isinstance(obj, (dict, list)) and _advertised_entries(obj):
                    doc, wk_url = obj, wk
                    break
    except Exception:  # noqa: BLE001 - provenance extras never break a listing
        doc = None

    samples: list[dict[str, Any]] = []
    text_entries: list[dict[str, Any]] = []
    prices: list[float] = []
    listed: dict[str, dict[str, Any]] = {}
    # Some manifests list paid endpoints under `endpoints` with a
    # relative `path` instead of a `resources` array of URLs.
    _meta = doc if isinstance(doc, dict) else {}
    doc_base = str(_meta.get("baseUrl") or "").strip() or origin
    if not _same_origin(doc_base, origin):
        doc_base = origin
    advertised = _advertised_entries(doc)
    advertised_total = 0
    said = _quoted_descriptions(live_quotes)
    quoted = _quoted_terms(live_quotes)
    bodies = _quoted_bodies(live_quotes)
    for res in advertised:
        if isinstance(res, str):
            res_url, method, accepts, desc = res.strip(), None, None, None
            # "GET /v1/quote" is a method plus a baseUrl-relative path.
            # verify_x402 below already understood this shape; this parser
            # did not, so every such descriptor scored as zero resources.
            parts = res_url.split(None, 1)
            if len(parts) == 2 and parts[0].upper() in (
                    "GET", "POST", "PUT", "PATCH", "DELETE"):
                method, res_url = parts[0].upper(), parts[1].strip()
            if res_url.startswith("/"):
                res_url = doc_base.rstrip("/") + res_url
        elif isinstance(res, dict):
            res_url = _entry_url(res, doc_base)
            method = res.get("method")
            accepts = res.get("accepts") if isinstance(res.get("accepts"), list) else None
            desc = res.get("description") or res.get("name")
        else:
            continue
        if (not res_url.startswith("http")
                or not _same_origin(res_url, origin)):
            continue
        # The sample cap below is a storage limit; a price span derived from
        # only the first 50 entries understated the maximum by up to 15x.
        for _acc in (accepts or []):
            if isinstance(_acc, dict):
                _usd = _bazaar_price_usd(_acc)
                if _usd is not None:
                    prices.append(_usd)
        named = str(method).upper() if method else None
        first = listed.get(res_url)
        if first is not None:
            # One URL is often listed twice: a plain entry plus a fuller copy of
            # it. Keeping only the first left the resource with no payment terms
            # at all, and without what the copy says of it (Plutonus, 2026-12-21:
            # two bare addresses under `resources`, the same two under `endpoints`
            # with method, description and probe_body: the route was shown with no
            # description and could not be found by what it does). The copy fills
            # what neither the first entry nor the route's own 402 gives; its words
            # not when the two entries name different methods, which are two calls.
            if accepts and not first["copy_accepts"]:
                first["copy_accepts"] = accepts
            if named and not first["copy_method"]:
                first["copy_method"] = named
            if desc and not first["copy_desc"] and not (
                    named and first["method"] and named != first["method"]):
                first["copy_desc"] = desc
            continue
        listed[res_url] = {"method": named, "accepts": accepts, "desc": desc,
                           "copy_accepts": None, "copy_method": None, "copy_desc": None}
    for res_url, entry in listed.items():
        method, accepts, desc = entry["method"], entry["accepts"], entry["desc"]
        advertised_total += 1
        res_key = _bazaar_mod.key(res_url)
        if not method and (res_key, "GET") not in quoted:
            if (res_key, "POST") in quoted:
                # The entry names no method: GET was asked first, a guess, and only the POST quoted.
                method = "POST"
            elif entry["copy_method"]:
                method = entry["copy_method"]
        asked = (res_key, str(method or "GET").upper())
        desc, from_402 = _own_words(desc, said.get(asked) if said else None)
        desc = desc or entry["copy_desc"]
        text_entries.append({"url": res_url, "description": desc})
        # Cap what we store, not what we count.
        if len(samples) >= 50:
            continue
        sample: dict[str, Any] = {"url": res_url, "kind": "x402-resource"}
        if method:
            sample["method"] = str(method).upper()
        if desc:
            sample["description"] = str(desc)[:600 if from_402 else 300]
        if from_402:
            sample["description_source"] = "402"
        if accepts:
            sample["accepts"] = accepts[:5]
        elif quoted.get(asked):
            sample["accepts"] = quoted[asked][:5]
            sample["accepts_source"] = "402"
        elif entry["copy_accepts"]:
            sample["accepts"] = entry["copy_accepts"][:5]
        # A POST route that wants input before it quotes answers a bare request with an input
        # error: the call shown for it needs the body its descriptor declares (Plutonus,
        # 2026-12-21: /v1/douyin-scraper says 400 to an empty POST and 402 to its probe_body).
        if asked in bodies:
            sample["probe_body"] = bodies[asked]
        samples.append(sample)

    if not samples:
        # Keep one sample so the service card still has something callable,
        # but do not let it count as an advertised resource.
        samples = [{"url": url, "kind": "x402-resource"}]

    return {
        "well_known_url": wk_url or (origin + "/.well-known/x402"),
        "descriptor_observed": doc is not None,
        "resource_count": advertised_total,
        "resource_samples": samples,
        "resources_text": _db_resources_text(text_entries),
        "price_min": min(prices) if prices else None,
        "price_max": max(prices) if prices else None,
        # How the descriptor names the service and who it pays; reverify uses
        # name/description only for a listing paying that same address.
        "service_name": _short_text(_meta.get("name") or _meta.get("serviceName")
                                    or _meta.get("title"), 200),
        "service_description": _short_text(_meta.get("description"), 2000),
        "service_payto": _short_text(_meta.get("payTo") or _meta.get("receiver")
                                     or _meta.get("pay_to"), 120),
    }


def _short_text(value, limit):
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value if 0 < len(value) <= limit else None


def verify_x402(url: str, well_known: str | None = None, *, ask_post: bool = True) -> dict[str, Any]:
    """Machine-verify whether `url` exposes a real x402 service.

    Returns {"status": "verified"|"rejected"|"uncertain",
             "evidence": [str, ...], "payment": {...}|None,
             "verified_url": str|None}.

    `verified_url` is the URL that actually returned a valid payment challenge.
    It can differ from `url` when an MCP/A2A endpoint shares an origin with a
    separate paid REST resource advertised by the descriptor.

    `endpoint_http`, when `url` itself was asked: {"get": status} and, when
    the unpaid empty POST was sent, {"post": status}. The evidence sentences
    do not always carry the status ("no 402 challenge from endpoint").

    `ask_post`: whether `url` is asked by POST as well when it answers GET with
    a page, a description or a refusal and nothing has quoted. Off for the MCP and A2A
    endpoints of the daily pass: 87,000 addresses that are not paid resources.

    `live_quotes`: what the advertised resources and `url` itself ask for now;
    `live_quotes_complete`: whether that is everything the descriptor lists.
    """
    evidence: list[str] = []
    payment: dict[str, Any] | None = None
    verified_url: str | None = None
    net_error = False
    endpoint_http: dict[str, int] = {}
    docs_seen: list[Any] = []
    advertised_targets: list[tuple[str, str, dict | None]] = []
    method_named_targets: list[tuple[str, str, dict | None]] = []  # those whose entry names its method
    examples: dict[str, dict] = {}  # url -> the body its entry shows in a bazaar extension (no probe_body)
    declared: dict[str, dict] = {}
    live_quotes: list[dict[str, Any]] = []
    # False when some advertised resource could not be quoted (cap, no
    # probe_body, network error): the quotes then cover only part of the menu.
    quotes_complete = True

    def note_declared(response, target):
        found = challenge_facts(response).get("bazaar")
        if found:
            declared[_bazaar_mod.key(target)] = found

    def unsafe(exc: public_http.UnsafeURL) -> dict[str, Any]:
        return {"status": "rejected",
                "evidence": [f"unsafe URL blocked: {exc}"],
                "payment": None, "unsafe_url": str(exc)}

    url = (url or "").strip()
    parsed = urlparse(url if "//" in url else "https://" + url)
    if parsed.scheme not in ("http", "https"):
        return {"status": "rejected", "evidence": ["url scheme not http(s)"],
                "payment": None}
    host = parsed.hostname or ""
    safety = _host_safety(host)
    if safety == "private":
        return {"status": "rejected",
                "evidence": [f"host resolves to a private/loopback address: {host!r}"],
                "payment": None}
    if safety == "unresolvable":
        return {"status": "uncertain",
                "evidence": [f"host did not resolve (transient DNS or dead host): {host!r}"],
                "payment": None}

    origin = f"{parsed.scheme}://{parsed.netloc}"
    own_key = _endpoint_url_key(url)
    wk_candidates = []
    if well_known and _same_origin(well_known, origin):
        wk_candidates.append(well_known)
    wk_candidates += [origin + "/.well-known/x402",
                      origin + "/.well-known/x402.json"]

    with public_http.client(
            timeout=_VERIFY_TIMEOUT, follow_redirects=False,
            headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        # --- 1. well-known descriptor ---
        seen_wk = set()
        for wk in wk_candidates:
            if not wk or wk in seen_wk:
                continue
            seen_wk.add(wk)
            try:
                _st, obj = fetch_well_known(c, wk, expected_origin=origin)
            except public_http.UnsafeURL:
                continue  # leads off the site: no descriptor of this site (see step 2)
            if _st == 0:
                net_error = True
                continue
            if _st == 200:
                if obj is None:
                    continue
                if isinstance(obj, (dict, list)):
                    docs_seen.append(obj)
                if _looks_like_x402(obj):
                    evidence.append(f"well-known x402 descriptor at {wk} (200, x402 markers)")

        # --- 1b. resources advertised by the descriptor ---
        # A minimal manifest may carry no x402 marker at all (just a list of
        # resource URLs). The resources themselves are the evidence: probe them
        # for a real 402 rather than widening the marker list, which would make
        # any JSON with a "resources" key look like an x402 service.
        # Descriptor URLs are untrusted metadata. A URL becomes verified only
        # after public_http reaches it and receives a parseable 402 challenge.
        if docs_seen:
            from .ingestion import is_url_template
            probed_402 = False
            # The first resource that quotes is the verified address, unless it
            # is a route template (/score/{address}) and a later one is not.
            template_pick = False
            # The address being verified, when the descriptor advertises it and it
            # quotes, is the verified address wherever it stands in the list. A
            # listing at a paid POST route its descriptor names second was verified
            # "through" the first route, so the daily pass took it for a listing at a
            # free address and left its payment terms and price span unread (86 of
            # the 93 such listings read on 2026-12-21; Plutonus kept one route's
            # fixed price as the price of both its routes).
            own_pick = False
            for descriptor in docs_seen:
                entries = _advertised_entries(descriptor)
                if len(entries) > LIVE_QUOTE_MAX:
                    quotes_complete = False
                for res in entries[:LIVE_QUOTE_MAX]:
                    method_named = False
                    if isinstance(res, str):
                        res_url, res_method, probe_body = res.strip(), "GET", None
                        parts = res_url.split(None, 1)
                        if len(parts) == 2 and parts[0].upper() in (
                                "GET", "POST", "PUT", "PATCH", "DELETE"):
                            res_method, res_url = parts[0].upper(), parts[1].strip()
                            method_named = True
                        if res_url.startswith("/"):
                            base = (descriptor.get("baseUrl")
                                    if isinstance(descriptor, dict) else None)
                            res_url = str(base or origin).rstrip("/") + res_url
                    elif isinstance(res, dict):
                        base = (descriptor.get("baseUrl")
                                if isinstance(descriptor, dict) else None)
                        res_url = _entry_url(res, str(base or origin))
                        res_method = str(res.get("method") or "GET").upper()
                        method_named = bool(res.get("method"))
                        probe_body = (res.get("probe_body")
                                      if isinstance(res.get("probe_body"), dict)
                                      else None)
                    else:
                        continue
                    if (not res_url.startswith(("http://", "https://"))
                            or not _same_origin(res_url, origin)):
                        continue
                    if probe_body is None and isinstance(res, dict):
                        example = _bazaar_example(res)
                        if example is not None:
                            examples.setdefault(res_url, example)
                    target = (res_url, res_method, probe_body)
                    if target not in advertised_targets:
                        advertised_targets.append(target)
                        if method_named:
                            method_named_targets.append(target)
            # Every advertised resource is asked for its live quote (up to
            # LIVE_QUOTE_MAX): a seller pricing per task states the prices only
            # in these 402s, and they outrank any directory's stored copy.
            if len(advertised_targets) > LIVE_QUOTE_MAX:
                quotes_complete = False

            def targets_to_ask():
                yield from advertised_targets[:LIVE_QUOTE_MAX]
                # An entry that names no method is asked with GET: a guess. When
                # the allowance went on such entries and none of them quoted, the
                # entries beyond it that do name their method get one allowance of
                # their own. Trading AI (2026-12-15) listed 31 bare addresses in
                # /.well-known/x402 and the same 31 as POST in /.well-known/x402.json:
                # every GET answered 200 and no POST was ever asked.
                if not probed_402:
                    yield from [t for t in advertised_targets[LIVE_QUOTE_MAX:]
                                if t in method_named_targets][:LIVE_QUOTE_MAX]

            for res_url, res_method, probe_body in targets_to_ask():
                if res_method not in ("GET", "POST"):
                    quotes_complete = False
                    continue
                # A POST resource without a declared probe body is asked with an
                # empty one: unpaid and without input, it only reaches the 402.
                undeclared = res_method == "POST" and probe_body is None
                try:
                    status, r, challenge, facts = _live_quote(
                        c, res_method, res_url, origin, {} if undeclared else probe_body)
                except public_http.UnsafeURL:
                    quotes_complete = False
                    continue
                except Exception:
                    net_error = True
                    quotes_complete = False
                    continue
                answered = 200 <= status < 300
                if (res_method == "GET" and (answered or status in (404, 405, 501))
                        and (res_url, res_method, probe_body) not in method_named_targets
                        and _may_take_post(r)
                        and not any(t[0] == res_url and t[1] == "POST" for t in advertised_targets)):
                    # The entry named no method, so GET was a guess. A paid resource that takes
                    # only POST answers it like this (Hidden Price, 2026-12-19: five of its ten
                    # bare addresses said "405, Allow: POST, HEAD"; their prices, 0.004 to 3
                    # USDC, were missing from a span shown as 0.008 to 0.1), or with a free
                    # description of itself (Satport, 2026-12-29: all four). It gets the one
                    # unpaid empty POST the registered address gets below. The answer counts
                    # when it is a quote, or an input error where GET found nothing; otherwise
                    # the GET answer stands.
                    try:
                        again = _live_quote(c, "POST", res_url, origin,
                                            {} if probe_body is None else probe_body)
                    except public_http.UnsafeURL as exc:
                        if not answered:
                            return unsafe(exc)
                        again = None
                    except Exception:
                        quotes_complete = False
                        if not answered:
                            net_error = True
                            continue
                        again = None
                    if again and ((again[0] == 402 and again[2] is not None)
                                  or (not answered and _input_error(again[1]))):
                        status, r, challenge, facts = again
                        res_method, undeclared = "POST", probe_body is None
                if undeclared and _input_error(r) and res_url in examples:
                    # It wants input before it quotes: asked once more with the example body of
                    # its entry (Ferryman, 2026-12-25). Only a quote counts.
                    try:
                        again = _live_quote(c, "POST", res_url, origin, examples[res_url])
                    except public_http.UnsafeURL as exc:
                        return unsafe(exc)
                    except Exception:
                        net_error = True
                    else:
                        if again[0] == 402 and again[2] is not None:
                            status, r, challenge, facts = again
                            probe_body, undeclared = examples[res_url], False
                if undeclared and (status != 402 or challenge is None):
                    quotes_complete = False
                if res_method == "POST" and _input_error(r):
                    evidence.append(
                        f"advertised resource {res_url} answers an unpaid POST with {status}: "
                        f"it checks its input before asking for payment")
                if status != 402 or challenge is None:
                    continue
                quote = {
                    "url": res_url, "method": res_method,
                    "amount_usdc": challenge.get("max_amount_usdc"),
                    "pay_to": challenge.get("pay_to"),
                    "network": challenge.get("network"),
                }
                # What the resource says about itself while asking for payment: its
                # description and how to call it. Kept for every resource that quotes,
                # not only the one that becomes the verified address.
                if facts.get("description"):
                    quote["description"] = facts["description"]
                if facts.get("bazaar"):
                    declared[_bazaar_mod.key(res_url)] = facts["bazaar"]
                # Its payment terms as asked for: a descriptor of bare addresses carries none,
                # and the listing page prices each resource from its own terms.
                if isinstance(challenge.get("accepts"), list) and challenge["accepts"]:
                    quote["accepts"] = challenge["accepts"][:5]
                # The body the descriptor declares for an unpaid request, when this quote is
                # the answer to it: the seller's own example of calling the route.
                if res_method == "POST" and probe_body is not None:
                    kept = _example_body(probe_body)
                    if kept is not None:
                        quote["probe_body"] = kept
                live_quotes.append(quote)
                is_template = is_url_template(res_url)
                own = bool(own_key) and _endpoint_url_key(res_url) == own_key
                if own_pick or (probed_402 and not own
                                and not (template_pick and not is_template)):
                    continue
                payment = (_quoted_by_post(challenge) if own and res_method == "POST" and not probe_body
                           else challenge)
                evidence.append(
                    f"advertised resource {res_url} returns HTTP 402 "
                    f"with payment requirements")
                verified_url = res_url
                probed_402 = True
                template_pick = is_template
                own_pick = own

        # --- 2. endpoint 402 challenge ---
        # GET first. A paid resource that takes only POST answers GET with
        # 404/405 or with a free description of itself, so the registered URL
        # (never the origin) then gets one unpaid POST with an empty JSON body:
        # no input, so no work is done. After a description or a refusal only a 402 counts
        # (2026-12-29: 26 listings that are up and two refused submissions
        # charged on POST alone and were never seen asking for payment).
        # Only the registered URL itself is refused for leading off the site. A
        # root, an unknown path or a route that goes to the documentation on
        # another host is not followed and says nothing about the paid address
        # (TensorGrid, 2026-12-30: 10 of the 194 addresses refused for a redirect
        # verify when only their own counts, five of them listed and never priced).
        for target in (url, origin):
            if not target:
                continue
            asked_by = "GET"
            try:
                r = _request_same_origin(c, "GET", target, origin)
            except public_http.UnsafeURL as exc:
                if target == url and verified_url is None:
                    return unsafe(exc)
                continue
            except Exception:
                net_error = True
                continue
            if target == url:
                endpoint_http["get"] = r.status_code
            # GET alone says nothing of a route that is paid by POST: it may describe itself, want a login or an
            # input, or answer 402 without terms ("Use POST ..."). 2027-01-01: 38 listings quoted on POST only
            # after such a refusal and had never been seen asking for payment.
            described = ask_post and verified_url is None and (
                200 <= r.status_code < 300 or r.status_code in (400, 401, 403, 422)
                or r.status_code == 402 and not hosting_suspended(r)
                and not _valid_payment(_challenge_payment(r, url)))
            if target == url and (described or r.status_code in (404, 405, 501)) and not any(
                    t[0] == url and t[1] == "POST" for t in advertised_targets[:LIVE_QUOTE_MAX]):
                try:
                    rp = _request_same_origin(c, "POST", url, origin, json_body={})
                except public_http.UnsafeURL as exc:
                    if not described:
                        return unsafe(exc)
                    rp = None
                except Exception:
                    net_error = net_error or not described
                    rp = None
                if described and (rp is None or rp.status_code != 402):
                    rp = None  # the GET answer stands
                if rp is not None:
                    endpoint_http["post"] = rp.status_code
                if rp is not None and _input_error(rp):
                    evidence.append(
                        f"endpoint {url} answers GET with {r.status_code} and an unpaid empty "
                        f"POST with {rp.status_code}: it checks its input before asking for payment")
                elif rp is not None and rp.status_code == 402:
                    r, asked_by = rp, "POST"
                elif rp is not None:
                    evidence.append(
                        f"endpoint {url} answers GET with {r.status_code} and an unpaid empty "
                        f"POST with {rp.status_code}")
            if r.status_code == 402:
                challenge = _challenge_payment(r, target)
                if not _valid_payment(challenge):
                    evidence.append(
                        f"endpoint {target} returns HTTP 402 "
                        f"(no valid payment requirements)"
                    )
                    continue
                if _valid_payment(challenge):
                    note_declared(r, target)
                    evidence.append(f"endpoint {target} returns HTTP 402 with payment requirements")
                    if target == url:
                        verified_url = target
                        payment = _quoted_by_post(challenge) if asked_by == "POST" else challenge
                        if not any(_endpoint_url_key(q["url"]) == own_key for q in live_quotes):
                            # Its price was kept in the payment terms only: on 2026-12-29, 559
                            # listings of sites without a descriptor showed no price, and 141 one
                            # a directory had copied that is not what they charge.
                            if advertised_targets and not live_quotes:
                                quotes_complete = False
                            live_quotes.append({
                                "url": target, "method": asked_by,
                                "amount_usdc": challenge.get("max_amount_usdc"),
                                "pay_to": challenge.get("pay_to"),
                                "network": challenge.get("network"),
                                "accepts": (challenge.get("accepts") or [])[:5],
                            })
                    elif verified_url is None:
                        verified_url = target
                        payment = challenge
                else:
                    evidence.append(f"endpoint {target} returns HTTP 402 (no parseable accepts body)")
                break

    if evidence:
        # Conclusive only if we saw real x402 markers somewhere.
        conclusive = bool(verified_url and _valid_payment(payment))
        out = {"status": "verified" if conclusive else "uncertain",
               "evidence": evidence, "payment": payment,
               "verified_url": verified_url}
        if endpoint_http:
            out["endpoint_http"] = endpoint_http
        if declared:
            out["declared"] = declared
        if live_quotes:
            out["live_quotes"] = live_quotes
            out["live_quotes_complete"] = quotes_complete
        return out
    seen = {"endpoint_http": endpoint_http} if endpoint_http else {}
    if net_error:
        return {"status": "uncertain",
                "evidence": ["no x402 evidence; network errors during probe"],
                "payment": None, **seen}
    return {"status": "rejected",
            "evidence": ["no /.well-known/x402 and no 402 challenge from endpoint"],
            "payment": None, **seen}


def fetch_awesome_x402() -> list:
    out = []
    for tag, url in AWESOME_SOURCES:
        try:
            with httpx.Client(timeout=TIMEOUT, headers={"User-Agent": UA}) as c:
                r = c.get(url)
                r.raise_for_status()
                out.extend(_parse_awesome_md(r.text, tag))
        except Exception as e:
            log.warning("awesome %s fetch failed: %r", tag, e)
    return out



PAY_SKILLS_REPO = "solana-foundation/pay-skills"
PAY_SKILLS_API = f"https://api.github.com/repos/{PAY_SKILLS_REPO}/pulls"

# Map common payment network identifiers to friendly chain names.
_PAYSKILL_NETWORKS = {
    "eip155:8453": "base", "8453": "base", "base": "base",
    "eip155:84532": "base-sepolia", "84532": "base-sepolia",
    "eip155:1": "ethereum", "1": "ethereum", "ethereum": "ethereum",
    "eip155:137": "polygon", "137": "polygon", "polygon": "polygon",
    "solana": "solana",
}


def _payskill_chain(network: Any) -> list:
    if not network:
        return []
    key = str(network).strip().lower()
    return [_PAYSKILL_NETWORKS.get(key, key)]


def _parse_pay_md_from_diff(diff_text: str) -> dict | None:
    """Pull the YAML frontmatter of an *added* PAY.md out of a unified diff.

    pay-skills PRs add `providers/<org>/<name>/PAY.md` whose frontmatter carries
    name/title/description/category/service_url. We read only the added (`+`)
    lines between the first and second `---` fence of that file.
    """
    in_paymd = False
    seen_open = False
    collecting = False
    fm_lines: list[str] = []
    for ln in diff_text.splitlines():
        if ln.startswith("+++ ") and ln.rstrip().endswith("PAY.md"):
            in_paymd, seen_open, collecting, fm_lines = True, False, False, []
            continue
        if not in_paymd:
            continue
        if ln.startswith("diff --git") or ln.startswith("--- ") or ln.startswith("+++ "):
            break  # reached the next file in the diff; stop at first PAY.md
        if not ln.startswith("+"):
            continue
        content = ln[1:]
        if content.strip() == "---":
            if not seen_open:
                seen_open = collecting = True
                continue
            break  # closing fence
        if collecting:
            fm_lines.append(content)
    if not fm_lines:
        return None
    try:
        meta = yaml.safe_load("\n".join(fm_lines))
    except Exception:
        return None
    return meta if isinstance(meta, dict) else None


def fetch_pay_skills_prs() -> list:
    """Crawl OPEN pull requests on solana-foundation/pay-skills.

    These are *pre-launch* services (submitted but not yet merged into any live
    registry). Each candidate is machine-verified with verify_x402() and ONLY
    conclusively-verified x402 services are returned for listing; rejected or
    uncertain candidates are skipped (logged, never listed).
    """
    out: list = []
    headers = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    prs: list = []
    skipped = 0
    with httpx.Client(timeout=TIMEOUT, follow_redirects=True, headers=headers) as c:
        for page in range(1, 4):
            try:
                r = c.get(PAY_SKILLS_API,
                          params={"state": "open", "per_page": 100, "page": page})
            except Exception as e:
                log.warning("pay-skills: list PRs page %d failed: %r", page, e)
                break
            if r.status_code != 200:
                log.warning("pay-skills: list PRs page %d -> HTTP %d",
                            page, r.status_code)
                break
            batch = r.json()
            if not isinstance(batch, list) or not batch:
                break
            prs.extend(batch)
            if len(batch) < 100:
                break

        for pr in prs:
            num = pr.get("number")
            if not num:
                continue
            title = pr.get("title") or ""
            author = (pr.get("user") or {}).get("login")
            html_url = pr.get("html_url")
            created = pr.get("created_at")
            # .diff is served by codeload (no API rate limit)
            try:
                dr = c.get(f"https://github.com/{PAY_SKILLS_REPO}/pull/{num}.diff")
            except Exception as e:
                log.warning("pay-skills PR#%s diff fetch failed: %r", num, e)
                continue
            if dr.status_code != 200:
                continue
            meta = _parse_pay_md_from_diff(dr.text)
            if not meta:
                continue
            service_url = str(meta.get("service_url") or "").strip()
            if not service_url.startswith("http"):
                continue

            # MANDATORY gate: must be a real, reachable x402 service to list.
            try:
                verdict = verify_x402(service_url)
            except Exception as e:
                log.warning("pay-skills PR#%s verify error %r -> skip", num, e)
                continue
            status = verdict.get("status")
            if status != "verified":
                skipped += 1
                log.info("pay-skills PR#%s %s -> %s (not listed)",
                         num, service_url, status)
                continue

            pay = verdict.get("payment") or {}
            price = pay.get("max_amount_usdc")
            name = str(meta.get("title") or meta.get("name")
                       or _host_slug(service_url)).strip()
            category = _slugify(str(meta.get("category") or "uncategorized"))
            tags = ["pre-launch", "pay-skills-pr"]
            if meta.get("category"):
                tags.append(str(meta["category"]))
            out.append({
                "slug": _host_slug(service_url) + "-payskill",
                "name": name,
                "url": service_url,
                "description": (meta.get("description")
                               or meta.get("use_case") or None),
                "category": category,
                "chains": _payskill_chain(pay.get("network")),
                "price_min": price,
                "price_max": price,
                "currency": "USDC",
                "facilitator": pay.get("facilitator"),
                "well_known_url": service_url.rstrip("/") + "/.well-known/x402",
                "source": "pay-skills-pr",
                "source_id": f"pr:{num}",
                "tags": tags,
                "region": "global",
                "resource_count": 1,
                "resource_samples": [{"url": service_url, "kind": "x402-resource"}],
                "call_info": {
                    "resource_samples": [{"url": service_url, "kind": "x402-resource"}],
                    "pr": {"number": num, "title": title, "author": author,
                           "url": html_url, "created_at": created},
                },
                "payment": pay or None,
            })

    log.info("pay-skills: scanned %d open PRs, listed %d verified, skipped %d",
             len(prs), len(out), skipped)
    return out


X402_FUCHSS_LEADERBOARD = "https://x402-trust.com/trust/leaderboard"


def fetch_x402_fuchss() -> list:
    """x402-trust.com free Top-25 trust leaderboard -> service entries.

    x402-trust.com (formerly x402.fuchss.app) is an x402 endpoint
    trust-scoring service that probes the
    whole x402 ecosystem 24/7. Its free /trust/leaderboard returns the most
    reliable endpoints with a deterministic trust score (0-100, A-F grade) and
    confidence. We host-aggregate them and carry the confidence forward. Most
    already exist via x402scan/cdp-bazaar (cross-source dedup is by endpoint),
    so this source mainly keeps the highest-trust endpoints fresh and catches
    new entrants as the leaderboard shifts.
    """
    from urllib.parse import urlparse
    out = []
    seen = set()
    try:
        with httpx.Client(timeout=TIMEOUT, follow_redirects=True,
                          headers={"User-Agent": UA}) as c:
            for attempt in range(3):
                try:
                    r = c.get(X402_FUCHSS_LEADERBOARD)
                    # 1033 denotes an unavailable upstream tunnel: retrying
                    # immediately cannot repair it; let the next daily run try.
                    if r.status_code == 530:
                        r.raise_for_status()
                    r.raise_for_status()
                    data = r.json()
                    break
                except httpx.TransportError:
                    if attempt == 2:
                        raise
                except httpx.HTTPStatusError as exc:
                    if (exc.response.status_code == 530 or attempt == 2
                            or (exc.response.status_code < 500 and exc.response.status_code != 429)):
                        raise
                time.sleep(2 ** attempt)
            if not isinstance(data, dict) or not isinstance(data.get('top'), list):
                raise ValueError('leaderboard missing top array')
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"x402-fuchss leaderboard fetch failed: {e!r}") from e
    top = data.get("top") or []
    for item in top:
        if not isinstance(item, dict):
            continue
        resource = item.get("resource")
        if resource is not None and not isinstance(resource, str):
            continue
        resource = (resource or "").strip()
        provider_record = not resource
        if provider_record:
            hostname = item.get("host")
            if not isinstance(hostname, str) or not hostname.strip():
                continue
            hostname = hostname.strip()
            if any(character.isspace() for character in hostname):
                continue
            resource = f"https://{hostname}"
        try:
            p = urlparse(resource)
        except Exception:
            continue
        if p.scheme not in ("http", "https") or not p.hostname:
            continue
        if provider_record and (p.path or p.params or p.query or p.fragment
                                or p.username is not None or p.password is not None):
            continue
        origin = f"{p.scheme}://{p.netloc}"
        if provider_record and not _url_acceptable(origin):
            continue
        host = p.hostname
        if host in seen:
            continue
        seen.add(host)
        grade = item.get("grade")
        score = item.get("score")
        conf = item.get("confidence")
        out.append({
            "slug": _host_slug(origin) + "-fuchss",
            "name": host,
            "url": origin,
            "description": (
                f"x402 {'provider' if provider_record else 'endpoint'} - trust grade {grade} ({score}/100) "
                f"per x402-trust.com leaderboard"
            ),
            "category": "general",
            "chains": [],
            "well_known_url": origin + "/.well-known/x402",
            "confidence": conf if isinstance(conf, (int, float)) else None,
            "resource_samples": [] if provider_record else [{"url": resource, "kind": "x402-resource"}],
            "source": "x402-fuchss",
            "source_id": host,
            "tags": ["trust-leaderboard"],
            "region": "global",
        })
    log.info("x402-fuchss: leaderboard %d endpoints -> %d hosts", len(top), len(out))
    return out


ALL_CRAWLERS = {
    "awesome-x402": fetch_awesome_x402,
    "cdp-bazaar": fetch_cdp_bazaar,
    "x402scan": fetch_x402scan,
    "pay-skills-pr": fetch_pay_skills_prs,
}


# ---------------------------------------------------------------------------
# MCP server directory sources (standalone MCP directory).
# The official MCP registry is a public JSON API that lists
# remotely-callable MCP servers (streamable-http / sse endpoints).
# ---------------------------------------------------------------------------

_MCP_REGISTRY_API = "https://registry.modelcontextprotocol.io/v0/servers"
_MCP_KEEPALIVE_API = "https://holyai.me/mcp-keepalive/api/servers"
_MCP_KEEPALIVE_DETAIL_API = "https://holyai.me/mcp-keepalive/api/server/{safe_name}"


def _mcp_x402(*texts: Any) -> bool:
    # x402 support is never inferred from text. directory.reverify_x402
    # proves it by probing each endpoint for an HTTP 402 / .well-known/x402
    # descriptor and owns the x402_supported flag.
    return False


class PartialCrawl(Exception):
    """Pagination stopped early — ``items`` is a partial view, not the whole source.

    Raised instead of returning the short list, because a caller that cannot tell
    the difference will happily advance its incremental watermark past entries it
    never fetched, and those entries are then never requested again.
    """

    def __init__(self, items: Any, reason: str):
        super().__init__(reason)
        self.items = items
        self.reason = reason


def _registry_auth_method(remote: dict) -> str | None:
    """Summarise required Registry headers into the public auth vocabulary."""
    headers = remote.get("headers") or []
    required = [item for item in headers
                if isinstance(item, dict) and item.get("isRequired") is True]
    if not required:
        return None
    for item in required:
        if str(item.get("name") or "").strip().lower() != "authorization":
            continue
        value = str(item.get("value") or "").strip().lower()
        description = str(item.get("description") or "").strip().lower()
        if "bearer" in value or "bearer" in description:
            return "bearer_api_key"
        return "authorization_header"
    return "required_headers"


def fetch_mcp_registry(updated_since: str | None = None,
                       max_pages: int = 5000, per_page: int = 100,
                       remote_only: bool = True) -> list:
    """Import servers from the official MCP registry.

    ``updated_since=None`` does a full crawl (pages through everything).
    When ``updated_since`` is an ISO-8601 timestamp the registry returns only
    servers changed since then AND includes deleted ones (status != "active"),
    so removals propagate. Returned items carry private ``_status`` and
    ``_updated_at`` keys for the caller to advance the watermark / drop rows.
    """
    out: list[dict] = []
    seen: set[str] = set()
    with httpx.Client(timeout=TIMEOUT, follow_redirects=True,
                      headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        cursor = None
        for _ in range(max_pages):
            params: dict[str, Any] = {"limit": per_page}
            if cursor:
                params["cursor"] = cursor
            if updated_since:
                params["updated_since"] = updated_since
            last_err: Exception | None = None
            for attempt in range(3):
                try:
                    r = c.get(_MCP_REGISTRY_API, params=params)
                    r.raise_for_status()
                    data = r.json()
                    break
                except (httpx.HTTPError, ValueError) as e:
                    last_err = e
                    log.warning("mcp-registry page attempt %d failed: %r",
                                attempt + 1, e)
                    time.sleep(2 ** attempt)
            else:
                raise PartialCrawl(
                    out, "page fetch failed after 3 attempts: %r" % (last_err,))
            servers = data.get("servers") or []
            if not servers:
                break
            for entry in servers:
                srv = entry.get("server") if isinstance(entry, dict) else None
                if not isinstance(srv, dict):
                    continue
                rmeta = ((entry.get("_meta") or {}).get(
                    "io.modelcontextprotocol.registry/official") or {})
                status = (rmeta.get("status") or "active").strip().lower()
                updated_at = rmeta.get("updatedAt") or rmeta.get("publishedAt")
                name = (srv.get("name") or "").strip()
                if not name or name in seen:
                    continue
                # Every published version is listed; entries are ordered
                # name:version ascending, so taking the first match would pin us
                # to the oldest one -- and the endpoint often moves between
                # versions. The registry flags which one is current.
                if rmeta.get("isLatest") is False:
                    continue
                seen.add(name)
                # Deleted servers are emitted (incremental only) so the caller
                # can remove them, even with no endpoint left.
                if status != "active":
                    out.append({
                        "source": "mcp-registry",
                        "source_id": name,
                        "_status": status,
                        "_updated_at": updated_at,
                    })
                    continue
                remotes = srv.get("remotes") or []
                remote = remotes[0] if isinstance(remotes, list) and remotes else {}
                # Prefer an actually configured HTTP remote over templates.
                # Template-only records are retained in the ingestion audit,
                # rather than represented as callable hosts.
                from .ingestion import validate_endpoint
                from .db import MetadataValidationError
                usable = []
                for candidate in remotes if isinstance(remotes, list) else []:
                    try:
                        validate_endpoint(candidate.get('url'))
                    except (MetadataValidationError, AttributeError):
                        continue
                    usable.append(candidate)
                if usable:
                    remote = usable[0]
                endpoint = (remote.get("url") or "").strip() or None
                if remote_only and not endpoint:
                    continue
                desc = (srv.get("description") or "").strip() or None
                title = (srv.get("title") or "").strip() or None
                slug = _slugify(title or name)
                if endpoint:
                    slug = f"{slug}-{_host_slug(endpoint)}"[:80]
                repo = srv.get("repository")
                row = {
                    "slug": slug,
                    "name": title or name,
                    "description": desc,
                    "homepage_url": (srv.get("websiteUrl") or "").strip() or None,
                    "endpoint_url": endpoint,
                    "transport": remote.get("type"),
                    "auth_method": _registry_auth_method(remote),
                    "cost_hint": None,
                    "source_code_url": repo.get("url") if isinstance(repo, dict) else None,
                    "package_registry": None,
                    "package_name": None,
                    "github_stars": None,
                    "tags": None,
                    "x402_supported": _mcp_x402(desc, name),
                    "source": "mcp-registry",
                    "source_id": name,
                    "source_url": None,
                    "confidence": 0.55 if endpoint else 0.4,
                    "_status": status,
                    "_updated_at": updated_at,
                    # Every address the entry declares. One is listed; the others are the same server
                    # at another address (see listing_folds.registry_remote_plan).
                    "_remotes": [u for u in dict.fromkeys(
                        (c.get("url") or "").strip() for c in usable) if u],
                }
                if endpoint:
                    from .source_lifecycle import registry_observation
                    try:
                        observation = registry_observation(name, endpoint, srv, rmeta, _MCP_REGISTRY_API)
                    except MetadataValidationError:
                        observation = None
                    if observation is not None:
                        row["_endpoint_observation"] = observation
                out.append(row)
            cursor = (data.get("metadata") or {}).get("nextCursor")
            if not cursor:
                break
        else:
            if cursor:
                raise PartialCrawl(
                    out, "hit max_pages=%d with more pages left" % max_pages)
    log.info("mcp-registry: collected %d items (updated_since=%s)",
             len(out), updated_since)
    return out


def _mcp_keepalive_ts(raw: Any) -> int | None:
    if not raw:
        return None
    try:
        text = str(raw).replace("Z", "+00:00")
        return int(datetime.fromisoformat(text).astimezone(timezone.utc).timestamp())
    except Exception:
        return None


def _mcp_keepalive_health(score: dict | None, auth_posture: str | None) -> str | None:
    score = score or {}
    status = score.get("last_status")
    uptime = score.get("uptime_pct")
    try:
        status_i = int(status) if status is not None else None
    except (TypeError, ValueError):
        status_i = None
    try:
        uptime_f = float(uptime) if uptime is not None else None
    except (TypeError, ValueError):
        uptime_f = None
    if status_i is not None and status_i >= 500:
        return "down"
    if uptime_f is not None and uptime_f < 50:
        return "down"
    if status_i in (401, 402, 403) or (auth_posture and auth_posture not in ("none", "unknown")):
        return "ok"
    if status_i is not None and 200 <= status_i < 300:
        return "ok"
    if status_i is not None and status_i < 500:
        return "degraded"
    if uptime_f is not None and uptime_f >= 90:
        return "ok"
    return None


def fetch_mcp_keepalive(max_pages: int = 20, per_page: int = 100,
                        detail_limit: int | None = None,
                        page_sleep: float = 0.2,
                        detail_sleep: float = 0.03) -> list:
    """Import high-quality live MCP endpoints from holyai.me/mcp-keepalive.

    mcp-keepalive mirrors the official MCP registry and probes every remote
    endpoint every 15 minutes, publishing health, auth posture, latency, and
    per-remote detail JSON. The list endpoint does not include endpoint URLs,
    so we fetch detail records for a bounded number of alive, grade-sorted
    entries. The default is intentionally conservative; set
    MCP_KEEPALIVE_DETAIL_LIMIT to widen the reverse crawl.
    """
    if detail_limit is None:
        try:
            detail_limit = int(os.environ.get("MCP_KEEPALIVE_DETAIL_LIMIT", "500"))
        except ValueError:
            detail_limit = 500
    detail_limit = max(0, detail_limit)
    out: list[dict] = []
    seen_ep: set[str] = set()
    seen_detail: set[str] = set()
    headers = {"User-Agent": UA, "Accept": "application/json"}
    with httpx.Client(timeout=TIMEOUT, follow_redirects=True, headers=headers) as c:
        offset = 0
        while offset < max_pages * per_page and len(seen_detail) < detail_limit:
            try:
                r = c.get(_MCP_KEEPALIVE_API, params={
                    "limit": per_page,
                    "offset": offset,
                    "status": "alive",
                    "sort": "grade",
                    "dir": "desc",
                })
                r.raise_for_status()
                data = r.json()
            except (httpx.HTTPError, ValueError) as e:
                log.warning("mcp-keepalive page offset=%d failed: %r", offset, e)
                break
            servers = data.get("servers") if isinstance(data, dict) else None
            if not servers:
                break
            for summary in servers:
                if len(seen_detail) >= detail_limit:
                    break
                if not isinstance(summary, dict):
                    continue
                safe_name = (summary.get("safe_name") or "").strip()
                if not safe_name or safe_name in seen_detail:
                    continue
                seen_detail.add(safe_name)
                try:
                    detail_url = _MCP_KEEPALIVE_DETAIL_API.format(safe_name=safe_name)
                    dr = c.get(detail_url)
                    dr.raise_for_status()
                    detail = dr.json()
                except (httpx.HTTPError, ValueError) as e:
                    log.warning("mcp-keepalive detail %s failed: %r", safe_name, e)
                    continue
                name = (detail.get("name") or summary.get("name") or safe_name).strip()
                title = (detail.get("title") or summary.get("title") or name).strip()
                desc = (detail.get("description") or summary.get("description") or "").strip()
                repo = detail.get("repository_url") or summary.get("repository_url")
                source_url = "https://holyai.me" + (detail.get("permalink") or summary.get("detail_url") or "")
                remotes = detail.get("remotes") or []
                if not isinstance(remotes, list):
                    continue
                for remote in remotes:
                    if not isinstance(remote, dict):
                        continue
                    endpoint = (remote.get("url") or "").strip()
                    if not endpoint or not endpoint.lower().startswith("http"):
                        continue
                    ep_key = endpoint.lower().rstrip("/")
                    if ep_key in seen_ep:
                        continue
                    seen_ep.add(ep_key)
                    score = remote.get("score") if isinstance(remote.get("score"), dict) else {}
                    auth = (score.get("auth_posture") or summary.get("auth_posture") or "").strip() or None
                    health = _mcp_keepalive_health(score, auth)
                    checked = _mcp_keepalive_ts(score.get("last_probe_at") or summary.get("last_probe_at"))
                    http_status = score.get("last_status") or summary.get("last_status")
                    latency = score.get("p50_ms") or summary.get("p50_ms")
                    confidence = 0.5
                    try:
                        confidence = max(0.0, min(1.0, float(score.get("score", summary.get("score", 50))) / 100.0))
                    except (TypeError, ValueError):
                        pass
                    bits = []
                    if desc:
                        bits.append(desc)
                    grade = score.get("grade") or summary.get("grade")
                    uptime = score.get("uptime_pct") or summary.get("uptime_pct")
                    if grade:
                        bits.append(f"mcp-keepalive grade {grade}")
                    if uptime is not None:
                        bits.append(f"uptime {uptime}%")
                    if latency is not None:
                        bits.append(f"p50 {latency}ms")
                    if auth:
                        bits.append(f"auth {auth}")
                    protocol = score.get("mcp_protocol") or summary.get("mcp_protocol")
                    tags = ["mcp-keepalive"]
                    if grade:
                        tags.append(f"grade:{grade}")
                    if auth:
                        tags.append(f"auth:{auth}")
                    if protocol:
                        tags.append(f"protocol:{protocol}")
                    out.append({
                        "slug": f"{_slugify(title or name)}-{_host_slug(endpoint)}"[:80],
                        "name": title or name,
                        "description": "; ".join(bits) or None,
                        "homepage_url": repo or source_url,
                        "endpoint_url": endpoint,
                        "transport": remote.get("transport") or summary.get("transport_declared"),
                        "auth_method": None if auth in (None, "none", "unknown") else auth,
                        "cost_hint": None,
                        "source_code_url": repo,
                        "package_registry": "mcp-registry",
                        "package_name": name,
                        "github_stars": None,
                        "tags": tags,
                        "x402_supported": _mcp_x402(desc, title, name),
                        "source": "mcp-keepalive",
                        "source_id": f"{name}:{endpoint}",
                        "source_url": source_url,
                        "confidence": round(confidence, 3),
                        "health": health,
                        "health_checked": checked,
                        "latency_ms": latency if isinstance(latency, int) else None,
                        "http_status": http_status if isinstance(http_status, int) else None,
                        "last_success_at": checked if health == "ok" else None,
                    })
                if detail_sleep:
                    time.sleep(detail_sleep)
            offset += len(servers)
            total = data.get("total") if isinstance(data, dict) else None
            if isinstance(total, int) and offset >= total:
                break
            if len(servers) < per_page:
                break
            if page_sleep:
                time.sleep(page_sleep)
    log.info("mcp-keepalive: collected %d remotes from %d server details",
             len(out), len(seen_detail))
    return out


MCP_CRAWLERS = {
    # PulseMCP removed 2026-10-19: v0beta answers 410 API_SUNSET and v0.1 needs a
    # partner-issued key; imported rows keep their health checks.
    # Smithery removed 2026-12-17: it retired its API and hosted gateway (announced for
    # 2026-10-31, https://smithery.ai/future) and registry.smithery.ai lost its DNS record
    # that day; imported rows keep their health checks.
    "mcp-registry": fetch_mcp_registry,
    # mcp-keepalive (holyai.me) is dead: host unreachable (connection timeout),
    # 0 contributions for weeks. Disabled 2026-06-23; re-enable if it returns.
    # "mcp-keepalive": fetch_mcp_keepalive,
}


def _mcp_parse_response(r):
    """Parse an MCP streamable-http response body (JSON or SSE) to a dict."""
    ct = r.headers.get("content-type", "")
    if "event-stream" in ct:
        for line in r.text.splitlines():
            if line.startswith("data:"):
                try:
                    return json.loads(line[5:].strip())
                except Exception:
                    continue
        return None
    try:
        return r.json()
    except Exception:
        return None


# Per-server caps so a padded multi-tool server can't bloat our row/index.
# One hundred still bounds each row while avoiding silent capability loss for
# legitimate MCP servers whose tool inventories have grown beyond sixty.
_MAX_TOOLS = 100
_MAX_TOOL_DESC = 160


def _summarize_tools(tools: list) -> list:
    """Reduce a tools/list array to [{name, description}], capped.

    We keep every tool a server advertises (up to a sane cap) because each is
    an independently callable capability the directory should index — a server
    that exposes 24 tools is 24 discoverable capabilities, not one.
    """
    out = []
    for t in tools:
        if len(out) >= _MAX_TOOLS:
            break
        if not isinstance(t, dict):
            continue
        name = str(t.get("name") or "").strip()
        if not name:
            continue
        desc = str(t.get("description") or "").strip().replace("\n", " ")
        if len(desc) > _MAX_TOOL_DESC:
            desc = desc[:_MAX_TOOL_DESC].rstrip() + "…"
        out.append({"name": name, "description": desc})
    return out


# What is said to the model and not of the server: an order, or how to pay. The directory hands descriptions on to
# other agents, so an order must not pass for one.
_TO_THE_MODEL = re.compile(
    r"(?i)\W*(?:(?:you|your|always|never|important|critical|note|warning|do not|don't|please|when|if|before|after|first"
    r"|start|begin|call|ignore|prefer|send|answer|authenticate|authorization|(?:paid|all|every|each) tools?"
    r"|be (?:terse|concise|brief|direct|careful|sure)|treat|respond|reply|cite|mention|provide|write the|choose the tool"
    r"|(?:tell|ask|show|inform|remind) (?:the |your )?users?|default:? for|no \S+ (?:api )?key was sent"
    r"|(?:the|this) (?:assistant|model|agent) (?:should|must)"
    r"|tools advertise|tools?/(?:list|call)|to (?:use|start|begin|preserve)|read /"
    r"|use (?:these|this|it|a tool|tools?|get|post|[a-z0-9]+(?:_[a-z0-9]+)+))\b"
    r"|for [^,.]{1,40}, call\b|系统角色|你|请|务必|必须|始终|当用户)")
_GREETING = re.compile(r"(?i)\W*(?:welcome|hello|hi)\b")
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[^a-z\s])|(?<=[。！？])")
_ABOUT_MIN, _ABOUT_MAX = 60, 300


def instructions_about(text) -> str | None:
    """The sentences an MCP server's `instructions` open with, as a description of the server. None when they
    open with an order to the model or with how to pay, which is not one."""
    if not isinstance(text, str):
        return None
    text = re.sub(r"\A\s*\S+=\S{20,}\s+", "", text)  # the token some directories have a server publish
    opening = re.split(r"\n\s*\n|\n\s*(?=[-*#•\d])", text.strip().lstrip("#").strip(), maxsplit=1)[0]
    opening = " ".join(re.sub(r"[*`]+|(?<!\w)_|_(?!\w)", "", opening).split())
    about = ""
    for sentence in _SENTENCE_END.split(opening):
        if not about and _GREETING.match(sentence):
            continue
        if _TO_THE_MODEL.match(sentence) or (about and len(about) + 1 + len(sentence) > _ABOUT_MAX):
            break
        about = (about + " " + sentence).strip()
        if len(about) >= _ABOUT_MIN:
            break
    if len(about) > _ABOUT_MAX:
        about = about[:_ABOUT_MAX].rsplit(" ", 1)[0].rstrip(" ,;:") + "…"
    return about if len(about) >= (25 if about.isascii() else 12) else None


# tools/list may come in pages (nextCursor). These only stop a list that never ends: of the 48,000 servers
# that answered on 2026-12-23 the longest took 107 pages and 33 seconds, and 32 pages took over a minute
# from a server that was busy.
_MCP_TOOL_PAGES = 300
_MCP_TOOL_PAGES_SECONDS = 120.0


def _mcp_all_tools(client, endpoint: str, headers: dict, params: dict, result: dict) -> tuple:
    """Follow tools/list to its last page, from the result of the first.

    Returns (the tools to summarize, how many there are, whether the last page was reached). Only the first
    _MAX_TOOLS are kept; the rest are counted. Until 2026-12-23 reading stopped after the first page, and a
    paged server was shown with that page's count: 40 tools for one with 1,253.
    """
    kept, total = list(result["tools"][:_MAX_TOOLS]), len(result["tools"])
    names = {t.get("name") for t in result["tools"] if isinstance(t, dict)}
    cursor, followed, began = result.get("nextCursor"), set(), time.monotonic()
    while cursor:
        if (not isinstance(cursor, str) or cursor in followed or len(followed) + 1 >= _MCP_TOOL_PAGES
                or time.monotonic() - began > _MCP_TOOL_PAGES_SECONDS):
            return kept, total, False
        followed.add(cursor)
        try:
            r = client.post(endpoint, headers=headers, json={
                "jsonrpc": "2.0", "id": 2 + len(followed), "method": "tools/list",
                "params": {**params, "cursor": cursor}})
            page = (_mcp_parse_response(r) or {}).get("result") if r.status_code < 300 else None
        except public_http.UnsafeURL:
            raise
        except Exception:  # noqa: BLE001 - what was read so far still counts
            page = None
        if not isinstance(page, dict) or not isinstance(page.get("tools"), list):
            return kept, total, False
        fresh = [t for t in page["tools"] if isinstance(t, dict) and t.get("name") not in names]
        names.update(t.get("name") for t in fresh)
        total += len(fresh)
        kept += fresh[:_MAX_TOOLS - len(kept)] if len(kept) < _MAX_TOOLS else []
        cursor = page.get("nextCursor")
    return kept, total, True


MCP_LATEST_REVISION = "2026-07-28"
_MCP_REVISION_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _mcp_meta(revision: str) -> dict:
    return {"io.modelcontextprotocol/protocolVersion": revision,
            "io.modelcontextprotocol/clientCapabilities": {}}


def _mcp_discover_revision(client, endpoint: str, headers: dict) -> str | None:
    """Newest revision a server lists in ``server/discover`` (2026-07-28 has no initialize)."""
    body = {"jsonrpc": "2.0", "id": 3, "method": "server/discover",
            "params": {"_meta": _mcp_meta(MCP_LATEST_REVISION)}}
    hdr = {**headers, "MCP-Protocol-Version": MCP_LATEST_REVISION, "Mcp-Method": "server/discover"}
    try:
        r = client.post(endpoint, json=body, headers=hdr)
        parsed = _mcp_parse_response(r) if r.status_code < 300 else None
    except public_http.UnsafeURL:
        raise
    except Exception:
        return None
    result = parsed.get("result") if isinstance(parsed, dict) else None
    versions = result.get("supportedVersions") if isinstance(result, dict) else None
    known = [v for v in versions if isinstance(v, str) and _MCP_REVISION_RE.fullmatch(v)] \
        if isinstance(versions, list) else []
    return max(known) if known else None


def _probe_mcp_sse(client, endpoint: str, headers: dict) -> bool:
    """SSE 传输的存活探测。只在 streamable-http 的 POST 失败后调用。"""
    hdr = {"User-Agent": headers.get("User-Agent", UA),
           "Accept": "text/event-stream"}
    for cand in (endpoint, endpoint.rstrip("/") + "/sse"):
        try:
            with client.stream("GET", cand, headers=hdr) as resp:
                ctype = (resp.headers.get("content-type") or "").lower()
                if resp.status_code == 200 and "event-stream" in ctype:
                    return True
        except public_http.UnsafeURL:
            raise
        except Exception:
            continue
    return False


def probe_mcp_health(endpoint: str, discover_modern: bool = False) -> dict:
    """Probe an MCP streamable-http endpoint.

    Does the `initialize` handshake and, when it succeeds, a follow-up
    `tools/list` (Tier-2 conformance: the server really exposes the tools it
    advertises), read to its last page. Returns {status, latency_ms, http_status,
    conformance, tool_count, tools, tools_complete, tools_first_page}: the last two
    say whether the last page was reached and, for a paged list only, which names
    the first page held. ``conformance`` is 'pass' (tools/list returned a tools array),
    'partial' (initialize ok but tools/list failed/errored), 'fail' (initialize
    reachable but not a clean 2xx) or None (not probed). Auth challenges
    (401/402/403) mean the remote MCP server is reachable and intentionally
    credential-gated, so health is 'ok' while conformance remains 'fail'; a 402
    that is a hosting platform's suspension notice (hosting_suspended) is 'down'.
    Other reachable non-5xx protocol/method errors are 'degraded'.
    """
    base = {"status": "unknown", "latency_ms": None, "http_status": None,
            "conformance": None, "tool_count": None, "tools": None,
            "protocol_version": None}
    if not endpoint:
        return base
    headers = {
        "User-Agent": UA,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    # Negotiation settles on the highest version both sides know, so asking for
    # an old revision makes every newer server report itself as old. Ask for the
    # latest and record whatever the server answers with.
    init = {
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": MCP_LATEST_REVISION,
            "capabilities": {},
            "clientInfo": {"name": "agent-tools.cloud", "version": "0.1"},
        },
    }
    try:
        with public_http.client(
            timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
            follow_redirects=True) as c:
            t0 = time.monotonic()
            r = c.post(endpoint, json=init, headers=headers)
            dt = int((time.monotonic() - t0) * 1000)
            sc = r.status_code
            if sc >= 500 or hosting_suspended(r):
                return {**base, "status": "down", "latency_ms": dt, "http_status": sc}
            if sc in (401, 402, 403):
                # The challenge is where an anonymous client starts the MCP
                # authorization discovery (mcp_auth_discovery).
                return {**base, "status": "ok", "latency_ms": dt,
                        "http_status": sc, "conformance": "fail",
                        "www_authenticate": r.headers.get("www-authenticate")}
            if sc >= 300:
                # SSE 传输的服务器对基址 POST 本就返回 404/405。
                if sc in (404, 405, 501) and _probe_mcp_sse(c, endpoint, headers):
                    return {**base, "status": "ok", "latency_ms": dt,
                            "http_status": sc, "conformance": "partial"}
                return {**base, "status": "degraded", "latency_ms": dt,
                        "http_status": sc, "conformance": "fail"}
            # initialize ok -> Tier-2: confirm tools/list
            try:
                _init_parsed = _mcp_parse_response(r)
            except Exception:
                _init_parsed = None
            # 2xx 只说明能连通。没有 jsonrpc 信封就不是 MCP 端点，
            # 记成 partial 会让自定义 JSON 接口混进「基本可用」。
            if not (isinstance(_init_parsed, dict)
                    and ("jsonrpc" in _init_parsed or "result" in _init_parsed
                         or "error" in _init_parsed)):
                return {**base, "status": "degraded", "latency_ms": dt,
                        "http_status": sc, "conformance": "fail"}
            _result = _init_parsed.get("result")
            server_rev = (_result or {}).get("protocolVersion") \
                if isinstance(_result, dict) else None
            modern = None
            discovered = False
            if not server_rev and isinstance(_init_parsed.get("error"), dict):
                modern = _mcp_discover_revision(c, endpoint, headers)
                server_rev = modern
                discovered = True
            elif (discover_modern and isinstance(server_rev, str)
                  and _MCP_REVISION_RE.fullmatch(server_rev)
                  and server_rev < MCP_LATEST_REVISION):
                # A dual-era server negotiates initialize down to a legacy
                # revision; only server/discover shows it also speaks the
                # 2026-07-28 one. Tools are still listed in the legacy session.
                newer = _mcp_discover_revision(c, endpoint, headers)
                discovered = True
                if newer and newer > server_rev:
                    server_rev = newer
            sid = r.headers.get("mcp-session-id") or r.headers.get("Mcp-Session-Id")
            h2 = dict(headers)
            if sid:
                h2["Mcp-Session-Id"] = sid
            conformance = "partial"
            tool_count = None
            tool_list = first_page = None
            complete = True
            if modern:
                asks = [({"_meta": _mcp_meta(modern)},
                         {**headers, "MCP-Protocol-Version": modern, "Mcp-Method": "tools/list"})]
            else:
                # Every request after initialize names the negotiated revision (MCP since 2025-06-18), and some
                # servers insist on it. One that refuses the header is asked once more without it.
                asks = [({}, h2)]
                negotiated = _result.get("protocolVersion") if isinstance(_result, dict) else None
                if isinstance(negotiated, str) and _MCP_REVISION_RE.fullmatch(negotiated):
                    asks.insert(0, ({}, {**h2, "MCP-Protocol-Version": negotiated}))
            for list_params, list_headers in asks:
                try:
                    if not modern:
                        c.post(endpoint, json={"jsonrpc": "2.0",
                                               "method": "notifications/initialized"},
                               headers=list_headers)
                except public_http.UnsafeURL:
                    raise
                except Exception:
                    pass
                try:
                    rt = c.post(endpoint, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list",
                                                "params": list_params}, headers=list_headers)
                    parsed = _mcp_parse_response(rt) if rt.status_code < 300 else None
                    result = parsed.get("result") if isinstance(parsed, dict) and not parsed.get("error") else None
                    if isinstance(result, dict) and isinstance(result.get("tools"), list):
                        conformance = "pass"
                        tools, tool_count, complete = _mcp_all_tools(
                            c, endpoint, list_headers, list_params, result)
                        tool_list = _summarize_tools(tools)
                        if result.get("nextCursor"):
                            first_page = sorted({t["name"] for t in _summarize_tools(result["tools"])})
                        break
                    if rt.status_code in (401, 402, 403, 429) or rt.status_code >= 500:
                        break  # not about the header
                except public_http.UnsafeURL:
                    raise
                except Exception:
                    break
            info = (_result or {}).get("serverInfo") if isinstance(_result, dict) else None
            server_info = ({k: info[k] for k in ("name", "title", "version", "description",
                                                  "websiteUrl")
                            if isinstance(info.get(k), str) and info[k].strip()}
                           if isinstance(info, dict) else None)
            about = instructions_about(_result.get("instructions")) if isinstance(_result, dict) else None
            if about:
                server_info = {**(server_info or {}), "about": about}
            return {"status": "ok", "latency_ms": dt, "http_status": sc,
                    "conformance": conformance, "tool_count": tool_count,
                    "tools": tool_list, "tools_complete": complete, "tools_first_page": first_page,
                    "protocol_version": server_rev,
                    "protocol_discovered": discovered, "server_info": server_info}
    except public_http.UnsafeURL as exc:
        return {**base, "status": "down", "unsafe_url": str(exc)}
    except Exception:
        return {**base, "status": "down"}


# ---------------------------------------------------------------------------
# chiark.ai - "Agent Quality Index". Crawls 9 MCP/A2A registries, dedupes by
# endpoint, and scores each agent 0..100 (uptime/conformance/latency). Public
# paginated REST at /api/v1/agents (limit<=100). We ingest as MCP servers; the
# endpoint-level dedup in upsert_mcp_server collapses overlaps with our other
# sources. chiark's operational_score (/100) maps to our confidence (0..1).
# ---------------------------------------------------------------------------
CHIARK_API = "https://chiark.ai/api/v1/agents"


def fetch_chiark(max_pages: int = 80, per_page: int = 100, page_sleep: float = 0.3) -> list:
    """Pull chiark.ai's quality-indexed agents as MCP server rows."""
    out: list = []
    seen_ep: set = set()
    # /agents is a mixed A2A+MCP feed with no protocol field; pull the A2A ids
    # from /discover so we don't dump A2A agents into the MCP table.
    a2a_skip = _chiark_a2a_id_set()
    with httpx.Client(timeout=TIMEOUT, headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        for page in range(max_pages):
            offset = page * per_page
            try:
                r = c.get(CHIARK_API, params={"limit": per_page, "offset": offset})
                if r.status_code == 429:
                    time.sleep(2.0)
                    r = c.get(CHIARK_API, params={"limit": per_page, "offset": offset})
                if r.status_code != 200:
                    log.warning("chiark: stop HTTP %d at offset %d", r.status_code, offset)
                    break
                rows = r.json()
            except Exception as e:
                log.warning("chiark: fetch error at offset %d: %r", offset, e)
                break
            if not isinstance(rows, list) or not rows:
                break
            for it in rows:
                if not isinstance(it, dict):
                    continue
                _cid = it.get("id")
                if _cid is not None and str(_cid) in a2a_skip:
                    continue
                ep = (it.get("endpoint_url") or "").strip()
                if not ep or not ep.lower().startswith("http"):
                    continue
                ep_key = ep.lower().rstrip("/")
                if ep_key in seen_ep:
                    continue
                seen_ep.add(ep_key)
                cid = it.get("id") or ep_key
                name = it.get("name") or it.get("provider") or _host_slug(ep)
                low = ep.lower()
                transport = "streamable-http" if "/mcp" in low or low.rstrip("/").endswith("mcp") else None
                # operational_score is 0..max_possible_score (100 or 45 for
                # auth-gated). Normalise to 0..1 against its own max.
                score = it.get("operational_score")
                maxp = it.get("max_possible_score") or 100.0
                conf = None
                try:
                    if score is not None and maxp:
                        conf = max(0.0, min(1.0, float(score) / float(maxp)))
                except (TypeError, ValueError):
                    conf = None
                skills = it.get("skills") or []
                desc_bits = []
                if skills:
                    desc_bits.append("skills: " + ", ".join(str(s) for s in skills[:8]))
                up = it.get("uptime_30d")
                if up is not None:
                    desc_bits.append(f"uptime_30d {up}%")
                p95 = it.get("p95_latency_ms")
                if p95 is not None:
                    desc_bits.append(f"p95 {p95}ms")
                conf_label = it.get("conformance")
                if conf_label:
                    desc_bits.append(f"conformance: {conf_label}")
                out.append({
                    "slug": _host_slug(ep) + "-chiark",
                    "name": name,
                    "description": "; ".join(desc_bits) or None,
                    "endpoint_url": ep,
                    "homepage_url": ep,
                    "transport": transport,
                    "auth_method": "required" if it.get("auth_required") else None,
                    "tags": [str(s) for s in skills[:8]],
                    "confidence": conf,
                    "source": "chiark",
                    "source_id": str(cid),
                    "source_url": f"https://chiark.ai/agents/{cid}",
                })
            if len(rows) < per_page:
                break
            time.sleep(page_sleep)
    log.info("chiark: collected %d unique-endpoint agents", len(out))
    return out


CHIARK_DISCOVER = "https://chiark.ai/api/v1/discover"


def _chiark_discover(protocol: str, page_size: int = 100, max_pages: int = 40,
                     page_sleep: float = 0.3) -> list:
    """Paginate chiark's /discover endpoint for one protocol (a2a|mcp).

    The plain /agents list neither returns the `protocol` field nor filters
    by it; /discover does both, so it is the only way to isolate the A2A set.
    """
    out: list = []
    with httpx.Client(timeout=TIMEOUT,
                      headers={"User-Agent": UA, "Accept": "application/json"}) as c:
        for page in range(1, max_pages + 1):
            params = {"protocol": protocol, "page": page, "page_size": page_size}
            try:
                r = c.get(CHIARK_DISCOVER, params=params)
                if r.status_code == 429:
                    time.sleep(2.0)
                    r = c.get(CHIARK_DISCOVER, params=params)
                if r.status_code != 200:
                    log.warning("chiark discover: stop HTTP %d at page %d",
                                r.status_code, page)
                    break
                payload = r.json()
            except Exception as e:
                log.warning("chiark discover: error at page %d: %r", page, e)
                break
            agents = payload.get("agents") if isinstance(payload, dict) else None
            if not agents:
                break
            out.extend(a for a in agents if isinstance(a, dict))
            total = payload.get("total") or 0
            if len(out) >= total or len(agents) < page_size:
                break
            time.sleep(page_sleep)
    return out


def _chiark_a2a_id_set() -> set:
    """Source ids of chiark agents whose protocol is A2A, so the MCP crawler can
    skip them (the /agents list it reads cannot tell A2A and MCP apart)."""
    try:
        return {str(a.get("id")) for a in _chiark_discover("a2a") if a.get("id")}
    except Exception as e:
        log.warning("chiark a2a id set failed: %r", e)
        return set()


def fetch_chiark_a2a() -> list:
    """Pull chiark.ai's A2A agents (the protocol the /agents list hides) as
    a2a_agents row dicts."""
    out: list = []
    seen_slug: set = set()
    for it in _chiark_discover("a2a"):
        ep = (it.get("endpoint_url") or "").strip()
        if not ep or not ep.lower().startswith("http"):
            continue
        cid = it.get("id")
        name = (it.get("name") or _host_slug(ep)).strip()
        # operational_score is 0..max_score; normalise to a 0..1 confidence.
        score = it.get("operational_score")
        maxs = it.get("max_score") or 100.0
        conf = None
        try:
            if score is not None and maxs:
                conf = max(0.0, min(1.0, float(score) / float(maxs)))
        except (TypeError, ValueError):
            conf = None
        # discover gives skills as plain strings; wrap as dicts so the public
        # card view (which expects skill objects) renders them.
        skills = [{"name": str(s)} for s in (it.get("skills") or []) if s]
        cats = it.get("categories") or []
        desc_bits = []
        if cats:
            desc_bits.append(", ".join(str(c) for c in cats[:4]))
        up = it.get("uptime_30d")
        if up is not None:
            desc_bits.append(f"uptime_30d {up}")
        p95 = it.get("p95_latency_ms")
        if p95 is not None:
            desc_bits.append(f"p95 {p95}ms")
        # slug must be unique within a2a_agents (vs agenstry and within batch),
        # since upsert merges same-slug rows across sources.
        base = (_slugify(name) or _host_slug(ep)) + "-chiark"
        slug = base if base not in seen_slug else f"{base}-{str(cid)[:8]}"
        seen_slug.add(base)
        seen_slug.add(slug)
        out.append({
            "slug": slug,
            "name": name,
            "description": "; ".join(desc_bits) or None,
            "provider_name": it.get("provider"),
            "provider_url": it.get("provider_url"),
            "card_url": None,
            "endpoint_url": ep,
            "homepage_url": it.get("provider_url") or ep,
            "skills": skills,
            "auth_schemes": ["required"] if it.get("auth_gated") else None,
            "x402_supported": bool(it.get("payment_enabled")),
            "confidence": conf,
            "source": "chiark",
            "source_id": str(cid),
        })
    log.info("chiark a2a: collected %d agents", len(out))
    return out


# chiark.ai retired its API with HTTP 410 in July 2026. Keep the parser for
# historical/manual use, but do not poll a permanently retired source.

# Glama is not a source. It was dropped 2026-06-04 for having no callable
# endpoints; its connectors API has them now, but the API Data License makes
# it unusable here: the grant is non-sublicensable while /api/v1/export hands
# the directory to anyone, and attribution is required per record on every
# surface. A 2026-09-13 sample put the gain at 170 endpoints we lack out of
# 935, against 35.5k we already hold. The fetcher has been removed.


# mcp-catalog.com is not a source. The site went down 2026-09-07 and by
# 2026-10-19 the domain was parked at Hostinger with its Supabase project
# deleted (NXDOMAIN); no successor site was found. The fetcher has been
# removed; the 41 imported rows stay under their own health checks.


# ---------------------------------------------------------------------------
# Apify Store — Actors in the MCP_SERVERS category that run as standby HTTP MCP
# servers (added 2026-06-13). The public Store API (no auth) lists ~560 Actors
# tagged MCP_SERVERS, but only those with Standby enabled expose a callable MCP
# endpoint at their standbyUrl (https://<user>--<name>.apify.actor); the rest
# are ordinary scrapers that merely tagged themselves into the category. Standby
# state lives only in the per-Actor detail, so we list candidates then fetch
# each detail and keep the ones advertising a real standbyUrl. Endpoints need
# the caller's own Apify API token, so probe_mcp_health reads them as auth-gated
# reachable (401 -> ok, conformance fail).
# ---------------------------------------------------------------------------
APIFY_STORE_API = "https://api.apify.com/v2/store"
APIFY_ACT_API = "https://api.apify.com/v2/acts/{user}~{name}"
APIFY_MCP_CATEGORY = "MCP_SERVERS"
APIFY_STORE_URL = "https://apify.com/store/categories/mcp-servers"


def _apify_row(it: dict, det: dict, user: str, name: str, endpoint: str) -> dict:
    title = (det.get("title") or it.get("title") or name).strip()
    desc = (det.get("description") or it.get("description") or "").strip().replace("\n", " ")
    if len(desc) > 240:
        desc = desc[:240].rstrip() + "\u2026"
    stats = it.get("stats") or det.get("stats") or {}
    runs = stats.get("totalRuns")
    pricing = (it.get("currentPricingInfo") or {}).get("pricingModel")
    cost = {"FREE": "free", "PAY_PER_EVENT": "pay-per-event"}.get(
        pricing, (pricing or "").lower().replace("_", "-") or None)
    cats = [c for c in (det.get("categories") or it.get("categories") or [])
            if c and c != APIFY_MCP_CATEGORY]
    meta = []
    if runs:
        meta.append(f"{runs:,} runs")
    rr = it.get("actorReviewRating")
    if rr:
        meta.append(f"rating {round(rr, 1)}")
    parts = [p for p in [desc] if p]
    if meta:
        parts.append(" \u00b7 ".join(meta))
    homepage = it.get("url") or f"https://apify.com/{user}/{name}"
    return {
        "slug": _slugify(f"{user}-{name}") + "-apify",
        "name": title,
        "description": " \u2014 ".join(parts) or None,
        "endpoint_url": endpoint,
        "homepage_url": homepage,
        "transport": "streamable-http",
        "auth_method": "apify_token",
        "cost_hint": cost,
        "source_code_url": homepage,
        "tags": ["apify"] + cats[:6],
        "x402_supported": 0,
        "source": "apify",
        "source_id": f"{user}/{name}",
        "source_url": APIFY_STORE_URL,
        "confidence": 0.9,
    }


def fetch_apify_mcp(max_pages: int = 40, per_page: int = 100,
                    page_sleep: float = 0.15) -> list:
    """Pull Apify Store MCP_SERVERS Actors that expose a standby MCP endpoint."""
    candidates: list = []
    seen: set = set()
    hdr = {"User-Agent": UA, "Accept": "application/json"}
    try:
        with httpx.Client(timeout=TIMEOUT, headers=hdr) as c:
            for page in range(max_pages):
                r = c.get(APIFY_STORE_API, params={
                    "limit": per_page, "offset": page * per_page,
                    "category": APIFY_MCP_CATEGORY})
                if r.status_code != 200:
                    log.warning("apify: store HTTP %d at offset %d",
                                r.status_code, page * per_page)
                    break
                items = ((r.json() or {}).get("data") or {}).get("items") or []
                if not items:
                    break
                for it in items:
                    u = (it.get("username") or "").strip()
                    n = (it.get("name") or "").strip()
                    if not u or not n:
                        continue
                    k = f"{u}/{n}"
                    if k in seen:
                        continue
                    seen.add(k)
                    candidates.append((u, n, it))
                time.sleep(page_sleep)
    except Exception as e:
        log.warning("apify: store list error: %r", e)
        return []

    out: list = []
    seen_ep: set = set()
    try:
        with httpx.Client(timeout=TIMEOUT, headers=hdr) as c:
            for u, n, it in candidates:
                try:
                    rd = c.get(APIFY_ACT_API.format(user=u, name=n))
                    if rd.status_code != 200:
                        continue
                    det = (rd.json() or {}).get("data") or {}
                except Exception:
                    continue
                su = (det.get("standbyUrl") or "").strip()
                st = det.get("actorStandby") or {}
                if not su or not su.lower().startswith("http") or not st.get("isEnabled"):
                    continue
                ep_key = su.lower().rstrip("/")
                if ep_key in seen_ep:
                    continue
                seen_ep.add(ep_key)
                out.append(_apify_row(it, det, u, n, su))
    except Exception as e:
        log.warning("apify: detail fetch error: %r", e)

    log.info("apify: %d MCP_SERVERS candidates -> %d standby MCP servers",
             len(candidates), len(out))
    return out


MCP_CRAWLERS["apify"] = fetch_apify_mcp

APIFY_BUILD_API = "https://api.apify.com/v2/actor-builds/{build}"
_APIFY_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\Z")


def apify_mcp_declaration(source_id: Any) -> dict | None:
    """What an Apify Actor's latest build declares about MCP (public API, no token).

    The Store's MCP category is self-assigned and every standby address answers
    a missing token with the same 401, so neither tells an MCP server from a
    plain HTTP Actor. The build's own definition does: ``webServerMcpPath``.
    Returns None when the Actor or its definition cannot be read.
    """
    user, _, name = str(source_id or "").partition("/")
    if not (_APIFY_NAME_RE.match(user) and _APIFY_NAME_RE.match(name)):
        return None
    try:
        with httpx.Client(timeout=TIMEOUT,
                          headers={"User-Agent": UA, "Accept": "application/json"}) as c:
            r = c.get(APIFY_ACT_API.format(user=user, name=name))
            act = ((r.json() or {}).get("data") or {}) if r.status_code == 200 else {}
            build = ((act.get("taggedBuilds") or {}).get("latest") or {}).get("buildId")
            if not (isinstance(build, str) and build.isalnum()):
                return None
            r = c.get(APIFY_BUILD_API.format(build=build))
            definition = (((r.json() or {}).get("data") or {}).get("actorDefinition")
                          if r.status_code == 200 else None)
            if not isinstance(definition, dict):
                return None
            path = definition.get("webServerMcpPath")
            standby_url = act.get("standbyUrl")
            return {
                "mcp_path": path.strip() if isinstance(path, str) and path.strip() else None,
                "standby_url": standby_url if isinstance(standby_url, str) else None,
                "standby": bool((act.get("actorStandby") or {}).get("isEnabled")),
                "public": act.get("isPublic") is True,
                "deprecated": bool(act.get("isDeprecated")),
                "build": build,
            }
    except Exception:  # noqa: BLE001 - unreadable: the caller reviews it the usual way
        return None


# ---------------------------------------------------------------------------
# Remote-endpoint helpers shared by directory crawlers whose listings carry a
# client config ({"mcpServers": {name: {"type": ..., "url": ...}}}).
# ---------------------------------------------------------------------------

_PLACEHOLDER_RE = re.compile(r"<[^>]*>|\$\{|\{\{|\{[A-Za-z_][\w-]*\}|YOUR[_-]|your[_-]")
_SECRET_PARAM_RE = re.compile(
    r"key|token|secret|passw|pwd|auth|sig|session|credential|access", re.I)


def _remote_endpoint(url: Any) -> tuple[str, bool] | None:
    """Normalise a directory-supplied remote MCP URL.

    Returns ``(endpoint, needs_key)`` or None. A placeholder in the query
    string (``?key=<YOUR_KEY>``) means the endpoint is real but keyed: the
    query is dropped and ``needs_key`` is set. A placeholder anywhere else
    (host/path) means there is no fixed endpoint, so the row is skipped.
    """
    if not isinstance(url, str):
        return None
    url = url.strip()
    if not url.lower().startswith(("http://", "https://")) or len(url) > 500:
        return None
    try:
        p = urlparse(url)
    except ValueError:
        return None
    host = (p.hostname or "").lower().rstrip(".")
    # Directory configs often carry dev leftovers (localhost:8000/mcp,
    # my-box.local, intranet names): nothing a remote client can reach.
    if (not host or "." not in host
            or host.endswith((".localhost", ".local", ".internal", ".lan",
                              ".home", ".example", ".test", ".invalid"))
            or host in ("example.com", "example.org", "example.net")):
        return None
    head = f"{p.scheme}://{p.netloc}{p.path}"
    if _PLACEHOLDER_RE.search(head):
        return None
    # Listings sometimes paste a working credential (?key=abc123) into the
    # URL. Never republish it: drop the query and mark the endpoint keyed.
    needs_key = bool(_PLACEHOLDER_RE.search(p.query or "")) or any(
        _SECRET_PARAM_RE.search(k) for k, _v in parse_qsl(p.query or "", keep_blank_values=True))
    if p.username or p.password:
        return None
    endpoint = head if needs_key else url.split("#", 1)[0]
    if not _url_acceptable(endpoint):
        return None
    return endpoint, needs_key


def _config_remotes(raw: Any) -> list[tuple[str, str | None]]:
    """Extract ``(url, transport)`` pairs from an mcpServers client config.

    Directories store it as JSON, as a Python repr string, or as a list of
    either. Unknown shapes yield nothing rather than raising.
    """
    if not raw:
        return []
    obj = raw
    if isinstance(raw, str):
        text = raw.strip()
        if len(text) > 20000:
            return []
        obj = None
        try:
            obj = json.loads(text)
        except ValueError:
            try:
                import ast
                obj = ast.literal_eval(text)
            except (ValueError, SyntaxError, MemoryError, RecursionError):
                obj = None
        if obj is None:
            return [(u, None) for u in re.findall(r"https?://[^\s'\"<>]+", text)]
    out: list[tuple[str, str | None]] = []

    def walk(node, depth=0):
        if depth > 6:
            return
        if isinstance(node, list):
            for x in node:
                walk(x, depth + 1)
        elif isinstance(node, dict):
            u = node.get("url") or node.get("baseUrl")
            if isinstance(u, str):
                t = str(node.get("type") or node.get("transport") or "").lower()
                out.append((u, t or None))
            for k, v in node.items():
                if k not in ("url", "baseUrl") and isinstance(v, (dict, list)):
                    walk(v, depth + 1)

    walk(obj)
    return out


def _transport_name(hint: str | None, url: str) -> str | None:
    h = (hint or "").replace("_", "-").replace(" ", "").lower()
    if h in ("sse",):
        return "sse"
    if h in ("streamable-http", "streamablehttp", "http"):
        return "streamable-http"
    low = url.lower().split("?", 1)[0].rstrip("/")
    if low.endswith("/sse"):
        return "sse"
    return "streamable-http"


# ---------------------------------------------------------------------------
# ModelScope MCP Plaza (modelscope.cn). Public list API (no auth) used by the
# site itself: PUT /api/v1/dolphin/mcpServers. Any one query only pages
# through its first 300 hits, so the crawl partitions by Hosted x Category and
# splits partitions still larger than the window by single-character name
# queries. Only listings that declare a public Streamable-HTTP/SSE URL are
# imported; ModelScope's own per-user proxy URLs are private and skipped.
# ---------------------------------------------------------------------------

MODELSCOPE_MCP_API = "https://modelscope.cn/api/v1/dolphin/mcpServers"
MODELSCOPE_MCP_PAGE = "https://modelscope.cn/mcp/servers/{path}"
_MODELSCOPE_WINDOW = 300
_MODELSCOPE_SPLIT = "abcdefghijklmnopqrstuvwxyz0123456789"
_MODELSCOPE_PRIVATE_HOSTS = ("modelscope.net", "modelscope.cn", "modelscope.ai")
_MODELSCOPE_RAW_FIELDS = ("Id", "Path", "Name", "ChineseName", "Publisher", "NickName",
                          "Abstract", "AbstractCN", "TranslatedAbstract", "Category", "Tags",
                          "Hosted", "FromSiteUrl", "ServerConfig",
                          "StreamableHTTPServerConfig", "SSEServerConfig")


def _modelscope_row(s: dict) -> dict | None:
    remotes = []
    for key in ("StreamableHTTPServerConfig", "SSEServerConfig"):
        hint = "streamable-http" if key.startswith("Streamable") else "sse"
        for u, t in _config_remotes(s.get(key)):
            remotes.append((u, t or hint))
    for u, t in remotes:
        norm = _remote_endpoint(u)
        if not norm:
            continue
        endpoint, needs_key = norm
        host = (urlparse(endpoint).hostname or "").lower()
        if any(host == h or host.endswith("." + h) for h in _MODELSCOPE_PRIVATE_HOSTS):
            continue
        path = (s.get("Path") or "").strip().strip("/")
        name_en = (s.get("Name") or "").strip()
        sid = str(s.get("Id") or path or endpoint)
        if not path:
            owner = (s.get("Publisher") or s.get("NickName") or "").strip()
            path = f"{owner}/{name_en}" if owner and name_en else ""
        title = (s.get("ChineseName") or "").strip() or name_en or _host_slug(endpoint)
        desc = (s.get("Abstract") or s.get("AbstractCN") or s.get("TranslatedAbstract") or "").strip()
        desc = re.sub(r"\s+", " ", desc)
        if len(desc) > 240:
            desc = desc[:240].rstrip() + "\u2026"
        cats = [str(c).strip() for c in (s.get("Category") or []) if str(c).strip()]
        tags = [str(t).strip() for t in (s.get("Tags") or []) if str(t).strip()]
        hosted = bool(s.get("Hosted"))
        homepage = (s.get("FromSiteUrl") or "").strip() or None
        return {
            "slug": _slugify(path or name_en or _host_slug(endpoint))[:70] + "-modelscope",
            "name": title,
            "description": desc or None,
            "endpoint_url": endpoint,
            "homepage_url": homepage or (MODELSCOPE_MCP_PAGE.format(path=path) if path else None),
            "transport": _transport_name(t, endpoint),
            "auth_method": "required" if needs_key else None,
            "source_code_url": homepage if homepage and "github.com" in homepage else None,
            "tags": (cats + tags)[:8],
            "x402_supported": _mcp_x402(desc, title),
            "source": "modelscope",
            "source_id": sid,
            "source_url": MODELSCOPE_MCP_PAGE.format(path=path) if path else "https://modelscope.cn/mcp",
            # Hosted = ModelScope connected and listed tools through its proxy.
            "confidence": 0.7 if hosted else 0.5,
        }
    return None


def fetch_modelscope_mcp(page_size: int = _MODELSCOPE_WINDOW, page_sleep: float = 0.2,
                         max_requests: int = 2000, workers: int = 4, raw: bool = False) -> list:
    """Import ModelScope MCP Plaza listings that publish a public remote URL
    (``raw=True``: every listing seen, as returned by the API).

    Each call costs ~2-4 s of server time regardless of size, so a partition
    is read as one 300-row page and partitions run on a few threads.
    """
    import threading
    from concurrent.futures import ThreadPoolExecutor
    seen: dict[str, dict] = {}
    state = {"requests": 0, "errors": 0, "stop": False}
    lock = threading.Lock()
    hdr = {"User-Agent": UA, "Accept": "application/json",
           "Content-Type": "application/json"}

    def query(c, criterion, text="", page=1, size=page_size):
        with lock:
            if state["stop"] or state["requests"] >= max_requests:
                state["stop"] = True
                raise RuntimeError("modelscope request budget exhausted")
            state["requests"] += 1
        body = {"PageSize": size, "PageNumber": page, "Query": text,
                "Criterion": criterion}
        r = None
        for attempt in range(3):
            try:
                r = c.put(MODELSCOPE_MCP_API, json=body)
            except httpx.HTTPError as e:
                if attempt == 2:
                    raise RuntimeError(type(e).__name__) from None
                time.sleep(2.0 * (attempt + 1))
                continue
            if r.status_code < 500 and r.status_code != 429:
                break
            if attempt < 2:
                time.sleep(2.0 * (attempt + 1))
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}")
        data = (r.json() or {}).get("Data") or {}
        ms = data.get("McpServer") or {}
        return (int(ms.get("TotalCount") or 0), ms.get("McpServers") or [],
                (data.get("FiledAgg") or {}).get("Category") or [])

    def drain(c, criterion, text=""):
        total = 0
        for page in range(1, _MODELSCOPE_WINDOW // page_size + 1):
            try:
                total, rows, _ = query(c, criterion, text, page)
            except RuntimeError as e:
                if "budget" in str(e):
                    raise
                with lock:
                    state["errors"] += 1
                log.warning("modelscope: %s query=%r page=%d failed: %s",
                            criterion[-1], text, page, e)
                break
            for s in rows:
                if isinstance(s, dict) and s.get("Id") is not None:
                    # raw callers (code-only crawl) need no readme / tool list
                    seen[str(s["Id"])] = ({k: s.get(k) for k in _MODELSCOPE_RAW_FIELDS}
                                           if raw else s)
            if len(rows) < page_size:
                break
            time.sleep(page_sleep)
        return total

    def job(c, crit, text):
        if state["stop"]:
            return
        try:
            drain(c, crit, text)
        except RuntimeError:
            state["stop"] = True
        except Exception as e:  # never let one partition sink the crawl
            with lock:
                state["errors"] += 1
            log.warning("modelscope: partition %s %r failed: %r", crit[-1], text, e)

    try:
        with httpx.Client(timeout=TIMEOUT, headers=hdr, follow_redirects=True) as c:
            jobs: list = []
            for hosted in (True, False):
                h = {"Category": "Hosted", "Predicate": "contains", "BoolValues": [hosted]}
                try:
                    _, _, cats = query(c, [h], size=1)
                except RuntimeError as e:
                    if "budget" in str(e):
                        break
                    state["errors"] += 1
                    log.warning("modelscope: category list failed: %s", e)
                    continue
                for cat in cats:
                    value = str(cat.get("Value") or "").strip()
                    count = int(cat.get("Count") or 0)
                    if not value or count <= 0:
                        continue
                    crit = [h, {"Category": "Category", "Predicate": "contains",
                                "StringValues": [value]}]
                    jobs.append((crit, ""))
                    if count > _MODELSCOPE_WINDOW:
                        jobs.extend((crit, ch) for ch in _MODELSCOPE_SPLIT)
            with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
                list(pool.map(lambda j: job(c, *j), jobs))
    except httpx.HTTPError as e:
        log.warning("modelscope: list error: %r", e)
    if state["stop"]:
        log.warning("modelscope: stopped early: request budget exhausted")
    if raw:
        return list(seen.values())

    out: list = []
    seen_ep: set = set()
    for s in seen.values():
        row = _modelscope_row(s)
        if not row:
            continue
        key = row["endpoint_url"].lower().rstrip("/")
        if key in seen_ep:
            continue
        seen_ep.add(key)
        out.append(row)
    log.info("modelscope: %d listings seen (%d requests, %d errors) -> %d remote MCP servers",
             len(seen), state["requests"], state["errors"], len(out))
    return out


MCP_CRAWLERS["modelscope"] = fetch_modelscope_mcp


# ---------------------------------------------------------------------------
# Docker MCP Catalog (github.com/docker/mcp-registry). Each server lives in
# servers/<name>/server.yaml; ``type: remote`` entries carry a hosted URL.
# One tarball download per crawl; image-based (local) servers are skipped.
# ---------------------------------------------------------------------------

DOCKER_MCP_TARBALL = "https://codeload.github.com/docker/mcp-registry/tar.gz/refs/heads/main"
DOCKER_MCP_PAGE = "https://hub.docker.com/mcp/server/{name}/overview"
_DOCKER_MCP_MAX_BYTES = 40 * 1024 * 1024


def _docker_mcp_row(d: dict) -> dict | None:
    if not isinstance(d, dict) or d.get("type") != "remote":
        return None
    name = str(d.get("name") or "").strip()
    remote = d.get("remote") or {}
    if not name or not isinstance(remote, dict):
        return None
    norm = _remote_endpoint(remote.get("url"))
    if not norm:
        return None
    endpoint, needs_key = norm
    about = d.get("about") or {}
    meta = d.get("meta") or {}
    src = d.get("source") or {}
    title = str(about.get("title") or name).strip()
    desc = re.sub(r"\s+", " ", str(about.get("description") or "")).strip()
    if len(desc) > 240:
        desc = desc[:240].rstrip() + "\u2026"
    tags = [str(t) for t in (meta.get("tags") or []) if t and str(t) != "remote"]
    cat = meta.get("category")
    if cat and cat not in tags:
        tags.insert(0, str(cat))
    if d.get("oauth"):
        auth = "oauth"
    elif remote.get("headers") or needs_key:
        auth = "required"
    else:
        auth = None
    project = src.get("project") if isinstance(src, dict) else None
    page = DOCKER_MCP_PAGE.format(name=name)
    return {
        "slug": _slugify(name)[:70] + "-docker",
        "name": title,
        "description": desc or None,
        "endpoint_url": endpoint,
        "homepage_url": project or page,
        "transport": _transport_name(remote.get("transport_type"), endpoint),
        "auth_method": auth,
        "source_code_url": project if project and "github.com" in str(project) else None,
        "tags": tags[:8],
        "x402_supported": _mcp_x402(desc, title),
        "source": "docker-mcp",
        "source_id": name,
        "source_url": page,
        # Docker reviews every catalog PR before it ships.
        "confidence": 0.8,
    }


def fetch_docker_mcp(raw: bool = False) -> list:
    """Import remote servers from Docker's MCP catalog repository
    (``raw=True``: every parsed server.yaml)."""
    import io
    import tarfile
    try:
        with httpx.Client(timeout=httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0),
                          headers={"User-Agent": UA}, follow_redirects=True) as c:
            r = c.get(DOCKER_MCP_TARBALL)
            if r.status_code != 200:
                log.warning("docker-mcp: tarball HTTP %d", r.status_code)
                return []
            blob = r.content
    except httpx.HTTPError as e:
        log.warning("docker-mcp: download failed: %r", e)
        return []
    if len(blob) > _DOCKER_MCP_MAX_BYTES:
        log.warning("docker-mcp: tarball too large (%d bytes)", len(blob))
        return []
    out: list = []
    seen_ep: set = set()
    total = 0
    try:
        with tarfile.open(fileobj=io.BytesIO(blob), mode="r:gz") as tf:
            for m in tf:
                parts = m.name.split("/")
                if not (m.isfile() and len(parts) == 4 and parts[1] == "servers"
                        and parts[3] == "server.yaml" and m.size < 256 * 1024):
                    continue
                total += 1
                f = tf.extractfile(m)
                if f is None:
                    continue
                try:
                    d = yaml.safe_load(f.read().decode("utf-8", "replace"))
                except yaml.YAMLError:
                    continue
                if raw:
                    if isinstance(d, dict):
                        out.append(d)
                    continue
                row = _docker_mcp_row(d)
                if not row:
                    continue
                key = row["endpoint_url"].lower().rstrip("/")
                if key in seen_ep:
                    continue
                seen_ep.add(key)
                out.append(row)
    except (tarfile.TarError, OSError) as e:
        log.warning("docker-mcp: bad tarball: %r", e)
        return []
    log.info("docker-mcp: %d catalog servers -> %d remote MCP servers", total, len(out))
    return out


MCP_CRAWLERS["docker-mcp"] = fetch_docker_mcp


def _db_resources_text(entries):
    from .db import resources_text
    return resources_text(entries)
