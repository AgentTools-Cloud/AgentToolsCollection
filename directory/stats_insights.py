"""Analyses built on top of the daily snapshot inputs (sections 14-20 of /stats).

Each function reads what the probes, the on-chain job and the log rollup have
already stored and returns a JSON-serialisable dict; `compute()` in stats.py
calls them once a day. A section that does not have enough data yet returns
{"available": False, "reason": ..., "collecting_since": ...} so the page can say
what is still being collected instead of showing a thin number.
"""
from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from urllib.parse import urlsplit

from .stats import (CHAIN_NAMES, KINDS, KIND_LABEL, ONCHAIN_FRESH, REFUSED, TABLE, TOPICS,
                    _one, _pct, _q, _quantile, _rows, _topic_hits)

log = logging.getLogger(__name__)

EARNERS_STORED = 25        # signed-in callers see all of these
EARNERS_PUBLIC = 5         # shown without an account
# Who would buy what a paid seller sells (directory/buyers.py labels them).
BUYER_GROUPS = (("builder", "Tools for agent or software builders"),
                ("work", "Results for someone's job"),
                ("personal", "Things for a person's own life"),
                ("unclear", "Cannot tell"))
BUYERS_MIN_LABELLED = 0.9
PEER_MIN_LISTINGS = 20     # a topic x protocol cell needs this many reachable listings


def _price(payment, price_min):
    """Cheapest call in USD, from the stored 402 challenge or the column."""
    try:
        pay = json.loads(payment) if payment else None
    except ValueError:
        pay = None
    if isinstance(pay, dict):
        p = pay.get("price_min_usd")
        if not isinstance(p, (int, float)) or p <= 0:
            p = pay.get("max_amount_usdc")
        if isinstance(p, (int, float)) and p > 0:
            return float(p)
    if isinstance(price_min, (int, float)) and price_min > 0:
        return float(price_min)
    return None


_UPTIME_CACHE: dict = {}


def _uptime(conn, kind, now):
    """{listing_id: share of ok probes in 30 days} for listings with >= 5 probes.

    Cached per (connection, kind, day) so the sections of one snapshot share it."""
    key = (id(conn), kind, now // 86400)
    if key in _UPTIME_CACHE:
        return _UPTIME_CACHE[key]
    _UPTIME_CACHE.clear() if len(_UPTIME_CACHE) > 6 else None
    _UPTIME_CACHE[key] = _uptime_query(conn, kind, now)
    return _UPTIME_CACHE[key]


def _uptime_query(conn, kind, now):
    table, col = {"x402": ("health_history", "service_id"),
                  "mcp": ("mcp_health_history", "server_id"),
                  "a2a": ("a2a_health_history", "agent_id")}[kind]
    out = {}
    for lid, ok, n in _q(conn, f"SELECT {col}, SUM(status='ok'), COUNT(*) FROM {table} "
                               f"WHERE checked_at>=? AND {REFUSED} GROUP BY 1",
                         (now - 30 * 86400,)):
        if n >= 5:
            out[lid] = (ok or 0) / n
    return out


# ---------------------------------------------------------------------------
# 14 · x402 earners and pricing by topic
# ---------------------------------------------------------------------------

def paid_sellers(conn, now):
    """{(chain, payTo): (payments, paying wallets, listings)} for each wallet paid in the last 30 days.

    listings: the live listings that advertise it, best score first, each
    (score, id, slug, name, cheapest call in USD, description).
    """
    listings = defaultdict(list)
    for chain, addr, sid, slug, name, payment, price_min, q, desc in _q(conn, """
            SELECT p.chain, p.address, s.id, s.slug, s.name, s.payment, s.price_min,
                   COALESCE(s.quality_score, 0), s.description
            FROM service_paytos p JOIN services s ON s.id = p.service_id
            WHERE p.last_seen >= ? AND s.health IN ('ok','degraded') AND s.down_since IS NULL""", (now - 30 * 86400,)):
        listings[(chain, addr)].append((q, sid, slug, name, _price(payment, price_min), desc))
    sellers = {}
    for chain, addr, tx, payers in _q(conn, """
            SELECT chain, address, tx_30d, payers_30d FROM payto_activity
            WHERE measured=1 AND tx_30d > 0 AND checked_at >= ?""", (now - ONCHAIN_FRESH,)):
        if (chain, addr) in listings:
            sellers[(chain, addr)] = (tx, payers, sorted(listings[(chain, addr)], key=lambda r: (-r[0], r[1])))
    return sellers


def x402_earners(conn, now=None):
    """Paid x402 sellers, one row per payTo wallet, ranked by distinct paying wallets.

    Counted per (chain, address) from payto_activity (EIP-3009 USDC payments,
    30 days), so a wallet that several listings advertise counts once; the row
    names its best-scored listing and how many others share the wallet.
    Revenue is a floor: payments times the cheapest call price among them.
    """
    now = int(now or time.time())
    sellers = paid_sellers(conn, now)
    ranked = []
    for (chain, _addr), (tx, payers, ls) in sellers.items():
        prices = [r[4] for r in ls if r[4]]
        price = min(prices) if prices else None
        ranked.append({
            "slug": ls[0][2], "name": ls[0][3], "listings": len(ls),
            "chain": CHAIN_NAMES.get(chain, chain.title()),
            "payers": int(payers or 0), "payments": int(tx),
            "payments_per_payer": round(tx / payers, 1) if payers else None,
            "cheapest_usd": price,
            "revenue_floor_usd": round(tx * price, 2) if price else None,
        })
    ranked.sort(key=lambda r: (-r["payers"], -r["payments"]))
    floors = sorted((r["revenue_floor_usd"] for r in ranked if r["revenue_floor_usd"] is not None),
                    reverse=True)
    total_floor = round(sum(floors), 2)
    bands = Counter()
    for r in ranked:
        p = r["payers"]
        bands["1 payer" if p <= 1 else "2–9" if p < 10 else "10–99" if p < 100
              else "100–999" if p < 1000 else "1,000 or more"] += 1
    return {
        "available": bool(ranked),
        "sellers": len(ranked),
        "listings": sum(r["listings"] for r in ranked),
        "revenue_floor_total_usd": total_floor,
        "revenue_floor_top10_pct": _pct(sum(floors[:10]), total_floor) if total_floor else None,
        "payer_bands": _rows([(k, bands.get(k, 0)) for k in
                              ("1 payer", "2–9", "10–99", "100–999", "1,000 or more")]),
        "buyers": _by_buyer(conn, sellers),
        "top": ranked[:EARNERS_STORED],
    }


def _by_buyer(conn, sellers):
    """Paid sellers by who would buy what they sell; shown once nearly all carry a label."""
    labels = {(c, a): label for c, a, label in _q(conn, "SELECT chain, address, label FROM seller_buyers")}
    counted = Counter(labels[key] for key in sellers if key in labels)
    labelled = sum(counted.values())
    return {"available": bool(sellers) and labelled >= BUYERS_MIN_LABELLED * len(sellers),
            "labelled": labelled,
            "rows": _rows([(name, counted.get(key, 0)) for key, name in BUYER_GROUPS])}


def pricing_by_topic(conn):
    """Cheapest-call price quantiles per topic, reachable x402 APIs with a live 402."""
    per = defaultdict(list)
    for name, desc, payment, price_min in _q(conn, """
            SELECT name, description, payment, price_min FROM services
            WHERE health='ok' AND x402_ok=1"""):
        p = _price(payment, price_min)
        if p is None:
            continue
        hits = _topic_hits(name, desc)
        if len(hits) > 5:          # catalogue descriptions say nothing about topic
            continue
        for t in hits:
            per[t].append(p)
    out = []
    for t in TOPICS:
        ps = per.get(t) or []
        if len(ps) < PEER_MIN_LISTINGS:
            continue
        out.append({"topic": t, "n": len(ps),
                    "p25": round(_quantile(ps, .25), 4), "p50": round(_quantile(ps, .5), 4),
                    "p75": round(_quantile(ps, .75), 4),
                    "le_1c_pct": _pct(sum(1 for p in ps if p <= 0.01), len(ps))})
    out.sort(key=lambda r: -r["n"])
    return {"available": bool(out), "min_listings": PEER_MIN_LISTINGS, "rows": out}


# ---------------------------------------------------------------------------
# 15 · Peer comparison by topic
# ---------------------------------------------------------------------------

def _auth_bucket(auth, x402):
    auth = (auth or "").lower()
    if x402:
        return "x402"
    if "oauth" in auth:
        return "oauth"
    if auth in ("open", "none", "public"):
        return "open"
    return "key" if auth else "undeclared"


def peers_by_topic(conn, now):
    """Per topic and protocol: how the reachable listings compare."""
    up = {kind: _uptime(conn, kind, now) for kind in KINDS}
    cols = {
        "x402": "id, name, description, latency_ms, readiness_grade, NULL, NULL, NULL",
        "mcp": "id, name, description, latency_ms, readiness_grade, tool_count, auth_method, x402_supported",
        "a2a": "id, name, description, latency_ms, readiness_grade, NULL, NULL, NULL",
    }
    cells = defaultdict(lambda: {"n": 0, "lat": [], "up": [], "ab": 0, "tools": [], "auth": Counter()})
    for kind in KINDS:
        for lid, name, desc, lat, grade, tools, auth, x402 in _q(
                conn, f"SELECT {cols[kind]} FROM {TABLE[kind]} WHERE health='ok'"):
            hits = _topic_hits(name, desc)
            if len(hits) > 5:
                continue
            for t in hits:
                c = cells[(t, kind)]
                c["n"] += 1
                if lat is not None:
                    c["lat"].append(lat)
                if lid in up[kind]:
                    c["up"].append(up[kind][lid])
                if grade in ("A", "B"):
                    c["ab"] += 1
                if kind == "mcp":
                    if tools is not None:
                        c["tools"].append(tools)
                    c["auth"][_auth_bucket(auth, x402)] += 1
    rows = []
    for (t, kind), c in cells.items():
        if c["n"] < PEER_MIN_LISTINGS:
            continue
        row = {"topic": t, "kind": kind, "n": c["n"],
               "latency_p50_ms": round(_quantile(c["lat"], .5)) if c["lat"] else None,
               "uptime_median_pct": round(100 * _quantile(c["up"], .5), 1) if c["up"] else None,
               "uptime_100_pct": _pct(sum(1 for u in c["up"] if u >= 1), len(c["up"])) if c["up"] else None,
               "ready_ab_pct": _pct(c["ab"], c["n"])}
        if kind == "mcp":
            row["tools_median"] = round(_quantile(c["tools"], .5)) if c["tools"] else None
            declared = c["n"] - c["auth"].get("undeclared", 0)
            row["auth_declared_pct"] = _pct(declared, c["n"])
        rows.append(row)
    rows.sort(key=lambda r: (r["topic"], KINDS.index(r["kind"])))
    return {"available": bool(rows), "min_listings": PEER_MIN_LISTINGS, "rows": rows}


# ---------------------------------------------------------------------------
# 16 · Hosting platforms
# ---------------------------------------------------------------------------

HOSTING = (  # host suffix -> platform; first match wins
    ("workers.dev", "Cloudflare Workers"), ("pages.dev", "Cloudflare Pages"),
    ("vercel.app", "Vercel"), ("netlify.app", "Netlify"), ("onrender.com", "Render"),
    ("railway.app", "Railway"), ("fly.dev", "Fly.io"), ("herokuapp.com", "Heroku"),
    ("run.app", "Google Cloud Run"), ("appspot.com", "Google App Engine"),
    ("cloudfunctions.net", "Google Cloud Functions"),
    ("azurewebsites.net", "Azure"), ("azurecontainerapps.io", "Azure"),
    ("amazonaws.com", "AWS"), ("on.aws", "AWS"), ("awsapprunner.com", "AWS"),
    ("smithery.ai", "Smithery"), ("apify.com", "Apify"), ("apify.actor", "Apify"),
    ("hf.space", "Hugging Face Spaces"), ("replit.app", "Replit"), ("repl.co", "Replit"),
    ("deno.dev", "Deno Deploy"), ("deno.net", "Deno Deploy"), ("modal.run", "Modal"),
    ("supabase.co", "Supabase"), ("koyeb.app", "Koyeb"), ("zeabur.app", "Zeabur"),
    ("glitch.me", "Glitch"), ("github.io", "GitHub Pages"),
    ("ngrok-free.app", "Tunnel (ngrok, Cloudflare)"), ("ngrok.io", "Tunnel (ngrok, Cloudflare)"),
    ("ngrok.app", "Tunnel (ngrok, Cloudflare)"), ("trycloudflare.com", "Tunnel (ngrok, Cloudflare)"),
)


def platform_of(url) -> str | None:
    host = (urlsplit(str(url or "")).hostname or "").lower()
    if not host:
        return None
    for suffix, name in HOSTING:
        if host == suffix or host.endswith("." + suffix):
            return name
    return "Own domain or other"


def hosting(conn, now):
    """Reachability, uptime and latency by hosting platform (from the endpoint host)."""
    url_col = {"x402": "url", "mcp": "endpoint_url", "a2a": "endpoint_url"}
    out = {}
    for kind in KINDS:
        up = _uptime(conn, kind, now)
        cells = defaultdict(lambda: {"n": 0, "ok": 0, "lat": [], "up": []})
        for lid, url, health, lat in _q(
                conn, f"SELECT id, {url_col[kind]}, health, latency_ms FROM {TABLE[kind]}"):
            p = platform_of(url)
            if p is None:
                continue
            c = cells[p]
            c["n"] += 1
            if health == "ok":
                c["ok"] += 1
                if lat is not None:
                    c["lat"].append(lat)
            if lid in up:
                c["up"].append(up[lid])
        rows = []
        for p, c in cells.items():
            if c["n"] < PEER_MIN_LISTINGS:
                continue
            rows.append({"platform": p, "n": c["n"], "reachable_pct": _pct(c["ok"], c["n"]),
                         "latency_p50_ms": round(_quantile(c["lat"], .5)) if c["lat"] else None,
                         "uptime_median_pct": round(100 * _quantile(c["up"], .5), 1) if c["up"] else None,
                         "uptime_100_pct": _pct(sum(1 for u in c["up"] if u >= 1), len(c["up"])) if c["up"] else None})
        rows.sort(key=lambda r: -r["n"])
        out[kind] = rows
    return {"available": any(out.values()), "min_listings": PEER_MIN_LISTINGS, **out}


# ---------------------------------------------------------------------------
# 17 · Lifespan: are listings first seen in month M still reachable?
# ---------------------------------------------------------------------------

# Probe history starts here; earlier cohorts exist but were not watched daily.
HISTORY_START = {"x402": "2026-08-14", "mcp": "2026-10-13", "a2a": "2026-11-11"}
LIFESPAN_MIN_DAYS = 60   # a protocol needs this much daily history before cohorts mean much


def lifespan(conn, now):
    out = {}
    today = time.strftime("%Y-%m-%d", time.gmtime(now))
    for kind in KINDS:
        start = HISTORY_START[kind]
        days = (now - time.mktime(time.strptime(start, "%Y-%m-%d"))) // 86400
        rows = _q(conn, f"""
            SELECT strftime('%Y-%m', MIN(s.first_seen), 'unixepoch') m, t.health,
                   t.down_since
            FROM listing_sources s JOIN {TABLE[kind]} t ON t.id = s.listing_id
            WHERE s.kind=? GROUP BY s.listing_id""", (kind,))
        coh = defaultdict(lambda: {"n": 0, "reachable": 0, "down_14d": 0})
        for m, health, down_since in rows:
            if not m:
                continue
            c = coh[m]
            c["n"] += 1
            if health in ("ok", "degraded") and not down_since:
                c["reachable"] += 1
            if down_since and down_since <= now - 14 * 86400:
                c["down_14d"] += 1
        cohorts = [{"month": m, "n": c["n"], "reachable_pct": _pct(c["reachable"], c["n"]),
                    "down_over_14d_pct": _pct(c["down_14d"], c["n"])}
                   for m, c in sorted(coh.items()) if c["n"] >= PEER_MIN_LISTINGS][-8:]
        out[kind] = {"history_since": start, "history_days": int(days),
                     "enough_history": days >= LIFESPAN_MIN_DAYS, "cohorts": cohorts}
    return {"available": True, "as_of": today, "min_history_days": LIFESPAN_MIN_DAYS, **out}


# ---------------------------------------------------------------------------
# 18 · Rising open-source projects (GitHub stars over 14 days)
# ---------------------------------------------------------------------------

RISERS_DAYS = 14


def github_risers(conn, now):
    try:
        from . import history
        path = history.db_path()
        if not os.path.exists(path):
            return {"available": False, "reason": "no_history"}
        h = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    except Exception:  # noqa: BLE001
        return {"available": False, "reason": "no_history"}
    try:
        first = h.execute("SELECT MIN(day) FROM signal_daily WHERE source='github'").fetchone()[0]
        last = h.execute("SELECT MAX(day) FROM signal_daily WHERE source='github'").fetchone()[0]
        if not first or not last:
            return {"available": False, "reason": "no_history"}
        base_day = time.strftime("%Y-%m-%d", time.gmtime(
            time.mktime(time.strptime(last, "%Y-%m-%d")) - RISERS_DAYS * 86400))
        if base_day < first:
            return {"available": False, "reason": "collecting", "collecting_since": first,
                    "days_needed": RISERS_DAYS}
        rows = h.execute("""
            SELECT a.key, a.value, b.value FROM signal_daily a
            JOIN signal_daily b ON b.source=a.source AND b.key=a.key AND b.day=?
            WHERE a.source='github' AND a.day=? AND a.value IS NOT NULL AND b.value IS NOT NULL""",
                         (base_day, last)).fetchall()
    finally:
        h.close()
    names = dict(_q(conn, "SELECT repo, full_name FROM ext_github_repos"))
    gains = [{"repo": names.get(k) or k, "stars": v, "gained": v - b,
              "gained_pct": _pct(v - b, b) if b else None}
             for k, v, b in rows if v - b > 0]
    gains.sort(key=lambda r: -r["gained"])
    return {"available": bool(gains), "days": RISERS_DAYS, "from": base_day, "to": last,
            "repos_tracked": len(rows), "repos_gaining": len(gains), "top": gains[:15]}


# ---------------------------------------------------------------------------
# 19 · Crawlers and automated clients reading the directory
# ---------------------------------------------------------------------------

def crawler_traffic(conn, now, days=30):
    try:
        first = _one(conn, "SELECT MIN(day) FROM bot_traffic")
    except sqlite3.Error:
        return {"available": False, "reason": "collecting"}
    if not first:
        return {"available": False, "reason": "collecting"}
    since = time.strftime("%Y-%m-%d", time.gmtime(now - days * 86400))
    rows = _q(conn, "SELECT category, agent, SUM(requests), COUNT(DISTINCT day) FROM bot_traffic "
                    "WHERE day>=? GROUP BY 1, 2", (since,))
    total = sum(r[2] for r in rows)
    by_cat = Counter()
    for cat, _a, n, _d in rows:
        by_cat[cat] += n
    agents = sorted(({"category": c, "agent": a, "requests": int(n), "days": int(d)}
                     for c, a, n, d in rows if c != "Browser or unknown"),
                    key=lambda r: -r["requests"])
    covered = _one(conn, "SELECT COUNT(DISTINCT day) FROM bot_traffic WHERE day>=?", (since,)) or 0
    return {"available": total > 0, "since": max(since, first), "days_covered": int(covered),
            "requests": int(total),
            "by_category": _rows(sorted(by_cat.items(), key=lambda kv: -kv[1])),
            "top": agents[:20]}


# ---------------------------------------------------------------------------
# 20 · Payment patterns (needs the per-day on-chain series)
# ---------------------------------------------------------------------------

PATTERN_MIN_DAYS = 7


def payment_patterns(conn, now):
    """Bursts, fixed amounts and time to first payment, from payto_activity.

    Filled by the on-chain job since 2026-11-29; until a week of per-day
    series exists the section reports what is being collected.
    """
    try:
        rows = _q(conn, """
            SELECT address, chain, tx_30d, payers_30d, daily_json, distinct_amounts,
                   top_amount_share, max_window_tx, first_paid_at
            FROM payto_activity WHERE measured=1 AND tx_30d>0 AND daily_json IS NOT NULL""")
        since = _one(conn, "SELECT MIN(pattern_since) FROM payto_activity WHERE pattern_since IS NOT NULL")
    except sqlite3.Error:
        return {"available": False, "reason": "collecting"}
    if not rows or not since or now - since < PATTERN_MIN_DAYS * 86400:
        return {"available": False, "reason": "collecting",
                "collecting_since": time.strftime("%Y-%m-%d", time.gmtime(since)) if since else None,
                "days_needed": PATTERN_MIN_DAYS}
    burst = fixed = few_payers_many = 0
    active_days = []
    for _a, _c, tx, payers, daily, distinct, top_share, max_win, _f in rows:
        try:
            series = json.loads(daily) or {}
        except ValueError:
            series = {}
        days_active = sum(1 for v in series.values() if v)
        active_days.append(days_active)
        if max_win and tx and max_win >= 0.5 * tx and tx >= 100:
            burst += 1
        if top_share is not None and top_share >= 0.95 and tx >= 100:
            fixed += 1
        if payers and payers <= 3 and tx >= 1000:
            few_payers_many += 1
    n = len(rows)
    return {"available": True, "addresses": n,
            "active_days_median": round(_quantile(active_days, .5)) if active_days else None,
            "half_in_one_window_pct": _pct(burst, n),
            "one_amount_95_pct": _pct(fixed, n),
            "few_payers_many_payments_pct": _pct(few_payers_many, n)}


def compute_all(conn, now) -> dict:
    out = {}
    for key, fn in (("earners", lambda: x402_earners(conn, now)),
                    ("pricing_topics", lambda: pricing_by_topic(conn)),
                    ("peers", lambda: peers_by_topic(conn, now)),
                    ("hosting", lambda: hosting(conn, now)),
                    ("lifespan", lambda: lifespan(conn, now)),
                    ("risers", lambda: github_risers(conn, now)),
                    ("crawlers", lambda: crawler_traffic(conn, now)),
                    ("payment_patterns", lambda: payment_patterns(conn, now))):
        try:
            out[key] = fn()
        except Exception as e:  # noqa: BLE001 - one section must not sink the snapshot
            log.warning("stats insight %s failed: %r", key, e)
            out[key] = {"available": False, "reason": "error"}
    return out
