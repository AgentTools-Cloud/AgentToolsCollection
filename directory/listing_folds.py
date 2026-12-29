"""Fold A2A and MCP listings that are one address into one listing (2026-12-01).

  python -m directory.listing_folds --kind a2a|mcp [--retired] [--apply]

Dry run by default. One address means the same endpoint up to a trailing slash; the standby root of
an Apify Actor (<user>--<actor>.apify.actor) and its /mcp are one address too. The survivor
is the oldest claimed listing, else one the protocol review confirmed, else a healthy one, else
the oldest. Claimed listings are never folded or changed: a group that holds two of them keeps
both (reported for the owner); only fold_into(owner_approved=True), for a fold the owner asked
for, takes a claimed copy. The survivor's own data is not changed:
each copy's source pointers, owner edits, well-known bindings and claim invitations move to it,
its health history is dropped and its row deleted. The copy's slug and source identities go to
listing_folds, so its page answers 301 and its source keeps vouching for the survivor instead
of re-creating the copy.

--retired does the same for copies retired as duplicates before folds existed: their sources are
added to the listing the retirement names (or the one holding its address) and recorded as folds;
the retirement stays on record.

--registry-remotes (MCP) folds copies at different addresses: an official MCP Registry entry may declare
several remotes, the registry crawler lists the first, and other sources report the others as servers of
their own (306 entries were held as 673 listings on 2026-12-21). Listings at remotes of one entry whose
tool definitions are identical, that agree on being paid, that are on one site, and whose paths differ only
in transport segments (/mcp, /sse, /v1 ...) are one server and become one listing. One site is one host up
to a leading www, mcp or api label; a hosting platform's default hostname (workers.dev, onrender.com ...)
counts as that site when it is the entry's only site of its own. Remotes with other tools (a tier of its
own), with another resource in the path (one entry serves each dataset at its own path under the same two
tools), on another site (one entry lists a shop per country, each with the same tools), or with no readable
tools stay listed. The daily MCP health job runs this after its pass.

--left-addresses (MCP) folds a listing at an address another listing left. A source moves its listing (a
registry entry goes from workers.dev to its own domain); the next source that still names the old address
found nobody there and was given a listing of its own (98 of the 367 addresses left from 12-01 to
2026-12-29). See left_address_plan for when that is one server. The health job runs this too.
"""
from __future__ import annotations

import argparse
import json
import re
import time
from collections import defaultdict
from contextlib import closing

from . import db

TABLES = {"a2a": "a2a_agents", "mcp": "mcp_servers"}
GROUP_COLUMNS = "id, slug, endpoint_url, health, owner_verified, owner_edited"
# Groups per write transaction: folding all MCP groups at once held the writer for 21 s.
BATCH = 50
HEALTH_HISTORY = {"a2a": ("a2a_health_history", "agent_id"), "mcp": ("mcp_health_history", "server_id")}
MOVED = ("listing_sources", "listing_edits", "wellknown_endpoint_sources", "wellknown_reviewed_aliases")
# Repointed, but a row that would collide with the survivor's own stays as sent-mail history.
INVITES = ("claim_invite_candidates", "claim_invite_items", "claim_invite_outbox")
ACTOR = "admin:listing-folds"


def _claimed(row) -> bool:
    return bool(row["owner_verified"] or row["owner_edited"])


def _identities(conn, kind, row) -> set:
    found = {(row["source"], row["source_id"])} if row["source"] else set()
    found.update((s, i) for s, i in conn.execute(
        "SELECT source, source_id FROM listing_sources WHERE kind=? AND listing_id=?", (kind, row["id"])))
    return found


def _record_folds(conn, kind, slug, url, identities, survivor_id) -> None:
    now = int(time.time())
    for source, source_id in sorted(identities, key=str) or [(None, None)]:
        conn.execute(
            "INSERT OR IGNORE INTO listing_folds (kind, absorbed_slug, absorbed_url, source, source_id, "
            "survivor_id, folded_at) VALUES (?,?,?,?,?,?,?)",
            (kind, slug, db._exact_endpoint(url or "") or None, source,
             None if source_id is None else str(source_id), survivor_id, now))


def fold_into(conn, kind: str, survivor_id: int, absorbed_id: int, *, owner_approved: bool = False) -> dict:
    table = TABLES[kind]
    keep = conn.execute("SELECT * FROM %s WHERE id=?" % table, (survivor_id,)).fetchone()
    drop = conn.execute("SELECT * FROM %s WHERE id=?" % table, (absorbed_id,)).fetchone()
    if keep is None or drop is None or survivor_id == absorbed_id:
        raise ValueError("fold_into: %s/%s not two listings" % (survivor_id, absorbed_id))
    if _claimed(drop) and not owner_approved:
        raise ValueError("fold_into: a claimed listing is never folded into another")
    # The survivor's own identities must keep updating it, so they are never recorded as folds.
    _record_folds(conn, kind, drop["slug"], drop["endpoint_url"],
                  _identities(conn, kind, drop) - _identities(conn, kind, keep), survivor_id)
    conn.execute("UPDATE listing_folds SET survivor_id=? WHERE kind=? AND survivor_id=?",
                 (survivor_id, kind, absorbed_id))
    for tbl in MOVED + INVITES:
        conn.execute("UPDATE OR IGNORE %s SET listing_id=? WHERE kind=? AND listing_id=?" % tbl,
                     (survivor_id, kind, absorbed_id))
        if tbl in MOVED:
            conn.execute("DELETE FROM %s WHERE kind=? AND listing_id=?" % tbl, (kind, absorbed_id))
    history, column = HEALTH_HISTORY[kind]
    conn.execute("DELETE FROM %s WHERE %s=?" % (history, column), (absorbed_id,))
    conn.execute("DELETE FROM %s WHERE id=?" % table, (absorbed_id,))
    return {"survivor": keep["slug"], "absorbed": drop["slug"]}


def _group_key(url) -> str:
    key = db._exact_endpoint(url or "")
    match = db._APIFY_STANDBY_RE.match(key)
    if match is not None:  # an Apify Actor's standby root and its /mcp
        return match.group(1)
    return key[:-1] if key.endswith("/") and "?" not in key and ";" not in key else key


def same_address_groups(conn, kind: str) -> list:
    groups = defaultdict(list)
    for row in conn.execute("SELECT %s FROM %s WHERE COALESCE(endpoint_url,'')<>'' ORDER BY id"
                            % (GROUP_COLUMNS, TABLES[kind])):
        key = _group_key(row["endpoint_url"])
        if key:
            groups[key].append(row)
    return [rows for rows in groups.values() if len(rows) > 1]


def pick_survivor(conn, kind: str, rows: list):
    claimed = [r for r in rows if _claimed(r)]
    if claimed:
        return min(claimed, key=lambda r: r["id"])

    def confirmed(r):
        return conn.execute("SELECT 1 FROM agent_reviews WHERE kind=? AND listing_id=? AND endpoint=? "
                            "AND action IN ('keep','fix_address')",
                            (kind, r["id"], r["endpoint_url"] or "")).fetchone() is not None
    return min(rows, key=lambda r: (not confirmed(r), r["health"] != "ok", r["id"]))


def fold_groups(conn, kind: str, id_groups=None) -> dict:
    """Fold every same-address group, or only `id_groups` (re-read; skipped if no longer one address)."""
    folded, left = [], []
    if id_groups is None:
        groups = same_address_groups(conn, kind)
    else:
        groups = []
        for ids in id_groups:
            rows = conn.execute("SELECT %s FROM %s WHERE id IN (%s) ORDER BY id" % (
                GROUP_COLUMNS, TABLES[kind], ",".join("?" * len(ids))), list(ids)).fetchall()
            if len(rows) > 1 and len({_group_key(r["endpoint_url"]) for r in rows}) == 1:
                groups.append(rows)
    for rows in groups:
        keep = pick_survivor(conn, kind, rows)
        folded += [fold_into(conn, kind, keep["id"], r["id"]) for r in rows
                   if r["id"] != keep["id"] and not _claimed(r)]
        if sum(1 for r in rows if _claimed(r)) > 1:
            left.append([r["slug"] for r in rows if _claimed(r)])
    return {"groups": len(groups), "folded": len(folded), "left_alone": left, "sample": folded[:5]}


def _tool_definitions(raw) -> str:
    """Canonical text of a listing's tools (name, description and input schema), or "" when it has none."""
    try:
        tools = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return ""
    if not isinstance(tools, list):
        return ""
    tools = [t for t in tools if isinstance(t, dict) and t.get("name")]
    if not tools:
        return ""
    return json.dumps(sorted(tools, key=lambda t: str(t["name"])), sort_keys=True, ensure_ascii=False)


# Path segments that say how to talk to a server, not which resource it serves.
_TRANSPORT_SEGMENTS = frozenset({"mcp", "sse", "rpc", "jsonrpc", "api", "http", "stream", "streamable",
                                 "streamable-http", "message", "messages", "v1", "v2", "v3"})


def _resource(url) -> tuple:
    """What an address serves once host and transport segments are set aside: (path segments, query)."""
    from urllib.parse import urlsplit
    parts = urlsplit(db._exact_endpoint(url or ""))
    return (tuple(seg for seg in parts.path.lower().split("/") if seg and seg not in _TRANSPORT_SEGMENTS),
            parts.query)


def _same_server(row) -> tuple:
    """Listings with equal keys serve the same thing; None when the listing has no readable tools."""
    tools = _tool_definitions(row["tools_json"])
    return (tools, _resource(row["endpoint_url"]), bool(row["x402_supported"])) if tools else None


# Host labels that name the way in, not what is served: mcp.shop.example and shop.example are one site.
_ENTRY_LABELS = frozenset({"www", "mcp", "api"})


def _site(url) -> str:
    """The host of an address without leading www, mcp or api labels (and its port, when it states one)."""
    from urllib.parse import urlsplit
    parts = urlsplit(db._exact_endpoint(url or ""))
    labels = (parts.hostname or "").lower().split(".")
    while len(labels) > 2 and labels[0] in _ENTRY_LABELS:
        labels = labels[1:]
    return ".".join(labels) + (":%d" % parts.port if parts.port else "")


def _on_platform(url) -> bool:
    """Whether the address is a hosting platform's default hostname (workers.dev, onrender.com ...)."""
    from .stats_insights import HOSTING
    host = _site(url).rsplit(":", 1)[0]
    return any(host == suffix or host.endswith("." + suffix) for suffix, _name in HOSTING)


def _by_site(rows) -> list:
    """Split listings that serve the same thing into one group per site.

    Equal tools at another host are not one server: on 2026-12-22 single registry entries listed a shop per
    country, a sandbox next to production and several brands of one company, each with the same tool
    definitions. A platform's default hostname is another address of the deployment only when the entry has
    exactly one site of its own to belong to.
    """
    sites = defaultdict(list)
    for row in rows:
        sites[_site(row["endpoint_url"])].append(row)
    own = [site for site, members in sites.items() if not _on_platform(members[0]["endpoint_url"])]
    return [list(rows)] if len(own) == 1 else list(sites.values())


def _one_site(a, b) -> bool:
    return _site(a["endpoint_url"]) == _site(b["endpoint_url"]) or _on_platform(a["endpoint_url"]) \
        or _on_platform(b["endpoint_url"])


def registry_remote_plan(conn, remotes=None) -> tuple:
    """Read-only: ([(survivor_id, absorbed_id)], left_alone) for listings that are one registry entry.

    `remotes` maps a registry entry to the addresses it declares; by default the recorded ones
    (mcp_registry_remotes). Two listings are one server when both sit at remotes of the same entry, their
    tool definitions are identical, both are paid or both are not, they are on one site (_by_site), and their
    paths differ only in transport segments. Equal tools are not enough: on 2026-12-22 one entry served
    patents, filings and technical reports at three paths with the same two tool definitions. The survivor is
    the oldest claimed listing, else the registry's own listing, else one on the site's own host, else as for
    same-address copies. A claimed copy is never folded.
    """
    if remotes is None:
        remotes = defaultdict(list)
        for source_id, endpoint in conn.execute("SELECT source_id, endpoint FROM mcp_registry_remotes"):
            remotes[source_id].append(endpoint)
    wanted = {}
    for source_id, urls in remotes.items():
        keys = {key for key in (db._exact_endpoint(u or "") for u in urls) if key}
        if len(keys) > 1:
            for key in keys:
                for variant in db._slash_variants(key):
                    wanted.setdefault(variant, set()).add(source_id)
    if not wanted:
        return [], []
    members = defaultdict(dict)
    for row in conn.execute("SELECT id, endpoint_url FROM mcp_servers WHERE COALESCE(endpoint_url,'')<>''"):
        for source_id in wanted.get(db._exact_endpoint(row["endpoint_url"]), ()):
            members[source_id][row["id"]] = None
    plan, left, taken = [], [], set()
    for source_id in sorted(members):
        ids = [i for i in members[source_id] if i not in taken]
        if len(ids) < 2:
            continue
        rows = conn.execute("SELECT %s, tools_json, x402_supported, source, source_id FROM mcp_servers "
                            "WHERE id IN (%s) ORDER BY id" % (GROUP_COLUMNS, ",".join("?" * len(ids))), ids).fetchall()
        same = defaultdict(list)
        for row in rows:
            key = _same_server(row)
            if key:
                same[key].append(row)
        for group in (g for served in same.values() for g in _by_site(served)):
            if len(group) < 2:
                continue
            if any(_claimed(r) for r in group):
                keep = pick_survivor(conn, "mcp", group)
            else:
                own = [r for r in group if ("mcp-registry", source_id) in _identities(conn, "mcp", r)]
                keep = pick_survivor(conn, "mcp", own or [r for r in group if not _on_platform(r["endpoint_url"])]
                                     or group)
            for row in group:
                if row["id"] == keep["id"]:
                    continue
                if _claimed(row):
                    left.append((row["slug"], "claimed"))
                    continue
                plan.append((int(keep["id"]), int(row["id"])))
                taken.add(row["id"])
            taken.add(keep["id"])
    return plan, left


def fold_registry_remotes(conn, plan) -> dict:
    """Fold a plan of registry_remote_plan; each pair is re-read and skipped if it no longer qualifies."""
    folded = []
    for survivor_id, absorbed_id in plan:
        rows = {r["id"]: r for r in conn.execute(
            "SELECT %s, tools_json, x402_supported FROM mcp_servers WHERE id IN (?,?)" % GROUP_COLUMNS,
            (survivor_id, absorbed_id))}
        keep, drop = rows.get(survivor_id), rows.get(absorbed_id)
        if keep is None or drop is None or _claimed(drop):
            continue
        if _same_server(drop) is None or _same_server(drop) != _same_server(keep) or not _one_site(keep, drop):
            continue
        folded.append(fold_into(conn, "mcp", survivor_id, absorbed_id))
    return {"planned": len(plan), "folded": len(folded), "sample": folded[:5]}


LEFT_COLUMNS = "id, slug, endpoint_url, health, owner_verified, owner_edited, tools_json, x402_supported"


def _moved_from(keep, there) -> bool:
    """Whether the listing `there`, at an address `keep` left, is the server `keep` shows now.

    It is when both serve the same tool definitions, or, when neither shows its tools (both want credentials),
    when the two paths name the same resource. Other tools at the old address are another server: an entry
    that named /mcp and names /mcp/lite now left the full set where it was. A listing that answers is not
    given up for one that does not.
    """
    tools = _tool_definitions(keep["tools_json"])
    return (tools == _tool_definitions(there["tools_json"])
            and (bool(tools) or _resource(keep["endpoint_url"]) == _resource(there["endpoint_url"]))
            and bool(keep["x402_supported"]) == bool(there["x402_supported"])
            and (keep["health"] == "ok" or there["health"] != "ok")
            and not _claimed(there) and not db.same_listing_address(keep["endpoint_url"], there["endpoint_url"]))


def left_address_plan(conn) -> list:
    """Read-only: [(survivor_id, absorbed_id)] for MCP listings at an address another listing left.

    An approved address whose listing now stands elsewhere, by the word of the listing's own source, is an
    address it left (the source may have renamed its entry since: com.example.os/x became com.example/x). One
    the registry entry still declares is not: registry_remote_plan judges those.
    """
    plan, gone = [], set()
    for address, keep_id, source, source_id in conn.execute(
            "SELECT c.address, k.id, k.source, k.source_id FROM intake_candidates c JOIN mcp_servers k "
            "ON k.id=c.listing_id WHERE c.kind='mcp' AND c.state='approved' AND c.source=k.source "
            "AND COALESCE(k.endpoint_url,'') NOT IN ('', c.address) ORDER BY k.id").fetchall():
        forms = db._slash_variants(db._exact_endpoint(address))
        marks = ",".join("?" * len(forms))
        if source == "mcp-registry" and conn.execute(
                "SELECT 1 FROM mcp_registry_remotes WHERE source_id=? AND endpoint IN (%s)" % marks,
                [source_id, *forms]).fetchone():
            continue
        keep = conn.execute("SELECT %s FROM mcp_servers WHERE id=?" % LEFT_COLUMNS, (keep_id,)).fetchone()
        for there in conn.execute("SELECT %s FROM mcp_servers WHERE endpoint_url IN (%s) AND id<>?"
                                  % (LEFT_COLUMNS, marks), [*forms, keep_id]).fetchall():
            if not {keep_id, there["id"]} & gone and _moved_from(keep, there):
                plan.append((int(keep_id), int(there["id"])))
                gone.add(there["id"])
    return plan


def fold_left_addresses(conn, plan) -> dict:
    """Fold a plan of left_address_plan; each pair is re-read and skipped if it no longer qualifies."""
    folded = []
    for survivor_id, absorbed_id in plan:
        rows = {r["id"]: r for r in conn.execute(
            "SELECT %s FROM mcp_servers WHERE id IN (?,?)" % LEFT_COLUMNS, (survivor_id, absorbed_id))}
        keep, there = rows.get(survivor_id), rows.get(absorbed_id)
        if keep is not None and there is not None and _moved_from(keep, there):
            folded.append(fold_into(conn, "mcp", survivor_id, absorbed_id))
    return {"planned": len(plan), "folded": len(folded), "sample": folded[:5]}


def _snapshot(retirement) -> dict:
    snap = retirement["snapshot"]
    return json.loads(snap) if isinstance(snap, str) else (snap or {})


def plan_retired_duplicates(conn, kind: str) -> tuple:
    """Read-only: (count, [(retirement_id, survivor_id)], left_alone). Address lookups are slow on big hosts."""
    table = TABLES[kind]
    plan, left = [], []
    retired = conn.execute("SELECT * FROM retired_listings WHERE kind=? AND status='active' "
                           "AND reason_code='duplicate' ORDER BY id", (kind,)).fetchall()
    for r in retired:
        if conn.execute("SELECT 1 FROM listing_folds WHERE kind=? AND absorbed_slug=?",
                        (kind, r["slug"])).fetchone():
            continue
        row = _snapshot(r).get("row") or {}
        if row.get("owner_verified") or row.get("owner_edited"):
            left.append((r["slug"], "claimed"))
            continue
        survivor = None
        named = re.search(r"Duplicate of ([a-z0-9][a-z0-9-]*)", r["reason"] or "")
        if named:
            slug = named.group(1)
            slug = db.resolve_folded_slug(conn, kind, slug) or slug
            survivor = conn.execute("SELECT id FROM %s WHERE slug=?" % table, (slug,)).fetchone()
        if survivor is None:
            for (url,) in conn.execute("SELECT normalized_url FROM retired_listing_urls WHERE retirement_id=?",
                                       (r["id"],)).fetchall():
                survivor = db._find_exact_endpoint_row(conn, table, db._RETIREMENT_TABLES[kind][1], url)
                if survivor is not None:
                    break
        if survivor is None:
            left.append((r["slug"], "no live listing"))
            continue
        plan.append((int(r["id"]), int(survivor["id"])))
    return len(retired), plan, left


def fold_retired_duplicates(conn, kind: str, plan=None) -> dict:
    total, items, left = plan or plan_retired_duplicates(conn, kind)
    table = TABLES[kind]
    folded = []
    for retirement_id, survivor_id in items:
        r = conn.execute("SELECT * FROM retired_listings WHERE id=? AND status='active'",
                         (retirement_id,)).fetchone()
        survivor = conn.execute("SELECT * FROM %s WHERE id=?" % table, (survivor_id,)).fetchone()
        if r is None or survivor is None or conn.execute(
                "SELECT 1 FROM listing_folds WHERE kind=? AND absorbed_slug=?", (kind, r["slug"])).fetchone():
            continue
        snap = _snapshot(r)
        row = snap.get("row") or {}
        own = _identities(conn, kind, survivor)
        sources = [s for s in snap.get("sources") or [] if s.get("source")]
        now = int(time.time())
        for s in sources:
            if (s["source"], s.get("source_id")) in own or (s.get("source_id") and any(
                    int(o["id"]) != int(survivor["id"])
                    for o in db._source_identity_rows(conn, kind, s["source"], s["source_id"]))):
                continue
            conn.execute("INSERT OR IGNORE INTO listing_sources (kind, listing_id, source, source_id, source_url, "
                         "first_seen, last_seen) VALUES (?,?,?,?,?,?,?)",
                         (kind, survivor["id"], s["source"], s.get("source_id"), s.get("source_url"),
                          s.get("first_seen") or now, s.get("last_seen") or now))
        identities = {(s["source"], s.get("source_id")) for s in sources}
        if row.get("source"):
            identities.add((row["source"], row.get("source_id")))
        _record_folds(conn, kind, r["slug"], row.get("endpoint_url"), identities - own, survivor["id"])
        folded.append({"absorbed": r["slug"], "survivor": survivor["slug"]})
    return {"retired_duplicates": total, "folded": len(folded), "left_alone": left, "sample": folded[:5]}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", choices=sorted(TABLES), required=True)
    ap.add_argument("--retired", action="store_true", help="fold copies already retired as duplicates")
    ap.add_argument("--registry-remotes", action="store_true",
                    help="fold MCP copies at other remotes of one official MCP Registry entry (same tools)")
    ap.add_argument("--left-addresses", action="store_true",
                    help="fold MCP listings at an address another listing left (same tools)")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.registry_remotes or a.left_addresses:
        if a.kind != "mcp":
            ap.error("--registry-remotes and --left-addresses are for --kind mcp")
        fold = fold_registry_remotes if a.registry_remotes else fold_left_addresses
        with closing(db.connect(read_only=True)) as ro:
            plan, left = registry_remote_plan(ro) if a.registry_remotes else (left_address_plan(ro), [])
        out = {"planned": len(plan), "folded": 0, "left_alone": left, "sample": []}
        for start in range(0, len(plan), BATCH):
            with db.writer(immediate=True) as conn:
                db.set_change_source(conn, ACTOR)
                part = fold(conn, plan[start:start + BATCH])
                db._reset_change_source(conn)
                if not a.apply:
                    conn.rollback()
            out["folded"] += part["folded"]
            out["sample"] = (out["sample"] + part["sample"])[:5]
    elif a.retired:
        with closing(db.connect(read_only=True)) as ro:
            plan = plan_retired_duplicates(ro, a.kind)
        with db.writer(immediate=True) as conn:
            db.set_change_source(conn, ACTOR)
            out = fold_retired_duplicates(conn, a.kind, plan)
            db._reset_change_source(conn)
            if not a.apply:
                conn.rollback()
    else:
        with closing(db.connect(read_only=True)) as ro:
            id_groups = [[r["id"] for r in rows] for rows in same_address_groups(ro, a.kind)]
        out = {"groups": len(id_groups), "folded": 0, "left_alone": [], "sample": []}
        for start in range(0, len(id_groups), BATCH):
            with db.writer(immediate=True) as conn:
                db.set_change_source(conn, ACTOR)
                part = fold_groups(conn, a.kind, id_groups[start:start + BATCH])
                db._reset_change_source(conn)
                if not a.apply:
                    conn.rollback()
            out["folded"] += part["folded"]
            out["left_alone"] += part["left_alone"]
            out["sample"] = (out["sample"] + part["sample"])[:5]
    if not a.apply:
        out["dry_run"] = True
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
