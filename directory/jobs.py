"""CLI entry for periodic crawl + health jobs.

Usage:
  python -m directory.jobs init
  python -m directory.jobs crawl [source]
  python -m directory.jobs health
  python -m directory.jobs stats
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import threading
import datetime as _dt
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from . import a2a as a2a_mod
from . import a2a_access, a2a_payment, a2a_readiness, listing_readiness
from . import crawlers, db, listing_folds, mailer, public_http
from . import ownership as ownership_mod
from . import agenstry as agenstry_mod
from . import botsrated as botsrated_mod
from . import capkey as capkey_mod
from . import flows as flows_mod
from . import paygent as paygent_mod
from . import zero as zero_mod
from . import directories as directories_mod
from . import prowl as prowl_mod
from . import wellknown as wellknown_mod
from . import peers as peers_mod
from . import mcp_auth_discovery, mcp_safety, mcp_server_card

# agenstry.com reverse-crawl. Its MCP servers come from the export feed
# ("agenstry-feed"). The anonymous /api/mcp-servers window (50 rows, 48 of
# them also in the feed on 2026-12-03) was dropped: it answered 429 on 12-02
# and 12-03 even after 9 quiet hours and only refreshed rows the feed covers.
crawlers.MCP_CRAWLERS["prowl"] = prowl_mod.fetch_prowl_mcp
crawlers.MCP_CRAWLERS["wellknown"] = wellknown_mod.fetch_wellknown_mcp
crawlers.MCP_CRAWLERS["capkey"] = capkey_mod.fetch_capkey_mcp
crawlers.MCP_CRAWLERS["agenstry-feed"] = agenstry_mod.fetch_agenstry_feed_mcp

# paygent.net reverse-crawl: register its x402 payment index (x402/mpp/l402)
# as an x402 source; crawl runs via ALL_CRAWLERS -> cmd_crawl -> upsert_service.
crawlers.ALL_CRAWLERS["paygent-discover"] = paygent_mod.fetch_paygent_discover
crawlers.ALL_CRAWLERS["flows-litprotocol"] = flows_mod.fetch_flows_litprotocol
crawlers.ALL_CRAWLERS["x402-fuchss"] = crawlers.fetch_x402_fuchss
crawlers.ALL_CRAWLERS["zero"] = zero_mod.fetch_zero
for _name, _fn in directories_mod.FETCHERS.items():
    crawlers.ALL_CRAWLERS[_name] = _fn
# Peer directories that crawl us, used as discovery leads (peers.py).
for _name, _fn in peers_mod.MCP_FETCHERS.items():
    crawlers.MCP_CRAWLERS[_name] = _fn
for _name, _fn in peers_mod.X402_FETCHERS.items():
    crawlers.ALL_CRAWLERS[_name] = _fn

log = logging.getLogger("directory.jobs")
SEED_FILE = Path(__file__).resolve().parent / "seed.json"
A2A_SEED_FILE = Path(__file__).resolve().parent / "a2a_seed.json"


def cmd_init() -> int:
    db.init_db()
    log.info("schema initialized at %s", db.DEFAULT_DB_PATH)
    if SEED_FILE.exists():
        with SEED_FILE.open(encoding="utf-8") as f:
            seed = json.load(f)
        added = 0
        with db.writer() as c:
            for row in seed:
                row.setdefault("source", "manual")
                row.setdefault("source_id", row.get("slug") or row["url"])
                created, _ = db.upsert_service(c, dict(row, _intake_approved=True))
                added += int(created)
        log.info("seeded %d new services (file has %d)", added, len(seed))
    return 0


def _start_run(name: str) -> int:
    def op():
        with db.writer() as c:
            return db.record_crawl_start(c, name)
    return db.with_retry(op)


def _finish_run(run_id: int, added: int, updated: int, errors: list[str], status: str) -> None:
    def op():
        with db.writer() as c:
            db.record_crawl_finish(c, run_id, added, updated, errors, status=status)
    db.with_retry(op)


QUARANTINE_DAYS = int(os.environ.get("AGENT_TOOLS_QUARANTINE_DAYS", "14"))
# A listing that stops answering is "degraded" at first and "down" after this many days
# of consecutive failure (counted from down_since).
DOWN_AFTER_DAYS = 14
# Hosts their operator has shut down for good. The days of "degraded" are for an outage that may
# pass; a listing on one of these hosts that fails its probe is shown "down" at once, and its
# down_since still records when it really stopped answering (2026-12-17 user rule).
SHUT_DOWN_HOSTS = frozenset({
    # Smithery retired its hosted gateway (https://smithery.ai/future); the DNS record went on 2026-12-17.
    "server.smithery.ai",
    # Its operator wrote on 2026-12-26 that the domain was sold and the site shut down. It now redirects to
    # agent402.tools, where the paths listed here answer 404.
    "agent402.dev",
    # Their operators wrote that the service is discontinued (the first three on 2026-12-16, the last on 2026-12-29).
    "verza.dev",
    "zaref.dev",
    "jurat.dev",
    "automaton-utilities.borishrncir.workers.dev",
    "slop-checker.lazynext.com",
    "checker.lazynext.com",
})
_ADDRESS_COLUMN = {"services": "url", "a2a_agents": "endpoint_url", "mcp_servers": "endpoint_url"}
_RESOURCE_LIST_SOURCES = {"flows-litprotocol", "x402-fuchss"}


def host_shut_down(url) -> bool:
    return (urlsplit(str(url or "")).hostname or "") in SHUT_DOWN_HOSTS


def _on_shut_down_host(table: str) -> tuple[str, list[str]]:
    """SQL condition, with its parameters, that is true for a row whose address is on a shut-down host."""
    column = _ADDRESS_COLUMN[table]
    patterns = [f"{scheme}://{host}{rest}" for host in sorted(SHUT_DOWN_HOSTS)
                for scheme in ("https", "http") for rest in ("", "/%", ":%", "?%")]
    if not patterns:
        return "0", []
    return "(" + " OR ".join(f"COALESCE({column}, '') LIKE ?" for _ in patterns) + ")", patterns


def _resource_key(value) -> str:
    return str(value or "").strip().lower().rstrip("/")


def _item_resource_keys(item: dict) -> set[str]:
    return {
        key
        for sample in (item.get("resource_samples") or [])
        if isinstance(sample, dict)
        if (key := _resource_key(sample.get("url")))
    }


def _filter_claimed_resource_items(items: list[dict], source: str) -> list[dict]:
    """Skip cross-source duplicates while preserving distinct same-host APIs."""
    known_source_ids: set[str] = set()
    claimed_resources: set[str] = set()
    with db.connect(read_only=True) as conn:
        for row in conn.execute(
            "SELECT source, source_id, url, resource_samples FROM services"
        ).fetchall():
            if row["source"] == source and row["source_id"]:
                known_source_ids.add(str(row["source_id"]))
            url_key = _resource_key(row["url"])
            if url_key:
                claimed_resources.add(url_key)
            try:
                samples = json.loads(row["resource_samples"] or "[]")
            except (TypeError, json.JSONDecodeError):
                samples = []
            for sample in samples:
                if not isinstance(sample, dict):
                    continue
                sample_key = _resource_key(sample.get("url"))
                if sample_key:
                    claimed_resources.add(sample_key)

    kept: list[dict] = []
    skipped = 0
    for item in items:
        source_id = str(item.get("source_id") or "")
        if source_id and source_id in known_source_ids:
            kept.append(item)
            continue
        resources = _item_resource_keys(item)
        if resources:
            if resources.issubset(claimed_resources):
                skipped += 1
                continue
        elif _resource_key(item.get("url")) in claimed_resources:
            skipped += 1
            continue
        kept.append(item)
    log.info("%s resource dedup: kept=%d skipped=%d", source, len(kept), skipped)
    return kept


def _record_failures(c, table: str, ids, now: int) -> None:
    """Right after a batch's probe verdicts are written: a failed probe starts (or keeps) down_since,
    any other verdict clears it, and a failure younger than DOWN_AFTER_DAYS is shown as degraded
    unless the listing is on a host in SHUT_DOWN_HOSTS."""
    ids = [int(i) for i in ids]
    cutoff = now - DOWN_AFTER_DAYS * 86400
    gone, gone_args = _on_shut_down_host(table)
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        only = "id IN (%s)" % ",".join("?" * len(chunk))
        c.execute(f"UPDATE {table} SET down_since=NULL WHERE {only} "
                  f"AND health!='down' AND down_since IS NOT NULL", chunk)
        c.execute(f"UPDATE {table} SET down_since=? WHERE {only} "
                  f"AND health='down' AND down_since IS NULL", [now, *chunk])
        c.execute(f"UPDATE {table} SET health='degraded' WHERE {only} "
                  f"AND health='down' AND down_since > ? AND NOT {gone}", [*chunk, cutoff, *gone_args])


def _maintain_down_since(table: str) -> None:
    """Whole-table sweep after a health pass (2026-12-02 user rule): a listing that has failed for
    DOWN_AFTER_DAYS in a row becomes "down", a younger failure stays "degraded", and a row whose
    down_since passed QUARANTINE_DAYS is probed by the daily quarantine pass only. A failure on a
    host in SHUT_DOWN_HOSTS is "down" whatever its age."""
    _now = int(time.time())
    cutoff = _now - DOWN_AFTER_DAYS * 86400
    gone, gone_args = _on_shut_down_host(table)

    def op():
        with db.writer() as c:
            c.execute(f"UPDATE {table} SET down_since=NULL WHERE health='ok' AND down_since IS NOT NULL")
            c.execute(f"UPDATE {table} SET down_since=? WHERE health='down' AND down_since IS NULL", (_now,))
            c.execute(f"UPDATE {table} SET health='degraded' WHERE health='down' AND down_since > ? "
                      f"AND NOT {gone}", (cutoff, *gone_args))
            c.execute(f"UPDATE {table} SET health='down' "
                      f"WHERE health='degraded' AND down_since IS NOT NULL AND down_since <= ?", (cutoff,))
            c.execute(f"UPDATE {table} SET health='down' "
                      f"WHERE health='degraded' AND down_since IS NOT NULL AND {gone}", gone_args)
    db.with_retry(op)


# A listing that gave a pass no answer, or a 5xx, and has not been failing for ASK_AGAIN_DAYS is asked up to
# twice more when the pass is over. One request used to be the verdict of the day: of 1,522 such listings on
# 2026-12-29, 238 answered when asked again that afternoon and 27 more at the next repeat (8 at a third). The
# first repeat starts a service that was put to sleep, the second, at least a minute later, finds it running.
ASK_AGAIN_DAYS = 7
ASK_AGAIN_PER_HOST = 200  # listings of one host; of a platform that is down the others keep the first outcome
_ASK_AGAIN_GAP_DEFAULT = "60"  # seconds; read on use like _HOST_GAP_DEFAULT


def _failing_lately(down_since, now: int) -> bool:
    return down_since is None or down_since > now - ASK_AGAIN_DAYS * 86400


def _wait_ask_again_gap(began: float) -> None:
    """Sleeps until the second repeat may begin; `began`: time.monotonic() at the start of the first."""
    try:
        gap = float(os.environ.get("AGENT_TOOLS_ASK_AGAIN_GAP", _ASK_AGAIN_GAP_DEFAULT))
    except ValueError:
        gap = float(_ASK_AGAIN_GAP_DEFAULT)
    time.sleep(max(0.0, began + gap - time.monotonic()))


def _probe_rounds(rows, probe, verdict, address: str, what: str, batch_size: int = 100, workers: int = 16):
    """Probes the listings of a pass and yields them in lists of (row, outcome), each listing once: those asked
    again (see above) come last, with the outcome of their last probe.

    `verdict(outcome)`: the (status, HTTP status) in what `probe(row)` returned. `address`: the column asked."""
    from concurrent.futures import ThreadPoolExecutor

    def ask(batch):
        with ThreadPoolExecutor(max_workers=workers) as ex:
            return list(zip(batch, ex.map(probe, batch)))

    def silent(outcome) -> bool:
        status, code = verdict(outcome)
        return status == "down" and (code is None or code >= 500)

    now = int(time.time())
    waiting: list = []
    held: dict = {}
    for start in range(0, len(rows), batch_size):
        judged = []
        for row, outcome in ask(rows[start:start + batch_size]):
            host = _probe_host(row[address])
            if (silent(outcome) and _failing_lately(row["down_since"], now)
                    and held.get(host, 0) < ASK_AGAIN_PER_HOST):
                held[host] = held.get(host, 0) + 1
                waiting.append(row)
            else:
                judged.append((row, outcome))
        if judged:
            yield judged
    asked, began = len(waiting), None
    for last in (False, True):
        if not waiting:
            break
        if began is not None:
            _wait_ask_again_gap(began)
        began = time.monotonic()
        still: list = []
        n_silent = 0
        for start in range(0, len(waiting), batch_size):
            judged = []
            for row, outcome in ask(waiting[start:start + batch_size]):
                n_silent += silent(outcome)
                if silent(outcome) and not last:
                    still.append(row)
                else:
                    judged.append((row, outcome))
            if judged:
                yield judged
        waiting = still
    if asked:
        log.info("%s health: %d listing(s) gave no answer in the pass and were asked again, %d still silent",
                 what, asked, n_silent)


def cmd_health_quarantined() -> int:
    """Daily low-frequency probe of quarantined (down > QUARANTINE_DAYS) entries.

    Anything that recovers has its down_since cleared by _maintain_down_since and
    rejoins the normal high-frequency pool automatically.
    """
    cmd_health(quarantined_only=True)
    cmd_health_a2a(quarantined_only=True)
    cmd_health_mcp(quarantined_only=True)
    return 0


def _ingest_rows(kind, source, items, upsert, batch_size=100):
    from .ingestion import ingest_batch
    total = dict(added=0, updated=0, rejected=0, errors=[])
    for n, batch in enumerate(db.write_batches(items, batch_size)):
        if n:
            time.sleep(0.05)
        def op(batch=batch):
            with db.writer(immediate=True) as conn:
                return ingest_batch(conn, kind, source, batch, upsert)
        try:
            result = db.with_retry(op)
        except Exception as exc:
            # Do not advance incremental watermarks after an uncommitted batch.
            log.warning('%s %s: a batch was not written and the crawl stops here', kind, source, exc_info=True)
            total['errors'].append('batch failed: ' + type(exc).__name__)
            break
        for key in ('added', 'updated', 'rejected'):
            total[key] += result[key]
        if result.get('changed'):
            total['changed'] = total.get('changed', 0) + result['changed']
        for key in ('stale', 'warnings', 'held'):
            if key in result:
                total[key] = total.get(key, 0) + result[key]
        if result.get('warnings'):
            log.warning('source endpoint mismatch: kind=%s source=%s new_pairs=%d; current primary retained',
                        kind, source, result['warnings'])
        total['errors'].extend(result['errors'])
    # updated = re-seen existing listings; changed = those whose public fields moved.
    log.info('ingestion %s: added=%d updated=%d changed=%d rejected=%d errors=%d', source,
             total['added'], total['updated'], total.get('changed', 0), total['rejected'],
             len(total['errors']))
    return total


def _run_one(name):
    fn = crawlers.ALL_CRAWLERS[name]
    errors = []
    added = updated = 0
    run_id = _start_run(name)
    try:
        items = fn()
    except crawlers.PartialCrawl as e:
        # Half an answer beats none, but the appended error is what makes
        # _finish_run record the run as partial instead of clean.
        items = e.items
        errors.append(f"incomplete crawl: {e.reason}")
        log.warning("crawl %s incomplete (%s); keeping %d items",
                    name, e.reason, len(items))
    except Exception as e:
        errors.append(f"fetch failed: {e!r}")
        peers_mod.settle(name, False)
        _finish_run(run_id, 0, 0, errors, status="error")
        return 0, 0, errors

    if name in _RESOURCE_LIST_SOURCES:
        items = _filter_claimed_resource_items(items, name)

    if (name == "paygent-discover" or name in directories_mod.FETCHERS
            or name in peers_mod.X402_FETCHERS):
        with db.connect(read_only=True) as c:
            claimed_origins = {
                db._canonical_origin(row[0])
                for row in c.execute(
                    "SELECT url FROM services WHERE source != ?",
                    (name,),
                ).fetchall()
            }
        items = [
            item for item in items
            if db._canonical_origin(item.get("url") or "") not in claimed_origins
        ]

    def upsert(conn, row):
        if not crawlers._url_acceptable(row.get('url') or ''):
            raise db.MetadataValidationError('retired_or_invalid_endpoint')
        return db.upsert_service(conn, row)
    result = _ingest_rows('x402', name, items, upsert, batch_size=50)
    added, updated = result['added'], result['updated']
    errors.extend(result['errors'])
    # Peer sources advance their weekly mark only once the rows are in.
    peers_mod.settle(name, not errors)

    _finish_run(run_id, added, updated, errors,
                status="ok" if not errors else "partial")
    return added, updated, errors


def cmd_crawl(only=None) -> int:
    if only and only not in crawlers.ALL_CRAWLERS:
        print(f"unknown source {only!r}. available: {list(crawlers.ALL_CRAWLERS)}", file=sys.stderr)
        return 2
    names = [only] if only else list(crawlers.ALL_CRAWLERS)
    total_added = total_updated = 0
    for n in names:
        added, updated, errors = _run_one(n)
        log.info("crawl %s: added=%d updated=%d errors=%d", n, added, updated, len(errors))
        for e in errors[:5]:
            log.warning("  %s: %s", n, e)
        total_added += added
        total_updated += updated
    log.info("done. added=%d updated=%d", total_added, total_updated)
    if total_added:
        log.info("probing %d newly added service(s) for health...", total_added)
        cmd_health(only_unknown=True)
    # The single agent-tools-crawl timer also refreshes the MCP + A2A
    # directories so all three resource types stay current together.
    if only is None:
        try:
            cmd_crawl_mcp()
        except Exception as e:
            log.warning("mcp crawl failed: %r", e)
        try:
            cmd_crawl_a2a()
        except Exception as e:
            log.warning("a2a crawl failed: %r", e)
        try:
            cmd_shared_hosts()
        except Exception as e:
            log.warning("shared-host refresh failed: %r", e)
        # Clear the submission queue automatically — there is no human
        # gate. verified -> listed, rejected -> dropped, uncertain ->
        # retried next cycle.
        try:
            cmd_auto_review()
        except Exception as e:
            log.warning("auto-review failed: %r", e)
    return 0


def _upsert_wellknown_listing(conn, kind: str, row: dict) -> tuple[bool, int]:
    from .wellknown_binding import upsert_listing
    return upsert_listing(conn, kind, row)


def _upsert_wellknown_a2a_rows(rows: list[dict]) -> tuple[int, int, list[str]]:
    result = _ingest_rows('a2a', 'wellknown', rows,
                          lambda conn, row: _upsert_wellknown_listing(conn, 'a2a', row))
    return result['added'], result['updated'], result['errors']


def cmd_crawl_mcp(only=None, *, probe_new=True) -> int:
    """Import MCP servers from the standalone MCP directory sources."""
    names = [only] if only else list(crawlers.MCP_CRAWLERS)
    total_added = total_updated = total_changed = 0
    for name in names:
        fn = crawlers.MCP_CRAWLERS.get(name)
        if fn is None:
            print(f"unknown mcp source {name!r}. available: {list(crawlers.MCP_CRAWLERS)}",
                  file=sys.stderr)
            return 2
        run_id = _start_run(f"mcp:{name}")
        errors: list[str] = []
        added = updated = 0
        deleted = 0
        since = None
        kwargs: dict = {}
        if name == "mcp-registry":
            with db.writer() as c:
                since = db.get_meta(c, "mcp_registry:updated_since")
            if since:
                kwargs["updated_since"] = since
        truncated = ""
        try:
            items = fn(**kwargs)
        except crawlers.PartialCrawl as e:
            # Keep what came back, but the watermark must not move past the
            # part we never saw, or those entries are lost for good.
            items, truncated = e.items, e.reason
            errors.append(f"incomplete crawl: {e.reason}")
            log.warning("mcp crawl %s incomplete (%s); keeping %d items, "
                        "watermark held", name, e.reason, len(items))
        except Exception as e:
            peers_mod.settle(name, False)
            _finish_run(run_id, 0, 0, [f"fetch failed: {e!r}"], status="error")
            log.warning("mcp crawl %s fetch failed: %r", name, e)
            continue
        max_updated = since
        if name == "mcp-registry":
            for it in items:
                u = it.get("_updated_at")
                if u and (max_updated is None or u > max_updated):
                    max_updated = u
            del_ids = [it["source_id"] for it in items
                       if it.get("_status") and it["_status"] != "active"]
            for ids in db.write_batches(del_ids):
                def _del(ids=ids):
                    with db.writer() as c:
                        return sum(db.delete_mcp_by_source(c, "mcp-registry", sid)
                                   for sid in ids)
                deleted += db.with_retry(_del)
            items = [it for it in items
                     if not (it.get("_status") and it["_status"] != "active")]
            declared = [(it["source_id"], it.get("_remotes") or []) for it in items] + [(sid, []) for sid in del_ids]
            for chunk in db.write_batches(declared):
                def _remotes(chunk=chunk):
                    with db.writer() as c:
                        for sid, urls in chunk:
                            db.set_mcp_registry_remotes(c, sid, urls if len(urls) > 1 else [])
                db.with_retry(_remotes)
        upsert = (lambda conn, row: _upsert_wellknown_listing(conn, 'mcp', row)) if name == 'wellknown' else db.upsert_mcp_server
        result = _ingest_rows('mcp', name, items, upsert)
        added, updated = result['added'], result['updated']
        errors.extend(result['errors'])
        peers_mod.settle(name, not errors)
        _finish_run(run_id, added, updated, errors,
                    status="ok" if not errors else "partial")
        if name == "mcp-registry" and max_updated and not truncated and not errors:
            with db.writer() as c:
                db.set_meta(c, "mcp_registry:updated_since", max_updated)
        changed = result.get('changed', 0)
        log.info("mcp crawl %s: added=%d updated=%d changed=%d deleted=%d errors=%d",
                 name, added, updated, changed, deleted, len(errors))
        total_added += added; total_updated += updated; total_changed += changed
    log.info("mcp crawl done. added=%d updated=%d changed=%d",
             total_added, total_updated, total_changed)
    if total_added and probe_new:
        cmd_health_mcp(only_unknown=True)
    return 0


CODE_FULL_RUN = "mcp:code:full"
CODE_INCR_RUN = "mcp:code"
CODE_INCR_OVERLAP_DAYS = 2


def _code_pushed_since():
    """Start date for an incremental code crawl, or None when no complete
    baseline exists yet (then the run is a full one)."""
    from datetime import datetime, timedelta, timezone
    with db.connect(read_only=True) as c:
        full = c.execute("SELECT MAX(started_at) FROM crawl_runs WHERE source=? AND status='ok'",
                         (CODE_FULL_RUN,)).fetchone()[0]
        if not full:
            return None
        last = c.execute("SELECT MAX(started_at) FROM crawl_runs WHERE source IN (?,?) "
                         "AND status='ok' AND started_at>=?",
                         (CODE_FULL_RUN, CODE_INCR_RUN, full)).fetchone()[0]
    day = datetime.fromtimestamp(last, timezone.utc).date()
    return day - timedelta(days=CODE_INCR_OVERLAP_DAYS)


def _code_backdate(rows) -> int:
    """First-seen time of our code rows = repository / package creation time,
    so the imported backlog does not show up as new listings today."""
    want = {(r["source"], r["source_id"]): r["created_at"]
            for r in rows if r.get("created_at")}
    if not want:
        return 0
    # One read to find the rows that are dated later than their creation, then
    # short writes by primary key: (source, source_id) has no index, and one
    # long write transaction would block the site.
    sources = sorted({s for s, _ in want})
    with db.connect(read_only=True) as c:
        todo = [(want[(s, sid)], rid)
                for rid, s, sid, ts in c.execute(
                    "SELECT id, source, source_id, created_at FROM mcp_servers "
                    f"WHERE source IN ({','.join('?' * len(sources))}) "
                    "AND COALESCE(endpoint_url,'')=''", sources)
                if (s, sid) in want and (ts or 0) > want[(s, sid)]]
    n = 0
    for i in range(0, len(todo), 500):
        chunk = todo[i:i + 500]

        def op(chunk=chunk):
            with db.writer() as c:
                c.executemany("UPDATE mcp_servers SET created_at=? WHERE id=?", chunk)
            return len(chunk)
        n += db.with_retry(op)
    return n


def cmd_crawl_code(github_limit: int | None = None, npm_limit: int | None = None,
                   min_stars: int = 0, full: bool = False, baidu: bool | None = None,
                   from_file: str | None = None, remote_parts: tuple[str, ...] = ()) -> int:
    """Import code-only MCP servers (GitHub topics, package keywords and the
    directories in code_sources). Rows have no endpoint: never probed,
    separate sub-directory. Baidu MCP World (slow keyword walk) runs on full
    runs and on Sundays unless `baidu` says otherwise.

    The first run (or --full) imports everything as a baseline; later runs
    only ask GitHub for repositories pushed since the last successful run.
    Rows are dated by repository / package creation, so a baseline import
    never reads as thousands of servers added in one day.

    Every fetch is saved (gzip JSON lines) before classification and import;
    `from_file` resumes from such a file without fetching again."""
    from . import code_mcp, code_sources
    if from_file:
        rows, info, meta = code_mcp.load_fetch(from_file)
        is_full, since = bool(meta.get("is_full")), meta.get("since")
        run_id = _start_run(CODE_FULL_RUN if is_full else CODE_INCR_RUN)
        log.info("code mcp: resuming from %s (%d rows)", from_file, len(rows))
    else:
        since = None if (full or min_stars or github_limit) else _code_pushed_since()
        is_full = since is None and not (min_stars or github_limit)
        if baidu is None:
            from datetime import date
            baidu = is_full or date.today().weekday() == 6
        run_id = _start_run(CODE_FULL_RUN if is_full else CODE_INCR_RUN)
        try:
            rows, info = code_mcp.fetch_all(github_limit=github_limit,
                                            npm_limit=npm_limit or code_mcp.NPM_MAX,
                                            min_stars=min_stars, pushed_since=since,
                                            baidu=baidu, remote_parts=remote_parts)
        except Exception as e:  # noqa: BLE001 - network / API failure
            _finish_run(run_id, 0, 0, [f"fetch failed: {e!r}"], status="error")
            log.warning("code mcp fetch failed: %r", e)
            return 1
        try:
            path = code_mcp.save_fetch(rows, info, {
                "is_full": is_full, "since": since.isoformat() if since else None})
            log.info("code mcp: fetch saved to %s", path)
        except Exception as e:  # noqa: BLE001 - a resume file is a convenience
            log.warning("code mcp: could not save the fetch: %r", e)
    refused = [r for r in rows if code_mcp.refused(r)]
    if refused:
        rows = [r for r in rows if not code_mcp.refused(r)]
        log.info("code mcp: %d rows from operators that refuse our checker left out", len(refused))
    # Before classification, so the model judges the text we list.
    # What we show for an ecosyste.ms-discovered package comes from its own
    # registry (code_meta); ecosyste.ms data stays only where that failed.
    from . import code_meta
    try:
        # Cached registry answers only: reading every candidate (most are
        # not servers) would cost hours; new servers are read below.
        rows, _ = code_meta.apply_official(rows, budget=0)
    except Exception as e:  # noqa: BLE001 - keep the crawl; metadata is retried next run
        log.warning("code mcp: official registry metadata failed: %r", e)
    from . import code_classify
    classify_on = code_classify.configured()
    skipped = 0
    if classify_on:
        classes = code_classify.classify(rows)
        keep = [r for r in rows
                if classes.get((r["source"], r["source_id"])) in code_classify.KEEP]
        skipped = len(rows) - len(keep)
        rows = keep
    else:
        log.warning("code mcp: no classifier model configured; importing unfiltered")
    try:
        # Not yet read from its registry: held back until it is (we never
        # store ecosyste.ms metadata, only use it to find packages).
        rows, info["registry_meta"] = code_meta.apply_official(rows, keep_unread=False)
    except Exception as e:  # noqa: BLE001
        log.warning("code mcp: official registry metadata failed: %r", e)
        # Never store ecosyste.ms text: hold all its packages back this run.
        rows = [r for r in rows if not code_meta.from_ecosystems(r)]
    if classify_on:
        # Packages newly read from their registry now carry different text:
        # judge that text before storing (cached verdicts cost nothing).
        try:
            classes = code_classify.classify(rows)
            keep = [r for r in rows
                    if classes.get((r["source"], r["source_id"]), "server") in code_classify.KEEP]
            skipped += len(rows) - len(keep)
            rows = keep
        except Exception as e:  # noqa: BLE001 - the earlier verdicts stand
            log.warning("code mcp: re-classification failed: %r", e)
    added = updated = unchanged = 0
    errors: list[str] = []
    same = code_mcp.unchanged_rows(rows)
    written: list[dict] = []
    for source in code_mcp.OWN_SOURCES:
        part, originals = [], []
        for r in rows:
            if r["source"] != source:
                continue
            if (r["source"], r["source_id"]) in same:
                unchanged += 1      # stored exactly like this: an upsert is ~60 ms
                continue
            originals.append(r)     # upsert rewrites its copy (slug, JSON columns)
            r = dict(r)
            if not r.get("created_at"):
                r.pop("created_at", None)   # unknown: upsert stamps now
            part.append(r)
        result = _ingest_rows('mcp', source, part, db.upsert_mcp_server)
        added += result['added']; updated += result['updated']
        errors.extend(result['errors'])
        if not result['errors']:
            written.extend(originals)
    info["unchanged"] = unchanged
    attach = info.pop("attach", [])
    backdated, removed = 0, {}

    def step(name, fn, default=None):
        # Each clean-up step on its own: one failure must not lose the run.
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            log.warning("code mcp: %s failed: %r", name, e)
            errors.append(f"{name} failed: {e!r}")
            return default
    step("remember_rows", lambda: code_mcp.remember_rows(written))
    backdated = step("backdate", lambda: _code_backdate(rows), 0)
    removed = (step("prune", _code_prune, {}) if classify_on else {}) or {}
    info["attached"] = step("attach", lambda: code_sources.attach_packages(attach), 0)
    info["dropped_duplicates"] = step("drop_duplicates", code_sources.drop_duplicate_packages, {})
    info["detached_foreign"] = step("detach_foreign", code_sources.detach_foreign_packages, 0)
    info["registry_gone_removed"] = step("drop_gone", code_meta.drop_gone, 0)
    _finish_run(run_id, added, updated, errors, status="ok" if not errors else "partial")
    log.info("code mcp (%s): %s added=%d updated=%d backdated=%d skipped_non_server=%d "
             "removed=%s errors=%d",
             "full" if is_full else f"since {since}" if since else "partial",
             info, added, updated, backdated, skipped, removed, len(errors))
    return 0


def _code_prune() -> dict:
    """Classify every stored code-only row we crawled ourselves (cached
    verdicts cost nothing) and delete the ones that are not MCP servers:
    clients, SDKs, lists, skills, unrelated apps. Owner-claimed rows are
    never touched. Returns removed counts per class."""
    from . import code_classify, code_mcp
    sources = code_mcp.OWN_SOURCES
    with db.connect(read_only=True) as c:
        stored = [dict(id=rid, source=s, source_id=sid, name=n, description=d, tags=t)
                  for rid, s, sid, n, d, t in c.execute(
                      "SELECT id, source, source_id, name, description, tags FROM mcp_servers "
                      f"WHERE source IN ({','.join('?' * len(sources))}) "
                      "AND COALESCE(endpoint_url,'')='' AND COALESCE(owner_verified,0)=0 "
                      "AND source_id IS NOT NULL", sources)]
    classes = code_classify.classify(stored)
    drop = [(r["id"], classes[(r["source"], r["source_id"])]) for r in stored
            if classes.get((r["source"], r["source_id"]), "server") not in code_classify.KEEP]
    removed: dict[str, int] = {}
    for i in range(0, len(drop), 500):
        chunk = drop[i:i + 500]

        def op(chunk=chunk):
            with db.writer() as c:
                ids = [(rid,) for rid, _cls in chunk]
                c.executemany("DELETE FROM listing_sources WHERE kind='mcp' AND listing_id=?", ids)
                c.executemany("DELETE FROM mcp_servers WHERE id=? "
                              "AND COALESCE(endpoint_url,'')='' AND COALESCE(owner_verified,0)=0", ids)
        db.with_retry(op)
        for _rid, cls in chunk:
            removed[cls] = removed.get(cls, 0) + 1
    return removed


def cmd_crawl_a2a() -> int:
    """Refresh A2A agents from the hand-picked seed + awesome-a2a directories."""
    run_id = _start_run("a2a:crawl")
    added = updated = 0
    errors: list[str] = []
    try:
        if A2A_SEED_FILE.exists():
            s = a2a_mod.crawl_seeds(str(A2A_SEED_FILE))
            added += s["inserted"]; updated += s["updated"]
            log.info("a2a seed: inserted=%d updated=%d failed=%d",
                     s["inserted"], s["updated"], s["failed"])
    except Exception as e:
        errors.append(f"seed: {e!r}"); log.warning("a2a seed crawl failed: %r", e)
    try:
        d = a2a_mod.crawl_directories()
        added += d["inserted"]; updated += d["updated"]
        log.info("a2a directories: candidates=%d resolved=%d inserted=%d updated=%d",
                 d["candidates"], d["resolved"], d["inserted"], d["updated"])
    except Exception as e:
        errors.append(f"directories: {e!r}"); log.warning("a2a dir crawl failed: %r", e)
    try:
        try:
            feed_domains = agenstry_mod.feed_a2a_domains(agenstry_mod.fetch_feed())
        except Exception as e:  # noqa: BLE001 -- the sitemap candidates still run
            feed_domains = []
            errors.append(f"agenstry feed: {e!r}")
        g = agenstry_mod.crawl_agenstry_a2a(extra_domains=feed_domains)
        added += g["inserted"]; updated += g["updated"]
        errors.extend('agenstry: ' + error for error in g.get('errors', []))
        log.info("a2a agenstry: candidates=%d resolved=%d inserted=%d updated=%d",
                 g["candidates"], g["resolved"], g["inserted"], g["updated"])
    except Exception as e:
        errors.append(f"agenstry: {e!r}"); log.warning("a2a agenstry crawl failed: %r", e)
    try:
        try:
            wellknown_rows = wellknown_mod.fetch_wellknown_a2a()
        except crawlers.PartialCrawl as e:
            wellknown_rows = e.items
            errors.append(f"wellknown: incomplete crawl: {e.reason}")
            log.warning("a2a wellknown incomplete (%s); keeping %d items",
                        e.reason, len(wellknown_rows))
        w_added, w_updated, w_errors = _upsert_wellknown_a2a_rows(wellknown_rows)
        errors.extend(f"wellknown: {error}" for error in w_errors)
        added += w_added; updated += w_updated
        log.info("a2a wellknown: candidates=%d inserted=%d updated=%d",
                 len(wellknown_rows), w_added, w_updated)
    except Exception as e:
        errors.append(f"wellknown: {e!r}"); log.warning("a2a wellknown crawl failed: %r", e)
    # chiark.ai retired its API with HTTP 410 in July 2026. Existing rows stay
    # in the directory and continue through health checks; only polling stops.
    try:
        ar = a2a_mod.crawl_a2aregistry()
        added += ar["inserted"]; updated += ar["updated"]
        log.info("a2a a2aregistry: candidates=%d resolved=%d inserted=%d updated=%d",
                 ar["candidates"], ar["resolved"], ar["inserted"], ar["updated"])
    except crawlers.PartialCrawl as e:
        ar = e.items
        added += ar["inserted"]; updated += ar["updated"]
        errors.append(f"a2aregistry: incomplete crawl: {e.reason}")
        log.warning("a2a a2aregistry incomplete (%s); inserted=%d updated=%d",
                    e.reason, ar["inserted"], ar["updated"])
    except Exception as e:
        errors.append(f"a2aregistry: {e!r}"); log.warning("a2a a2aregistry crawl failed: %r", e)
    try:
        gr = a2a_mod.crawl_a2a_registry_global()
        added += gr["inserted"]; updated += gr["updated"]
        log.info("a2a a2a-registry: candidates=%d resolved=%d inserted=%d updated=%d",
                 gr["candidates"], gr["resolved"], gr["inserted"], gr["updated"])
    except crawlers.PartialCrawl as e:
        gr = e.items
        added += gr["inserted"]; updated += gr["updated"]
        errors.append(f"a2a-registry: incomplete crawl: {e.reason}")
        log.warning("a2a a2a-registry incomplete (%s)", e.reason)
    except Exception as e:
        errors.append(f"a2a-registry: {e!r}"); log.warning("a2a a2a-registry crawl failed: %r", e)
    try:
        lm = a2a_mod.crawl_localmark()
        added += lm["inserted"]; updated += lm["updated"]
        log.info("a2a localmark: snapshot=%d candidates=%d resolved=%d inserted=%d updated=%d",
                 lm["snapshot"], lm["candidates"], lm["resolved"], lm["inserted"], lm["updated"])
    except Exception as e:
        errors.append(f"localmark: {e!r}"); log.warning("a2a localmark crawl failed: %r", e)
    try:
        pr = peers_mod.crawl_a2a_peers()
        added += pr["inserted"]; updated += pr["updated"]
        errors.extend(f"peer {e}" for e in pr["errors"])
    except Exception as e:
        errors.append(f"peers: {e!r}"); log.warning("a2a peer crawl failed: %r", e)
    try:
        gh = a2a_mod.crawl_github_topic()
        added += gh["inserted"]; updated += gh["updated"]
        log.info("a2a github-topic: candidates=%d resolved=%d inserted=%d updated=%d",
                 gh["candidates"], gh["resolved"], gh["inserted"], gh["updated"])
    except Exception as e:
        errors.append(f"github-topic: {e!r}"); log.warning("a2a github-topic crawl failed: %r", e)
    _finish_run(run_id, added, updated, errors,
                status="ok" if not errors else "partial")
    if added:
        cmd_health_a2a(only_unknown=True)
    return 0


def cmd_crawl_agenstry() -> int:
    """Reverse-crawl agenstry.com: live A2A agent cards + MCP server endpoints."""
    run_id = _start_run("agenstry:crawl")
    added = updated = 0
    errors: list[str] = []
    try:
        a = agenstry_mod.crawl_agenstry_a2a()
        added += a["inserted"]; updated += a["updated"]
        log.info("agenstry a2a: candidates=%d resolved=%d inserted=%d updated=%d",
                 a["candidates"], a["resolved"], a["inserted"], a["updated"])
    except Exception as e:
        errors.append(f"a2a: {e!r}"); log.warning("agenstry a2a crawl failed: %r", e)
    _finish_run(run_id, added, updated, errors,
                status="ok" if not errors else "partial")
    # MCP via the standard MCP pipeline (upsert + health probe) for the
    # newly-registered agenstry source.
    try:
        cmd_crawl_mcp("agenstry-feed")
    except Exception as e:
        log.warning("agenstry mcp crawl failed: %r", e)
    if added:
        cmd_health_a2a(only_unknown=True)
    return 0


def _health_snapshot_matches(snapshot, current):
    if current is None or db._exact_endpoint(snapshot['url'] or '') != db._exact_endpoint(current['url'] or ''):
        return False
    old = db.row_to_dict(snapshot)
    fresh = db.row_to_dict(current)
    old_info = old.get('call_info') if isinstance(old.get('call_info'), dict) else {}
    fresh_info = fresh.get('call_info') if isinstance(fresh.get('call_info'), dict) else {}
    return old_info.get('owner_declaration_revision') == fresh_info.get('owner_declaration_revision')


def _score_x402_listings(ids) -> None:
    """Readiness, then the quality score that reads it, of these x402 listings from what is stored
    now. No network. The daily run does both for the whole directory (cmd_readiness, cmd_rescore)."""
    ids = sorted({int(i) for i in ids})
    now = int(time.time())
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        only = "id IN (%s)" % ",".join("?" * len(chunk))
        ready = []
        with closing(db.connect(read_only=True)) as c:
            for row in c.execute(f"SELECT * FROM services WHERE {only}", chunk).fetchall():
                try:
                    report = listing_readiness.for_x402_row(c, dict(row), now)
                except Exception:
                    log.exception("x402 readiness failed for id=%s", row["id"])
                    continue
                ready.append((report["score"], report["grade"], now, row["id"]))

        def op(chunk=chunk, only=only, ready=ready):
            with db.writer() as c:
                c.executemany("UPDATE services SET readiness_score=?, readiness_grade=?, "
                              "readiness_checked=? WHERE id=?", ready)
                rows = c.execute(f"SELECT * FROM services WHERE {only}", chunk).fetchall()
                c.executemany("UPDATE services SET quality_score=? WHERE id=?",
                              [(db._score_x402(dict(row)), row["id"]) for row in rows])
        db.with_retry(op)


def cmd_health(only_unknown: bool = False, quarantined_only: bool = False, ids=None,
               a2a_beside_mcp: bool = False) -> int:
    """Probe the x402 listings. `ids`: just these listings, now, quarantined or not (a listing just
    approved, after a change to the probe, or when a status is reported wrong). Like the pass over
    new listings it leaves the A2A and MCP passes and the daily rollups to the daily run; unlike it,
    it does not re-check the ownership claims either, and it scores those listings alone: their
    readiness from what the probe just recorded, then the quality score that reads it.

    `a2a_beside_mcp` (the daily run started by the timer): the A2A pass runs in a process of its own
    next to the MCP pass instead of before it (_start_a2a_pass)."""
    n_ok = n_down = n_degraded = 0
    _qc = int(time.time()) - QUARANTINE_DAYS * 86400
    if ids is not None:
        sql = (
            "SELECT id, url, well_known_url, mcp_url, x402_ok, "
            "resource_samples,call_info,owner_verified,owner_declaration,declared,down_since FROM services "
            "WHERE id IN (%s)" % ",".join(str(i) for i in sorted({int(i) for i in ids}))
        )
    elif quarantined_only:
        sql = (
            "SELECT id, url, well_known_url, mcp_url, x402_ok, "
            "resource_samples,call_info,owner_verified,owner_declaration,declared,down_since FROM services "
            f"WHERE down_since IS NOT NULL AND down_since <= {_qc}"
        )
    else:
        sql = (
            "SELECT id, url, well_known_url, mcp_url, x402_ok, "
            "resource_samples,call_info,owner_verified,owner_declaration,declared,down_since FROM services "
            f"WHERE (down_since IS NULL OR down_since > {_qc})"
        )
        if only_unknown:
            # crawler inserts leave health NULL (bypasses the column DEFAULT), so
            # treat NULL / '' / 'unknown' all as "never probed yet".
            sql += " AND (health IS NULL OR health='' OR health='unknown')"
    with db.connect(read_only=True) as c:
        rows = list(c.execute(sql).fetchall())
    if not rows:
        if only_unknown:
            log.info("no new (unknown-health) services to probe")
        return 0

    declared_seen: dict[int, dict] = {}
    named_seen: dict[int, str] = {}

    def _ask_listing_address(r, row):
        from . import cards
        request = cards.primary_http_request(row)
        # A resource known to take POST is asked by POST even before it was
        # ever verified: its GET answers 404/405 and would read as down.
        method_hint = None
        if request['method_known'] and (r["x402_ok"] or request['method'] == 'POST'):
            method_hint = request['method']
        options = {}
        # A method and example input the seller itself declared (x402
        # bazaar extension) for this exact URL: probe the way it says.
        declared = request.get('declared')
        probe_url = r["url"]
        if declared and declared.get('type') == 'http' \
                and declared.get('method') == request['method']:
            from . import bazaar
            if declared.get('method') == 'POST' and bazaar.probe_body(declared) is not None:
                method_hint = 'POST'
                options['post_body'] = bazaar.probe_body(declared)
            elif declared.get('method') == 'GET':
                method_hint = 'GET'
                probe_url = bazaar.query_url(r["url"], declared)
        if method_hint == 'POST' and 'post_body' not in options:
            # The body the seller's descriptor declares for an unpaid request to this address,
            # where its 402 declares none. A route that wants input before it quotes answers
            # a bare POST with an input error and read as degraded while the daily x402 pass,
            # which sends that body, got its 402 (Plutonus /v1/douyin-scraper, 2026-12-21).
            probe = cards.descriptor_probe(row, r["url"])
            if probe is not None:
                options['post_body'] = probe
        res = crawlers.probe_health(
            probe_url, r["well_known_url"],
            inspect_payment=not bool(r["x402_ok"]),
            method_hint=method_hint,
            **options,
        )
        if res["status"] != "ok" and res["http_status"] in (400, 401, 403, 404, 405, 422):
            # The example or the method on file may be what is refused (a placeholder id, a field renamed
            # since) while the bare request quotes, as the daily x402 pass asks it. That pass reads healthy
            # listings only, so 22 listings stayed degraded with their old prices (2026-12-28), and 13 more
            # that answer 401 to GET and quote on POST (2027-01-01).
            for method in ("POST", "GET"):
                bare = crawlers.probe_health(r["url"], None, method_hint=method)
                if bare["status"] == "ok" and bare["x402"]:
                    return bare
        return res

    def _probe(r):
        # 只看状态码无法区分「MCP 端点」和「恰好返回 200 的文档页」，
        # 所以登记了 mcp_url 的条目走真正的 initialize 握手。
        mcp_url = r["mcp_url"] if "mcp_url" in r.keys() else None
        conf = None
        from . import owner_declarations
        row = db.row_to_dict(r)
        verified_interface = owner_declarations.has_verified_interface(row)
        if mcp_url and not verified_interface:
            res = crawlers.probe_mcp_health(mcp_url)
            conf = res.get("conformance")
            x = 1 if res.get("http_status") == 402 and res.get("status") == "ok" else 0
            if res["status"] != "ok":
                # The MCP link may be wrong (a source's copy or guess). A listing whose own address asks
                # for payment is up: 61 that did were shown as degraded or down for their link, and the
                # daily x402 pass, which reads healthy listings, never read their prices (2026-12-28).
                paid = _ask_listing_address(r, row)
                if paid["status"] == "ok" and paid["x402"]:
                    res, x = paid, 1
        else:
            res = _ask_listing_address(r, row)
            x = 1 if res["x402"] else 0
        h = res["status"]
        now = int(time.time())
        if res.get("bazaar"):
            declared_seen[int(r["id"])] = {crawlers._bazaar_mod.key(r["url"]): res["bazaar"]}
        if res.get("service_name"):
            named_seen[int(r["id"])] = res["service_name"]
        return (h,
                (h, now, res["latency_ms"], res["http_status"], x, conf,
                 res.get("x402_version"), res.get("description"), r["id"]),
                (r["id"], now, h, res["latency_ms"], res["http_status"], x))

    # Concurrent probes (network-I/O bound). 16 workers keeps this shared VPS
    # responsive; sqlite writes stay single-thread below.
    checked = 0
    for batch in _probe_rounds(rows, _probe, lambda out: (out[0], out[1][3]), "url", "x402"):
        batch_rows = [r for r, _out in batch]
        updates = []
        history = []
        now = int(time.time())
        for _r, (h, upd, hist) in batch:
            updates.append(upd)
            history.append(hist)
            if h == "ok":
                n_ok += 1
            elif h == "down":
                n_down += 1
            else:
                n_degraded += 1

        def op(updates=updates, history=history):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-probe")
                accepted = set()
                described = []
                snapshots = {row['id']: row for row in batch_rows}
                for update in updates:
                    listing_id = update[-1]
                    current = c.execute(
                        'SELECT id,url,call_info,description,challenge_description,owner_edited,official_fields '
                        'FROM services WHERE id=?', (listing_id,)).fetchone()
                    if _health_snapshot_matches(snapshots[listing_id], current):
                        accepted.add(listing_id)
                        if update[-2]:
                            described.append((current, update[-2]))
                c.executemany(
                    "UPDATE services SET health=?, health_checked=?, latency_ms=?, "
                    "http_status=?, x402_ok=max(COALESCE(x402_ok,0), ?), "
                    "conformance=COALESCE(?, conformance), "
                    "x402_version=COALESCE(?, x402_version), "
                    "challenge_description=COALESCE(?, challenge_description) WHERE id=?",
                    [update for update in updates if update[-1] in accepted],
                )
                for current, text in described:
                    db.describe_by_challenge(c, current, text)
                c.executemany("UPDATE services SET challenge_name=? WHERE id=?",
                              [(named_seen[i], i) for i in accepted if i in named_seen])
                _record_failures(c, "services", accepted, now)
                c.executemany(
                    "INSERT INTO health_history "
                    "(service_id, checked_at, status, latency_ms, http_status, x402) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    [row for row in history if row[0] in accepted],
                )
                for listing_id in accepted:
                    if listing_id in declared_seen:
                        db.merge_service_declarations(
                            c, listing_id, declared_seen[listing_id], "challenge")
        db.with_retry(op)
        checked += len(batch)
        log.info("health progress: checked=%d/%d ok=%d degraded=%d down=%d",
                 checked, len(rows), n_ok, n_degraded, n_down)

    def _name():
        with db.writer() as c:
            db.set_change_source(c, "official:x402-probe")
            return len(db.name_by_challenge(c, ids=[r["id"] for r in rows]))
    try:
        log.info("health: %d listing(s) named as their own 402 names them", db.with_retry(_name))
    except Exception as e:  # noqa: BLE001 - the health job goes on without it
        log.warning("naming by the 402 failed: %r", e)

    def _chains():
        from . import reverify_x402
        with db.writer() as c:
            db.set_change_source(c, "official:x402-probe")
            return len(reverify_x402.chains_by_terms(c, ids=[r["id"] for r in rows]))
    try:
        log.info("health: %d listing(s) put on the chain of their own payment terms", db.with_retry(_chains))
    except Exception as e:  # noqa: BLE001 - the health job goes on without it
        log.warning("chains by the payment terms failed: %r", e)

    # What the probes above leave open about the listing address itself (an MCP handshake at another
    # address, an answer to HEAD): ask it the way the call example does.
    try:
        cmd_address_check(ids=[r["id"] for r in rows])
    except Exception as e:  # noqa: BLE001 - the health job goes on without it
        log.warning("listing address check failed: %r", e)

    if ids is None:
        # keep the time series bounded (90d window is plenty for uptime stats)
        cutoff = int(time.time()) - 90 * 86400
        def _prune():
            with db.writer() as c:
                c.execute("DELETE FROM health_history WHERE checked_at < ?", (cutoff,))
        db.with_retry(_prune)
        # Each run of it counts a claim whose proof is missing one step closer to being revoked
        # (ownership.MAX_FAILS). That count belongs to the scheduled passes, not to a look at a
        # few named listings.
        cmd_ownership_recheck()
        cmd_rescore()
    else:
        _score_x402_listings([r["id"] for r in rows])

    _maintain_down_since("services")
    log.info("health: ok=%d degraded=%d down=%d", n_ok, n_degraded, n_down)
    # The single agent-tools-health timer also refreshes A2A + MCP liveness.
    if not only_unknown and not quarantined_only and ids is None:
        a2a_pass = _start_a2a_pass() if a2a_beside_mcp else None
        if a2a_pass is None:
            try:
                cmd_health_a2a()
            except Exception as e:
                log.warning("a2a health failed: %r", e)
        try:
            cmd_health_mcp()
        except Exception as e:
            log.warning("mcp health failed: %r", e)
        if a2a_pass is not None:
            _wait_for_a2a_pass(a2a_pass)
        try:
            cmd_readiness()
        except Exception as e:
            log.warning("readiness scoring failed: %r", e)
        # Quality now reads readiness (x402, A2A) and A2A health/latency, all
        # written after the rescore above; rescore again so the stored score
        # is not a day behind.
        try:
            cmd_rescore()
        except Exception as e:
            log.warning("post-readiness rescore failed: %r", e)
        try:
            from . import bot_traffic
            log.info("bot traffic: %s", bot_traffic.cmd_bot_traffic(db.writer))
        except Exception as e:
            log.warning("bot traffic rollup failed: %r", e)
        try:
            from . import buyers
            log.info("buyer labels: %s", buyers.label_sellers())
        except Exception as e:
            log.warning("buyer labels failed: %r", e)
        try:
            cmd_stats_snapshot()
        except Exception as e:
            log.warning("stats snapshot failed: %r", e)
        try:
            cmd_history_rollup()
        except Exception as e:
            log.warning("history rollup failed: %r", e)
    return 0


A2A_PASS_WAIT = 2 * 3600  # seconds the daily run waits, once its MCP pass is over, for an A2A pass still going


def _start_a2a_pass():
    """Start the daily A2A pass as a process of its own (`python -m directory.jobs health-a2a`).
    Returns the process, or None when it could not be started.

    Since 2026-12-22 the A2A pass asks every listing that answers once more alone (cmd_health_a2a), which
    takes about an hour for 4,300 listings where the pass used to take seven minutes. Before the MCP pass,
    where it ran, that hour would be added to the daily run and to the time the host is busy. Next to the
    MCP pass, three and a half hours long, it costs the run nothing. It has to be another process: a thread
    here would share the interpreter with the 16 workers of the MCP pass, which is the very thing that made
    the latencies wrong. Measured on 80 cards the same afternoon: asked alone in one process while another
    asked 900 MCP servers with 16 threads, they read as they did with the host quiet (ratio 0.96; two quiet
    asks of the same card differ by more).
    """
    import subprocess
    try:
        return subprocess.Popen([sys.executable, "-m", "directory.jobs", "health-a2a"],
                                cwd=str(Path(__file__).resolve().parent.parent))
    except Exception as e:  # noqa: BLE001 - the pass then runs in this process, as it used to
        log.warning("a2a health: no process of its own (%r); the pass runs here", e)
        return None


def _wait_for_a2a_pass(proc) -> None:
    """The pass stores what it found when it ends: one that is stopped has stored nothing."""
    import subprocess
    try:
        code = proc.wait(timeout=A2A_PASS_WAIT)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        log.warning("a2a health: the pass in its own process was still going %d s after the MCP pass; stopped",
                    A2A_PASS_WAIT)
        return
    if code:
        log.warning("a2a health: the pass in its own process ended with exit code %s", code)


def _address_answer(method: str, url: str, body: str | None) -> int | None:
    """HTTP status of one unpaid request made the way the call example shows it: redirects are not
    followed and the body is not read. None when there was no HTTP answer."""
    headers = {"User-Agent": crawlers.UA, "Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        with public_http.client(
                timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
                headers=headers, follow_redirects=False) as client:
            with client.stream(method, url,
                               content=body.encode("utf-8") if body is not None else None) as response:
                return response.status_code
    except Exception:  # noqa: BLE001 - unreachable, refused, or not a public address
        return None


def cmd_address_check(ids=None, quarantined_only: bool = False) -> int:
    """Ask the listing address itself where the health probe leaves open what it answers.

    The health probe of a listing with an MCP endpoint elsewhere is a handshake there, and a probe
    that began with HEAD may have kept HEAD's answer. The call example then has no evidence for the
    address it shows (cards.unconfirmed_address_request). Each such listing gets the example's own
    request once, unpaid. The answer goes to address_status / address_checked and nowhere else:
    health, x402_ok and the score stay the health probe's business.

    `ids` limits the round to those listings; without it every listing that is not quarantined (or,
    with quarantined_only, every quarantined one) is looked at.
    """
    from concurrent.futures import ThreadPoolExecutor
    from . import cards
    wanted = None if ids is None else {int(i) for i in ids}
    cutoff = int(time.time()) - QUARANTINE_DAYS * 86400
    work = []
    sql = "SELECT * FROM services"
    if wanted is not None:
        sql += " WHERE id IN (%s)" % ",".join(str(i) for i in sorted(wanted))
    with closing(db.connect(read_only=True)) as c:
        for r in c.execute(sql):
            if wanted is None and (
                    r["down_since"] is not None and r["down_since"] <= cutoff) != quarantined_only:
                continue
            try:
                request = cards.unconfirmed_address_request(db.row_to_dict(r))
            except Exception:  # noqa: BLE001 - one odd row must not stop the round
                log.exception("address check: no request for listing %s", r["id"])
                continue
            if request:
                work.append((r["id"], r["url"]) + tuple(request))
    paid = other = silent = 0

    def ask(item):
        listing_id, listing_url, target, method, body = item
        return _address_answer(method, target, body), int(time.time()), listing_id, listing_url

    for start in range(0, len(work), 200):
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(ask, work[start:start + 200]))

        def op(results=results):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-probe")
                c.executemany(
                    "UPDATE services SET address_status=?, address_checked=? WHERE id=? AND url=?",
                    results)
        db.with_retry(op)
        for status, _at, _id, _url in results:
            if status == 402:
                paid += 1
            elif status is None:
                silent += 1
            else:
                other += 1
    log.info("address check: asked %d listings: 402=%d other=%d no answer=%d",
             len(work), paid, other, silent)
    return 0


def cmd_popularity(which: str = "all", budget: int | None = None) -> int:
    """Refresh external adoption signals (Tranco, npm, GitHub). Display only."""
    from . import popularity
    read = lambda: db.connect(read_only=True)  # noqa: E731
    steps = ("tranco", "npm", "github") if which == "all" else (which,)
    for step in steps:
        try:
            if step == "tranco":
                res = popularity.refresh_tranco(read, db.writer)
            elif step == "npm":
                res = popularity.refresh_npm(read, db.writer)
            else:
                res = popularity.refresh_github(read, db.writer,
                                                budget=budget or popularity.GITHUB_PER_HOUR)
        except Exception as e:  # noqa: BLE001 - one source failing must not stop the others
            log.exception("popularity %s failed", step)
            res = {"error": repr(e)}
        log.info("popularity %s: %s", step, res)
        print(json.dumps({step: res}, sort_keys=True))
    return 0


def cmd_stats_snapshot() -> int:
    """Compute today's public /stats snapshot and store it (one row per UTC day)."""
    from . import stats as stats_mod
    with db.connect(read_only=True) as c:
        snap = stats_mod.compute(c)

    def op():
        with db.writer() as c:
            c.execute("CREATE TABLE IF NOT EXISTS stats_snapshots (day TEXT PRIMARY KEY, "
                      "generated_at INTEGER NOT NULL, json TEXT NOT NULL)")
            db.save_stats_snapshot(c, snap)
    db.with_retry(op)
    log.info("stats snapshot: %s in %ss", snap["as_of"], snap["compute_seconds"])
    return 0


def cmd_stats_backfill() -> int:
    """Rebuild KPI trend values for days before the first /stats snapshot.

    Idempotent: upserts `stats_kpi_backfill` (older days survive raw pruning). Only the reachable count per
    protocol is rebuilt (see stats.backfill_kpis); days with a real snapshot
    are never overwritten.
    """
    from . import stats as stats_mod
    with db.connect(read_only=True) as c:
        row = c.execute("SELECT MIN(day) FROM stats_snapshots").fetchone()
        first = row[0] if row else None
        if not first:
            log.info("stats backfill: no snapshot yet, nothing to do")
            return 0
        rows = stats_mod.backfill_kpis(c, first)

    def op():
        with db.writer() as c:
            return db.save_kpi_backfill(c, rows, stats_mod.BACKFILL_METHOD)
    n = db.with_retry(op)
    span = (min(rows), max(rows)) if rows else (None, None)
    print(json.dumps({"days": n, "from": span[0], "to": span[1],
                      "before_first_snapshot": first}))
    return 0


def cmd_history_rollup(backfill: bool = False) -> int:
    """Keep one row per listing per UTC day indefinitely (data/history.db).

    The raw probe tables are pruned after 30-120 days; this keeps the daily
    totals, readiness, quality, x402 on-chain counts and adoption signals.
    `backfill` also rolls up every day still in the raw tables.
    """
    from . import history
    with db.connect(read_only=True) as c:
        if backfill:
            log.info("history backfill: %s", history.backfill(c))
        log.info("history rollup: %s", history.rollup(c))
    return 0


def cmd_readiness(kinds=("mcp", "x402")) -> int:
    """Store MCP / x402 readiness score + grade from what the probes recorded.

    No network: reads the probe columns, 30-day probe history and listing
    sources. x402 readiness feeds 15 points of quality_score; cmd_health
    rescores after this runs.
    """
    now = int(time.time())
    specs = {
        "mcp": ("mcp_servers", listing_readiness.history_mcp, listing_readiness.assess_mcp,
                "id, health, http_status, conformance, latency_ms, latency_p95_ms, "
                "protocol_version, tools_json, tool_count, source_code_url, package_name, "
                "homepage_url, owner_verified, last_seen, x402_supported, pricing, "
                "auth_method, health_checked, auth_discovery_json"),
        "x402": ("services", listing_readiness.history_x402, listing_readiness.assess_x402,
                 "id, health, http_status, x402_ok, latency_ms, payment, resource_count, "
                 "resource_samples, well_known_url, openapi_url, descriptor_checked_at, "
                 "owner_verified, owner_declaration, last_seen, health_checked, "
                 "url, x402_version, challenge_description"),
    }
    for kind in kinds:
        table, history_fn, assess_fn, cols = specs[kind]
        out = []
        with db.connect(read_only=True) as c:
            hist = history_fn(c, now=now)
            sources = listing_readiness.sources_by_listing(c, kind)
            # Code-only MCP (no remote endpoint) has nothing to probe; its
            # readiness is cleared below instead of graded on empty probes.
            where = f" WHERE {db.mcp_scope_sql('remote')}" if kind == "mcp" else ""
            for row in c.execute(f"SELECT {cols} FROM {table}{where}"):
                r = dict(row)
                h = hist.get(r["id"]) or (0, 0, None)
                kw = {"uptime_ok": h[0], "uptime_total": h[1],
                      "sources": sources.get(r["id"], ()), "now": now}
                if kind == "x402":
                    kw["last_402_at"] = h[2] if len(h) > 2 else None
                try:
                    rep = assess_fn(r, **kw)
                except Exception:
                    log.exception("%s readiness failed for id=%s", kind, r["id"])
                    continue
                out.append((rep["score"], rep["grade"], now, r["id"]))
        for start in range(0, len(out), 2000):
            chunk = out[start:start + 2000]

            def op(chunk=chunk):
                with db.writer() as c:
                    c.executemany(
                        f"UPDATE {table} SET readiness_score=?, readiness_grade=?, "
                        "readiness_checked=? WHERE id=?", chunk)
            db.with_retry(op)
        if kind == "mcp":
            def clear():
                with db.writer() as c:
                    return c.execute(
                        "UPDATE mcp_servers SET readiness_score=NULL, readiness_grade=NULL "
                        f"WHERE {db.mcp_scope_sql('code')} AND readiness_grade IS NOT NULL"
                    ).rowcount
            cleared = db.with_retry(clear)
            if cleared:
                log.info("mcp readiness: cleared %d code-only rows", cleared)
        log.info("%s readiness: scored=%d", kind, len(out))
    return 0


A2A_ROUND = 32  # listings whose cards are asked for together before each that answered is asked alone


def cmd_health_a2a(only_unknown: bool = False, quarantined_only: bool = False, ids=None) -> int:
    """Liveness-probe indexed A2A agents: the card, then the JSON-RPC address it names.

    A card that cannot be read is a failed probe, and so is a readable card whose JSON-RPC address gives no
    answer (a2a_readiness.probe_jsonrpc "no_answer"). Other transports are not probed. A listing that
    failed and has not been failing for ASK_AGAIN_DAYS is probed up to twice more after the pass before it is
    judged.

    Latency is measured one listing at a time. The worker pool only finds out, a round of listings at a time,
    which of them answer at all, so that the dead ones and their timeouts are done with together; every
    listing that answered is then asked again alone, and that probe is the one judged and stored (see the
    note above the rounds).

    A listing follows its own card's address: when the card no longer names the stored address and the one it
    names now answers (JSON-RPC, or a demand for credentials), the listing moves there
    (db.follow_card_address). When it cannot move, the stored address is the one asked and judged, because
    that is the address the page tells people to call.

    `ids`: only these listings, whatever their quarantine state."""
    _qc = int(time.time()) - QUARANTINE_DAYS * 86400
    cols = ("SELECT id, card_url, endpoint_url, owner_verified, last_seen, "
            "x402_supported, anon_access, anon_access_checked, health, down_since, latency_ms, "
            "x402_asked, x402_answer, x402_quote "
            "FROM a2a_agents ")
    owned_cols = ("id", "endpoint_url", "owner_edited") + db.OWNED_CARD_FIELDS
    if ids is not None:
        sql = cols + "WHERE id IN (%s)" % (",".join(str(int(i)) for i in ids) or "NULL")
    elif quarantined_only:
        sql = cols + f"WHERE down_since IS NOT NULL AND down_since <= {_qc}"
    else:
        sql = cols + f"WHERE (down_since IS NULL OR down_since > {_qc})"
        if only_unknown:
            sql += " AND (health IS NULL OR health='' OR health='unknown')"
    now = int(time.time())
    with db.connect(read_only=True) as c:
        rows = list(c.execute(sql).fetchall())
        # For the address rule: who holds which address, and which addresses the review turned down.
        taken: dict = {}
        for t in c.execute("SELECT id, endpoint_url, card_url FROM a2a_agents ORDER BY id DESC"):
            for address in (t["endpoint_url"], t["card_url"]):
                if address:
                    taken[address] = t["id"]
        refused = {t["address"]: (t["listing_id"] if t["state"] == "redirected" else None) for t in c.execute(
            "SELECT address, state, listing_id FROM intake_candidates "
            "WHERE kind='a2a' AND state IN ('rejected','redirected')")}
        # 30-day probe history for the uptime criterion (current probe added below).
        history = {
            r["agent_id"]: (r["ok"], r["n"])
            for r in c.execute(
                "SELECT agent_id, SUM(status='ok') ok, COUNT(*) n FROM a2a_health_history "
                f"WHERE checked_at >= ? AND {listing_readiness.REFUSED_SQL} "
                "GROUP BY agent_id",
                (now - a2a_readiness.UPTIME_WINDOW,))
        }
        a2a_sources = listing_readiness.sources_by_listing(c, "a2a")
        # Every listing follows its own card (not only owner-verified ones):
        # the card is the first-hand source; directories only fill the rest.
        owned = {r["id"]: r for r in c.execute(
            "SELECT " + ", ".join(owned_cols) + " FROM a2a_agents")}
    if not rows:
        return 0
    card_refresh: dict[int, dict] = {}
    address_moves: dict[int, tuple] = {}  # listing id -> (stored address, the one its card names now)
    n_ok = n_deg = n_down = 0
    updates = []
    readiness_rows = []
    history_rows = []
    access_rows = []
    payment_asks: dict[int, tuple] = {}  # listing id -> (answer, quote to store); once in a pass, however often it is probed

    n_conf = 0
    jwks_cache: dict = {}
    jwks_lock = threading.Lock()

    def _fetch_json(url):
        with jwks_lock:
            if url in jwks_cache:
                return jwks_cache[url]
        try:
            with public_http.client(timeout=httpx.Timeout(8.0), follow_redirects=True,
                                    headers={"User-Agent": a2a_mod.UA}) as hc:
                resp = hc.get(url)
                value = resp.json() if resp.status_code == 200 else None
        except Exception:
            value = None
        with jwks_lock:
            jwks_cache[url] = value
        return value

    def _ask_endpoint(endpoint, flavour):
        try:
            with public_http.client(timeout=httpx.Timeout(a2a_readiness.RPC_TIMEOUT),
                                    follow_redirects=False,
                                    headers={"User-Agent": a2a_mod.UA}) as hc:
                return a2a_readiness.probe_jsonrpc(hc, endpoint, flavour)
        except Exception as exc:  # unsafe/invalid URL counts as unreachable
            return {"state": "unreachable", "latency_ms": None, "http_status": None,
                    "detail": type(exc).__name__, "no_answer": bool(endpoint)}

    card_answers: dict[int, bool] = {}  # listing id -> whether anything answered for its card when last asked

    def _answered(res) -> bool:
        return res.get("status") in ("ok", "degraded")

    def _probe(r, res=None):
        """`res`: an answer for the card already in hand, judged instead of asking for the card again."""
        card_refresh.pop(r["id"], None)  # a repeat after the pass starts from nothing
        address_moves.pop(r["id"], None)
        res = res or a2a_mod.probe_a2a_health(r["card_url"], r["endpoint_url"])
        card_answers[r["id"]] = _answered(res)
        h = res["status"]
        card = db._exact_endpoint(res.get("card_url") or r["card_url"] or "")
        card = card or r["card_url"]
        parsed = res.get("card")
        rpc = None
        flavour = "v03"
        declared = []
        own_card = (isinstance(parsed, dict) and r["id"] in owned and bool(r["card_url"])
                    and db._exact_endpoint(res.get("card_url") or "") == db._exact_endpoint(r["card_url"]))
        if own_card:
            try:
                card_row = a2a_mod.card_to_row(parsed, res["card_url"])
                if not str(parsed.get("name") or "").strip():
                    card_row.pop("name", None)  # card_to_row's "Unnamed agent" placeholder
                declared = [parsed.get("url")] + [
                    i.get("url") for i in a2a_mod._card_interfaces(parsed) if isinstance(i, dict)]
                fresh = db.owned_card_refresh(owned[r["id"]], card_row, declared)
            except Exception:  # noqa: BLE001 -- a bad card never fails the probe
                fresh = {}
            if fresh:
                card_refresh[r["id"]] = fresh
        if isinstance(parsed, dict):
            endpoint, flavour = a2a_readiness.preferred_rpc(parsed, res.get("card_url"))
            rpc = _ask_endpoint(endpoint, flavour)
            stored = r["endpoint_url"] or ""
            named = [u for u in (*declared, endpoint, res.get("endpoint")) if isinstance(u, str) and u]
            if own_card and stored and not any(db.same_listing_address(u, stored) for u in named):
                # The card has dropped the address this listing is stored at.
                blocker = "no answer at the address the card names"
                if rpc.get("state") in ("live", "auth_gated"):
                    blocker = db.card_address_blocker(
                        {"id": r["id"], "endpoint_url": stored, "owner_verified": r["owner_verified"],
                         "owner_edited": owned[r["id"]]["owner_edited"]}, endpoint, taken, refused)
                if blocker is None:
                    address_moves[r["id"]] = (stored, endpoint)  # to the address that answered
                else:  # it stays where it is, so that is the address to judge
                    rpc = _ask_endpoint(stored, flavour)
            if h == "ok" and rpc.get("no_answer"):
                # 2026-12-15: a readable card used to be "ok" by itself. 18 listings showed healthy while
                # nothing answered at the address their card names (host gone, timeouts, 502/503).
                h = "down"
        stored = r["endpoint_url"] or ""
        if h != "down" and r["id"] not in address_moves and host_shut_down(stored):
            # Its operator shut the host down: a card still served elsewhere does not keep the stored address
            # alive. Down unless that address itself still answers as A2A.
            if _ask_endpoint(stored, flavour).get("state") not in ("live", "auth_gated"):
                h = "down"
        last_ok = now if h == "ok" else None
        access = _access_check(r, parsed, rpc, res.get("card_url"))
        quote = _payment_check(r, parsed, rpc, res.get("card_url"))
        ok_prev, n_prev = history.get(r["id"], (0, 0))
        counted = not listing_readiness.is_refused(h, res.get("http_status"))
        report = a2a_readiness.assess(
            parsed, res.get("card_url") or r["card_url"], rpc=rpc,
            uptime_ok=(ok_prev or 0) + (counted and h == "ok"),
            uptime_total=(n_prev or 0) + counted,
            owner_verified=bool(r["owner_verified"]),
            x402_supported=bool(r["x402_supported"]), fetch_json=_fetch_json, now=now,
            sources=a2a_sources.get(r["id"], ()), quoted=bool(quote))
        readiness = (report["score"], report["grade"],
                     json.dumps(report, ensure_ascii=False, separators=(",", ":")),
                     now, r["id"])
        hist = (r["id"], now, h, (rpc or {}).get("state"), res["latency_ms"],
                res.get("http_status"))
        return h, res.get("conformance"), (h, now, res["latency_ms"],
                                           res.get("conformance"), last_ok,
                                           card, res.get("endpoint"), r["id"]), readiness, hist, access

    def _access_check(r, parsed, rpc, card_url):
        """Unsigned-message check (a2a_access.py) -> row update tuple or None."""
        if not isinstance(parsed, dict):
            return None
        if not a2a_access.needs_check(parsed):
            # The card now requires a scheme or declares none: drop an old result.
            return (None, now, None, r["id"]) if r["anon_access"] is not None else None
        if (rpc or {}).get("state") != "live" or not a2a_access.due(r["anon_access_checked"], now, r["id"]):
            return None
        endpoint, flavour = a2a_readiness.preferred_rpc(parsed, card_url)
        try:
            with public_http.client(timeout=httpx.Timeout(a2a_access.TIMEOUT),
                                    follow_redirects=False,
                                    headers={"User-Agent": a2a_mod.UA}) as hc:
                got = a2a_access.probe(hc, endpoint, flavour)
        except Exception as exc:  # noqa: BLE001 -- unsafe/invalid URL
            got = {"access": "unknown", "detail": type(exc).__name__}
        value = got["access"]
        if (value == "unknown" and r["anon_access"] in ("open", "key")
                and now - int(r["anon_access_checked"] or 0) < 30 * 86400):
            value = r["anon_access"]  # one failed check does not undo a recent answer
        return (value, now, str(got.get("detail") or "")[:200], r["id"])

    def _payment_check(r, parsed, rpc, card_url):
        """The payment terms the agent states for a message (a2a_payment.py), asked for when due; None when none."""
        if r["id"] in payment_asks:
            return payment_asks[r["id"]][1]
        stored = r["x402_quote"]
        if (not (stored or a2a_payment.speaks_of_x402(parsed)) or (rpc or {}).get("state") in (None, "unreachable")
                or not a2a_payment.due(r["x402_asked"], r["x402_answer"], stored, now)
                or (ids is None and len(payment_asks) >= a2a_payment.PER_PASS)):
            return stored
        endpoint, flavour = a2a_readiness.preferred_rpc(parsed, card_url)
        try:
            with public_http.client(timeout=httpx.Timeout(a2a_payment.TIMEOUT), follow_redirects=False,
                                    headers={"User-Agent": a2a_mod.UA}) as hc:
                got = a2a_payment.ask(hc, endpoint, flavour, parsed)
        except Exception as exc:  # noqa: BLE001 -- unsafe/invalid URL
            got = {"payment": None, "answer": "no answer: " + type(exc).__name__, "free": False}
        quote = a2a_payment.quote_after(stored, got, now)
        payment_asks[r["id"]] = (got["answer"], quote)
        return quote

    # 2026-12-22: latency is measured one listing at a time. The whole probe used to run inside the pool and
    # the latencies seen there were stored. With 32 workers on two cores, cards that take 256 ms when asked
    # alone were stored at 498 ms by the daily pass, and at 930 ms by a pass over 133 named listings the same
    # afternoon; the card latency is 20 of the 100 quality points, so the same agent scored differently
    # according to how many others were asked at the same moment.
    #
    # The pool now asks for the card only, to sort out what answers. A listing nothing answers for is judged
    # on that. Every other one is asked again alone, card and JSON-RPC address, and that probe is the one
    # judged and stored. A service asked for the first time in a while answers slower than the second time
    # (name lookup, a sleeping instance), by a quarter to a third on the cards measured, so the listings go
    # through in rounds of A2A_ROUND: each is asked alone within a minute of its ask in the pool, and what is
    # stored is every listing's second answer.
    def _first(r):
        res = a2a_mod.probe_a2a_health(r["card_url"], r["endpoint_url"])
        return res, (None if _answered(res) else _probe(r, res))

    from concurrent.futures import ThreadPoolExecutor, as_completed
    results: dict = {}
    # Those that failed their last probe go first and together: their timeouts overlap in a few rounds
    # instead of holding up one round each (about 200 of 4,300 listings; 7 to 38 a day fail for the first time).
    order = sorted(rows, key=lambda r: (r["down_since"] is None and r["health"] in ("ok", "degraded"), r["id"]))

    def _ask_all(listings):
        asked_alone = 0
        started = time.monotonic()
        for start in range(0, len(listings), A2A_ROUND):
            chunk = listings[start:start + A2A_ROUND]
            answered = []
            with ThreadPoolExecutor(max_workers=min(32, max(4, len(chunk)))) as ex:
                futs = {ex.submit(_first, r): r for r in chunk}
                for fut in as_completed(futs):
                    r = futs[fut]
                    try:
                        res, judged = fut.result()
                    except Exception:
                        log.exception("a2a health probe failed")
                        continue
                    if judged is None:
                        answered.append((r, res))
                    else:
                        results[r["id"]] = judged
            for r, res in sorted(answered, key=lambda pair: pair[0]["id"]):
                asked_alone += 1
                try:
                    judged = _probe(r)
                    if not card_answers.get(r["id"]):
                        # It answered in the pool a moment ago and not now. One answer out of two is an answer:
                        # judged on the card read then, with the latency of the last probe that was made alone.
                        judged = _probe(r, dict(res, latency_ms=r["latency_ms"]))
                    results[r["id"]] = judged
                except Exception:
                    log.exception("a2a health probe failed")
            done = start + len(chunk)
            if done == len(listings) or (done // A2A_ROUND) % 16 == 0:
                log.info("a2a health progress: checked=%d/%d asked alone=%d (%.0f s)",
                         done, len(listings), asked_alone, time.monotonic() - started)

    def _to_ask_again() -> list:
        return [r for r in rows if r["id"] in results and results[r["id"]][0] == "down"
                and _failing_lately(r["down_since"], now)]

    _ask_all(order)
    # 2026-12-16: a listing whose endpoint gave no answer is probed again here, after the pass. The repeat
    # used to come two seconds later, inside the pass: 12 of one platform's 100 listings answered 5xx to
    # both asks, and each of them answered when asked alone a few minutes later. 2026-12-29: so is one whose
    # card gave none, and what still fails is asked once more (see ASK_AGAIN_DAYS).
    began = None
    for _ in range(2):
        silent_rows = _to_ask_again()
        if not silent_rows:
            break
        if began is not None:
            _wait_ask_again_gap(began)
        began = time.monotonic()
        _ask_all(silent_rows)
        log.info("a2a health: %d listing(s) gave no answer in the pass and were asked again, %d still silent",
                 len(silent_rows), len(_to_ask_again()))
    for h, conf, upd, readiness, hist, access in results.values():
        if access is not None:
            access_rows.append(access)
        updates.append(upd)
        readiness_rows.append(readiness)
        history_rows.append(hist)
        n_ok += h == "ok"; n_deg += h == "degraded"; n_down += h == "down"
        n_conf += conf == "pass"

    for idx in db.write_batches(range(len(updates)), 500):
        def op(idx=idx):
            with db.writer() as c:
                db.set_change_source(c, "official:a2a-card")
                c.executemany(
                    "UPDATE a2a_agents SET health=?, health_checked=?, latency_ms=?, "
                    "conformance=?, last_success_at=COALESCE(?, last_success_at), "
                    # Fill a missing endpoint from the live card's own declaration. A stored
                    # one is changed only by db.follow_card_address, below.
                    "card_url=?, endpoint_url=COALESCE(NULLIF(endpoint_url, ''), ?) "
                    "WHERE id=?",
                    [updates[i] for i in idx],
                )
                _record_failures(c, "a2a_agents", [updates[i][-1] for i in idx], int(time.time()))
                c.executemany(
                    "UPDATE a2a_agents SET readiness_score=?, readiness_grade=?, "
                    "readiness_json=?, readiness_checked=? WHERE id=?",
                    [readiness_rows[i] for i in idx],
                )
                # The reports were computed with the claim flags read when the pass began.
                db.realign_a2a_identity(c, [readiness_rows[i][-1] for i in idx])
                c.executemany(
                    "INSERT INTO a2a_health_history(agent_id, checked_at, status, rpc_state, "
                    "latency_ms, http_status) VALUES(?,?,?,?,?,?)",
                    [history_rows[i] for i in idx],
                )
        db.with_retry(op)
    for agent_id, fresh in card_refresh.items():
        def op(agent_id=agent_id, fresh=fresh):
            with db.writer() as c:
                db.set_change_source(c, "official:a2a-card")
                # Re-check under the write lock: same endpoint as when probed.
                cur = c.execute("SELECT " + ", ".join(owned_cols) + " FROM a2a_agents "
                                "WHERE id=?", (agent_id,)).fetchone()
                if cur is None or cur["endpoint_url"] != owned[agent_id]["endpoint_url"]:
                    return
                try:
                    edited = set(json.loads(cur["owner_edited"] or "[]"))
                except (TypeError, ValueError):
                    return
                values = {k: v for k, v in fresh.items()
                          if k not in edited and not (k == "skill_names" and "skills" in edited)}
                if values:
                    c.execute("UPDATE a2a_agents SET " + ", ".join(k + "=?" for k in values)
                              + ", updated_at=? WHERE id=?",
                              [*values.values(), now, agent_id])
                    db.mark_official(c, "a2a_agents", agent_id, values)
        db.with_retry(op)
    if card_refresh:
        log.info("a2a health: refreshed %d listing(s) from their own cards",
                 len(card_refresh))
    followed: dict = {}
    for agent_id, (stored, named_now) in address_moves.items():
        def op(agent_id=agent_id, stored=stored, named_now=named_now):
            with db.writer() as c:
                db.set_change_source(c, "official:a2a-card")
                return db.follow_card_address(c, agent_id, stored, named_now, now)
        outcome = db.with_retry(op)
        followed[outcome] = followed.get(outcome, 0) + 1
    if address_moves:
        log.info("a2a health: %d listing(s) whose card names another address that answers: %s",
                 len(address_moves), followed)
    for idx in db.write_batches(range(len(access_rows)), 500):
        def op(idx=idx):
            with db.writer() as c:
                c.executemany("UPDATE a2a_agents SET anon_access=?, anon_access_checked=?, "
                              "anon_access_detail=? WHERE id=?", [access_rows[i] for i in idx])
        db.with_retry(op)
    if access_rows:
        counts = {k: sum(1 for row in access_rows if row[0] == k)
                  for k in ("open", "key", "unknown", None)}
        log.info("a2a unsigned-message check: open=%d key=%d unknown=%d cleared=%d",
                 counts["open"], counts["key"], counts["unknown"], counts[None])
    for asked in db.write_batches(list(payment_asks), 200):
        def op(asked=asked):
            with db.writer() as c:
                db.set_change_source(c, "official:x402-probe")
                for listing_id in asked:
                    a2a_payment.store(c, listing_id, *payment_asks[listing_id], now)
        db.with_retry(op)
    if payment_asks:
        log.info("a2a payment check: asked=%d, %d named a price", len(payment_asks),
                 sum(answer in a2a_payment.PAID for answer, _ in payment_asks.values()))
    db.delete_older("a2a_health_history", "checked_at", now - 120 * 86400)
    log.info("a2a readiness: scored=%d", len(readiness_rows))
    _maintain_down_since("a2a_agents")
    log.info("a2a health: ok=%d degraded=%d down=%d conformant=%d",
             n_ok, n_deg, n_down, n_conf)
    return 0


# Minimum spacing between two probes aimed at the same host. Rows come back in
# id order and a source's imports are contiguous, so a batch used to be 100 paths
# on one multi-tenant gateway hit by 16 workers at once; that gateway answered
# 429 for a third of them, and re-probing those slowly returns a stable 401.
# Read on use, not at import: _load_env_file() runs at the bottom of this
# module, so a value in .env would arrive too late for a module constant
# and only the systemd path (EnvironmentFile=) would see it.
_HOST_GAP_DEFAULT = "0.5"
_host_next: dict = {}
_host_gap_lock = threading.Lock()


def _probe_host(url) -> str:
    try:
        return urlsplit(str(url or "")).netloc.lower()
    except ValueError:
        return ""


def _interleave_by_host(rows: list) -> list:
    """Spread each host's rows evenly over the whole run.

    Plain round-robin empties the small hosts in the first couple of passes and
    leaves the largest one as a single unbroken tail, which is the shape that
    earned us the 429s. Placing row k of n at (k - 0.5) / n instead gives every
    host the same uniform spacing, so a batch holds each host in proportion to
    its share rather than whichever ids happened to be adjacent.
    """
    total: dict = {}
    for r in rows:
        h = _probe_host(r["endpoint_url"])
        total[h] = total.get(h, 0) + 1
    rank: dict = {}
    keyed = []
    for r in rows:
        h = _probe_host(r["endpoint_url"])
        rank[h] = rank.get(h, 0) + 1
        keyed.append(((rank[h] - 0.5) / total[h], h, r))
    keyed.sort(key=lambda t: (t[0], t[1]))
    return [t[2] for t in keyed]


def _host_gap() -> float:
    try:
        return float(os.environ.get("AGENT_TOOLS_HOST_GAP", _HOST_GAP_DEFAULT))
    except ValueError:
        return float(_HOST_GAP_DEFAULT)


def _wait_for_host(url) -> None:
    gap = _host_gap()
    if gap <= 0:
        return
    h = _probe_host(url)
    if not h:
        return
    with _host_gap_lock:
        when = max(_host_next.get(h, 0.0), time.monotonic())
        _host_next[h] = when + gap
    delay = when - time.monotonic()
    if delay > 0:
        time.sleep(delay)


def _discover_due(server_id: int, now: int) -> bool:
    """Ask each server for its newest revision (server/discover) once a week."""
    return (int(server_id) + now // 86400) % 7 == 0


def _protocol_version(res: dict, stored):
    """Revision to store. Between weekly discover checks a legacy initialize
    answer must not overwrite a newer revision found by server/discover."""
    probed = res.get("protocol_version")
    if (probed and stored and not res.get("protocol_discovered")
            and str(stored) > str(probed)):
        return stored
    return probed


_GENERIC_MCP_TITLES = {"mcp", "mcp server", "server", "fastmcp", "my mcp server",
                       "mcp-server", "example server", "demo server", "test"}


def _mcp_official(res: dict) -> dict:
    """What the server itself states in this probe: initialize serverInfo
    (title, description, websiteUrl) plus the measured tool count and protocol
    revision. Only fields it actually stated are returned. "about" is the opening
    of its instructions, for a listing that has no description."""
    if res.get("status") != "ok":
        return {}
    out = {}
    info = res.get("server_info") or {}
    title = (info.get("title") or "").strip()
    if 0 < len(title) <= 200 and title.lower() not in _GENERIC_MCP_TITLES:
        out["name"] = title
    desc = (info.get("description") or "").strip()
    if 0 < len(desc) <= 2000:
        out["description"] = desc
    elif info.get("about") and mcp_safety.scan_mcp("", info["about"], "").verdict == "clean":
        out["about"] = info["about"]
    site = (info.get("websiteUrl") or "").strip()
    if site.startswith(("https://", "http://")) and len(site) <= 500:
        out["homepage_url"] = site
    if res.get("tool_count") is not None:
        out["tool_count"] = res["tool_count"]
    if res.get("protocol_version"):
        out["protocol_version"] = res["protocol_version"]
    return out


def _apply_mcp_official(c, official, now) -> None:
    """Write stated fields (owner edits win) and mark them official.

    Instructions are written for the model that calls the server, so their opening is no official description:
    it fills an empty one, follows the server while it is the one shown, and gives way to a directory's.
    2027-01-01: 3,610 servers in service with tools had no description; 110 of 157 asked open that way."""
    for sid, fields in official:
        row = c.execute("SELECT owner_edited, description, server_info FROM mcp_servers WHERE id=?",
                        (sid,)).fetchone()
        if row is None:
            continue
        try:
            edited = set(json.loads(row["owner_edited"] or "[]"))
        except (TypeError, ValueError):
            continue
        values = {k: v for k, v in fields.items() if k != "about" and k not in edited}
        text = {k: db.plain_text(v) if k in db.PLAIN_TEXT_FIELDS else v
                for k, v in values.items() if k in ("name", "description", "homepage_url")}
        if "description" not in fields and "description" not in edited:
            shown = (row["description"] or "").strip()
            try:
                before = json.loads(row["server_info"] or "{}").get("about")
            except (AttributeError, TypeError, ValueError):
                before = None
            ours = bool(before) and shown == db.plain_text(before)
            if ours or (fields.get("about") and not shown):
                # None when the server no longer opens with words that describe it
                text["description"] = db.plain_text(fields.get("about"))
        if text:
            c.execute("UPDATE mcp_servers SET " + ", ".join(k + "=?" for k in text)
                      + " WHERE id=?", [*text.values(), sid])
        if values:
            db.mark_official(c, "mcp_servers", sid, values)


# Lists captured before this moment (2026-12-24 00:00 Beijing) stopped after the first page of tools/list.
_ONE_PAGE_CAPTURES_UNTIL = 1798041600


def _record_tool_changes(c, tool_sets, now) -> None:
    """History rows when a server's advertised tools change (names, or their
    descriptions under the same names), before the new list is written.
    `tool_sets`: (listing id, names, text, names on the first page of a paged list or None)."""
    import hashlib
    for sid, names, text, first_page in tool_sets:
        row = c.execute("SELECT tools_json, tools_text, health_checked FROM mcp_servers WHERE id=?", (sid,)).fetchone()
        if row is None or not row["tools_json"]:
            continue                      # first capture: nothing to compare with
        try:
            old = sorted({str(t.get("name") or "") for t in json.loads(row["tools_json"])
                          if isinstance(t, dict)})
        except (TypeError, ValueError):
            continue
        if old == first_page and (row["health_checked"] or 0) < _ONE_PAGE_CAPTURES_UNTIL:
            continue                      # we read further than before; the server changed nothing
        if old != names:
            added = [n for n in names if n not in old]
            removed = [n for n in old if n not in names]
            c.execute("INSERT INTO listing_changes(kind, listing_id, field, old_value, new_value, "
                      "source, changed_at) VALUES ('mcp', ?, 'tools', ?, ?, 'official:mcp-probe', ?)",
                      (sid, ("removed: " + ", ".join(removed))[:2000] if removed else None,
                       ("added: " + ", ".join(added))[:2000] if added else None, now))
        elif text is not None and (row["tools_text"] or "") != text:
            digest = lambda v: hashlib.sha256((v or "").encode()).hexdigest()[:16]
            c.execute("INSERT INTO listing_changes(kind, listing_id, field, old_value, new_value, "
                      "source, changed_at) VALUES ('mcp', ?, 'tool_descriptions', ?, ?, "
                      "'official:mcp-probe', ?)",
                      (sid, digest(row["tools_text"]), digest(text), now))


def _read_server_card(r, disc: dict, sole: bool, now: int) -> tuple:
    """(server_card_json, card_tools) to store with a fresh authorization discovery;
    (None, None) keeps what is stored, when the card could not be read this time."""
    card = {}
    if all(disc.get(k) for k in ("challenge", "resource_metadata", "server_metadata")):
        card = mcp_server_card.read(r["endpoint_url"], sole=sole)
        if card is None:
            if not mcp_server_card.moved(r["server_card_json"], r["endpoint_url"]):
                return None, None
            card = {}
    return json.dumps(dict(card, read_at=now), ensure_ascii=False), mcp_server_card.described(card)


def cmd_health_mcp(only_unknown: bool = False, quarantined_only: bool = False,
                   ids=None) -> int:
    """Liveness-probe indexed MCP servers via an `initialize` request.

    `ids` checks only those listings, quarantined or not (a fresh submission).
    """
    _qc = int(time.time()) - QUARANTINE_DAYS * 86400
    sql = ("SELECT id, endpoint_url, name, description, tools_text, tool_count, auth_discovery_checked, "
           "protocol_version, down_since, server_card_json FROM mcp_servers "
           "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''")
    params: list = []
    if ids is not None:
        ids = [int(i) for i in ids]
        if not ids:
            return 0
        sql += " AND id IN (%s)" % ",".join("?" * len(ids))
        params = ids
    elif quarantined_only:
        sql += f" AND (down_since IS NOT NULL AND down_since <= {_qc})"
    else:
        sql += f" AND (down_since IS NULL OR down_since > {_qc})"
        if only_unknown:
            sql += " AND (health IS NULL OR health='' OR health='unknown')"
    by_host: dict[str, set] = {}
    with db.connect(read_only=True) as c:
        rows = list(c.execute(sql, params).fetchall())
        if rows:
            for (url,) in c.execute("SELECT endpoint_url FROM mcp_servers WHERE endpoint_url != ''"):
                at = mcp_server_card.address(url)
                if at:
                    by_host.setdefault(at[1], set()).add(at)
    if not rows:
        return 0
    rows = _interleave_by_host(rows)
    n_ok = n_deg = n_down = n_conf = 0
    n_flagged = 0
    now = int(time.time())

    def _probe(r):
        _wait_for_host(r["endpoint_url"])
        res = crawlers.probe_mcp_health(
            r["endpoint_url"], discover_modern=_discover_due(r["id"], now))
        h = res["status"]
        conf = res.get("conformance")
        last_ok = now if h == "ok" else None
        tools = res.get("tools")
        if (isinstance(tools, list) and not res.get("tools_complete", True)
                and (r["tool_count"] or 0) > (res.get("tool_count") or 0)):
            # A later page of tools/list failed: the longer list read before stays.
            tools, res = None, dict(res, tool_count=r["tool_count"])
        # Only overwrite tool data when we actually got a list back (a failed
        # tools/list returns None and must not wipe a prior good capture).
        if isinstance(tools, list):
            tools_json = json.dumps(tools, ensure_ascii=False)
            tools_text = " ".join(
                f"{t.get('name', '')} {t.get('description', '')}" for t in tools
            ).strip()
        else:
            tools_json = None
            tools_text = None
        # Behind a 401 an anonymous client can still read the authorization
        # discovery and the server card; re-read weekly, and when the listing
        # has moved; the last result is kept in between.
        disc = disc_at = card = card_tools = None
        if res["http_status"] == 401 and (
                mcp_auth_discovery.due(r["auth_discovery_checked"], r["id"], now)
                or mcp_server_card.moved(r["server_card_json"], r["endpoint_url"])):
            try:
                _wait_for_host(r["endpoint_url"])
                found = mcp_auth_discovery.check(
                    r["endpoint_url"], res.get("www_authenticate"), 401)
                at = mcp_server_card.address(r["endpoint_url"])
                card, card_tools = _read_server_card(
                    r, found, bool(at) and len(by_host.get(at[1], ())) == 1, now)
                disc, disc_at = json.dumps(found), now
            except Exception:  # noqa: BLE001 - never stop the health run
                log.exception("mcp auth discovery failed for id=%s", r["id"])
        # Static malware/abuse scan over advertised metadata (no network, no
        # exec). Scan the freshest tools_text we have (this probe's, else the
        # stored one) together with name+description and the declared tools.
        scan = mcp_safety.scan_mcp(
            name=r["name"] or "",
            description=r["description"] or "",
            tools_text=" ".join(x for x in (
                tools_text if tools_text is not None else r["tools_text"],
                mcp_server_card.text(card or r["server_card_json"])) if x),
        )
        safety_reasons = json.dumps(scan.to_dict()["reasons"], ensure_ascii=False)
        info = res.get("server_info")
        upd = (h, now, res["latency_ms"], res["http_status"],
               conf, res.get("tool_count"), tools_json, tools_text,
               scan.verdict, scan.score, safety_reasons,
               _protocol_version(res, r["protocol_version"]), last_ok, disc, disc_at, card, card_tools,
               json.dumps(info, ensure_ascii=False, sort_keys=True)[:2000] if info else None,
               r["id"])
        names = sorted({str(t.get("name") or "") for t in tools if isinstance(t, dict)}) \
            if isinstance(tools, list) else None
        return r["id"], h, conf, (res["latency_ms"], res["http_status"]), scan, upd, \
            (_mcp_official(res), names, tools_text, res.get("tools_first_page"))

    # Concurrent probes (network-I/O bound). 16 workers keeps this VPS — which
    # is shared with other sites — responsive; sqlite writes stay single-thread.
    checked = 0
    for batch in _probe_rounds(rows, _probe, lambda out: (out[1], out[3][1]), "endpoint_url", "mcp"):
        checked += len(batch)
        # A listing asked again is judged hours after it was read: one that got another address meanwhile has
        # been, or will be, probed there.
        with db.connect(read_only=True) as c:
            batch = [(r, out) for r, out in batch
                     if (c.execute("SELECT endpoint_url FROM mcp_servers WHERE id=?", (r["id"],)).fetchone()
                         or (None,))[0] == r["endpoint_url"]]
        updates = []
        hist = []
        official = []
        tool_sets = []
        for _r, (sid, h, conf, (lat, sc), scan, upd, (off, names, ttext, page1)) in batch:
            updates.append(upd)
            if off:
                official.append((sid, off))
            if names is not None:
                tool_sets.append((sid, names, ttext, page1))
            hist.append((sid, now, h, lat, sc))
            n_ok += h == "ok"; n_deg += h == "degraded"; n_down += h == "down"
            n_conf += conf == "pass"
            if scan.verdict != "clean":
                n_flagged += 1
                log.warning("mcp safety: server id=%s verdict=%s score=%d rules=%s",
                            sid, scan.verdict, scan.score,
                            ",".join(f.rule for f in scan.reasons))

        def op(updates=updates, hist=hist, official=official, tool_sets=tool_sets):
            with db.writer() as c:
                db.set_change_source(c, "official:mcp-probe")
                _apply_mcp_official(c, official, now)
                _record_tool_changes(c, tool_sets, now)
                c.executemany(
                    "UPDATE mcp_servers SET health=?, health_checked=?, latency_ms=?, "
                    "http_status=?, conformance=?, tool_count=?, "
                    "tools_json=COALESCE(?, tools_json), "
                    "tools_text=COALESCE(?, tools_text), "
                    "safety_verdict=?, safety_score=?, safety_reasons=?, "
                    "protocol_version=COALESCE(?, protocol_version), "
                    "last_success_at=COALESCE(?, last_success_at), "
                    "auth_discovery_json=COALESCE(?, auth_discovery_json), "
                    "auth_discovery_checked=COALESCE(?, auth_discovery_checked), "
                    "server_card_json=COALESCE(?, server_card_json), "
                    "card_tools=COALESCE(?, card_tools), "
                    "server_info=COALESCE(?, server_info) WHERE id=?",
                    updates,
                )
                _record_failures(c, "mcp_servers", [u[-1] for u in updates], now)
                c.executemany(
                    "INSERT INTO mcp_health_history(server_id, checked_at, status, latency_ms, "
                    "http_status) VALUES(?,?,?,?,?)",
                    hist,
                )
        db.with_retry(op)

        # P95 + 0..100 quality score per server (over the just-written history)
        def op2(batch=batch):
            with db.writer() as c:
                for r, _out in batch:
                    p95 = db.mcp_p95_latency(c, r["id"])
                    srow = c.execute(
                        "SELECT health, conformance, tool_count, tools_json, "
                        "source_code_url, package_name, transport, safety_verdict, "
                        "owner_verified, down_since "
                        "FROM mcp_servers WHERE id=?", (r["id"],)).fetchone()
                    if srow is None:
                        # a concurrent crawl can merge this row away mid-pass
                        continue
                    score = db.mcp_quality_score(dict(srow), p95)
                    c.execute(
                        "UPDATE mcp_servers SET latency_p95_ms=?, quality_score=? WHERE id=?",
                        (p95, score, r["id"]))
        db.with_retry(op2)
        log.info("mcp health progress: checked=%d/%d ok=%d degraded=%d down=%d conformant=%d",
                 checked, len(rows), n_ok, n_deg, n_down, n_conf)

    if ids is not None:
        return 0  # history pruning and the 14-day down sweep are the daily run's

    # prune history older than 30 days
    def prune():
        with db.writer() as c:
            c.execute("DELETE FROM mcp_health_history WHERE checked_at < ?",
                      (now - 30 * 86400,))
    db.with_retry(prune)
    _maintain_down_since("mcp_servers")
    log.info("mcp health: ok=%d degraded=%d down=%d conformant=%d safety_flagged=%d",
             n_ok, n_deg, n_down, n_conf, n_flagged)
    # After the pass every reachable listing has fresh tools: copies that are another address of one official
    # MCP Registry entry, or that stand at an address a listing left, and expose the same tools become one
    # listing.
    for what, plan_of, fold_of in (
            ("registry remotes", lambda c: listing_folds.registry_remote_plan(c)[0],
             listing_folds.fold_registry_remotes),
            ("left addresses", listing_folds.left_address_plan, listing_folds.fold_left_addresses)):
        try:
            with db.connect(read_only=True) as c:
                plan = plan_of(c)
            folded = 0
            for chunk in db.write_batches(plan, listing_folds.BATCH):
                def fold(chunk=chunk, fold_of=fold_of):
                    with db.writer() as c:
                        db.set_change_source(c, listing_folds.ACTOR)
                        return fold_of(c, chunk)["folded"]
                folded += db.with_retry(fold)
            log.info("mcp %s: planned=%d folded=%d", what, len(plan), folded)
        except Exception:  # noqa: BLE001 -- housekeeping must not fail the health job
            log.exception("mcp %s: fold failed", what)
    return 0


def _paytos_for_row(payment_json):
    """All supported-chain USDC (chain, payTo) pairs for a service.

    Returns a list of (chain_key, payto) tuples for every accepts[] entry on a
    chain we have a free indexer for (crawlers.EVM_USDC_INDEXERS). Previously
    this was Base-only and its def line was lost in a prior edit, which broke the
    on-chain job (NameError); restored here as multi-chain.
    """
    if not payment_json:
        return []
    try:
        p = json.loads(payment_json) if isinstance(payment_json, str) else payment_json
    except Exception:
        return []
    out, seen = [], set()

    def _add(chain, pt):
        if not chain or not pt:
            return
        pt = str(pt).strip()
        # Solana addresses are base58 and case-sensitive; every other chain we count is EVM.
        if chain == "solana":
            if not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", pt):
                return
            key = (chain, pt)
            if key not in seen:
                seen.add(key)
                out.append(key)
            return
        if not pt.startswith("0x"):
            return
        # The zero address collects every mint and burn on the chain; counting
        # it as a payee invents six-figure demand out of nothing.
        if str(pt).lower() == "0x" + "0" * 40:
            return
        key = (chain, str(pt).lower())
        if key not in seen:
            seen.add(key)
            out.append(key)

    for a in (p.get("accepts") or []):
        _add(crawlers.network_to_chain(a.get("network")),
             a.get("pay_to") or a.get("payTo"))

    # Flat shape: some sources (cdp-bazaar) store one payTo plus a chains list
    # instead of accepts[]. Without this the address is on record but never
    # queried, so the service scores zero on-chain demand by default.
    flat_pt = p.get("pay_to") or p.get("payTo")
    if flat_pt:
        # crawlers._extract_payment() emits a singular "network"; cdp-bazaar
        # stores a "chains" list. Both land in this column.
        networks = (p.get("chains") or p.get("networks")
                    or p.get("network") or p.get("chain") or [])
        # One network or several, and each may be a plain string, a bare
        # int chain id, or an object -- iterating a dict yields its keys.
        if not isinstance(networks, (list, tuple)):
            networks = [networks]
        for net in networks:
            _add(crawlers.network_to_chain(db.network_id(net)), flat_pt)

    return out


# How far back a previously advertised payTo still counts toward demand.
# Matches the 30-day measurement window.
_PAYTO_WINDOW = 30 * 86400

def _service_fingerprint(url, payment, call_info) -> str:
    """What a measurement plan saw of a listing; a write is skipped if it changed."""
    import hashlib
    return hashlib.sha256(json.dumps([url, payment, call_info]).encode()).hexdigest()[:24]


def onchain_plan(limit=None, stale_days=3, refresh_all=False, now=None, reuse_since=None) -> dict:
    """Pick the (chain, payTo) keys to measure and the listings they cover.

    Records advertised payTo history and clears orphaned demand (both local
    writes), then returns a plan that measure and apply steps share, also
    across machines: {"now", "work", "service_keys", "fingerprints",
    "orphaned", "full", "known"}. Keys are [chain, address] lists so the plan is JSON.

    reuse_since: an address read at or after this time is not measured again; its listings
    take the reading the table holds ("known": [chain, address, result] lists).
    """
    now = int(now or time.time())
    stale_cutoff = now - stale_days * 86400
    with db.connect(read_only=True) as c:
        rows = list(c.execute(
            "SELECT id, url, payment, call_info, payto_checked FROM services "
            "WHERE (payment IS NOT NULL AND payment != '') "
            "OR payto_checked IS NOT NULL"
        ).fetchall())
    fingerprints = {row["id"]: _service_fingerprint(row["url"], row["payment"], row["call_info"])
                    for row in rows}

    # Addresses a service advertised earlier in the demand window still
    # carry its demand: rotating a wallet must not read as losing customers.
    # These only ever come from our own verification of the service's own
    # descriptor/402 -- never from a submission or an email.
    with db.connect(read_only=True) as c:
        history = {}
        for h in c.execute(
            "SELECT service_id, chain, address FROM service_paytos "
            "WHERE last_seen >= ?", (now - _PAYTO_WINDOW,)
        ):
            history.setdefault(h["service_id"], set()).add(
                (h["chain"], h["address"]))

    service_keys = {}
    key_services = {}
    observed = {}
    # Measured once, then the descriptor dropped every wallet we can read (or
    # moved it to a testnet / unsupported chain) and the last address aged out
    # of the window: nothing will ever refresh those numbers, so a 30-day
    # figure from two months ago would be scored as today's demand.
    orphaned = []
    for r in rows:
        if not refresh_all and r["payto_checked"] and r["payto_checked"] > stale_cutoff:
            continue
        current = _paytos_for_row(r["payment"])
        if current:
            observed[r["id"]] = current
        # A wallet seen within the window still counts even when today's
        # descriptor no longer lists it -- rotation is not lost demand.
        keys = sorted({*current, *history.get(r["id"], ())})
        if not keys:
            if r["payto_checked"]:
                orphaned.append(r["id"])
            continue
        service_keys[r["id"]] = keys
        for k in keys:
            key_services.setdefault(k, []).append(r["id"])

    def unchanged(conn, sid):
        cur = conn.execute("SELECT url, payment, call_info FROM services WHERE id=?",
                           (sid,)).fetchone()
        return cur is not None and _service_fingerprint(
            cur["url"], cur["payment"], cur["call_info"]) == fingerprints[sid]

    if observed:
        def op_hist():
            with db.writer(immediate=True) as c:
                current_observed = {sid: keys for sid, keys in observed.items()
                                    if unchanged(c, sid)}
                db.record_service_paytos(c, current_observed, now)
        db.with_retry(op_hist)

    if orphaned:
        def op_orphan():
            n = 0
            with db.writer(immediate=True) as c:
                for sid in orphaned:
                    if not unchanged(c, sid):
                        continue
                    c.execute(
                        "UPDATE services SET payto_tx_30d=NULL, payto_payers_30d=NULL, "
                        "payto_checked=NULL, tx_30d=NULL WHERE id=?", (sid,))
                    n += 1
            return n
        log.info("onchain: cleared demand on %d services with no readable payTo left",
                 db.with_retry(op_orphan))

    # Between two sweeps of every address, a listing that is new or that changed its wallet often
    # advertises an address the week's sweep has read. Sweeping the chain for it again would bring
    # back every transfer of that address (millions for a large seller) to learn what is stored.
    known = {}
    if reuse_since and not refresh_all:
        with db.connect(read_only=True) as c:
            for r in c.execute(
                    "SELECT chain, address, tx_30d, payers_30d, measured FROM payto_activity "
                    "WHERE checked_at >= ?", (int(reuse_since),)):
                k = (r["chain"], r["address"])
                if k in key_services:
                    known[k] = {"tx": int(r["tx_30d"] or 0), "payers": int(r["payers_30d"] or 0),
                                "ok": True, "capped": False,
                                **({} if r["measured"] else {"unmeasured": True})}

    work = [k for k in key_services if k not in known]
    if limit:
        work = work[:limit]
        allowed = {*work, *known}
        # only write services fully covered by the limited work set
        service_keys = {sid: ks for sid, ks in service_keys.items()
                        if all(k in allowed for k in ks)}
    return {"now": now, "work": [list(k) for k in work],
            "service_keys": {str(sid): [list(k) for k in ks] for sid, ks in service_keys.items()},
            "fingerprints": {str(sid): fingerprints[sid] for sid in service_keys},
            "orphaned": len(orphaned), "full": bool(refresh_all and not limit),
            "known": [[k[0], k[1], v] for k, v in known.items()]}


# Addresses in a row an indexer may refuse before the rest of its chain is skipped.
ONCHAIN_REFUSAL_LIMIT = 50


def onchain_measure(work, rate=1.2, after_chain=None) -> dict:
    """Query every (chain, payTo) in `work`; {(chain, address): result}.

    Network only, no database: runs on a worker host as well as here.
    after_chain(results) is called after each chain finishes.
    """
    work = [tuple(k) for k in work]
    results = {}
    by_chain = {}
    for ch, _pt in work:
        by_chain[ch] = by_chain.get(ch, 0) + 1
    log.info("onchain: querying %d unique (chain,payTo) over %d chains: %s",
             len(work), len(by_chain), by_chain)

    def per_address(keys, label):
        done = refused = 0
        for key in keys:
            ch, pt = key
            if refused >= ONCHAIN_REFUSAL_LIMIT:
                # The indexer turns everything away; the rest fail the same way.
                results[key] = {"tx": 0, "payers": 0, "ok": False, "capped": False}
                continue
            results[key] = crawlers.fetch_payto_activity(pt, chain=ch)
            refused = 0 if results[key].get("ok") else refused + 1
            if refused == ONCHAIN_REFUSAL_LIMIT:
                log.warning("onchain: %s refused %d addresses in a row, not asking about the rest of %d",
                            label, refused, len(keys))
            done += 1
            if done % 50 == 0:
                log.info("onchain progress (%s): %d/%d addresses", label, done, len(keys))
            time.sleep(rate)

    # Fast per-address chains first, one chain at a time.
    for chain in sorted({ch for ch, _ in work if ch not in crawlers.BULK_LOG_CHAINS}):
        keys = [k for k in work if k[0] == chain]
        per_address(keys, chain)
        log.info("onchain: %s measured, %d addresses", chain, len(keys))
        if after_chain:
            after_chain(results)

    # Bulk log sweeps: one pass covers every address on the chain.
    for chain in crawlers.BULK_LOG_CHAINS:
        batch = [pt for ch, pt in work if ch == chain]
        if not batch:
            continue
        bulk, ok = crawlers.fetch_chain_activity_bulk(batch, chain=chain)
        if ok:
            for pt in batch:
                got = bulk.get(pt.lower()) or {"tx": 0, "payers": 0}
                results[(chain, pt)] = {"tx": got["tx"], "payers": got["payers"],
                                        "payer_ids": got.get("payer_ids"),
                                        "raw_tx": got.get("raw_tx"),
                                        "ok": True, "capped": False,
                                        **{k: got[k] for k in crawlers.PATTERN_KEYS if k in got}}
            log.info("onchain: bulk sweep covered %d %s addresses", len(batch), chain)
        else:
            log.warning("onchain: bulk sweep for %s incomplete; "
                        "falling back to per-address queries", chain)
            per_address([(chain, pt) for pt in batch], chain)
        log.info("onchain: %s measured", chain)
        if after_chain:
            after_chain(results)
    return results


class OnchainApplier:
    """Write measured results for a plan: per-address rows, then each listing
    once every one of its keys has a result (attempted)."""

    def __init__(self, plan):
        self.now = int(plan["now"])
        self.service_keys = {int(sid): [tuple(k) for k in ks]
                             for sid, ks in plan["service_keys"].items()}
        self.fingerprints = {int(sid): fp for sid, fp in plan["fingerprints"].items()}
        self.full = bool(plan.get("full"))
        # Readings the plan took from the table: they cover listings like measured ones and are
        # not written back (the stored row holds more than the reading does).
        self.known = {(k[0], k[1]): k[2] for k in plan.get("known") or ()}
        self.written = set()
        self.stored = set(self.known)
        self.counts = {"written": 0, "active": 0, "changed": 0}

    def _unchanged(self, conn, sid):
        cur = conn.execute("SELECT url, payment, call_info FROM services WHERE id=?",
                           (sid,)).fetchone()
        return cur is not None and _service_fingerprint(
            cur["url"], cur["payment"], cur["call_info"]) == self.fingerprints.get(sid)

    def _store_addresses(self, results):
        fresh = {k: v for k, v in results.items() if k not in self.stored}
        if not fresh:
            return

        def op():
            with db.writer(immediate=True) as c:
                return db.record_payto_activity(c, fresh, self.now)
        try:
            db.with_retry(op)
            self.stored.update(fresh)
        except Exception:  # noqa: BLE001 - statistics only; never lose the listing writes
            log.exception("onchain: storing per-address results failed")

    def __call__(self, results):
        self._store_addresses(results)
        if self.known:
            results = {**self.known, **results}
        for sid, keys in self.service_keys.items():
            if sid in self.written or not all(k in results for k in keys):
                continue
            self.written.add(sid)
            # A read that failed must not become a figure: the listing keeps what
            # it had and stays due. (Sui has no indexer, so it never counts.)
            if any(k[0] in crawlers.EVM_USDC_INDEXERS and not (results[k] and results[k].get("ok")) for k in keys):
                continue
            accs = [results[k] for k in keys if results[k] and results[k].get("ok")]
            if not accs:
                continue  # every query failed -> skip, avoid false zero
            # Only EIP-3009 payments count. A chain where they cannot be
            # told apart (Solana) is unmeasured; if nothing else is left the
            # listing's demand is NULL, not zero.
            accs = [a for a in accs if not a.get("unmeasured")]
            if not accs:
                tx = payers = None
            else:
                tx = sum(a["tx"] for a in accs)
                ids = [a.get("payer_ids") for a in accs]
                if all(i is not None for i in ids):
                    payers = len({p for i in ids for p in i})
                else:
                    payers = sum(a["payers"] for a in accs)

            def op(sid=sid, tx=tx, payers=payers):
                with db.writer(immediate=True) as c:
                    if not self._unchanged(c, sid):
                        return False
                    # payto_* keeps the raw on-chain provenance; tx_30d is the field
                    # every consumer reads (scoring, ranking, match_reason, API,
                    # MCP tools). Overwrite, never MAX: a 30-day window that only
                    # ratchets up stops being a 30-day window.
                    c.execute(
                        "UPDATE services SET payto_tx_30d=?, payto_payers_30d=?, "
                        "payto_checked=?, tx_30d=? WHERE id=?",
                        (tx, payers, self.now, tx, sid))
                    return True
            if db.with_retry(op):
                self.counts["written"] += 1
                if tx:
                    self.counts["active"] += 1
            else:
                self.counts["changed"] += 1

    def record_weeks(self, results) -> int:
        """After a sweep of every address, store what each ISO week (UTC days) of its 30 days saw:
        payments, USDC, paid addresses and payers distinct across addresses and chains, over every
        address swept and over those an online x402 API advertises (onchain_weeks).

        Only weeks the window holds whole are written, each of them also when it saw no payment,
        and only by a sweep of every address: a week cut by either end of the window, or read for
        a part of the addresses, would come out short. For the same reason nothing is written when
        an address that had payments came back without its days, which is what a failed sweep of
        its chain leaves: the next --weekly run then reads every address again (_swept_this_week).
        Addresses on chains read one by one carry no days and are left out.
        """
        if not self.full:
            return 0
        wanted = {k for keys in self.service_keys.values() for k in keys if k[0] in crawlers.BULK_LOG_CHAINS}
        without_days = [k for k in wanted
                        if not ((results.get(k) or {}).get("ok") and "daily_usd" in results[k])]
        if without_days:
            with db.connect(read_only=True) as c:
                paid = {(r["chain"], r["address"]) for r in c.execute(
                    "SELECT chain, address FROM payto_activity WHERE tx_30d > 0")}
            short = [k for k in without_days if k in paid]
            if short:
                log.warning("onchain: %d addresses with payments were read without their days (%s); "
                            "the weeks are not written and the next run reads every address again",
                            len(short), ", ".join(sorted({k[0] for k in short})))
                return 0
        today = _dt.datetime.fromtimestamp(self.now, _dt.timezone.utc).date()
        # The chains are swept one after the other over some hours, each back 30 days from its own
        # start: two days in hand at the far end.
        first_whole, last_whole = today - _dt.timedelta(days=28), today - _dt.timedelta(days=1)

        def whole(week):
            monday = _dt.date.fromisocalendar(int(week[:4]), int(week[6:]), 1)
            return first_whole <= monday and monday + _dt.timedelta(days=6) <= last_whole

        days = [(first_whole + _dt.timedelta(days=i)).isoformat() for i in range((last_whole - first_whole).days + 1)]
        cells = {(week, scope): {"payments": 0, "amount": 0.0, "paid": 0, "payers": set()}
                 for week in sorted({crawlers.iso_week(day) for day in days}) if whole(week)
                 for scope in ("all", "online")}

        with db.connect(read_only=True) as c:
            online = {(r["chain"], r["address"].lower()) for r in c.execute(
                "SELECT DISTINCT p.chain, p.address FROM service_paytos p JOIN services s ON s.id = p.service_id "
                "WHERE p.last_seen >= ? AND s.health = 'ok'", (self.now - _PAYTO_WINDOW,))}
        swept = {"all": 0, "online": 0}
        for (chain, addr), res in results.items():
            if not res or not res.get("ok") or res.get("unmeasured") or "daily_usd" not in res:
                continue
            scopes = ("all", "online") if (chain, addr.lower()) in online else ("all",)
            for scope in scopes:
                swept[scope] += 1
            payments, amount = {}, {}
            for day, n in (res.get("daily") or {}).items():
                week = crawlers.iso_week(day)
                payments[week] = payments.get(week, 0) + n
            for day, usd in res["daily_usd"].items():
                week = crawlers.iso_week(day)
                amount[week] = amount.get(week, 0.0) + usd
            payers = res.get("week_payers") or {}
            for week, n in payments.items():
                if not n or not whole(week):
                    continue
                for scope in scopes:
                    cell = cells[(week, scope)]
                    cell["payments"] += n
                    cell["amount"] += amount.get(week, 0.0)
                    cell["paid"] += 1
                    cell["payers"].update(payers.get(week, ()))
        rows = [(week, scope, cell["payments"], round(cell["amount"], 2), len(cell["payers"]), cell["paid"], swept[scope])
                for (week, scope), cell in sorted(cells.items())]
        if not rows:
            return 0

        def op():
            with db.writer(immediate=True) as c:
                return db.record_onchain_weeks(c, rows, self.now)
        written = db.with_retry(op)
        log.info("onchain: weeks written: %s", ", ".join(
            "%s %s %d payments $%.0f %d payers" % (week, scope, n, usd, who)
            for week, scope, n, usd, who, _paid, _swept in rows if scope == "online"))
        return written


# With --weekly, on the days after the week's sweep: read only what was never read.
_ONLY_UNREAD_DAYS = 36500


def _week_start(now=None) -> int:
    """00:00 of this week's Monday by this host's clock."""
    day = _dt.datetime.fromtimestamp(time.time() if now is None else now)
    monday = (day - _dt.timedelta(days=day.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(monday.timestamp())


def _swept_this_week(now=None) -> bool:
    """Whether a sweep of every address has written its weeks since this week's Monday began."""
    with db.connect(read_only=True) as c:
        last = c.execute("SELECT MAX(measured_at) FROM onchain_weeks").fetchone()[0]
    return bool(last) and last >= _week_start(now)


def cmd_onchain(limit=None, stale_days=3, refresh_all=False, rate=1.2, local=False, weekly=False) -> int:
    """Signal C: measure real on-chain USDC demand per service across every
    supported chain (Base, Ethereum, Optimism, Polygon, Arbitrum, Gnosis).

    weekly (how the timer runs it since 2026-12-28): the first run of a week, a Monday's, reads
    every address again, so that all of them cover the same 30 days and the week that just ended
    is whole for each (onchain_weeks). If that sweep left the weeks unwritten, the next day's run
    is one too. After it, only listings that were never read are read, and an address the sweep
    has read is not read again for them. Read in turns of three days, a day with a large seller
    in its turn went through nearly all of Base's transfers again, and the addresses never
    covered the same days.

    With AGENT_TOOLS_ONCHAIN_WORKER set (and not --local) the measuring is
    handed to that host and imported later by `onchain-import`; any failure
    to hand it over measures here instead.
    """
    from . import onchain_remote
    reuse_since = None
    if weekly:
        refresh_all = refresh_all or not _swept_this_week()
        if not refresh_all:
            stale_days, reuse_since = _ONLY_UNREAD_DAYS, _week_start()
    plan = onchain_plan(limit=limit, stale_days=stale_days, refresh_all=refresh_all, reuse_since=reuse_since)
    if not plan["work"] and not plan["known"]:
        log.info("onchain: no payTo addresses to refresh")
        if plan["orphaned"]:
            cmd_rescore()
        return 0
    if plan["known"]:
        log.info("onchain: %d addresses were read this week; their listings take that reading", len(plan["known"]))
    if plan["work"] and not local and onchain_remote.worker():
        try:
            if onchain_remote.dispatch(plan):
                return 0
        except Exception:  # noqa: BLE001 - the local path is the fallback
            log.exception("onchain: handing the batch to the worker failed; measuring here")
    apply = OnchainApplier(plan)
    if plan["work"]:
        apply.record_weeks(onchain_measure(plan["work"], rate=rate, after_chain=apply))
    else:
        apply({})
    log.info("onchain: wrote %d services, %d with paying demand",
             apply.counts["written"], apply.counts["active"])
    cmd_rescore()
    return 0


def cmd_ownership_recheck() -> int:
    """Re-probe every verified domain claim and drop the ones that vanished.

    Domains change hands. A badge that is never re-checked is a lie with a
    timestamp on it.
    """
    reader_conn = db.connect(read_only=True)
    try:
        kept, revoked = ownership_mod.recheck(reader_conn)
    finally:
        reader_conn.close()

    def op():
        with db.writer(immediate=True) as writer_conn:
            return db.sync_owner_verified(writer_conn)

    projection = db.with_retry(op)
    log.info("ownership recheck: kept=%d revoked=%d projection=%s",
             kept, revoked, projection)
    return 0


def cmd_ownership_pending_recheck() -> int:
    """Check pending claims on their bounded schedule."""
    reader_conn = db.connect(read_only=True)
    try:
        checked, verified = ownership_mod.recheck_pending(reader_conn)
    finally:
        reader_conn.close()
    projection = None
    if verified:
        def op():
            with db.writer(immediate=True) as writer_conn:
                return db.sync_owner_verified(writer_conn)

        projection = db.with_retry(op)
    log.info("ownership pending recheck: checked=%d verified=%d projection=%s",
             checked, verified, projection)
    return 0


def cmd_rescore() -> int:
    """Recompute the stored quality_score for all three resource types.

    Scored on a read connection and only changed scores written, a chunk per
    transaction: as one transaction this held the write lock for minutes every
    night while user writes failed with 503. payto_shared likewise.
    """
    with closing(db.connect(read_only=True)) as c:
        changes, _ = db.payto_shared_changes(c)
    for chunk in db.write_batches(changes, 1000):
        def payto(chunk=chunk):
            with db.writer() as c:
                c.executemany("UPDATE services SET payto_shared=? WHERE id=?", chunk)
        db.with_retry(payto)
    (x, xc), (m, mc), (a, ac) = (db.rescore_changed(table, scores)
                                 for table, scores in db.SCORE_TABLES)
    log.info("rescore: %d services, %d mcp, %d a2a (changed %d, %d, %d)",
             x, m, a, xc, mc, ac)
    return 0


def cmd_collisions(limit: int = 50, adjudicate: bool = False) -> int:
    """Show the endpoint-collision ledger, optionally settling what is open.

    Provenance already merged what it could. What is left needs judgement, so
    it goes to the adjudicator model -- which may well answer `hold`, and that
    is a result, not a failure. Anything we cannot execute verbatim stays open.
    """
    from urllib.parse import urlparse

    from directory import collisions

    def read():
        with db.writer() as c:
            collisions.ensure_schema(c)
            return collisions.open_rows(c, limit=limit)

    rows = db.with_retry(read)
    if not rows:
        log.info("collisions: nothing open")
        return 0

    if not adjudicate:
        for r in rows:
            log.info("#%s listing %s vs %s  %s  %s", r["id"], r["listing_id"],
                     r["occupant_id"], r["reason_code"], r["new_value"])
        log.info("collisions: %d open (pass --adjudicate to settle them)",
                 len(rows))
        return 0

    merged = held = skipped = 0
    for r in rows:
        def build():
            with db.writer() as c:
                host = (urlparse(r["new_value"] or "").hostname or "").lower()
                return host, collisions.build_payload(
                    c, r["listing_id"], r["occupant_id"], host,
                    {"user_id": r["user_id"], "field": r["field"],
                     "old_value": r["old_value"], "new_value": r["new_value"],
                     "via": "api"})

        host, payload = db.with_retry(build)
        if payload.get("editing") is None or payload.get("occupant") is None:
            log.info("collision #%s: a row is already gone, closing", r["id"])

            def gone():
                with db.writer() as c:
                    collisions.close_row(
                        c, r["id"], decision=collisions.HOLD,
                        reason_code="row_disappeared",
                        evidence=["one of the two rows no longer exists"],
                        uncertainty=["what removed it, and whether the other "
                                     "row absorbed anything"])
            db.with_retry(gone)
            skipped += 1
            continue

        verdict = collisions.adjudicate(payload)
        if verdict is None:
            log.warning("collision #%s: no verdict, leaving it open", r["id"])
            skipped += 1
            continue
        ok, why = collisions.check_verdict(verdict, r["listing_id"],
                                           r["occupant_id"])
        if not ok:
            log.warning("collision #%s: unusable verdict (%s), leaving it open",
                        r["id"], why)
            skipped += 1
            continue

        if verdict["decision"] == collisions.HOLD:
            def hold():
                with db.writer() as c:
                    collisions.close_row(
                        c, r["id"], decision=collisions.HOLD,
                        reason_code=verdict.get("reason_code") or "held",
                        evidence=verdict.get("evidence"),
                        uncertainty=verdict.get("uncertainty"))
            db.with_retry(hold)
            held += 1
            log.info("collision #%s held: %s", r["id"],
                     verdict.get("reason_code"))
            continue

        def do_merge():
            with db.writer() as c:
                out = collisions.merge_pair(c, int(verdict["survivor_id"]),
                                            int(verdict["absorbed_id"]))
                collisions.close_row(
                    c, r["id"], decision=collisions.MERGE,
                    reason_code=verdict.get("reason_code") or "merged",
                    evidence=verdict.get("evidence"),
                    uncertainty=verdict.get("uncertainty"),
                    survivor_id=out["survivor_id"],
                    absorbed_id=out["absorbed_id"])
                return out

        out = db.with_retry(do_merge)
        merged += 1
        log.info("collision #%s merged %s into %s: %s", r["id"],
                 out["absorbed_slug"], out["survivor_slug"],
                 verdict.get("reason_code"))

    log.info("collisions: merged=%d held=%d left_open=%d", merged, held,
             skipped)
    return 0


def cmd_shared_hosts(min_paths: int = db.SHARED_HOST_MIN_PATHS) -> int:
    """Recompute which hosts multiplex unrelated operators under one domain."""
    def op():
        with db.writer() as c:
            return db.refresh_shared_hosts(c, min_paths=min_paths)
    n = db.with_retry(op)
    log.info("shared hosts: %d hosts with >= %d distinct paths", n, min_paths)
    return 0


def cmd_retire(kind: str, slug: str, reason: str, actor: str,
               requested_by: str | None = None,
               request_email: str | None = None,
               submission_id: int | None = None, *,
               reason_code: str) -> int:
    def op():
        with db.writer() as conn:
            return db.retire_listing(
                conn, kind, slug, reason, actor, requested_by,
                request_email, submission_id, reason_code=reason_code)
    row = db.with_retry(op)
    print(json.dumps({"status": "retired", "kind": kind, "slug": slug,
                      "retired_at": row["retired_at"]}, ensure_ascii=False))
    return 0


TUNNEL_STALE_DAYS = int(os.environ.get("AGENT_TOOLS_TUNNEL_STALE_DAYS", "7"))
_TUNNEL_TABLES = (("x402", "services", ("url",)),
                  ("mcp", "mcp_servers", ("endpoint_url",)),
                  ("a2a", "a2a_agents", ("endpoint_url", "card_url")))


def stale_tunnel_listings(conn, days: int = TUNNEL_STALE_DAYS) -> list[tuple[str, str]]:
    """Tunnel-hosted listings with no successful health check for `days` days."""
    cutoff = int(time.time()) - days * 86400
    out = []
    for kind, table, cols in _TUNNEL_TABLES:
        extra = "" if kind == "x402" else ", last_success_at"
        rows = conn.execute(
            "SELECT id, slug, health, health_checked, created_at, %s%s FROM %s "
            "WHERE health IS NOT 'ok' AND created_at <= ? AND health_checked > ?"
            % (", ".join(cols), extra, table), (cutoff, cutoff)).fetchall()
        for r in rows:
            r = dict(r)
            if not any(crawlers.is_ephemeral_host(r.get(c)) for c in cols):
                continue
            if kind == "x402":
                last_ok = conn.execute(
                    "SELECT MAX(checked_at) FROM health_history "
                    "WHERE service_id=? AND status='ok'", (r["id"],)).fetchone()[0]
            else:
                last_ok = r.get("last_success_at")
            if last_ok is None or last_ok <= cutoff:
                out.append((kind, r["slug"]))
    return out


def cmd_retire_stale_tunnels(days: int = TUNNEL_STALE_DAYS, dry_run: bool = False) -> int:
    with closing(db.connect(read_only=True)) as conn:
        targets = stale_tunnel_listings(conn, days)
    reason = "隧道地址连续 %d 天连不上（隧道重启就换地址），已下架；再报时按连不上重新审" % days
    retired = {}
    if not dry_run:
        for start in range(0, len(targets), 100):
            def op(batch=targets[start:start + 100]):
                with db.writer(immediate=True) as conn:
                    for kind, slug in batch:
                        db.unlist_listing(conn, kind, slug, "unreachable", "unreachable", reason)
            db.with_retry(op)
        for kind, _ in targets:
            retired[kind] = retired.get(kind, 0) + 1
    log.info("stale tunnels: candidates=%d retired=%s dry_run=%s",
             len(targets), retired, dry_run)
    print(json.dumps({"candidates": len(targets), "retired": retired,
                      "dry_run": dry_run, "sample": targets[:10]}))
    return 0


def cmd_owner_migrations(request_id=None, review_version=None, resolution=None):
    from . import owner_lifecycle
    if request_id is None:
        with db.connect(read_only=True) as conn:
            result = owner_lifecycle.review_requests(conn)
    else:
        if not review_version or not resolution:
            raise ValueError("Closing a request requires --expect-version and --resolution")
        with db.writer(immediate=True) as conn:
            result = owner_lifecycle.close_review(conn, request_id, review_version, resolution)
    print(json.dumps(result))
    return 0


def cmd_privacy_bind_key(db_path: str | None = None) -> int:
    if os.getenv("AGENT_TOOLS_PRIVACY_MAINTENANCE") != "1":
        raise ValueError(
            "privacy-bind-key requires AGENT_TOOLS_PRIVACY_MAINTENANCE=1")
    path = db_path or db.DEFAULT_DB_PATH
    with db.writer(path, immediate=True) as conn:
        key_id = db.bind_privacy_suppression_key(conn)
    print(json.dumps({"status": "privacy-key-bound",
                      "key_id_prefix": key_id[:12]}))
    return 0


def cmd_restore(kind: str, slug: str, actor: str,
                note: str | None = None) -> int:
    def op():
        with db.writer() as conn:
            return db.restore_retired_listing(conn, kind, slug, actor, note)
    row = db.with_retry(op)
    print(json.dumps({"status": "restored", "kind": kind,
                      "slug": row["slug"]}, ensure_ascii=False))
    return 0


def cmd_retirements(status: str | None = "active") -> int:
    with db.connect(read_only=True) as conn:
        rows = db.list_retirements(conn, status)
    for row in rows:
        print("%(kind)-5s %(slug)-48s %(status)-8s %(requested_by)s %(reason)s" % {
            **row, "requested_by": row.get("requested_by") or "-"})
    return 0


def cmd_review_load(path: str) -> int:
    """Queue listings for review from JSON lines (kind, listing_id, action, verdict, ...)."""
    from . import notices
    items = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]

    def op():
        queued = skipped = 0
        with db.writer() as conn:
            for it in items:
                ok = notices.queue_review(
                    conn, it["kind"], int(it["listing_id"]), it["action"],
                    verdict=it.get("verdict"), confidence=it.get("confidence"),
                    reason=it.get("reason"), model=it.get("model"),
                    prompt_version=it.get("prompt_version"))
                queued += ok
                skipped += not ok
        return queued, skipped
    queued, skipped = db.with_retry(op)
    print(json.dumps({"queued": queued, "skipped_missing": skipped}))
    return 0


def cmd_review_resolve(kind: str, listing_id: int, resolution: str) -> int:
    from . import notices

    def op():
        with db.writer() as conn:
            return notices.resolve_review(conn, kind, listing_id, resolution)
    changed = db.with_retry(op)
    print(json.dumps({"resolved": changed, "kind": kind, "listing_id": listing_id}))
    return 0 if changed else 1


def cmd_stats() -> int:
    with db.connect(read_only=True) as c:
        s = db.stats(c)
    print(json.dumps(s, indent=2, ensure_ascii=False))
    return 0


def cmd_submissions(status: str = "pending", limit: int = 50) -> int:
    """List submissions (pending by default) for human review."""
    with db.connect(read_only=True) as c:
        rows = db.list_submissions(c, status=status, limit=limit)
    if not rows:
        print(f"no submissions with status={status}")
        return 0
    for r in rows:
        p = r.get("payload") or {}
        if not isinstance(p, dict):
            p = {}
        ts = r.get("created_at")
        print(f"--- submission #{r['id']} ({r['status']}) "
              f"created={ts} ip={p.get('_client_ip')} client={p.get('_client_name')} ---")
        for k in ("name", "url", "mcp_url", "category", "chains",
                 "price_min_usdc", "price_max_usdc", "description", "contact"):
            v = p.get(k)
            if v not in (None, "", []):
                print(f"  {k}: {v}")
        if r.get("note"):
            print(f"  note: {r['note']}")
    return 0


# One "you're listed" email per contact and per site per rolling window.
# 2026-11-02: one operator submitted 450+ paths of a single origin in an
# evening (auto-approved on submit) and received an email for each one.
APPROVAL_EMAIL_WINDOW = int(os.environ.get("AGENT_TOOLS_APPROVAL_EMAIL_WINDOW",
                                           "86400"))


def _claim_approval_email(contact: str, url: str, now: int | None = None) -> bool:
    """Reserve the approval email for this contact and site, or report a recent one.

    Returns True when neither the address nor the host was emailed in the last
    APPROVAL_EMAIL_WINDOW seconds, and records both. The window rolls from the
    last send, so a steady trickle of submissions cannot reopen it at a
    fixed-window boundary. Storage errors fail open: approval mail is a
    courtesy, and a DB hiccup must not silently drop the first one.
    """
    if APPROVAL_EMAIL_WINDOW <= 0:
        return True
    now = int(time.time() if now is None else now)
    keys = []
    addr = (contact or "").strip().lower()
    if addr:
        keys.append("approval-mail:to:" + addr)
    host = (urlsplit(url or "").hostname or "").lower()
    if host:
        keys.append("approval-mail:host:" + host)
    if not keys:
        return True

    def op():
        with db.writer(immediate=True) as wc:
            marks = ",".join("?" for _ in keys)
            recent = wc.execute(
                "SELECT 1 FROM rate_limits WHERE key IN (%s) AND updated_at > ? "
                "LIMIT 1" % marks, (*keys, now - APPROVAL_EMAIL_WINDOW)).fetchone()
            if recent:
                return False
            for key in keys:
                wc.execute("DELETE FROM rate_limits WHERE key=?", (key,))
                wc.execute("INSERT INTO rate_limits (key, window_start, count, "
                           "updated_at) VALUES (?, ?, 1, ?)", (key, now, now))
            return True
    try:
        return bool(db.with_retry(op))
    except Exception as e:  # noqa: BLE001 - see docstring
        log.warning("approval email throttle unavailable: %r", e)
        return True


# Per-payTo submission limit. The per-IP limit is easy to sidestep from a
# shared egress (one operator rotated 300+ Cloudflare IPv6 addresses on
# 2026-11-02); the payTo address in the verified 402 is what identifies the
# seller. Counted only for submissions that verify, i.e. would be listed.
SUBMIT_PAYTO_LIMIT_PER_DAY = int(os.environ.get(
    "AGENT_TOOLS_SUBMIT_PAYTO_LIMIT_PER_DAY", "5"))
SUBMIT_PAYTO_WINDOW = 86400


def _payto_submission_limited(sub_id: int, verdict: dict) -> str | None:
    """Count this verified submission against its payTo; a note if over limit."""
    if SUBMIT_PAYTO_LIMIT_PER_DAY <= 0:
        return None
    pay = (verdict or {}).get("payment") or {}
    pay_to = str(pay.get("pay_to") or "").strip().lower()
    if not pay_to:
        return None

    def op():
        with db.writer(immediate=True) as wc:
            return db.hit_rate_limit(wc, "submit:payto:" + pay_to,
                                     SUBMIT_PAYTO_LIMIT_PER_DAY,
                                     SUBMIT_PAYTO_WINDOW)
    try:
        state = db.with_retry(op)
    except Exception as e:  # noqa: BLE001 - a limiter outage must not block listing
        log.warning("payTo submission limit unavailable: %r", e)
        return None
    if state.get("allowed", True):
        return None
    return ("rate limited: more than %d listed submissions for payTo %s in 24h; "
            "submit each service once (https://agent-tools.cloud/terms, section 5)"
            % (SUBMIT_PAYTO_LIMIT_PER_DAY, pay_to))


def _approve(sub_id: int, note: str | None = None,
             verdict: dict | None = None) -> dict | None:
    """Core approve logic: copy a pending submission into services + mark it
    approved + health-probe + notify. Returns a dict describing the listed
    service, or None if the submission could not be approved."""
    from urllib.parse import urlparse

    def _slugify(text: str) -> str:
        import re as _re
        s = _re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
        return s or "unnamed"

    with db.connect(read_only=True) as c:
        rows = db.list_submissions(c, status="pending", limit=1000)
    row = next((r for r in rows if r["id"] == sub_id), None)
    if row is None:
        log.warning("approve: submission #%d not found or not pending", sub_id)
        return None
    p = row.get("payload") or {}
    if not isinstance(p, dict):
        log.warning("approve: submission #%d payload not parseable", sub_id)
        return None
    submitted_url = (p.get("url") or "").strip()
    url = str((verdict or {}).get("verified_url") or submitted_url).strip()
    if not submitted_url or not url:
        log.warning("approve: submission #%d has no url", sub_id)
        return None
    payment = (verdict or {}).get("payment") or None
    host = urlparse(url).hostname or url
    name = p.get("name") or host
    fixed_price = p.get("price_usdc")
    detected_price = (payment or {}).get("max_amount_usdc")
    price_min = p.get("price_min_usdc")
    price_max = p.get("price_max_usdc")
    has_explicit_usdc_price = any(value is not None for value in (
        fixed_price, p.get("price_min_usdc"), p.get("price_max_usdc"),
    ))
    if has_explicit_usdc_price:
        if price_min is None:
            price_min = fixed_price
        if price_max is None:
            price_max = fixed_price
        if (price_min is not None and price_max is not None
                and price_min > price_max):
            raise ValueError("price_min_usdc cannot exceed price_max_usdc")
        currency = "USDC"
    else:
        price_min = detected_price
        price_max = detected_price
        currency = (payment or {}).get("currency")
    # A submitter registers one URL, but an origin usually sells several paid
    # endpoints; take the full list from its x402 descriptor.
    try:
        res_info = crawlers.fetch_wellknown_resources(
            url, p.get("well_known") or p.get("well_known_url"),
            live_quotes=(verdict or {}).get("live_quotes"))
    except Exception as e:  # noqa: BLE001 - extras must never block a listing
        log.warning("approve #%d: resource discovery failed: %r", sub_id, e)
        res_info = {}

    if (crawlers.url_retired(url) or crawlers.url_retired(submitted_url)
            or crawlers.url_retired(p.get("mcp_url") or "")):
        with db.writer() as wc:
            db.mark_submission(wc, sub_id, "retired", note="Operator retired endpoint")
        raise ValueError("endpoint has been retired by its operator")

    service = {
        "slug": _slugify(host) + "-sub" + str(sub_id),
        "name": name,
        "url": url,
        "description": p.get("description"),
        "category": _slugify(p.get("category") or "general"),
        "chains": p.get("chains") or [],
        "price_min": price_min,
        "price_max": price_max,
        "currency": currency,
        "mcp_url": p.get("mcp_url"),
        "well_known_url": res_info.get("well_known_url"),
        "resource_count": res_info.get("resource_count"),
        "resource_samples": res_info.get("resource_samples"),
        # Descriptor text, plus the submitter's own description of this path.
        "resources_text": db.resources_text(
            [{"url": submitted_url, "description": p.get("description") or name}])
            if not res_info.get("resources_text") else res_info["resources_text"],
        "call_info": {
            "resource_count": res_info.get("resource_count"),
            "resource_samples": res_info.get("resource_samples"),
        } if res_info.get("resource_samples") else None,
        "payment": payment or None,
        "source": "submission",
        "source_id": f"sub:{sub_id}",
        "tags": [p.get("category")] if p.get("category") else [],
        "region": "global",
    }
    def op():
        with db.writer(immediate=True) as wc:
            db.assert_listing_not_retired(wc, "x402", service)
            if db.endpoint_owner_locked(wc, "x402", url, service["slug"]):
                db.mark_submission(
                    wc, sub_id, "owner_locked",
                    note="Verified owner controls this endpoint")
                return {"owner_locked": True}
            # Another paid path of an origin already listed with the same
            # payTo joins that listing instead of minting a row per path.
            if not db.find_service_by_url(wc, url):
                same = db.find_same_origin_service(
                    wc, url, (payment or {}).get("pay_to"))
                if same is not None:
                    db._record_source(wc, "x402", int(same["id"]),
                                      ("submission", f"sub:{sub_id}", url))
                    rc = res_info.get("resource_count")
                    if rc and int(rc) > int(same.get("resource_count") or 0):
                        wc.execute(
                            "UPDATE services SET resource_count=?, "
                            "resource_samples=?, updated_at=? WHERE id=?",
                            (int(rc), json.dumps(res_info.get("resource_samples")),
                             int(time.time()), int(same["id"])))
                    # Keep this path's own wording searchable on the listing.
                    merged = db.resources_text(
                        [ln for ln in (same.get("resources_text") or "").splitlines()]
                        + [{"url": submitted_url, "description": p.get("description") or name}])
                    wc.execute("UPDATE services SET resources_text=? WHERE id=?",
                               (merged, int(same["id"])))
                    db.mark_submission(
                        wc, sub_id, "approved",
                        note=((note + "; ") if note else "")
                        + "folded into %s (same origin and payTo)" % same["slug"])
                    return {"created": False, "slug": same["slug"],
                            "joined": same.get("name") or same["slug"]}
            try:
                created, _sid = db.upsert_service(wc, service)
            except db.IntakeHeld as held:
                # Verified, but new listings wait for the intake review; it finishes this
                # approval (intake_gate.write_candidate) when it approves.
                db.mark_submission(wc, sub_id, "queued", note=(
                    ((note + "; ") if note else "") + "intake review #%d" % held.candidate_id))
                return {"held": held.candidate_id}
            db.mark_submission(wc, sub_id, "approved", note=note)
            # What this approval itself saw goes on the row at that address: the verification got
            # a valid 402 there, and the descriptor was read for the resource list above. Both
            # waited for the next daily passes, and until then the page of a listing that had just
            # passed verification said "we have not seen a 402 challenge" and "no descriptor on
            # record" (2026-12-22).
            seen = {}
            if (verdict or {}).get("verified_url"):
                seen["x402_ok"] = 1
            if res_info.get("descriptor_observed"):
                seen["descriptor_checked_at"] = int(time.time())
            if seen and _sid:
                wc.execute("UPDATE services SET %s WHERE id=? AND url=?"
                           % ",".join(f"{field}=?" for field in seen),
                           [*seen.values(), int(_sid), service["url"]])
            # upsert_service folds a submission into the row already holding
            # this endpoint without renaming it, so the "-subNNN" slug built
            # above may not exist. Link and probe the row that actually holds
            # the listing; the confirmation email used to 404 here.
            landed = wc.execute("SELECT slug FROM services WHERE id=?",
                                (int(_sid),)).fetchone() if _sid else None
            return {"created": bool(created),
                    "slug": landed[0] if landed else service["slug"]}
    outcome = db.with_retry(op)
    if outcome.get("owner_locked"):
        log.warning("approve #%d refused: verified owner controls endpoint", sub_id)
        return {"owner_locked": True, "name": name, "url": url}
    if outcome.get("held"):
        log.info("approve #%d: queued for intake review #%d", sub_id, outcome["held"])
        db.request_intake_review()
        return {"held": outcome["held"], "name": name, "url": url}
    created = outcome["created"]
    service["slug"] = outcome.get("slug") or service["slug"]
    if (verdict or {}).get("declared"):
        def _declare(slug=service["slug"], found=verdict["declared"]):
            with db.writer() as wc:
                row = wc.execute("SELECT id FROM services WHERE slug=?", (slug,)).fetchone()
                if row is not None:
                    db.merge_service_declarations(wc, int(row[0]), found, "challenge")
        try:
            db.with_retry(_declare)
        except Exception as e:  # noqa: BLE001 - extras must never block a listing
            log.warning("approve #%d: storing declared interface failed: %r", sub_id, e)
    log.info("approved submission #%d -> service slug=%s (%s)",
             sub_id, service["slug"], "new" if created else "updated")
    # Probe now, the way the daily pass does, and score the listing on what that saw. Only the
    # verdict of a probe used to be kept, with no status code, latency or history row, so a new
    # listing was graded on having answered nothing: F, and "higher than 0% of peers", until the
    # next daily pass (five listings on 2026-12-22, each mailed a link to that page).
    try:
        with closing(db.connect(read_only=True)) as c:
            listed = c.execute("SELECT id FROM services WHERE slug=?", (service["slug"],)).fetchone()
        if listed is not None:
            cmd_health(ids=[int(listed[0])])
    except Exception as e:
        log.warning("approve health probe failed: %r", e)
    # Notify the submitter that their service is now listed.
    try:
        contact = (p.get("contact") or "").strip()
        bits = [url]
        # Read the submission, not `service`: upsert_service JSON-encoded
        # that dict in place, and joining a string yields its characters.
        chains = p.get("chains") or []
        if chains:
            bits.append(" / ".join(str(c) for c in chains[:3]))
        pmin = service.get("price_min")
        pmax = service.get("price_max")
        if pmin is not None and pmax is not None and pmin != pmax:
            bits.append(f"${pmin}-${pmax}")
        elif pmin is not None:
            bits.append(f"${pmin}")
        verified_line = "  \u00b7  ".join(bits)
        if _claim_approval_email(contact, url):
            mailer.send_approval_email(contact, name, service["slug"], verified_line,
                                       submitted_url=submitted_url, checked_url=url,
                                       joined_listing=outcome.get("joined"))
        else:
            log.info("approve #%d: listing email suppressed (already sent to "
                     "this contact or site within %ds)", sub_id,
                     APPROVAL_EMAIL_WINDOW)
    except Exception as e:
        log.warning("approve notification email failed: %r", e)
    return {"slug": service["slug"], "created": bool(created),
            "name": name, "url": url}


def cmd_bazaar_backfill() -> int:
    """Read the whole CDP Bazaar feed once and attach every valid seller
    declaration (x402 bazaar extension) to the listings that own the URLs.
    The daily crawl only sees items updated since its watermark."""
    found: dict[str, dict] = {}
    counts = {"feed_items": 0, "with_extension": 0}

    def on_page(page):
        counts["feed_items"] += len(page)
        counts["with_extension"] += sum(
            1 for it in page if isinstance(it, dict)
            and isinstance((it.get("extensions") or {}).get("bazaar"), dict))
        found.update(crawlers.feed_declarations(page))

    partial = None
    try:
        crawlers._bazaar_fetch_raw(max_pages=5000, on_page=on_page)
    except crawlers.PartialCrawl as e:
        partial = e.reason
    stats = crawlers.apply_feed_declarations([], found=found)
    stats.update(counts)
    if partial:
        stats["partial"] = partial
    print(json.dumps(stats))
    return 0


def cmd_approve(sub_id: int, note: str | None = None) -> int:
    """CLI manual-override approve (the normal flow is fully automatic)."""
    res = _approve(sub_id, note=note)
    if res is None or res.get("owner_locked"):
        print(f"submission #{sub_id} could not be approved", file=sys.stderr)
        return 1
    print(f"approved submission #{sub_id} -> service slug={res['slug']} "
          f"({'new' if res['created'] else 'updated'})")
    return 0


def review_submission(sub_id: int, note_prefix: str = "auto-review", notify_pending: bool = False) -> dict:
    """Auto-review a single pending submission via x402 verification.

    verified  -> approve + publish immediately
    rejected  -> reject
    uncertain -> leave pending (the crawl timer retries it automatically;
                 no human is ever required)

    Returns a dict: {status: listed|rejected|pending|not_pending, ...}.
    """
    with db.connect(read_only=True) as c:
        rows = db.list_submissions(c, status="pending", limit=2000)
    row = next((r for r in rows if r["id"] == sub_id), None)
    if row is None:
        return {"status": "not_pending", "submission_id": sub_id}
    p = row.get("payload") or {}
    if not isinstance(p, dict):
        p = {}
    url = (p.get("url") or "").strip()
    well_known = p.get("well_known") or p.get("well_known_url")
    if not url:
        verdict = {"status": "rejected", "evidence": ["submission has no url"]}
    elif any(crawlers.is_rejected_tunnel_host(u) for u in (url, p.get("mcp_url"))):
        verdict = {"status": "rejected", "evidence": [crawlers.TEMPORARY_TUNNEL_MESSAGE]}
    else:
        try:
            verdict = crawlers.verify_x402(url, well_known)
        except Exception as e:
            verdict = {"status": "uncertain",
                       "evidence": [f"verify exception: {e!r}"]}
    vstatus = verdict.get("status")
    evidence = verdict.get("evidence") or []
    note = f"{note_prefix}: {vstatus} — {'; '.join(evidence)}"

    # admin notification — only on terminal verdicts (listed/rejected) or the
    # first review (on-submit / mcp-register). A pending submission is retried
    # every 30 min by the timer; re-notifying each retry floods the admin
    # inbox, so suppress notifications for repeated "pending" verdicts.
    sname = p.get("name") or p.get("title") or url or f"submission #{sub_id}"
    _verdict_label = {"verified": "listed", "rejected": "rejected"}.get(
        vstatus, "pending")
    if vstatus in ("verified", "rejected") or notify_pending:
        mailer.send_admin_notification(
            "x402 submission", sname, _verdict_label,
            [("URL", url or "—"),
             ("Contact", p.get("contact") or "—"),
             ("Category", p.get("category") or "—"),
             ("Description", p.get("description") or "—"),
             ("Source", p.get("_source") or "rest-submit"),
             ("Evidence", "; ".join(evidence) or "—"),
             ("Submission", f"#{sub_id}")])

    if vstatus == "verified":
        limited = _payto_submission_limited(sub_id, verdict)
        if limited:
            def _mark():
                with db.writer() as wc:
                    db.mark_submission(wc, sub_id, "rate_limited", note=limited)
            db.with_retry(_mark)
            log.info("submission #%d: %s", sub_id, limited)
            return {"status": "rate_limited", "submission_id": sub_id,
                    "evidence": [limited],
                    "retry_after_seconds": SUBMIT_PAYTO_WINDOW}
        res = _approve(sub_id, note=note, verdict=verdict)
        if res and res.get("owner_locked"):
            return {"status": "owner_locked", "submission_id": sub_id,
                    "evidence": ["Verified owner controls this endpoint"]}
        if res and res.get("held"):
            return {"status": "queued_for_review", "submission_id": sub_id,
                    "evidence": evidence}
        if res:
            return {"status": "listed", "submission_id": sub_id,
                    "slug": res["slug"], "evidence": evidence}
        return {"status": "pending", "submission_id": sub_id,
                "evidence": ["approve failed; left pending for retry"]}
    if vstatus == "rejected":
        cmd_reject(sub_id, note=note)
        contact = (p.get("contact") or "").strip()
        if contact and "@" in contact:
            try:
                mailer.send_rejection_email(
                    contact, sname, "; ".join(evidence) or None)
            except Exception as e:
                log.warning("rejection notification email failed: %r", e)
        return {"status": "rejected", "submission_id": sub_id,
                "evidence": evidence}
    return {"status": "pending", "submission_id": sub_id, "evidence": evidence}


def cmd_reject(sub_id: int, note: str | None = None) -> int:
    def op():
        with db.writer() as wc:
            db.mark_submission(wc, sub_id, "rejected", note=note)
    db.with_retry(op)
    print(f"rejected submission #{sub_id}")
    return 0


def cmd_auto_review(limit: int = 100, dry_run: bool = False) -> int:
    """Automatically review every pending submission by x402 verification.

    This is the only review path — there is no human gate. verified
    submissions are published, rejected ones are dropped, and uncertain
    ones stay pending and are retried on the next run.
    """
    with db.connect(read_only=True) as c:
        rows = db.list_submissions(c, status="pending", limit=limit)
    if not rows:
        log.info("auto-review: no pending submissions")
        return 0
    n_app = n_rej = n_unc = 0
    for row in rows:
        sid = row["id"]
        if dry_run:
            p = row.get("payload") or {}
            url = (p.get("url") or "").strip() if isinstance(p, dict) else ""
            wk = p.get("well_known") or p.get("well_known_url") if isinstance(p, dict) else None
            try:
                verdict = crawlers.verify_x402(url, wk) if url else {"status": "rejected"}
            except Exception as e:
                verdict = {"status": "uncertain", "evidence": [repr(e)]}
            st = verdict.get("status")
            log.info("auto-review(dry) #%d %s -> %s", sid, url, st)
            if st == "verified":
                n_app += 1
            elif st == "rejected":
                n_rej += 1
            else:
                n_unc += 1
            continue
        out = review_submission(sid)
        st = out.get("status")
        log.info("auto-review #%d -> %s", sid, st)
        if st == "listed":
            n_app += 1
        elif st == "rejected":
            n_rej += 1
        else:
            n_unc += 1
    log.info("auto-review done: listed=%d rejected=%d left_pending=%d",
             n_app, n_rej, n_unc)
    return 0


def _load_env_file(path: str = "/opt/mcpserver/.env") -> None:
    """Best-effort .env loader so manual CLI runs see SMTP_* etc.

    systemd units already inject these via EnvironmentFile; this only fills
    in values that are not already set in the environment.
    """
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except FileNotFoundError:
        pass


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from . import log_redact

    log_redact.install()
    _load_env_file()
    p = argparse.ArgumentParser(prog="directory.jobs")
    sub = p.add_subparsers(dest="cmd", required=True)
    from . import claim_invites, m8ven_leads

    claim_invites.add_cli(sub)
    m8ven_leads.add_cli(sub)
    sub.add_parser("init")
    p_crawl = sub.add_parser("crawl")
    p_crawl.add_argument("source", nargs="?", default=None)
    p_crawl_mcp = sub.add_parser("crawl-mcp")
    p_crawl_mcp.add_argument("source", nargs="?", default=None)
    p_code = sub.add_parser("crawl-code")
    p_code.add_argument("--github-limit", type=int, default=None)
    p_code.add_argument("--npm-limit", type=int, default=None)
    p_code.add_argument("--min-stars", type=int, default=0,
                        help="only GitHub repositories with at least this many stars")
    p_code.add_argument("--full", action="store_true",
                        help="re-import everything instead of repositories pushed since the last run")
    p_code.add_argument("--baidu", action=argparse.BooleanOptionalAction, default=None,
                        help="walk Baidu MCP World (default: on full runs and Sundays)")
    p_code.add_argument("--from-file", default=None,
                        help="resume from a saved fetch (data/code-crawl/fetch-*.jsonl.gz)")
    p_code.add_argument("--remote-parts", default="",
                        help="comma list of parts another machine delivers to "
                             "data/code-crawl/parts/ (github:<topic>, packages, extra)")
    p_part = sub.add_parser("crawl-code-part",
                            help="fetch one part of the code crawl and write it as a file")
    p_part.add_argument("part")
    p_part.add_argument("--out-dir", default=None)
    p_part.add_argument("--baidu", action="store_true")
    p_part.add_argument("--words", default=None, help="JSON list of Baidu keywords")
    sub.add_parser("crawl-a2a")
    sub.add_parser("crawl-agenstry")
    p_health = sub.add_parser("health")
    p_health.add_argument("--ids", help="comma-separated x402 listing ids: probe just these now")
    sub.add_parser("health-quarantined")
    sub.add_parser("address-check")
    p_health_a2a = sub.add_parser("health-a2a")
    p_health_a2a.add_argument("--ids", help="comma-separated listing ids: only these")
    sub.add_parser("readiness")
    sub.add_parser("stats-snapshot")
    sub.add_parser("bot-traffic")
    sub.add_parser("buyer-labels")
    sub.add_parser("stats-backfill")
    p_hist = sub.add_parser("history-rollup")
    p_hist.add_argument("--backfill", action="store_true")
    p_pop = sub.add_parser("popularity")
    p_pop.add_argument("which", nargs="?", default="all", choices=("all", "tranco", "npm", "github"))
    p_pop.add_argument("--budget", type=int, default=None)
    sub.add_parser("health-mcp")
    sub.add_parser("github-watch")
    sub.add_parser("stats")
    p_retire = sub.add_parser("retire")
    p_retire.add_argument("kind", choices=("x402", "mcp", "a2a"))
    p_retire.add_argument("slug")
    p_retire.add_argument("--reason", required=True,
                          help="public note shown on the listing's 410 page")
    p_retire.add_argument("--reason-code", required=True, choices=sorted(db.RETIREMENT_REASONS))
    p_retire.add_argument("--actor", default="staff-cli")
    p_retire.add_argument("--requested-by", default=None)
    p_retire.add_argument("--request-email", default=None)
    p_retire.add_argument("--submission-id", type=int, default=None)
    sub.add_parser("privacy-bind-key")
    p_restore = sub.add_parser("restore")
    p_restore.add_argument("kind", choices=("x402", "mcp", "a2a"))
    p_restore.add_argument("slug")
    p_restore.add_argument("--actor", default="staff-cli")
    p_restore.add_argument("--note", default=None)
    p_retired = sub.add_parser("retirements")
    p_retired.add_argument("--status", choices=("active", "restored", "all"),
                           default="active")
    p_review_load = sub.add_parser("review-load")
    p_review_load.add_argument("path")
    p_review_resolve = sub.add_parser("review-resolve")
    p_review_resolve.add_argument("kind", choices=("x402", "mcp", "a2a"))
    p_review_resolve.add_argument("listing_id", type=int)
    p_review_resolve.add_argument("--resolution", required=True)
    p_intake_gate = sub.add_parser("intake-gate", help="hold new listings for the agent review (on/off)")
    p_intake_gate.add_argument("state", choices=("on", "off", "status"))
    p_intake_review = sub.add_parser("intake-review", help="review held proposals before they are written")
    p_intake_review.add_argument("--limit", type=int, default=300)
    p_intake_review.add_argument("--workers", type=int, default=4)
    p_intake_list = sub.add_parser("intake-list")
    p_intake_list.add_argument("--state", default="manual")
    p_intake_list.add_argument("--limit", type=int, default=50)
    p_intake_resolve = sub.add_parser("intake-resolve")
    p_intake_resolve.add_argument("candidate_id", type=int)
    p_intake_resolve_how = p_intake_resolve.add_mutually_exclusive_group(required=True)
    p_intake_resolve_how.add_argument("--write", action="store_true")
    p_intake_resolve_how.add_argument("--reject", action="store_true")
    p_intake_resolve.add_argument("--address", default=None, help="write it at this address instead")
    p_intake_resolve.add_argument("--reason", default=None)
    p_migrations = sub.add_parser("owner-migrations")
    p_migrations.add_argument("--close", default=None)
    p_migrations.add_argument("--expect-version", default=None)
    p_migrations.add_argument("--resolution", choices=("handled", "declined"), default=None)
    p_subs = sub.add_parser("submissions")
    p_subs.add_argument("--status", default="pending")
    p_subs.add_argument("--limit", type=int, default=50)
    p_app = sub.add_parser("approve")
    p_app.add_argument("id", type=int)
    p_app.add_argument("--note", default=None)
    p_rej = sub.add_parser("reject")
    p_rej.add_argument("id", type=int)
    p_rej.add_argument("--note", default=None)
    p_auto = sub.add_parser("auto-review")
    p_auto.add_argument("--limit", type=int, default=100)
    p_auto.add_argument("--dry-run", action="store_true")
    sub.add_parser("rescore")
    sub.add_parser("bazaar-backfill")
    sub.add_parser("ownership-recheck")
    sub.add_parser("ownership-pending-recheck")
    p_coll = sub.add_parser("collisions")
    p_coll.add_argument("--limit", type=int, default=50)
    p_coll.add_argument("--adjudicate", action="store_true")
    p_shared = sub.add_parser("shared-hosts")
    p_shared.add_argument("--min-paths", type=int, default=db.SHARED_HOST_MIN_PATHS)
    p_tunnels = sub.add_parser("retire-stale-tunnels")
    p_tunnels.add_argument("--days", type=int, default=TUNNEL_STALE_DAYS)
    p_tunnels.add_argument("--dry-run", action="store_true")
    p_onchain = sub.add_parser("onchain")
    p_onchain.add_argument("--limit", type=int, default=None)
    p_onchain.add_argument("--stale-days", type=int, default=3)
    p_onchain.add_argument("--all", action="store_true")
    p_onchain.add_argument("--weekly", action="store_true",
                           help="every address once a week (the week's first run), then only never-read listings")
    p_onchain.add_argument("--rate", type=float, default=1.2,
                           help="seconds to sleep between indexer queries")
    p_onchain.add_argument("--local", action="store_true",
                           help="measure here even when a worker is configured")
    sub.add_parser("onchain-import")
    p_ocw = sub.add_parser("onchain-worker")
    p_ocw.add_argument("--keys", required=True)
    p_ocw.add_argument("--outbox", required=True)
    p_botsrated = sub.add_parser("sync-botsrated")
    p_botsrated.add_argument("--limit", type=int,
                             default=botsrated_mod.MAX_HOSTS_PER_RUN)
    p_botsrated.add_argument("--stale-hours", type=int, default=24)
    args = p.parse_args(argv)
    db.init_db()

    if args.cmd == "claim-invites":
        return claim_invites.run_cli(args)
    if args.cmd == "m8ven-leads":
        return m8ven_leads.run_cli(args)
    if args.cmd == "init":
        return cmd_init()
    if args.cmd == "crawl":
        return cmd_crawl(args.source)
    if args.cmd == "crawl-mcp":
        return cmd_crawl_mcp(args.source)
    if args.cmd == "crawl-code":
        return cmd_crawl_code(args.github_limit, args.npm_limit, args.min_stars, args.full,
                              args.baidu, args.from_file,
                              tuple(p for p in args.remote_parts.split(",") if p))
    if args.cmd == "crawl-code-part":
        from . import code_mcp
        words = json.load(open(args.words)) if args.words else None
        data = code_mcp.fetch_part(args.part, baidu=args.baidu, words=words)
        print(code_mcp.write_part(args.part, data, args.out_dir))
        return 0
    if args.cmd == "crawl-a2a":
        return cmd_crawl_a2a()
    if args.cmd == "crawl-agenstry":
        return cmd_crawl_agenstry()
    if args.cmd == "health":
        if args.ids is not None:
            return cmd_health(ids=[int(i) for i in args.ids.split(",") if i.strip()])
        return cmd_health(a2a_beside_mcp=True)
    if args.cmd == "address-check":
        return cmd_address_check()
    if args.cmd == "health-quarantined":
        return cmd_health_quarantined()
    if args.cmd == "health-a2a":
        if args.ids is not None:
            return cmd_health_a2a(ids=[int(i) for i in args.ids.split(",") if i.strip()])
        return cmd_health_a2a()
    if args.cmd == "health-mcp":
        return cmd_health_mcp()
    if args.cmd == "github-watch":
        from . import github_watch
        return 1 if github_watch.run()["errors"] else 0
    if args.cmd == "readiness":
        return cmd_readiness()
    if args.cmd == "stats-snapshot":
        return cmd_stats_snapshot()
    if args.cmd == "bot-traffic":
        from . import bot_traffic
        print(json.dumps(bot_traffic.cmd_bot_traffic(db.writer)))
        return 0
    if args.cmd == "buyer-labels":
        from . import buyers
        print(json.dumps(buyers.label_sellers()))
        return 0
    if args.cmd == "stats-backfill":
        return cmd_stats_backfill()
    if args.cmd == "history-rollup":
        return cmd_history_rollup(args.backfill)
    if args.cmd == "popularity":
        return cmd_popularity(args.which, args.budget)
    if args.cmd == "stats":
        return cmd_stats()
    if args.cmd == "sync-botsrated":
        result = botsrated_mod.sync_botsrated_quality(
            limit=args.limit, stale_hours=args.stale_hours)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        # A rate-limit skip/pause is expected and has no "errors" key.
        return 0 if not result.get("errors") else 1
    if args.cmd == "retire":
        return cmd_retire(args.kind, args.slug, args.reason, args.actor,
                          args.requested_by, args.request_email,
                          args.submission_id, reason_code=args.reason_code)
    if args.cmd == "privacy-bind-key":
        return cmd_privacy_bind_key()
    if args.cmd == "restore":
        return cmd_restore(args.kind, args.slug, args.actor, args.note)
    if args.cmd == "retirements":
        return cmd_retirements(None if args.status == "all" else args.status)
    if args.cmd == "review-load":
        return cmd_review_load(args.path)
    if args.cmd == "review-resolve":
        return cmd_review_resolve(args.kind, args.listing_id, args.resolution)
    if args.cmd in ("intake-gate", "intake-review", "intake-list", "intake-resolve"):
        from . import intake_gate
        return intake_gate.cli(args)
    if args.cmd == "owner-migrations":
        return cmd_owner_migrations(args.close, args.expect_version, args.resolution)
    if args.cmd == "submissions":
        return cmd_submissions(status=args.status, limit=args.limit)
    if args.cmd == "approve":
        return cmd_approve(args.id, note=args.note)
    if args.cmd == "reject":
        return cmd_reject(args.id, note=args.note)
    if args.cmd == "auto-review":
        return cmd_auto_review(limit=args.limit, dry_run=args.dry_run)
    if args.cmd == "rescore":
        return cmd_rescore()
    if args.cmd == "bazaar-backfill":
        return cmd_bazaar_backfill()
    if args.cmd == "ownership-recheck":
        return cmd_ownership_recheck()
    if args.cmd == "ownership-pending-recheck":
        return cmd_ownership_pending_recheck()
    if args.cmd == "collisions":
        return cmd_collisions(limit=args.limit, adjudicate=args.adjudicate)
    if args.cmd == "shared-hosts":
        return cmd_shared_hosts(min_paths=args.min_paths)
    if args.cmd == "retire-stale-tunnels":
        return cmd_retire_stale_tunnels(days=args.days, dry_run=args.dry_run)
    if args.cmd == "onchain":
        return cmd_onchain(limit=args.limit, stale_days=args.stale_days,
                           refresh_all=args.all, rate=args.rate, local=args.local, weekly=args.weekly)
    if args.cmd == "onchain-import":
        from . import onchain_remote
        return onchain_remote.cmd_import()
    if args.cmd == "onchain-worker":
        from . import onchain_remote
        return onchain_remote.cmd_worker(args.keys, args.outbox)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
