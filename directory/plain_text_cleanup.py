"""Decode HTML entities still stored in listing names and descriptions.

Crawled text arrived HTML-escaped (x402scan page titles: "Apps &amp; Tools") and
pages showed the entity. Ingestion decodes it since 2026-12-01; this fixes rows
stored before. Owner-edited fields are left as typed.

    python -m directory.plain_text_cleanup [--apply]    (default: dry run)
"""
import argparse
import json
from contextlib import closing

from . import db

SOURCE = "admin:plain-text-20261201"
TABLES = {"services": "x402", "mcp_servers": "mcp", "a2a_agents": "a2a"}


def _decoded_here(conn, table, listing_id, field, value) -> bool:
    """This value is what an earlier run wrote: decoding it again would undo a second escape layer."""
    last = conn.execute("SELECT source, new_value FROM listing_changes WHERE kind=? AND listing_id=? "
                        "AND field=? ORDER BY id DESC LIMIT 1", (TABLES[table], listing_id, field)).fetchone()
    return last is not None and last[0] == SOURCE and last[1] == value


def plan(conn) -> list:
    """(table, id, stored values, decoded values) for each listing that still holds entities."""
    out = []
    for table in TABLES:
        for r in conn.execute(f"SELECT id, name, description, owner_edited FROM {table} "
                              "WHERE name LIKE '%&%;%' OR description LIKE '%&%;%'"):
            try:
                edited = set(json.loads(r["owner_edited"] or "[]"))
            except (TypeError, ValueError):
                continue
            new = {f: db.plain_text(r[f]) for f in db.PLAIN_TEXT_FIELDS
                   if f not in edited and not _decoded_here(conn, table, r["id"], f, r[f])}
            new = {f: v for f, v in new.items() if v != r[f]}
            if new:
                out.append((table, int(r["id"]), {f: r[f] for f in new}, new))
    return out


def apply(conn, items) -> int:
    """Write decoded values only where the stored ones are still those planned."""
    db.set_change_source(conn, SOURCE)
    written = 0
    for table, listing_id, old, new in items:
        cur = conn.execute(
            f"UPDATE {table} SET " + ", ".join(f"{f}=?" for f in new)
            + " WHERE id=? AND " + " AND ".join(f"{f} IS ?" for f in old),
            [*new.values(), listing_id, *old.values()])
        written += cur.rowcount
    return written


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Decode HTML entities in stored listing text.")
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args(argv)
    with closing(db.connect(read_only=True)) as conn:
        items = plan(conn)
    fields: dict = {}
    for table, _id, old, _new in items:
        for f in old:
            fields[f"{table}.{f}"] = fields.get(f"{table}.{f}", 0) + 1
    print(json.dumps({"listings": len(items), "fields": fields}), flush=True)
    if args.apply:
        written = 0
        for chunk in db.write_batches(items):
            def op(chunk=chunk):
                with db.writer() as conn:
                    return apply(conn, chunk)
            written += db.with_retry(op)
        print(json.dumps({"written": written}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
