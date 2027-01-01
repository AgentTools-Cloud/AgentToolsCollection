"""Endpoint-scoped supplemental attribution, without deleting/rekeying old listings.

An upstream entity can advertise several endpoints. Legacy attribution remains
intact; this table records which endpoint was actually observed, independently
of the historical one-source-per-listing slot. It never transfers ownership.
"""
import time
from urllib.parse import urlsplit, urlunsplit

from . import db
from .ingestion import digest, validate_endpoint


class SourceBindingConflict(RuntimeError):
    pass


class StaleSourceBinding(RuntimeError):
    """Proven old discovery relationship; not a failed primary update."""


# A source that names a listing's current endpoint has stopped naming an old one
# once the old one went unreported this long (the source is read daily).
SOURCE_CAUGHT_UP_AFTER = 2 * 86400


def _reconcile_existing_target(conn, kind, endpoint, binding, target, owners):
    """Repair only an unambiguous pointer after an unowned registry refresh.

    Never create a replacement, transfer a source identity, mutate listings, or
    reinterpret query/path identity. No independent exact match means hold.
    """
    registry = {'mcp': 'mcp-registry', 'a2a': 'a2aregistry'}[kind]
    if (target is None or target['source'] != registry
            or target['owner_verified'] or target['owner_edited']
            or any(owner['owner_verified'] or owner['owner_edited'] for owner in owners)):
        raise SourceBindingConflict('wellknown_binding_target_changed')
    db.assert_listing_not_retired(conn, kind, dict(target))
    table = {'mcp': 'mcp_servers', 'a2a': 'a2a_agents'}[kind]
    candidates = [row for row in conn.execute(
        f'SELECT * FROM {table} WHERE endpoint_url LIKE ? COLLATE NOCASE ORDER BY id',
        (db._endpoint_authority(endpoint) + '%',),
    ) if db.same_listing_address(row['endpoint_url'], endpoint)]
    if len(candidates) != 1:
        raise SourceBindingConflict('wellknown_binding_target_changed')
    replacement = candidates[0]
    allowed_ids = {target['id'], replacement['id']}
    if (replacement['owner_verified'] or replacement['owner_edited']
            or any(owner['id'] not in allowed_ids for owner in owners)):
        raise SourceBindingConflict('wellknown_binding_target_changed')
    db.assert_listing_not_retired(conn, kind, dict(replacement))
    updated = conn.execute(
        "UPDATE wellknown_endpoint_sources SET listing_id=?,state='active',stale_target_hash=NULL,"
        'stale_at=NULL,state_changed_at=?,stale_transition_id=NULL '
        'WHERE kind=? AND identity_hash=? AND endpoint_hash=? AND listing_id=?',
        (replacement['id'], int(time.time()), kind, binding['identity_hash'], binding['endpoint_hash'], target['id']),
    )
    if updated.rowcount != 1:
        raise SourceBindingConflict('wellknown_binding_target_changed')
    conn.execute('UPDATE source_endpoint_warnings SET resolved_at=? '
                 'WHERE kind=? AND listing_id=? AND identity_hash=? AND old_endpoint_hash=? '
                 'AND resolved_at IS NULL',
                 (int(time.time()), kind, target['id'], binding['identity_hash'], binding['endpoint_hash']))
    return replacement


def record_reviewed_alias(conn, kind, source_id, endpoint_url, listing_id):
    """Operator decision: this exact upstream endpoint is covered by listing_id.

    Scoped to one (identity, exact endpoint); any other endpoint still holds.
    Never edits the listing, its endpoint, owner fields or provenance.
    """
    table = {'mcp': 'mcp_servers', 'a2a': 'a2a_agents'}[kind]
    if (int(listing_id) == REVIEW_REJECTED
            or conn.execute(f'SELECT 1 FROM {table} WHERE id=?', (listing_id,)).fetchone() is None):
        raise ValueError('unknown listing')
    endpoint = db._exact_endpoint(endpoint_url)
    conn.execute(
        'INSERT INTO wellknown_reviewed_aliases '
        '(kind,identity_hash,endpoint_hash,listing_id,reviewed_at) VALUES(?,?,?,?,?) '
        'ON CONFLICT(kind,identity_hash,endpoint_hash) DO UPDATE SET '
        'listing_id=excluded.listing_id,reviewed_at=excluded.reviewed_at',
        (kind, digest(source_id), digest(endpoint), int(listing_id), int(time.time())),
    )


# listing_id sentinel in wellknown_reviewed_aliases: operator rejected the endpoint.
REVIEW_REJECTED = 0
# After this, a still-advertised rejected endpoint goes back to review.
REVIEW_REJECTED_TTL = 30 * 86400


def record_reviewed_rejection(conn, kind, source_id, endpoint_url):
    """Operator decision: skip this exact upstream endpoint for REVIEW_REJECTED_TTL, then re-review."""
    endpoint = db._exact_endpoint(endpoint_url)
    conn.execute(
        'INSERT INTO wellknown_reviewed_aliases '
        '(kind,identity_hash,endpoint_hash,listing_id,reviewed_at) VALUES(?,?,?,?,?) '
        'ON CONFLICT(kind,identity_hash,endpoint_hash) DO UPDATE SET '
        'listing_id=excluded.listing_id,reviewed_at=excluded.reviewed_at',
        (kind, digest(source_id), digest(endpoint), REVIEW_REJECTED, int(time.time())),
    )


def cover_left_address(conn, kind, listing_id, old_endpoint_url):
    """A listing left `old_endpoint_url` on first-hand evidence: its own card, read by the daily health check
    (db.follow_card_address). An upstream identity already attached to the listing that still reports the old
    address is covered by the listing, as a reviewed alias says. A decision already recorded for that
    (identity, address) is kept. Never edits the listing. Returns the number of aliases added.

    2026-12-16: wellknown.network re-reports an identity's addresses every night and often keeps the old one.
    Of the 40 listings that followed their card on 12-15, 27 were held as "binding target changed" that night.
    """
    table = {'mcp': 'mcp_servers', 'a2a': 'a2a_agents'}[kind]
    listing = conn.execute(f'SELECT id, source, source_id FROM {table} WHERE id=?', (int(listing_id),)).fetchone()
    old = db._exact_endpoint(old_endpoint_url or '')
    if listing is None or not old:
        return 0
    identities = {row['source_id'] for row in conn.execute(
        'SELECT source_id FROM wellknown_endpoint_sources WHERE kind=? AND listing_id=?', (kind, listing['id']))}
    identities.update(row['source_id'] for row in conn.execute(
        "SELECT source_id FROM listing_sources WHERE kind=? AND listing_id=? AND source='wellknown'",
        (kind, listing['id'])))
    if listing['source'] == 'wellknown':
        identities.add(listing['source_id'])
    added, now = 0, int(time.time())
    for source_id in sorted(str(s) for s in identities if s):
        for form in db._slash_variants(old):  # sources disagree on a trailing slash
            added += conn.execute(
                'INSERT OR IGNORE INTO wellknown_reviewed_aliases '
                '(kind,identity_hash,endpoint_hash,listing_id,reviewed_at) VALUES(?,?,?,?,?)',
                (kind, digest(source_id), digest(form), listing['id'], now)).rowcount
    return added


def _card_holder(conn, card_url):
    """The one listing whose agent card is the file at `card_url`; None when none or several have it."""
    key = db._exact_endpoint(card_url or '')
    if not key:
        return None
    keys = set(db._slash_variants(key))
    clause, params = db._authority_prefix('card_url', key)
    holders = [held for held in conn.execute(f'SELECT * FROM a2a_agents WHERE {clause} ORDER BY id', params)
               if db._exact_endpoint(held['card_url'] or '') in keys]
    if len(holders) != 1:
        return None
    db.assert_listing_not_retired(conn, 'a2a', dict(holders[0]))
    return holders[0]


def _card_holder_of_site_root(conn, endpoint, card_url):
    """The one listing that holds a site's own agent card, when the address reported is that site's root.

    wellknown.network lists some agents by their site root. The card address derived from it is then the
    site's /.well-known/agent-card.json, and a listing made from that card sits at the interface the card
    names. The root is that agent, not a second one: one card is one listing, and nothing can be listed at
    the root beside it. 2026-12-16: 99 of the 108 card collisions held for a person from 12-03 to 12-16 were
    this case (2 to 15 a day), and every one was settled by hand as "the listing that holds the card".

    Anything else that meets a held card still waits for a person: a path on the site (/api/mcp, a tenant
    path), or a card that two listings hold. Never edits the listing and records nothing, so the answer
    follows the listings as they are on the day.
    """
    parts = urlsplit(endpoint)
    if parts.path not in ('', '/') or parts.query or parts.fragment:
        return None
    key = db._exact_endpoint(card_url or '')
    site_card = db._exact_endpoint(urlunsplit((parts.scheme, parts.netloc, '/.well-known/agent-card.json', '', '')))
    return _card_holder(conn, key) if key and key == site_card else None


def _reviewed_alias_target(conn, kind, table, ih, eh, legacy_eh=None):
    alias = conn.execute(
        'SELECT listing_id, reviewed_at, endpoint_hash FROM wellknown_reviewed_aliases '
        'WHERE kind=? AND identity_hash=? AND endpoint_hash IN (?,?) '
        'ORDER BY reviewed_at DESC, CASE WHEN listing_id=? THEN 0 ELSE 1 END, '
        'CASE WHEN endpoint_hash=? THEN 0 ELSE 1 END LIMIT 1',
        (kind, ih, eh, legacy_eh or eh, REVIEW_REJECTED, eh),
    ).fetchone()
    if alias is None:
        return None
    selected_hash = alias['endpoint_hash']
    if alias['listing_id'] == REVIEW_REJECTED:
        now = int(time.time())
        if now - int(alias['reviewed_at']) >= REVIEW_REJECTED_TTL:
            return None
        conn.execute('UPDATE wellknown_reviewed_aliases SET last_seen=? '
                     'WHERE kind=? AND identity_hash=? AND endpoint_hash=?',
                     (now, kind, ih, selected_hash))
        raise db.RetiredListingError({'kind': kind, 'slug': None,
                                      'reason': 'wellknown_review_rejected'})
    target = conn.execute(f'SELECT * FROM {table} WHERE id=?', (alias['listing_id'],)).fetchone()
    if target is None:
        return None  # reviewed target vanished: fall back to normal review
    db.assert_listing_not_retired(conn, kind, dict(target))
    conn.execute('UPDATE wellknown_reviewed_aliases SET last_seen=? '
                 'WHERE kind=? AND identity_hash=? AND endpoint_hash=?',
                 (int(time.time()), kind, ih, selected_hash))
    return target


def upsert_listing(conn, kind, row):
    folded = db.listing_fold_survivor(conn, kind, row)
    if folded is not None:
        # A copy folded into another listing: vouch for the survivor, never re-mint or rebind it.
        return False, db.touch_fold_survivor(conn, kind, folded, row)
    db.assert_listing_not_retired(conn, kind, row)
    validate_endpoint(row.get('endpoint_url'))
    table = {'mcp': 'mcp_servers', 'a2a': 'a2a_agents'}[kind]
    endpoint = db._exact_endpoint(row['endpoint_url'])
    sid = row.get('source_id')
    if not sid:
        raise db.MetadataValidationError('missing_upstream_identity')
    ih, eh = digest(sid), digest(endpoint)
    parsed_endpoint = urlsplit(endpoint)
    legacy_eh = None
    if parsed_endpoint.path == '/':
        legacy_eh = digest(urlunsplit((parsed_endpoint.scheme, parsed_endpoint.netloc,
                                      '', parsed_endpoint.query, '')))
    reviewed = _reviewed_alias_target(conn, kind, table, ih, eh, legacy_eh)
    if reviewed is not None:
        return False, int(reviewed['id'])
    binding = conn.execute(
        'SELECT * FROM wellknown_endpoint_sources '
        'WHERE kind=? AND identity_hash=? AND endpoint_hash=?', (kind, ih, eh),
    ).fetchone()
    owners = db._source_identity_rows(conn, kind, 'wellknown', sid)
    target = None
    if binding:
        target = conn.execute(f'SELECT * FROM {table} WHERE id=?', (binding['listing_id'],)).fetchone()
        if target is None or not db.same_listing_address(target['endpoint_url'], endpoint):
            from .source_lifecycle import stale_proof
            if stale_proof(conn, kind, binding):
                candidates = [candidate for candidate in conn.execute(
                    f'SELECT endpoint_url FROM {table} WHERE endpoint_url LIKE ? COLLATE NOCASE',
                    (db._endpoint_authority(endpoint) + '%',),
                ) if db.same_listing_address(candidate['endpoint_url'], endpoint)]
                if not candidates:
                    raise StaleSourceBinding('wellknown_stale_endpoint')
                # A genuinely independent old endpoint still exists: use the
                # original exact-target reconciliation/ambiguity guards.
            target = _reconcile_existing_target(conn, kind, endpoint, binding, target, owners)
    if target is None:
        matching = [o for o in owners if db.same_listing_address(o['endpoint_url'], endpoint)]
        if matching:
            # Keep the existing upstream-owned listing when present. This does
            # not merge duplicate rows or modify any endpoint/owner/slug.
            target = min(matching, key=lambda o: (o['source'] != 'wellknown', o['id']))
        else:
            if any(o['owner_verified'] or o['owner_edited'] for o in owners):
                raise SourceBindingConflict('wellknown_owner_endpoint_changed')
            target = db._find_exact_endpoint_row(conn, table, ('endpoint_url',), endpoint)
    created = False
    if target is None:
        # wellknown.network also names agents by the address of their card file. A card is no endpoint: the row is
        # the listing made from that card. 2027-01-01: 4 of the 6 rows held that day, two of them for a card under
        # the agent's own path (/gridtrader/.well-known/agent-card.json), found their listing like this.
        named = _card_holder(conn, endpoint) if kind == 'a2a' else None
        if named is not None and all(owner['id'] == named['id'] for owner in owners):
            return False, int(named['id'])
        # Do not let generic source/card matching silently mutate another
        # endpoint. Existing multi-endpoint entities require an explicit target.
        if owners:
            raise SourceBindingConflict('wellknown_new_endpoint_requires_review')
        if kind == 'a2a' and row.get('card_url'):
            existing_card = db._find_exact_endpoint_row(conn, table, ('card_url',), row['card_url'])
            if existing_card is not None:
                holder = _card_holder_of_site_root(conn, endpoint, row['card_url'])
                if holder is not None:
                    return False, int(holder['id'])
                raise SourceBindingConflict('wellknown_synthetic_card_collision')
        created, lid = (db.upsert_mcp_server if kind == 'mcp' else db.upsert_a2a_agent)(conn, row)
        target = conn.execute(f'SELECT * FROM {table} WHERE id=?', (lid,)).fetchone()
    if target is None or not db.same_listing_address(target['endpoint_url'], endpoint):
        raise SourceBindingConflict('wellknown_endpoint_mismatch')
    db.assert_listing_not_retired(conn, kind, dict(target))
    now = int(time.time())
    conn.execute(
        'INSERT INTO wellknown_endpoint_sources '
        '(kind,identity_hash,endpoint_hash,source_id,listing_id,first_seen,last_seen) VALUES(?,?,?,?,?,?,?) '
        'ON CONFLICT(kind,identity_hash,endpoint_hash) DO UPDATE SET last_seen=excluded.last_seen',
        (kind, ih, eh, sid, target['id'], now, now),
    )
    # Preserve the old public provenance slot; update only if that slot already
    # names this entity. The supplemental binding represents all other aliases.
    conn.execute('UPDATE listing_sources SET last_seen=? WHERE kind=? AND listing_id=? '
                 'AND source="wellknown" AND source_id=?', (now, kind, target['id'], sid))
    # The source caught up: it names the listing's current endpoint and no
    # longer the old one, so the mismatch is over. Nothing else closes that
    # warning; a later report of the old endpoint reopens it.
    current = digest(db._exact_endpoint(target['endpoint_url'] or ''))
    conn.execute('UPDATE source_endpoint_warnings SET resolved_at=? '
                 'WHERE kind=? AND listing_id=? AND identity_hash=? AND current_endpoint_hash=? '
                 'AND old_endpoint_hash NOT IN (?,?) AND last_seen<? AND resolved_at IS NULL',
                 (now, kind, target['id'], ih, current, eh, current, now - SOURCE_CAUGHT_UP_AFTER))
    return created, int(target['id'])