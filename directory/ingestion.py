"""Classified, transactional ingestion. No raw payloads or credentials in audit rows."""
from copy import deepcopy
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from urllib.parse import unquote, urlsplit

import idna

from . import db, public_http

log = logging.getLogger(__name__)


def digest(value):
    return hashlib.sha256(str(value).encode('utf-8')).hexdigest()


def identity(row):
    return digest(row.get('source_id') or row.get('slug') or row.get('endpoint_url') or row.get('url'))


def content_digest(row):
    return digest(json.dumps(row, sort_keys=True, default=str, ensure_ascii=False))


def record_issue(conn, kind, source, row, disposition, reason):
    # Suppression/retirement gate MUST precede this call. Keep only opaque hashes;
    # do not introduce a new copy of potentially private upstream content.
    now = int(time.time())
    raw_endpoint = row.get('url') if kind == 'x402' else row.get('endpoint_url')
    endpoint = db._exact_endpoint(raw_endpoint) if isinstance(raw_endpoint, str) else ''
    endpoint_hash = digest(endpoint) if endpoint else None
    conn.execute(
        'INSERT INTO ingestion_issues '
        '(kind,source,identity_hash,content_hash,endpoint_hash,disposition,reason,first_seen,last_seen) '
        'VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(kind,source,identity_hash,content_hash,reason) '
        'DO UPDATE SET last_seen=excluded.last_seen,occurrences=occurrences+1,resolved_at=NULL,'
        'endpoint_hash=COALESCE(excluded.endpoint_hash,ingestion_issues.endpoint_hash)',
        (kind, source, identity(row), content_digest(row), endpoint_hash, disposition, reason, now, now),
    )


def resolve_issue(conn, kind, source, row):
    if source == 'wellknown' and kind in ('mcp', 'a2a'):
        # One entity can advertise several endpoints. Its successful endpoint
        # must never resolve a sibling's hold. Legacy audits have no endpoint
        # hash: resolve only an exact, freshly re-observed content version.
        endpoint_hash = digest(db._exact_endpoint(row.get('endpoint_url') or ''))
        conn.execute('UPDATE ingestion_issues SET resolved_at=?,endpoint_hash=? '
                     'WHERE kind=? AND source=? AND identity_hash=? AND resolved_at IS NULL '
                     'AND (endpoint_hash=? OR (endpoint_hash IS NULL AND content_hash=?))',
                     (int(time.time()), endpoint_hash, kind, source, identity(row),
                      endpoint_hash, content_digest(row)))
        return
    conn.execute('UPDATE ingestion_issues SET resolved_at=? '
                 'WHERE kind=? AND source=? AND identity_hash=? AND resolved_at IS NULL',
                 (int(time.time()), kind, source, identity(row)))


# A placeholder nobody filled in. In the host or path: {tenant} or <id>, also
# percent-encoded (%7Bid%7D is what a URL library makes of {id}), and a segment
# like /:id. In the query only a written-out brace counts, as before: a key
# parameter holding <YOUR_KEY> is dropped when the listing is written.
_TEMPLATE_RE = re.compile(r'[{}]|<[^<>]*>')
_TEMPLATE_SEGMENT_RE = re.compile(r'/:[A-Za-z_]\w*(?=/|$)')


def is_url_template(value):
    head = value.split('?', 1)[0].split('#', 1)[0]
    return bool('{' in value or '}' in value
                or _TEMPLATE_RE.search(unquote(head)) or _TEMPLATE_SEGMENT_RE.search(head))


def validate_endpoint(value):
    if not isinstance(value, str) or not value.strip():
        raise db.MetadataValidationError('missing_endpoint')
    if is_url_template(value):
        # A free tunnel is refused as one whatever its path looks like (12-10: 2,234 x402scan tunnel rows
        # whose first route is a template moved to the template group when that check learnt %7B..%7D).
        from .crawlers import is_rejected_tunnel_host
        if is_rejected_tunnel_host(value):
            raise db.MetadataValidationError('temporary_tunnel')
        raise db.MetadataValidationError('needs_configuration:url_template')
    if any(ch.isspace() for ch in value):
        raise db.MetadataValidationError('endpoint_contains_whitespace')
    try:
        parsed = urlsplit(value)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname:
            raise db.MetadataValidationError('requires_absolute_http_endpoint')
        if parsed.username or parsed.password or parsed.fragment:
            raise db.MetadataValidationError('endpoint_credentials_or_fragment')
        if any(len(label.encode('utf-8')) > 63 for label in parsed.hostname.split('.')):
            raise db.MetadataValidationError('hostname_label_too_long')
        idna.encode(parsed.hostname.rstrip('.'), uts46=True)
        parsed.port
    except db.MetadataValidationError:
        raise
    except (ValueError, UnicodeError, idna.IDNAError):
        raise db.MetadataValidationError('invalid_http_authority') from None
    if not db._exact_endpoint(value):
        raise db.MetadataValidationError('invalid_endpoint')
    blocked = public_http.static_block_reason(value)
    if blocked:
        raise db.MetadataValidationError(blocked)
    # 2026-12-01: listings are host names; our checks never reach a bare IP (submissions already refuse one).
    if public_http.ip_literal(parsed.hostname) is not None:
        raise db.MetadataValidationError('ip_address_endpoint')
    from .crawlers import is_rejected_tunnel_host
    if is_rejected_tunnel_host(value):
        raise db.MetadataValidationError('temporary_tunnel')


def _capture_claim_invite(conn, kind, source, listing_id, original):
    if os.getenv('AGENT_TOOLS_CLAIM_INVITES_DISCOVER', '0') != '1':
        return
    conn.execute('SAVEPOINT claim_invite_capture')
    try:
        from .claim_invites import enqueue_listing
        enqueue_listing(conn, kind, source, listing_id, original)
    except Exception as exc:
        conn.execute('ROLLBACK TO claim_invite_capture')
        log.warning('claim invitation candidate skipped: kind=%s error=%s',
                    kind, type(exc).__name__)
    finally:
        conn.execute('RELEASE claim_invite_capture')


def _change_mark(conn):
    """Newest listing_changes id; a re-seen row that changed nothing leaves it as is."""
    try:
        return conn.execute('SELECT MAX(id) FROM listing_changes').fetchone()[0] or 0
    except sqlite3.OperationalError:
        return None  # schema without change history (tests, copies)


def ingest_batch(conn, kind, source, rows, upsert):
    from .wellknown_binding import SourceBindingConflict, StaleSourceBinding
    result = dict(added=0, updated=0, rejected=0, errors=[])
    if not conn.in_transaction:
        conn.execute('BEGIN')
    for original in rows:
        row = deepcopy(original)  # upsert mutates; retries must start from pristine input
        conn.execute('SAVEPOINT ingest_row')
        before = _change_mark(conn)
        try:
            try:
                db.assert_listing_not_retired(conn, kind, row)
            except db.RetiredListingError:
                # A copy retired as a duplicate before folds existed still vouches for its survivor.
                if kind not in ('a2a', 'mcp') or db.listing_fold_survivor(conn, kind, row) is None:
                    raise
            # A producer must explicitly distinguish install-only MCP metadata
            # from a callable endpoint. Empty strings and malformed non-null
            # URLs never receive the catalog exception.
            catalog = (kind == 'mcp' and row.get('kind') == 'catalog'
                       and row.get('endpoint_url') is None)
            if not catalog:
                validate_endpoint(row.get('url') if kind == 'x402' else row.get('endpoint_url'))
            created, listing_id = upsert(conn, row)
            resolve_issue(conn, kind, source, original)
            if created:
                _capture_claim_invite(conn, kind, source, listing_id, original)
            result['added' if created else 'updated'] += 1
            if not created and before is not None and _change_mark(conn) != before:
                result['changed'] = result.get('changed', 0) + 1
            if row.get('_stale_warning_count'):
                result['warnings'] = result.get('warnings', 0) + row['_stale_warning_count']
        except db.IntakeHeld:
            # Kept in intake_candidates (committed with this savepoint) until the review decides.
            result['held'] = result.get('held', 0) + 1
        except db.RetiredListingError:
            conn.execute('ROLLBACK TO ingest_row')
            result['rejected'] += 1
        except db.MetadataValidationError as exc:
            conn.execute('ROLLBACK TO ingest_row')
            reason = str(exc)
            record_issue(conn, kind, source, original, 'rejected', reason)
            result['rejected'] += 1
        except StaleSourceBinding:
            conn.execute('ROLLBACK TO ingest_row')
            from .source_lifecycle import record_stale_observation
            try:
                fresh = record_stale_observation(conn, kind, original)
            except db.RetiredListingError:
                result['rejected'] += 1
            except SourceBindingConflict as exc:
                record_issue(conn, kind, source, original, 'hold', str(exc))
                result['errors'].append('source binding held: ' + str(exc))
            else:
                result['stale'] = result.get('stale', 0) + 1
                result['warnings'] = result.get('warnings', 0) + fresh
                if fresh:
                    log.warning('source endpoint mismatch: kind=%s source=%s; current primary retained',
                                kind, source)
        except SourceBindingConflict as exc:
            conn.execute('ROLLBACK TO ingest_row')
            record_issue(conn, kind, source, original, 'hold', str(exc))
            result['errors'].append('source binding held: ' + str(exc))
        except Exception:
            conn.execute('ROLLBACK TO ingest_row')
            raise  # lock retries / disk errors / programmer errors must not become bad metadata
        finally:
            conn.execute('RELEASE ingest_row')
    return result