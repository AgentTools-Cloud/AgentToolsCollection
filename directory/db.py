"""SQLite schema + connection helpers for the directory site.

Single-writer model: the crawler writes, the FastAPI server reads.
WAL mode for concurrent reads.
"""

from __future__ import annotations

import functools
import json
import os
import fcntl
import logging
import math
import sqlite3
import threading
import time
import random
import secrets
import hashlib
import hmac
import html
import re
import traceback
import unicodedata
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Callable
from urllib.parse import parse_qsl, urlparse

from .url_identity import exact_endpoint

try:
    from . import mcp_safety as _mcp_safety
except Exception:  # pragma: no cover
    try:
        import mcp_safety as _mcp_safety  # type: ignore
    except Exception:
        _mcp_safety = None


def _safety_mark(name, description, tools_text):
    """Static abuse scan -> attach a marker only for non-clean results.

    Pure advisory: never blocks ingestion or display. Any failure is swallowed.
    """
    if _mcp_safety is None:
        return None
    try:
        r = _mcp_safety.scan_mcp(name or "", description or "", tools_text or "")
    except Exception:
        return None
    if r.verdict == "clean":
        return None
    return r.to_dict()


DEFAULT_DB_PATH = os.environ.get(
    "AGENT_TOOLS_DB_PATH", "/opt/mcpserver/data/agent-tools.db"
)


class MetadataValidationError(ValueError):
        """A deterministic metadata rejection, not a transient database failure."""


class IntakeHeld(Exception):
    """A new listing waits in intake_candidates for the pre-write agent review (2026-12-01)."""

    def __init__(self, kind: str, candidate_id: int):
        super().__init__("%s candidate %s awaits review" % (kind, candidate_id))
        self.kind, self.candidate_id = kind, candidate_id


SCHEMA = """
CREATE TABLE IF NOT EXISTS intake_candidates (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    address TEXT NOT NULL,
    source TEXT,
    source_id TEXT,
    row_json TEXT NOT NULL,
    sources_json TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    verdict TEXT,
    reason TEXT,
    listing_id INTEGER,
    review_json TEXT,
    tokens_in INTEGER,
    tokens_out INTEGER,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    seen INTEGER NOT NULL DEFAULT 1,
    reviewed_at INTEGER,
    UNIQUE(kind, address)
);
CREATE INDEX IF NOT EXISTS idx_intake_candidates_state ON intake_candidates(state, kind, first_seen);
CREATE TABLE IF NOT EXISTS ingestion_issues (
    kind TEXT NOT NULL,
    source TEXT NOT NULL,
    identity_hash TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    endpoint_hash TEXT,
    disposition TEXT NOT NULL,
    reason TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    occurrences INTEGER NOT NULL DEFAULT 1,
    resolved_at INTEGER,
    PRIMARY KEY(kind, source, identity_hash, content_hash, reason)
);
CREATE TABLE IF NOT EXISTS wellknown_endpoint_sources (
    kind TEXT NOT NULL,
    identity_hash TEXT NOT NULL,
    endpoint_hash TEXT NOT NULL,
    source_id TEXT NOT NULL,
    listing_id INTEGER NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    stale_target_hash TEXT,
    stale_at INTEGER,
    state_changed_at INTEGER,
    stale_transition_id INTEGER,
    PRIMARY KEY(kind, identity_hash, endpoint_hash)
);
CREATE TABLE IF NOT EXISTS wellknown_reviewed_aliases (
    kind TEXT NOT NULL,
    identity_hash TEXT NOT NULL,
    endpoint_hash TEXT NOT NULL,
    listing_id INTEGER NOT NULL,
    reviewed_at INTEGER NOT NULL,
    last_seen INTEGER,
    PRIMARY KEY(kind, identity_hash, endpoint_hash)
);
CREATE TABLE IF NOT EXISTS listing_endpoint_observations (
    kind TEXT NOT NULL, listing_id INTEGER NOT NULL, source TEXT NOT NULL,
    identity_hash TEXT NOT NULL, endpoint_hash TEXT NOT NULL,
    reference_hash TEXT NOT NULL, content_hash TEXT NOT NULL,
    evidence_kind TEXT NOT NULL, observed_at INTEGER NOT NULL, accepted_at INTEGER NOT NULL,
    last_transition_id INTEGER, PRIMARY KEY(kind,listing_id)
);
CREATE TABLE IF NOT EXISTS listing_endpoint_transitions (
    id INTEGER PRIMARY KEY, kind TEXT NOT NULL, listing_id INTEGER NOT NULL,
    source TEXT NOT NULL, identity_hash TEXT NOT NULL,
    old_endpoint_hash TEXT NOT NULL, new_endpoint_hash TEXT NOT NULL,
    reference_hash TEXT NOT NULL, content_hash TEXT NOT NULL, evidence_kind TEXT NOT NULL,
    observed_at INTEGER NOT NULL, accepted_at INTEGER NOT NULL,
    previous_transition_id INTEGER, change_type TEXT NOT NULL, basis_hash TEXT
);
CREATE TABLE IF NOT EXISTS source_endpoint_warnings (
    warning_key TEXT PRIMARY KEY, kind TEXT NOT NULL, listing_id INTEGER NOT NULL,
    identity_hash TEXT NOT NULL, old_endpoint_hash TEXT NOT NULL,
    current_endpoint_hash TEXT NOT NULL, transition_id INTEGER NOT NULL,
    change_type TEXT NOT NULL, first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL,
    occurrences INTEGER NOT NULL DEFAULT 1, resolved_at INTEGER
);
CREATE TABLE IF NOT EXISTS internal_notices (
    id INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL, severity TEXT NOT NULL, title TEXT NOT NULL, summary TEXT NOT NULL,
    listing_kind TEXT, listing_id INTEGER, submission_id INTEGER, verdict TEXT, data_json TEXT,
    first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, occurrences INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_internal_notice_time ON internal_notices(last_seen,id);
CREATE TABLE IF NOT EXISTS listing_reviews (
    kind TEXT NOT NULL, listing_id INTEGER NOT NULL, action TEXT NOT NULL,
    verdict TEXT, confidence TEXT, reason TEXT, model TEXT, prompt_version TEXT,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
    resolved_at INTEGER, resolution TEXT,
    PRIMARY KEY(kind, listing_id)
);
CREATE TABLE IF NOT EXISTS agent_reviews (
    id INTEGER PRIMARY KEY, kind TEXT NOT NULL, listing_id INTEGER NOT NULL, endpoint TEXT NOT NULL,
    mode TEXT NOT NULL, action TEXT NOT NULL, verdict TEXT,
    first_json TEXT, second_json TEXT, trace_json TEXT, evidence_json TEXT, problem TEXT,
    model TEXT, prompt_version TEXT, tokens_in INTEGER, tokens_out INTEGER, created_at INTEGER NOT NULL,
    UNIQUE(kind, listing_id, endpoint)
);
CREATE TABLE IF NOT EXISTS meta (
  key        TEXT PRIMARY KEY,
  value      TEXT,
  updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS services (
  id              INTEGER PRIMARY KEY,
  slug            TEXT UNIQUE NOT NULL,
  name            TEXT NOT NULL,
  name_zh         TEXT,
  url             TEXT NOT NULL,
  description     TEXT,
  description_zh  TEXT,
  category        TEXT,
  chains          TEXT,
  price_min       REAL,
  price_max       REAL,
  currency        TEXT DEFAULT 'USDC',
  facilitator     TEXT,
  mcp_url         TEXT,
  openapi_url     TEXT,
  well_known_url  TEXT,
  source          TEXT NOT NULL,
  source_id       TEXT,
  tags            TEXT,
  region          TEXT,
  health          TEXT DEFAULT 'unknown',
  health_checked  INTEGER,
    descriptor_checked_at INTEGER,
  last_seen       INTEGER,
  confidence      REAL,
  tx_30d          INTEGER,
    resource_count  INTEGER,
    resource_samples TEXT,
    resources_text  TEXT,
    payment         TEXT,
    call_info       TEXT,
    quality         TEXT,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_services_category ON services(category);
CREATE INDEX IF NOT EXISTS idx_services_health   ON services(health);
CREATE INDEX IF NOT EXISTS idx_services_region   ON services(region);
CREATE INDEX IF NOT EXISTS idx_services_source   ON services(source);
CREATE INDEX IF NOT EXISTS idx_services_url      ON services(url);
CREATE INDEX IF NOT EXISTS idx_services_mcp_url  ON services(mcp_url);

CREATE VIRTUAL TABLE IF NOT EXISTS services_fts USING fts5(
  name, name_zh, description, description_zh, tags, category, resources_text,
  content='services', content_rowid='id', tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS services_ai AFTER INSERT ON services BEGIN
  INSERT INTO services_fts(rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES (new.id, new.name, new.name_zh, new.description, new.description_zh, new.tags, new.category, new.resources_text);
END;
CREATE TRIGGER IF NOT EXISTS services_ad AFTER DELETE ON services BEGIN
  INSERT INTO services_fts(services_fts, rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES('delete', old.id, old.name, old.name_zh, old.description, old.description_zh, old.tags, old.category, old.resources_text);
END;
CREATE TRIGGER IF NOT EXISTS services_au AFTER UPDATE OF name, name_zh, description, description_zh, tags, category, resources_text ON services
WHEN old.name IS NOT new.name OR old.name_zh IS NOT new.name_zh OR old.description IS NOT new.description
  OR old.description_zh IS NOT new.description_zh OR old.tags IS NOT new.tags OR old.category IS NOT new.category
  OR old.resources_text IS NOT new.resources_text BEGIN
  INSERT INTO services_fts(services_fts, rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES('delete', old.id, old.name, old.name_zh, old.description, old.description_zh, old.tags, old.category, old.resources_text);
  INSERT INTO services_fts(rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES (new.id, new.name, new.name_zh, new.description, new.description_zh, new.tags, new.category, new.resources_text);
END;

CREATE TABLE IF NOT EXISTS submissions (
  id          INTEGER PRIMARY KEY,
  payload     TEXT NOT NULL,
  status      TEXT NOT NULL DEFAULT 'pending',
  note        TEXT,
  created_at  INTEGER NOT NULL,
  reviewed_at INTEGER
);

CREATE TABLE IF NOT EXISTS crawl_runs (
  id          INTEGER PRIMARY KEY,
  source      TEXT NOT NULL,
  started_at  INTEGER NOT NULL,
  finished_at INTEGER,
  added       INTEGER DEFAULT 0,
  updated     INTEGER DEFAULT 0,
  errors      TEXT,
  status      TEXT NOT NULL DEFAULT 'running'
);

CREATE TABLE IF NOT EXISTS tool_calls (
  id          INTEGER PRIMARY KEY,
  ts          INTEGER NOT NULL,
  tool        TEXT NOT NULL,
  args        TEXT,
  result_n    INTEGER,
  result_slug TEXT,
  client_name TEXT,
  client_ip   TEXT
);
CREATE INDEX IF NOT EXISTS idx_tool_calls_ts   ON tool_calls(ts);
CREATE INDEX IF NOT EXISTS idx_tool_calls_tool ON tool_calls(tool);

CREATE TABLE IF NOT EXISTS mcp_method_stats (
  day     TEXT NOT NULL,
  method  TEXT NOT NULL,
  n       INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, method)
);

CREATE TABLE IF NOT EXISTS mcp_client_seen (
  ip           TEXT PRIMARY KEY,
  client_name  TEXT,
  ts           REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS page_views (
  id          INTEGER PRIMARY KEY,
  ts          INTEGER NOT NULL,
  kind        TEXT NOT NULL,
  slug        TEXT NOT NULL,
  ref         TEXT,
  client_ip   TEXT,
  ua          TEXT
);
CREATE INDEX IF NOT EXISTS idx_page_views_ts   ON page_views(ts);
CREATE INDEX IF NOT EXISTS idx_page_views_slug ON page_views(kind, slug);

CREATE TABLE IF NOT EXISTS rate_limits (
    key          TEXT NOT NULL,
    window_start INTEGER NOT NULL,
    count        INTEGER NOT NULL DEFAULT 0,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (key, window_start)
);
CREATE INDEX IF NOT EXISTS idx_rate_limits_updated ON rate_limits(updated_at);

CREATE TABLE IF NOT EXISTS service_paytos (
    service_id  INTEGER NOT NULL,
    chain       TEXT    NOT NULL,
    address     TEXT    NOT NULL,
    first_seen  INTEGER,
    last_seen   INTEGER,
    PRIMARY KEY (service_id, chain, address)
);
CREATE INDEX IF NOT EXISTS idx_service_paytos_last
    ON service_paytos(last_seen);

-- One row per (chain, payTo): what the on-chain job measured for that address
-- alone. services.payto_* sums a listing's addresses, so totals over listings
-- count a shared address once per listing; /stats reads this table instead.
-- tx_30d / payers_30d are NULL where EIP-3009 payments cannot be told apart
-- (Solana): measured=0.
CREATE TABLE IF NOT EXISTS payto_activity (
    chain       TEXT    NOT NULL,
    address     TEXT    NOT NULL,
    tx_30d      INTEGER,
    payers_30d  INTEGER,
    raw_tx_30d  INTEGER,
    measured    INTEGER NOT NULL DEFAULT 1,
    checked_at  INTEGER NOT NULL,
    PRIMARY KEY (chain, address)
);

-- What one ISO week (UTC days) saw on chain: EIP-3009 USDC payments to the payTo
-- addresses of a full sweep (jobs.cmd_onchain, Mondays), for each week its 30 days
-- hold whole. scope 'all': every address swept; 'online': those an online x402 API
-- advertises. payers are distinct across addresses and chains. A later full sweep
-- writes its weeks again, with the addresses it knows by then.
CREATE TABLE IF NOT EXISTS onchain_weeks (
    week           TEXT    NOT NULL,
    scope          TEXT    NOT NULL,
    payments       INTEGER NOT NULL,
    amount_usd     REAL    NOT NULL,
    payers         INTEGER NOT NULL,
    paid_addresses INTEGER NOT NULL,
    addresses      INTEGER NOT NULL,
    measured_at    INTEGER NOT NULL,
    PRIMARY KEY (week, scope)
);

-- Who would buy what each paid seller wallet sells (directory/buyers.py), as a
-- model read it from the listings behind it. text_hash is of what it was shown.
CREATE TABLE IF NOT EXISTS seller_buyers (
    chain       TEXT    NOT NULL,
    address     TEXT    NOT NULL,
    label       TEXT    NOT NULL,
    text_hash   TEXT    NOT NULL,
    model       TEXT    NOT NULL,
    labelled_at INTEGER NOT NULL,
    PRIMARY KEY (chain, address)
);

CREATE TABLE IF NOT EXISTS health_history (
  id          INTEGER PRIMARY KEY,
  service_id  INTEGER NOT NULL,
  checked_at  INTEGER NOT NULL,
  status      TEXT NOT NULL,
  latency_ms  INTEGER,
  http_status INTEGER,
  x402        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_health_history_svc ON health_history(service_id, checked_at);

CREATE TABLE IF NOT EXISTS a2a_agents (
  id                  INTEGER PRIMARY KEY,
  slug                TEXT UNIQUE NOT NULL,
  name                TEXT NOT NULL,
  description         TEXT,
  provider_name       TEXT,
  provider_url        TEXT,
  card_url            TEXT,
  endpoint_url        TEXT,
  homepage_url        TEXT,
  documentation_url   TEXT,
  protocol_version    TEXT,
  preferred_transport TEXT,
  skills              TEXT,
  skill_names         TEXT,
  capabilities        TEXT,
  default_input_modes  TEXT,
  default_output_modes TEXT,
  auth_schemes        TEXT,
  x402_supported      INTEGER DEFAULT 0,
  price_hint_usd      REAL,
  payto               TEXT,
  source              TEXT NOT NULL,
  source_id           TEXT,
  health              TEXT DEFAULT 'unknown',
  health_checked      INTEGER,
  latency_ms          INTEGER,
  last_seen           INTEGER,
  last_success_at     INTEGER,
  confidence          REAL,
  created_at          INTEGER NOT NULL,
  updated_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_a2a_source ON a2a_agents(source);
CREATE INDEX IF NOT EXISTS idx_a2a_health ON a2a_agents(health);
CREATE INDEX IF NOT EXISTS idx_a2a_endpoint ON a2a_agents(endpoint_url);
CREATE INDEX IF NOT EXISTS idx_a2a_card ON a2a_agents(card_url);

CREATE VIRTUAL TABLE IF NOT EXISTS a2a_fts USING fts5(
  name, description, skill_names, provider_name,
  content='a2a_agents', content_rowid='id', tokenize='porter unicode61'
);
CREATE TRIGGER IF NOT EXISTS a2a_ai AFTER INSERT ON a2a_agents BEGIN
  INSERT INTO a2a_fts(rowid, name, description, skill_names, provider_name)
    VALUES (new.id, new.name, new.description, new.skill_names, new.provider_name);
END;
CREATE TRIGGER IF NOT EXISTS a2a_ad AFTER DELETE ON a2a_agents BEGIN
  INSERT INTO a2a_fts(a2a_fts, rowid, name, description, skill_names, provider_name)
    VALUES('delete', old.id, old.name, old.description, old.skill_names, old.provider_name);
END;
CREATE TRIGGER IF NOT EXISTS a2a_au AFTER UPDATE OF name, description, skill_names, provider_name ON a2a_agents
WHEN old.name IS NOT new.name OR old.description IS NOT new.description
  OR old.skill_names IS NOT new.skill_names OR old.provider_name IS NOT new.provider_name BEGIN
  INSERT INTO a2a_fts(a2a_fts, rowid, name, description, skill_names, provider_name)
    VALUES('delete', old.id, old.name, old.description, old.skill_names, old.provider_name);
  INSERT INTO a2a_fts(rowid, name, description, skill_names, provider_name)
    VALUES (new.id, new.name, new.description, new.skill_names, new.provider_name);
END;

CREATE TABLE IF NOT EXISTS mcp_servers (
  id                INTEGER PRIMARY KEY,
  slug              TEXT UNIQUE NOT NULL,
  name              TEXT NOT NULL,
  description       TEXT,
  homepage_url      TEXT,
  endpoint_url      TEXT,
  transport         TEXT,
  auth_method       TEXT,
  cost_hint         TEXT,
    pricing           TEXT,
  source_code_url   TEXT,
  package_registry  TEXT,
  package_name      TEXT,
  package_download_count INTEGER,
  github_stars      INTEGER,
  tags              TEXT,
  tools_json        TEXT,
  tools_text        TEXT,
  x402_supported    INTEGER DEFAULT 0,
  source            TEXT NOT NULL,
  source_id         TEXT,
  source_url        TEXT,
  quality           TEXT,
  health            TEXT DEFAULT 'unknown',
  health_checked    INTEGER,
  latency_ms        INTEGER,
  http_status       INTEGER,
  last_seen         INTEGER,
  last_success_at   INTEGER,
  confidence        REAL,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mcp_source ON mcp_servers(source);
CREATE INDEX IF NOT EXISTS idx_mcp_health ON mcp_servers(health);
CREATE INDEX IF NOT EXISTS idx_mcp_endpoint ON mcp_servers(endpoint_url);

CREATE VIRTUAL TABLE IF NOT EXISTS mcp_fts USING fts5(
  name, description, tags, tools_text,
  content='mcp_servers', content_rowid='id', tokenize='porter unicode61'
);
CREATE TRIGGER IF NOT EXISTS mcp_ai AFTER INSERT ON mcp_servers BEGIN
  INSERT INTO mcp_fts(rowid, name, description, tags, tools_text)
    VALUES (new.id, new.name, new.description, new.tags, new.tools_text);
END;
CREATE TRIGGER IF NOT EXISTS mcp_ad AFTER DELETE ON mcp_servers BEGIN
  INSERT INTO mcp_fts(mcp_fts, rowid, name, description, tags, tools_text)
    VALUES('delete', old.id, old.name, old.description, old.tags, old.tools_text);
END;
CREATE TRIGGER IF NOT EXISTS mcp_au AFTER UPDATE OF name, description, tags, tools_text ON mcp_servers
WHEN old.name IS NOT new.name OR old.description IS NOT new.description
  OR old.tags IS NOT new.tags OR old.tools_text IS NOT new.tools_text BEGIN
  INSERT INTO mcp_fts(mcp_fts, rowid, name, description, tags, tools_text)
    VALUES('delete', old.id, old.name, old.description, old.tags, old.tools_text);
  INSERT INTO mcp_fts(rowid, name, description, tags, tools_text)
    VALUES (new.id, new.name, new.description, new.tags, new.tools_text);
END;

-- Every directory that vouched for a listing. The row's own `source` column is
-- only the first/owning one; a server indexed by several upstreams keeps one
-- row per upstream here so the public card can list them all.
-- x402 rows folded into one listing per seller (same origin + payTo).
-- Not provenance: keeps an absorbed slug resolvable (301) and an absorbed
-- endpoint attached to its survivor when a mirror or crawler sees it again.
CREATE TABLE IF NOT EXISTS service_folds (
  absorbed_slug  TEXT PRIMARY KEY,
  absorbed_url   TEXT,
  survivor_id    INTEGER NOT NULL,
  folded_at      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_service_folds_url ON service_folds(absorbed_url);
CREATE INDEX IF NOT EXISTS idx_service_folds_survivor ON service_folds(survivor_id);

-- A2A and MCP copies of one address folded into one listing (directory/listing_folds.py).
-- One row per identity the copy was listed under: its slug answers 301 and its
-- source keeps vouching for the survivor instead of re-creating the copy.
CREATE TABLE IF NOT EXISTS listing_folds (
  kind           TEXT NOT NULL,
  absorbed_slug  TEXT NOT NULL,
  absorbed_url   TEXT,
  source         TEXT,
  source_id      TEXT,
  survivor_id    INTEGER NOT NULL,
  folded_at      INTEGER NOT NULL,
  UNIQUE (kind, absorbed_slug, source, source_id)
);
CREATE INDEX IF NOT EXISTS idx_listing_folds_identity ON listing_folds(kind, source, source_id);
-- Every address an official MCP Registry entry declares (its `remotes`). The crawler lists the first
-- usable one; the others are the same server at another address, and other sources report them.
CREATE TABLE IF NOT EXISTS mcp_registry_remotes (
  source_id  TEXT NOT NULL,
  endpoint   TEXT NOT NULL,
  seen_at    INTEGER NOT NULL,
  PRIMARY KEY (source_id, endpoint)
);
CREATE INDEX IF NOT EXISTS idx_listing_folds_url ON listing_folds(kind, absorbed_url);
CREATE INDEX IF NOT EXISTS idx_listing_folds_survivor ON listing_folds(kind, survivor_id);

CREATE TABLE IF NOT EXISTS listing_sources (
  kind        TEXT NOT NULL,          -- 'x402' | 'mcp' | 'a2a'
  listing_id  INTEGER NOT NULL,
  source      TEXT NOT NULL,
  source_id   TEXT,
  source_url  TEXT,
  first_seen  INTEGER NOT NULL,
  last_seen   INTEGER NOT NULL,
  PRIMARY KEY (kind, listing_id, source)
);
CREATE INDEX IF NOT EXISTS idx_listing_sources_listing
  ON listing_sources(kind, listing_id);
CREATE INDEX IF NOT EXISTS idx_listing_sources_source
  ON listing_sources(source);
CREATE INDEX IF NOT EXISTS idx_listing_sources_identity
    ON listing_sources(kind, source, source_id);

-- One public statistics snapshot per UTC day (directory/stats.py). The /stats
-- page only reads these, so a page view never scans the catalogue.
CREATE TABLE IF NOT EXISTS stats_snapshots (
  day           TEXT PRIMARY KEY,     -- YYYY-MM-DD (UTC)
  generated_at  INTEGER NOT NULL,
  json          TEXT NOT NULL
);
-- KPI values for days before the first snapshot, rebuilt from raw probe
-- history (`jobs stats-backfill`). Only metrics that can be rebuilt are
-- present (reachable per protocol); KPI trends read them, monthly reports
-- and snapshot JSON do not.
CREATE TABLE IF NOT EXISTS stats_kpi_backfill (
  day           TEXT PRIMARY KEY,     -- YYYY-MM-DD (UTC)
  kpis          TEXT NOT NULL,        -- {"x402": {"reachable": n}, ...}
  method        TEXT NOT NULL,
  generated_at  INTEGER NOT NULL
);

-- External adoption signals (directory/popularity.py), keyed by the external
-- identity and joined to listings on read. Display only.
CREATE TABLE IF NOT EXISTS ext_github_repos (
  repo        TEXT PRIMARY KEY,
  full_name   TEXT,
  stars       INTEGER,
  forks       INTEGER,
  pushed_at   TEXT,
  archived    INTEGER,
  status      TEXT NOT NULL,
  fetched_at  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ext_npm_packages (
  package       TEXT PRIMARY KEY,
  downloads_30d INTEGER,
  status        TEXT NOT NULL,
  fetched_at    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ext_tranco (
  domain    TEXT PRIMARY KEY,
  rank      INTEGER NOT NULL,
  listings  INTEGER NOT NULL,
  list_id   TEXT NOT NULL,
  list_date TEXT NOT NULL
);

-- Active tombstones are a final ingestion guard and a public 410 archive.
-- The snapshot supports deliberate restoration; events are append-only audit.
CREATE TABLE IF NOT EXISTS retired_listings (
  id             INTEGER PRIMARY KEY,
  kind           TEXT NOT NULL CHECK(kind IN ('x402','mcp','a2a')),
  slug           TEXT NOT NULL,
  name           TEXT,
  original_url   TEXT,
  normalized_url TEXT,
  reason         TEXT NOT NULL,
  reason_code    TEXT NOT NULL DEFAULT 'other',
  requested_by   TEXT,
  request_email  TEXT,
  submission_id  INTEGER,
  snapshot       TEXT NOT NULL,
  status         TEXT NOT NULL DEFAULT 'active'
                 CHECK(status IN ('active','restored')),
  retired_at     INTEGER NOT NULL,
  retired_by     TEXT NOT NULL,
  restored_at    INTEGER,
  restored_by    TEXT,
  UNIQUE(kind, slug)
);
CREATE INDEX IF NOT EXISTS idx_retired_status_slug
  ON retired_listings(status, kind, slug);
CREATE INDEX IF NOT EXISTS idx_retired_status_url
  ON retired_listings(status, kind, normalized_url);

CREATE TABLE IF NOT EXISTS retired_listing_urls (
  retirement_id  INTEGER NOT NULL REFERENCES retired_listings(id),
  normalized_url TEXT NOT NULL,
  original_url   TEXT NOT NULL,
  PRIMARY KEY(retirement_id, normalized_url)
);
CREATE INDEX IF NOT EXISTS idx_retired_urls_lookup
  ON retired_listing_urls(normalized_url, retirement_id);

CREATE TABLE IF NOT EXISTS listing_retirement_events (
  id            INTEGER PRIMARY KEY,
  retirement_id INTEGER NOT NULL REFERENCES retired_listings(id),
  action        TEXT NOT NULL CHECK(action IN ('retire','restore')),
  actor         TEXT NOT NULL,
  note          TEXT,
  created_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_retirement_events
  ON listing_retirement_events(retirement_id, created_at);

-- Identity and authorisation are deliberately separate: a GitHub login proves
-- who you are, only a token published on the listed host proves you control
-- the endpoint. Edit rights come from domain_ownership, never from users.
CREATE TABLE IF NOT EXISTS users (
  id             INTEGER PRIMARY KEY,
  provider       TEXT NOT NULL,          -- 'github'
  provider_uid   TEXT NOT NULL,          -- stable numeric id; logins can be renamed
  login          TEXT,
  avatar_url     TEXT,
  email          TEXT,                   -- provider-verified address, contact only
  email_verified INTEGER NOT NULL DEFAULT 0,
  status         TEXT NOT NULL DEFAULT 'active',   -- 'active' | 'blocked'
  created_at     INTEGER NOT NULL,
  last_login_at  INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_users_provider
  ON users(provider, provider_uid);

CREATE TABLE IF NOT EXISTS domain_ownership (
  id           INTEGER PRIMARY KEY,
  user_id      INTEGER NOT NULL REFERENCES users(id),
  host         TEXT NOT NULL,
  scope_path   TEXT,                     -- NULL = whole host
  method       TEXT NOT NULL,            -- 'inline' | 'wellknown_file' | 'dns_txt'
  token_hash   TEXT NOT NULL,            -- sha256 of the issued token
  status       TEXT NOT NULL,            -- 'pending' | 'verified' | 'revoked'
  created_at   INTEGER NOT NULL,
  verified_at  INTEGER,
  last_checked INTEGER,
    fail_count   INTEGER NOT NULL DEFAULT 0,
    verification_revision INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_domain_scope
  ON domain_ownership(host, IFNULL(scope_path, ''))
  WHERE status = 'verified';
CREATE INDEX IF NOT EXISTS idx_domain_user ON domain_ownership(user_id, status);
CREATE INDEX IF NOT EXISTS idx_domain_host ON domain_ownership(host, status);

-- Public audit trail. Owner edits and our own corrections both land here.
CREATE TABLE IF NOT EXISTS listing_edits (
  id           INTEGER PRIMARY KEY,
  kind         TEXT NOT NULL,            -- 'x402' | 'mcp' | 'a2a'
  listing_id   INTEGER NOT NULL,
  user_id      INTEGER,                  -- NULL = staff edit
  ownership_id INTEGER,
  field        TEXT NOT NULL,
  old_value    TEXT,
  new_value    TEXT,
  applied_at   INTEGER NOT NULL,
  via          TEXT                      -- 'web' | 'api'
);
CREATE INDEX IF NOT EXISTS idx_listing_edits_listing
  ON listing_edits(kind, listing_id, applied_at);

-- A second way to present an identity, not a second set of powers: a key
-- reaches exactly what its account reaches, and that is still decided by
-- domain_ownership. Only the hash is kept; the plaintext is shown once.
CREATE TABLE IF NOT EXISTS api_keys (
  id           INTEGER PRIMARY KEY,
  user_id      INTEGER NOT NULL REFERENCES users(id),
  name         TEXT,
  key_hash     TEXT NOT NULL,
  key_prefix   TEXT NOT NULL,            -- shown in the UI to tell keys apart
  created_at   INTEGER NOT NULL,
  last_used_at INTEGER,
  revoked_at   INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_api_keys_hash ON api_keys(key_hash);
CREATE INDEX IF NOT EXISTS idx_api_keys_user ON api_keys(user_id, revoked_at);

-- Hosts whose paths belong to different operators (shared gateways). Whole-host
-- verification must be refused there: the author cannot change the response and
-- the platform that can is not the author.
CREATE TABLE IF NOT EXISTS shared_hosts (
  host          TEXT PRIMARY KEY,
  path_count    INTEGER NOT NULL,
  listing_count INTEGER NOT NULL,
  -- 'shared'  = paths belong to unrelated authors, refuse whole-host claims
  -- 'single_operator' = one operator owns every path, whole-host claims are fine
  -- 'unreviewed' = auto-detected, not judged yet; treated as 'shared'
  verdict       TEXT NOT NULL DEFAULT 'unreviewed',
  updated_at    INTEGER NOT NULL
);
"""


def _ensure_dir(path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)


def connect(db_path: str = DEFAULT_DB_PATH, read_only: bool = False,
            set_wal: bool = True, *, timeout: float = 30.0) -> sqlite3.Connection:
    _ensure_dir(db_path)
    # sqlite timeout handles ordinary writer contention; busy_timeout is kept for
    # older sqlite builds and PRAGMA visibility. 30s is intentionally longer
    # than one service batch commit, but short enough for systemd to fail loudly.
    uri = f"file:{db_path}?mode=ro" if read_only else db_path
    conn = sqlite3.connect(
        uri,
        uri=read_only,
        check_same_thread=False,
        timeout=timeout,
        isolation_level=None if read_only else "DEFERRED",
    )
    conn.row_factory = sqlite3.Row
    if not read_only and set_wal:
        conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute(f"PRAGMA busy_timeout={max(0, int(timeout * 1000))}")
    return conn


def is_locked_error(exc: BaseException) -> bool:
    return isinstance(exc, sqlite3.OperationalError) and "locked" in str(exc).lower()


def with_retry(fn: Callable[[], Any], *, attempts: int = 6, base_delay: float = 0.2) -> Any:
    """Retry short write transactions when sqlite briefly has a lock.

    Callers should keep fn small and idempotent enough for a full retry.
    """
    last = None
    for i in range(attempts):
        try:
            return fn()
        except sqlite3.OperationalError as e:
            if not is_locked_error(e) or i == attempts - 1:
                raise
            last = e
            time.sleep(base_delay * (2 ** i) + random.uniform(0, base_delay))
    if last:
        raise last


def write_batches(items: list, maximum: int = 100, target: float = 1.0,
                  initial: int = 4) -> Iterator[list]:
    """Consecutive slices of items, sized so writing one takes about `target` s.

    A waiting request gets the lock when the current background transaction
    ends (see writer), so short transactions mean short waits. Starts small and
    doubles while fast, because per-row cost is unknown up front: a first batch
    of 100 MCP Registry rows (~0.3 s each) held the lock 27.7 s.
    """
    size, start = max(1, min(initial, maximum)), 0
    while start < len(items):
        batch = items[start:start + size]
        began = time.monotonic()
        yield batch
        took = time.monotonic() - began
        start += len(batch)
        if took > target and size > 1:
            size = max(1, min(size // 2, int(size * target / took)))
        elif took < target / 4 and size < maximum:
            size = min(maximum, size * 2)


def delete_older(table: str, column: str, cutoff: int, chunk: int = 2000) -> int:
    """Delete rows whose `column` < cutoff: rowids found on a read connection,
    then deleted a chunk per transaction, so the scan never holds the write lock."""
    total = 0
    while True:
        with closing(connect(read_only=True)) as conn:
            ids = [(r[0],) for r in conn.execute(
                f"SELECT rowid FROM {table} WHERE {column} < ? LIMIT ?", (cutoff, chunk))]
        if not ids:
            return total

        def op(ids=ids):
            with writer() as conn:
                conn.executemany(f"DELETE FROM {table} WHERE rowid=?", ids)
        with_retry(op)
        total += len(ids)
        if len(ids) < chunk:
            return total


def ensure_ownership_verification_revision(conn: sqlite3.Connection) -> None:
    columns = {column[1] for column in conn.execute('PRAGMA table_info(domain_ownership)')}
    if 'verification_revision' not in columns:
        conn.execute('ALTER TABLE domain_ownership ADD COLUMN '
                     'verification_revision INTEGER NOT NULL DEFAULT 0')
    conn.execute('CREATE TRIGGER IF NOT EXISTS domain_ownership_verification_revision '
                 'AFTER UPDATE OF id,user_id,host,scope_path,method,token_hash,token,status,'
                 'created_at,verified_at,last_checked,fail_count ON domain_ownership '
                 'BEGIN UPDATE domain_ownership SET verification_revision=OLD.verification_revision+1 '
                 'WHERE id=NEW.id; END')


def init_db(db_path: str = DEFAULT_DB_PATH) -> None:
    with closing(connect(db_path)) as c:
        c.executescript(SCHEMA)
        # Privacy fingerprints were merged into the takedown list on 2026-12-01.
        c.execute("DROP TABLE IF EXISTS privacy_suppressions")
        # Supplemental bindings must not outlive a deleted/retired listing.
        for kind, table in (('mcp', 'mcp_servers'), ('a2a', 'a2a_agents')):
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_wellknown_binding_delete "
                      f"AFTER DELETE ON {table} BEGIN "
                      f"DELETE FROM wellknown_endpoint_sources WHERE kind='{kind}' "
                      "AND listing_id=old.id; END")
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_endpoint_lifecycle_delete "
                      f"AFTER DELETE ON {table} BEGIN "
                      f"DELETE FROM listing_endpoint_observations WHERE kind='{kind}' AND listing_id=old.id; "
                      f"DELETE FROM listing_endpoint_transitions WHERE kind='{kind}' AND listing_id=old.id; "
                      f"DELETE FROM source_endpoint_warnings WHERE kind='{kind}' AND listing_id=old.id; END")
            # Folds go with their survivor: a reused id must not inherit old copies.
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_listing_folds_delete "
                      f"AFTER DELETE ON {table} BEGIN "
                      f"DELETE FROM listing_folds WHERE kind='{kind}' AND survivor_id=old.id; END")
        # Every MCP delete path (registry removals, code-only prune, gone
        # packages) must take the listing's source pointers with it.
        c.execute("CREATE TRIGGER IF NOT EXISTS mcp_servers_listing_sources_delete "
                  "AFTER DELETE ON mcp_servers BEGIN DELETE FROM listing_sources "
                  "WHERE kind='mcp' AND listing_id=old.id; END")
        for kind, table in (('x402', 'services'), ('mcp', 'mcp_servers'), ('a2a', 'a2a_agents')):
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_internal_notice_delete "
                      f"AFTER DELETE ON {table} BEGIN DELETE FROM internal_notices "
                      f"WHERE listing_kind='{kind}' AND listing_id=old.id; END")
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_listing_review_delete "
                      f"AFTER DELETE ON {table} BEGIN DELETE FROM listing_reviews "
                      f"WHERE kind='{kind}' AND listing_id=old.id; END")
            c.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_agent_review_delete "
                      f"AFTER DELETE ON {table} BEGIN DELETE FROM agent_reviews "
                      f"WHERE kind='{kind}' AND listing_id=old.id; END")
        c.execute('CREATE TRIGGER IF NOT EXISTS submission_internal_notice_delete '
                  'AFTER DELETE ON submissions BEGIN DELETE FROM internal_notices '
                  'WHERE submission_id=old.id; END')
        c.execute("CREATE TRIGGER IF NOT EXISTS wellknown_binding_warning_delete "
                  "AFTER DELETE ON wellknown_endpoint_sources BEGIN "
                  "DELETE FROM source_endpoint_warnings WHERE kind=old.kind AND listing_id=old.listing_id "
                  "AND identity_hash=old.identity_hash AND old_endpoint_hash=old.endpoint_hash; END")
        c.execute('CREATE INDEX IF NOT EXISTS idx_wellknown_binding_listing '
                  'ON wellknown_endpoint_sources(kind,listing_id)')
        for table in ("services", "mcp_servers", "a2a_agents"):
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_%s_name_exact "
                "ON %s(lower(trim(name)))" % (table, table)
            )
        # idempotent migrations for older DBs that pre-date these columns
        c.execute(
            """CREATE TABLE IF NOT EXISTS a2a_health_history (
                 id INTEGER PRIMARY KEY,
                 agent_id INTEGER NOT NULL,
                 checked_at INTEGER NOT NULL,
                 status TEXT NOT NULL,
                 rpc_state TEXT,
                 latency_ms INTEGER
               )"""
        )
        c.execute("CREATE INDEX IF NOT EXISTS idx_a2a_hist_agent "
                  "ON a2a_health_history(agent_id, checked_at)")
        c.execute(
            """CREATE TABLE IF NOT EXISTS mcp_health_history (
                 id INTEGER PRIMARY KEY,
                 server_id INTEGER NOT NULL,
                 checked_at INTEGER NOT NULL,
                 status TEXT NOT NULL,
                 latency_ms INTEGER
               )"""
        )
        c.execute(
            "CREATE INDEX IF NOT EXISTS idx_mcp_hist_server "
            "ON mcp_health_history(server_id, checked_at)"
        )
        for ddl in (
            "ALTER TABLE ingestion_issues ADD COLUMN endpoint_hash TEXT",
            "ALTER TABLE wellknown_endpoint_sources ADD COLUMN state TEXT NOT NULL DEFAULT 'active'",
            "ALTER TABLE wellknown_endpoint_sources ADD COLUMN stale_target_hash TEXT",
            "ALTER TABLE wellknown_endpoint_sources ADD COLUMN stale_at INTEGER",
            "ALTER TABLE wellknown_endpoint_sources ADD COLUMN state_changed_at INTEGER",
            "ALTER TABLE wellknown_endpoint_sources ADD COLUMN stale_transition_id INTEGER",
            "ALTER TABLE services ADD COLUMN confidence REAL",
            "ALTER TABLE listing_edits ADD COLUMN via TEXT",
            "ALTER TABLE services ADD COLUMN tx_30d INTEGER",
            "ALTER TABLE services ADD COLUMN resource_count INTEGER",
            "ALTER TABLE services ADD COLUMN resource_samples TEXT",
            "ALTER TABLE services ADD COLUMN resources_text TEXT",
            "ALTER TABLE services ADD COLUMN payment TEXT",
            "ALTER TABLE services ADD COLUMN call_info TEXT",
            "ALTER TABLE services ADD COLUMN quality TEXT",
            "ALTER TABLE services ADD COLUMN owner_declaration TEXT",
            "ALTER TABLE services ADD COLUMN latency_ms INTEGER",
            "ALTER TABLE services ADD COLUMN http_status INTEGER",
            "ALTER TABLE services ADD COLUMN x402_ok INTEGER",
            "ALTER TABLE services ADD COLUMN payto_tx_30d INTEGER",
            "ALTER TABLE services ADD COLUMN payto_payers_30d INTEGER",
            "ALTER TABLE services ADD COLUMN payto_checked INTEGER",
            "ALTER TABLE services ADD COLUMN quality_score REAL",
            "ALTER TABLE services ADD COLUMN conformance TEXT",
            "ALTER TABLE services ADD COLUMN descriptor_checked_at INTEGER",
            # When reverify last read the seller's own 402 quotes (see
            # LIVE_QUOTE_FIELDS): older directory copies must not replace them.
            "ALTER TABLE services ADD COLUMN live_quote_at INTEGER",
            # What the daily check's own request to the listing address got, where the health probe
            # leaves that open (jobs.cmd_address_check). A time with no status: no HTTP answer.
            "ALTER TABLE services ADD COLUMN address_status INTEGER",
            "ALTER TABLE services ADD COLUMN address_checked INTEGER",
            # Fields our probe last set from the service itself (see _keep_official).
            "ALTER TABLE services ADD COLUMN official_fields TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN official_fields TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN official_fields TEXT",
            # Payment patterns per payTo address (bulk on-chain sweep, 2026-11-29):
            # per-UTC-day payments, the busiest block window, amounts and the
            # earliest payment seen; pattern_since = first run that stored them.
            "ALTER TABLE payto_activity ADD COLUMN daily_json TEXT",
            "ALTER TABLE payto_activity ADD COLUMN max_window_tx INTEGER",
            "ALTER TABLE payto_activity ADD COLUMN amount_sum_usd REAL",
            "ALTER TABLE payto_activity ADD COLUMN distinct_amounts INTEGER",
            "ALTER TABLE payto_activity ADD COLUMN top_amount_share REAL",
            "ALTER TABLE payto_activity ADD COLUMN first_paid_at INTEGER",
            "ALTER TABLE payto_activity ADD COLUMN pattern_since INTEGER",
            # For counting a week on its own (2026-12-28): USDC per UTC day, distinct payers per ISO week.
            "ALTER TABLE payto_activity ADD COLUMN daily_usd_json TEXT",
            "ALTER TABLE payto_activity ADD COLUMN weekly_payers_json TEXT",
            # What the MCP server says about itself in initialize (serverInfo).
            "ALTER TABLE mcp_servers ADD COLUMN server_info TEXT",
            # Seller-declared call interfaces (x402 bazaar extension), keyed by
            # exact URL; written by the CDP crawl and our own 402 probes only.
            "ALTER TABLE services ADD COLUMN declared TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN quality_score REAL",
            "ALTER TABLE a2a_agents ADD COLUMN readiness_score REAL",
            "ALTER TABLE a2a_agents ADD COLUMN readiness_grade TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN readiness_json TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN readiness_checked INTEGER",
            # Probe status code in the history, so uptime can leave out the
            # probes a host refused (429, or a 403 we were not let through).
            "ALTER TABLE a2a_health_history ADD COLUMN http_status INTEGER",
            "ALTER TABLE mcp_health_history ADD COLUMN http_status INTEGER",
            # MCP / x402 readiness: score + grade only; the breakdown is
            # recomputed from the row and its probe history on the detail page.
            "ALTER TABLE mcp_servers ADD COLUMN readiness_score REAL",
            "ALTER TABLE mcp_servers ADD COLUMN readiness_grade TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN readiness_checked INTEGER",
            "ALTER TABLE services ADD COLUMN readiness_score REAL",
            "ALTER TABLE services ADD COLUMN readiness_grade TEXT",
            "ALTER TABLE services ADD COLUMN readiness_checked INTEGER",
            "ALTER TABLE services ADD COLUMN payto_shared INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN conformance TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN tool_count INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN latency_p95_ms INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN quality_score INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN package_download_count INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN tools_json TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN tools_text TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN safety_verdict TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN safety_score INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN safety_reasons TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN protocol_version TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN kind TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN quality TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN pricing TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN conformance TEXT",
            "ALTER TABLE services ADD COLUMN down_since INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN down_since INTEGER",
            "ALTER TABLE a2a_agents ADD COLUMN down_since INTEGER",
            "ALTER TABLE shared_hosts ADD COLUMN verdict TEXT "
            "NOT NULL DEFAULT 'unreviewed'",
            "ALTER TABLE domain_ownership ADD COLUMN token TEXT",
            "ALTER TABLE services ADD COLUMN owner_verified INTEGER",
            "ALTER TABLE mcp_servers ADD COLUMN owner_verified INTEGER",
            "ALTER TABLE a2a_agents ADD COLUMN owner_verified INTEGER",
            "ALTER TABLE services ADD COLUMN owner_edited TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN owner_edited TEXT",
            # Code-only MCP: repository facts from the code crawlers.
            "ALTER TABLE mcp_servers ADD COLUMN license TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN repo_pushed_at TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN owner_edited TEXT",
            # Anonymous MCP authorization discovery of 401 servers (weekly).
            "ALTER TABLE mcp_servers ADD COLUMN auth_discovery_json TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN auth_discovery_checked INTEGER",
            # Tools the operator declares in its server card, read with it (mcp_server_card).
            "ALTER TABLE mcp_servers ADD COLUMN server_card_json TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN card_tools INTEGER",
            # What the endpoint's own 402 challenge states (daily health probe).
            "ALTER TABLE services ADD COLUMN x402_version INTEGER",
            "ALTER TABLE services ADD COLUMN challenge_description TEXT",
            "ALTER TABLE services ADD COLUMN challenge_name TEXT",
            # Links the owner adds (official site, docs, related listings); crawls never write them.
            "ALTER TABLE services ADD COLUMN links TEXT",
            "ALTER TABLE mcp_servers ADD COLUMN links TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN links TEXT",
            # Unsigned-message check for cards that declare a scheme but require
            # none (a2a_access.py): 'open' | 'key' | 'unknown' | NULL (not checked).
            "ALTER TABLE a2a_agents ADD COLUMN anon_access TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN anon_access_checked INTEGER",
            "ALTER TABLE a2a_agents ADD COLUMN anon_access_detail TEXT",
            # What the agent asks for a message (a2a_payment.py): when it was last asked, how it answered,
            # and the x402 terms it named.
            "ALTER TABLE a2a_agents ADD COLUMN x402_asked INTEGER",
            "ALTER TABLE a2a_agents ADD COLUMN x402_answer TEXT",
            "ALTER TABLE a2a_agents ADD COLUMN x402_quote TEXT",
        ):
            try:
                c.execute(ddl)
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e).lower():
                    raise
        ensure_ownership_verification_revision(c)
        backfill_key_user_logins(c)
        _migrate_mcp_fts_tools(c)
        _migrate_services_fts_resources(c)
        _migrate_fts_update_triggers(c)
        _ensure_lookup_indexes(c)
        _migrate_fold_sources(c)
        ensure_change_history(c)
        _migrate_retirement_reason_codes(c)
        from . import collisions

        collisions.ensure_schema(c)
        from . import owner_lifecycle

        owner_lifecycle.ensure_schema(c)
        from . import paid_verify

        paid_verify.ensure_schema(c)
        c.commit()
        from . import claim_invites

        claim_invites.init_schema(c)
        c.commit()
        # Housekeeping, not schema: every job calls init_db at start, and the
        # 00:30 crawl holds the write lock for hours, so quarantine (01:15) and
        # botsrated died here with "database is locked". Skip on contention;
        # the next caller (web workers, review every 30 min) expires them.
        try:
            paid_verify.expire_stale(c)
            c.commit()
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc) and "busy" not in str(exc):
                raise
            c.rollback()


# ---------------------------------------------------------------------------
# Change history: every change to a listing's descriptive fields, with when
# and where the new value came from. Recorded by triggers, so no writer can
# skip it; the source is whatever the writing transaction last declared with
# set_change_source() ("official:...", "source:<source>", "owner:<via>", "admin:...").
# writer() resets it to "unattributed" before every commit, so a writer that
# declares nothing (or a manual sqlite3 session) is recorded as such rather
# than inheriting the previous writer's source. Measured fields (health,
# latency, scores, on-chain counts) are not history.
# ---------------------------------------------------------------------------

CHANGE_HISTORY_FIELDS = {
    ("x402", "services"): (
        "name", "name_zh", "url", "description", "description_zh", "category",
        "chains", "price_min", "price_max", "currency", "facilitator", "mcp_url",
        "openapi_url", "well_known_url", "tags", "region", "resource_count",
        "payment", "x402_version", "links"),
    ("mcp", "mcp_servers"): (
        "name", "description", "homepage_url", "endpoint_url", "transport",
        "auth_method", "cost_hint", "source_code_url", "package_registry",
        "package_name", "tags", "protocol_version", "tool_count", "pricing",
        "license", "links"),
    ("a2a", "a2a_agents"): (
        "name", "description", "provider_name", "provider_url", "card_url",
        "endpoint_url", "homepage_url", "documentation_url", "protocol_version",
        "preferred_transport", "skill_names", "capabilities", "default_input_modes",
        "default_output_modes", "auth_schemes", "price_hint_usd", "payto", "links"),
}
_CHANGE_TRIGGER_VERSION = 2
UNATTRIBUTED = "unattributed"


def ensure_change_history(c: sqlite3.Connection) -> None:
    c.execute("CREATE TABLE IF NOT EXISTS listing_changes ("
              "id INTEGER PRIMARY KEY, kind TEXT NOT NULL, listing_id INTEGER NOT NULL, "
              "field TEXT NOT NULL, old_value, new_value, source TEXT NOT NULL, "
              "changed_at INTEGER NOT NULL)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_listing_changes_listing "
              "ON listing_changes(kind, listing_id, changed_at)")
    c.execute("CREATE TABLE IF NOT EXISTS change_context ("
              "id INTEGER PRIMARY KEY CHECK (id = 1), source TEXT NOT NULL)")
    c.execute("INSERT OR IGNORE INTO change_context VALUES (1, ?)", (UNATTRIBUTED,))
    have = {r[0] for r in c.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' "
        "AND (name LIKE '%_changes_v%' OR name LIKE '%_created_v%')")}
    v = _CHANGE_TRIGGER_VERSION
    for (kind, table), fields in CHANGE_HISTORY_FIELDS.items():
        cols = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
        fields = [f for f in fields if f in cols]
        upd, ins = f"{table}_changes_v{v}", f"{table}_created_v{v}"
        for old in [t for t in have if t.startswith(f"{table}_") and not t.endswith(f"_v{v}")]:
            c.execute(f"DROP TRIGGER IF EXISTS {old}")
        if upd not in have:
            pairs = " UNION ALL ".join(
                f"SELECT '{f}' AS f, OLD.{f} AS o, NEW.{f} AS n" for f in fields)
            c.execute(
                f"CREATE TRIGGER IF NOT EXISTS {upd} AFTER UPDATE OF {', '.join(fields)} "
                f"ON {table} BEGIN "
                f"INSERT INTO listing_changes(kind, listing_id, field, old_value, new_value, "
                f"source, changed_at) SELECT '{kind}', NEW.id, f, o, n, "
                f"(SELECT source FROM change_context WHERE id = 1), "
                f"CAST(strftime('%s','now') AS INTEGER) FROM ({pairs}) WHERE o IS NOT n; END")
        if ins not in have:
            c.execute(
                f"CREATE TRIGGER IF NOT EXISTS {ins} AFTER INSERT ON {table} BEGIN "
                f"INSERT INTO listing_changes(kind, listing_id, field, old_value, new_value, "
                f"source, changed_at) VALUES ('{kind}', NEW.id, '_created', NULL, NEW.source, "
                f"(SELECT source FROM change_context WHERE id = 1), "
                f"CAST(strftime('%s','now') AS INTEGER)); END")


def set_change_source(conn: sqlite3.Connection, source: str) -> None:
    """Declare where the values this transaction writes came from."""
    try:
        conn.execute("UPDATE change_context SET source=? WHERE id=1", (str(source)[:120],))
    except sqlite3.OperationalError as exc:      # older schema (tests, copies)
        if "no such table" not in str(exc):
            raise


def _reset_change_source(conn: sqlite3.Connection) -> None:
    if conn.in_transaction:
        set_change_source(conn, UNATTRIBUTED)


def listing_changes(conn, kind: str, listing_id: int, limit: int = 20) -> list[dict]:
    rows = conn.execute(
        "SELECT field, old_value, new_value, source, changed_at FROM listing_changes "
        "WHERE kind=? AND listing_id=? ORDER BY changed_at DESC, id DESC LIMIT ?",
        (kind, int(listing_id), int(limit))).fetchall()
    return [{"field": r[0], "old": r[1], "new": r[2], "source": r[3], "at": r[4]}
            for r in rows]


def _migrate_retirement_reason_codes(c: sqlite3.Connection) -> None:
    """Add retired_listings.reason_code and classify existing rows once."""
    cols = {r[1] for r in c.execute("PRAGMA table_info(retired_listings)")}
    if "reason_code" in cols:
        return
    c.execute("ALTER TABLE retired_listings ADD COLUMN reason_code TEXT NOT NULL DEFAULT 'other'")
    rows = c.execute("SELECT id, reason, retired_by FROM retired_listings").fetchall()
    c.executemany("UPDATE retired_listings SET reason_code=? WHERE id=?",
                  [(_legacy_retirement_code(r[1], r[2]), r[0]) for r in rows])


def _migrate_mcp_fts_tools(c: sqlite3.Connection) -> None:
    """Idempotently extend the MCP FTS index to cover per-tool text.

    The original mcp_fts indexed name/description/tags only, so a server's
    individual tool names were not searchable. This rebuilds the external
    content FTS table (and its sync triggers) to add a `tools_text` column,
    then repopulates from mcp_servers. Safe to run on every startup: it is a
    no-op once the column is present.
    """
    row = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='mcp_fts'"
    ).fetchone()
    if row and "tools_text" in (row[0] or ""):
        return  # already migrated
    c.executescript(
        """
        DROP TRIGGER IF EXISTS mcp_ai;
        DROP TRIGGER IF EXISTS mcp_ad;
        DROP TRIGGER IF EXISTS mcp_au;
        DROP TABLE IF EXISTS mcp_fts;
        CREATE VIRTUAL TABLE mcp_fts USING fts5(
          name, description, tags, tools_text,
          content='mcp_servers', content_rowid='id', tokenize='porter unicode61'
        );
        CREATE TRIGGER mcp_ai AFTER INSERT ON mcp_servers BEGIN
          INSERT INTO mcp_fts(rowid, name, description, tags, tools_text)
            VALUES (new.id, new.name, new.description, new.tags, new.tools_text);
        END;
        CREATE TRIGGER mcp_ad AFTER DELETE ON mcp_servers BEGIN
          INSERT INTO mcp_fts(mcp_fts, rowid, name, description, tags, tools_text)
            VALUES('delete', old.id, old.name, old.description, old.tags, old.tools_text);
        END;
        CREATE TRIGGER mcp_au AFTER UPDATE ON mcp_servers BEGIN
          INSERT INTO mcp_fts(mcp_fts, rowid, name, description, tags, tools_text)
            VALUES('delete', old.id, old.name, old.description, old.tags, old.tools_text);
          INSERT INTO mcp_fts(rowid, name, description, tags, tools_text)
            VALUES (new.id, new.name, new.description, new.tags, new.tools_text);
        END;
        INSERT INTO mcp_fts(mcp_fts) VALUES('rebuild');
        """
    )


def _migrate_services_fts_resources(c: sqlite3.Connection) -> None:
    """Idempotently add per-endpoint text to the x402 FTS index.

    An origin is one listing however many paid paths it sells, so the path
    names and descriptions of its endpoints have to be searchable on that
    listing; otherwise folding an origin hides what it can do. Rebuilds the
    external-content index with a `resources_text` column, then repopulates.
    No-op once migrated.
    """
    row = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='services_fts'"
    ).fetchone()
    if row and "resources_text" in (row[0] or ""):
        return
    c.executescript(
        """
        DROP TRIGGER IF EXISTS services_ai;
        DROP TRIGGER IF EXISTS services_ad;
        DROP TRIGGER IF EXISTS services_au;
        DROP TABLE IF EXISTS services_fts;
        CREATE VIRTUAL TABLE services_fts USING fts5(
          name, name_zh, description, description_zh, tags, category, resources_text,
          content='services', content_rowid='id', tokenize='porter unicode61'
        );
        CREATE TRIGGER services_ai AFTER INSERT ON services BEGIN
  INSERT INTO services_fts(rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES (new.id, new.name, new.name_zh, new.description, new.description_zh, new.tags, new.category, new.resources_text);
END;
CREATE TRIGGER services_ad AFTER DELETE ON services BEGIN
  INSERT INTO services_fts(services_fts, rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES('delete', old.id, old.name, old.name_zh, old.description, old.description_zh, old.tags, old.category, old.resources_text);
END;
CREATE TRIGGER services_au AFTER UPDATE ON services BEGIN
  INSERT INTO services_fts(services_fts, rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES('delete', old.id, old.name, old.name_zh, old.description, old.description_zh, old.tags, old.category, old.resources_text);
  INSERT INTO services_fts(rowid, name, name_zh, description, description_zh, tags, category, resources_text)
    VALUES (new.id, new.name, new.name_zh, new.description, new.description_zh, new.tags, new.category, new.resources_text);
END;
        INSERT INTO services_fts(services_fts) VALUES('rebuild');
        """
    )


# Full-text index refresh on UPDATE: only when an indexed column actually
# changes. Crawls re-see every listing daily and probes rewrite health columns;
# an unconditional trigger deleted and re-inserted the same text each time, so
# the index grew with tombstones and every write got slower.
_FTS_UPDATE_TRIGGERS = {
    "mcp_au": ("mcp_servers", "mcp_fts", ("name", "description", "tags", "tools_text")),
    "services_au": ("services", "services_fts", ("name", "name_zh", "description",
                    "description_zh", "tags", "category", "resources_text")),
    "a2a_au": ("a2a_agents", "a2a_fts", ("name", "description", "skill_names", "provider_name")),
}


def _fts_update_trigger_sql(name: str) -> str:
    table, fts, cols = _FTS_UPDATE_TRIGGERS[name]
    col_list = ", ".join(cols)
    when = " OR ".join(f"old.{col} IS NOT new.{col}" for col in cols)
    return (f"CREATE TRIGGER {name} AFTER UPDATE OF {col_list} ON {table} WHEN {when} BEGIN "
            f"INSERT INTO {fts}({fts}, rowid, {col_list}) VALUES('delete', old.id, "
            + ", ".join(f"old.{col}" for col in cols) + "); "
            f"INSERT INTO {fts}(rowid, {col_list}) VALUES (new.id, "
            + ", ".join(f"new.{col}" for col in cols) + "); END")


def _migrate_fts_update_triggers(c: sqlite3.Connection) -> None:
    """Replace unconditional FTS update triggers with change-only ones (idempotent)."""
    for name, (table, fts, _cols) in _FTS_UPDATE_TRIGGERS.items():
        names = {r[0] for r in c.execute(
            "SELECT name FROM sqlite_master WHERE name IN (?, ?)", (table, fts))}
        if names != {table, fts}:
            continue
        row = c.execute("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                        (name,)).fetchone()
        if row and " WHEN " in " ".join((row[0] or "").split()).upper():
            continue
        c.execute(f"DROP TRIGGER IF EXISTS {name}")
        c.execute(_fts_update_trigger_sql(name))
    c.commit()


# Ingestion looks listings up by (source, source_id) and, when an address is not
# stored in canonical form, by host prefix. Single-column source indexes made
# the first walk every row of a source; the LIKE ... COLLATE NOCASE prefix scan
# read the whole table on every miss (2026-12-06 profile: 89% of ingest time).
_LOOKUP_INDEXES = (
    ("idx_mcp_source_identity", "mcp_servers", "source, source_id"),
    ("idx_services_source_identity", "services", "source, source_id"),
    ("idx_a2a_source_identity", "a2a_agents", "source, source_id"),
    ("idx_mcp_endpoint_lower", "mcp_servers", "lower(endpoint_url)"),
    ("idx_services_url_lower", "services", "lower(url)"),
    ("idx_services_mcp_url_lower", "services", "lower(mcp_url)"),
    ("idx_a2a_endpoint_lower", "a2a_agents", "lower(endpoint_url)"),
    ("idx_a2a_card_lower", "a2a_agents", "lower(card_url)"),
)


def _ensure_lookup_indexes(c: sqlite3.Connection) -> None:
    for name, table, columns in _LOOKUP_INDEXES:
        c.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {table}({columns})")
    c.commit()


def _migrate_fold_sources(c: sqlite3.Connection) -> None:
    """Move 2026-11-03 fold pointers out of public provenance (idempotent)."""
    rows = c.execute(
        "SELECT listing_id, source, source_url, first_seen FROM listing_sources "
        "WHERE kind='x402' AND source LIKE 'x402-fold:%'").fetchall()
    for r in rows:
        c.execute("INSERT OR IGNORE INTO service_folds (absorbed_slug, "
                  "absorbed_url, survivor_id, folded_at) VALUES (?,?,?,?)",
                  (r[1][len("x402-fold:"):], _exact_endpoint(r[2] or "") or r[2],
                   int(r[0]), int(r[3] or 0)))
    if rows:
        c.execute("DELETE FROM listing_sources WHERE kind='x402' "
                  "AND source LIKE 'x402-fold:%'")
        c.commit()


def resources_text(entries, limit: int = 120000) -> str | None:
    """Searchable text for an origin's paid endpoints: path words + description.

    `entries` are resource dicts ({"url", "description", ...}), URL strings, or
    lines previously produced by this function. One line per path: a later
    entry that carries a description fills in a bare earlier one, so the cap is
    spent on wording rather than on repeats. Descriptions are trimmed to 200
    characters and the whole text to `limit`, so one huge manifest cannot bloat
    the row.
    """
    order: list[str] = []
    desc: dict[str, str] = {}
    for e in entries or []:
        if isinstance(e, str):
            raw = e.strip()
            if "://" in raw or raw.startswith("/"):
                u, d = raw, ""
            else:
                # a line from a previous call: "<path words> | <description>"
                key, _, d = raw.partition(" | ")
                key, d = key.strip(), " ".join(d.split())[:200]
                if not key:
                    continue
                if key not in desc:
                    order.append(key)
                    desc[key] = d
                elif d and len(d) > len(desc[key]):
                    desc[key] = d
                continue
        elif isinstance(e, dict):
            u = str(e.get("url") or e.get("resource") or e.get("path") or "")
            d = str(e.get("description") or e.get("name") or "")
        else:
            continue
        path = re.sub(r"^[a-z]+://[^/]+", "", u.strip(), flags=re.I)
        words = " ".join(w for w in re.split(r"[^A-Za-z0-9]+", path.split("?", 1)[0]) if w)
        d = " ".join(d.split())[:200]
        if not words:
            continue
        key = words
        if key not in desc:
            order.append(key)
            desc[key] = d
        elif d and len(d) > len(desc[key]):
            desc[key] = d
    parts, size = [], 0
    for key in order:
        d = desc[key]
        line = key + " | " + d if d else key
        if size + len(line) + 1 > limit:
            break
        parts.append(line)
        size += len(line) + 1
    return "\n".join(parts) if parts else None


# Request handlers ("foreground") write ahead of crawls and other jobs
# ("background"). SQLite has no writer priority and its busy handler polls, so a
# job committing batch after batch wins almost every race against a request
# waiting for the lock: user writes failed with 503 every night. A foreground
# writer holds a shared flock on a file beside the database while it waits and
# writes; a background writer passes an exclusive flock on that file before each
# transaction, so it starts none while a request is waiting.
_log = logging.getLogger(__name__)
_WRITE_PRIORITY = os.environ.get("AGENT_TOOLS_WRITE_PRIORITY", "background")
BACKGROUND_YIELD_MAX = 60.0
SLOW_BACKGROUND_WRITE = 5.0
_writer_state = threading.local()


def set_write_priority(mode: str) -> None:
    """Priority of this process's writes; the web app sets "foreground"."""
    global _WRITE_PRIORITY
    if mode not in ("foreground", "background"):
        raise ValueError(f"unknown write priority {mode!r}")
    _WRITE_PRIORITY = mode


def _priority_fd(db_path: str) -> int | None:
    try:
        return os.open(db_path + ".write-priority", os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return None  # no lock file, no priority; the write itself still works


@contextmanager
def foreground_write(db_path: str | None = None) -> Iterator[None]:
    """Hold off new background write transactions until this block ends.

    Wrap a whole retry loop in it, not each attempt: between attempts a job
    would otherwise start its next transaction first.
    """
    fd = _priority_fd(db_path or DEFAULT_DB_PATH)
    _writer_state.foreground = getattr(_writer_state, "foreground", 0) + 1
    try:
        if fd is not None:
            fcntl.flock(fd, fcntl.LOCK_SH)
        yield
    finally:
        _writer_state.foreground -= 1
        if fd is not None:
            os.close(fd)


def _yield_to_foreground(db_path: str) -> None:
    fd = _priority_fd(db_path)
    if fd is None:
        return
    try:
        deadline = time.monotonic() + BACKGROUND_YIELD_MAX
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return  # closing the descriptor releases it at once
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    _log.warning("write priority: foreground writers held on for %.0fs; "
                                 "writing anyway", BACKGROUND_YIELD_MAX)
                    return
                time.sleep(0.02)
    finally:
        os.close(fd)


@contextmanager
def writer(db_path: str = DEFAULT_DB_PATH,
        immediate: bool = False, *, timeout: float | None = None,
        priority: str | None = None) -> Iterator[sqlite3.Connection]:
    if priority is None:
        priority = ("foreground" if getattr(_writer_state, "foreground", 0)
                    else _WRITE_PRIORITY)
    depth = getattr(_writer_state, "depth", 0)
    held = getattr(_writer_state, "foreground", 0)
    with ExitStack() as stack:
        if priority == "foreground" and not held:
            stack.enter_context(foreground_write(db_path))
        elif priority == "background" and not depth and not held:
            _yield_to_foreground(db_path)
        _writer_state.depth = depth + 1
        began = time.monotonic()
        try:
            conn = connect(db_path) if timeout is None else connect(db_path, timeout=timeout)
            try:
                if immediate:
                    conn.execute("BEGIN IMMEDIATE")
                yield conn
                _reset_change_source(conn)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        finally:
            _writer_state.depth = depth
            held_for = time.monotonic() - began
            if priority == "background" and held_for > SLOW_BACKGROUND_WRITE:
                caller = next((f"{frame.name} ({Path(frame.filename).name}:{frame.lineno})"
                               for frame in reversed(traceback.extract_stack()[:-2])
                               if not frame.filename.endswith(("contextlib.py", "db.py"))), "?")
                _log.warning("background write transaction took %.1fs: %s", held_for, caller)


def _to_json(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _keep_external_quality(new_value, old_value):
    """Crawls replace their own quality keys but must not drop side-synced ones."""
    try:
        old = json.loads(old_value) if isinstance(old_value, str) else (old_value or {})
    except (TypeError, json.JSONDecodeError):
        old = {}
    if not isinstance(old, dict) or "botsrated" not in old:
        return new_value
    try:
        new = json.loads(new_value) if isinstance(new_value, str) else (new_value or {})
    except (TypeError, json.JSONDecodeError):
        new = {}
    if not isinstance(new, dict):
        new = {}
    new.setdefault("botsrated", old["botsrated"])
    return json.dumps(new, ensure_ascii=False)


def _record_source(conn: sqlite3.Connection, kind: str, listing_id,
                   src: tuple) -> bool:
    """Remember that `src` vouched for this listing. Additive: never removes."""
    source, source_id, source_url = src
    if not source or not listing_id:
        return True
    now = int(time.time())
    try:
        if source_id:
            owners = _source_identity_rows(conn, kind, source, source_id)
            if any(int(owner["id"]) != int(listing_id) for owner in owners):
                return False
        conn.execute(
            "INSERT INTO listing_sources "
            "(kind, listing_id, source, source_id, source_url, first_seen, last_seen) "
            "VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(kind, listing_id, source) DO UPDATE SET "
            "last_seen=excluded.last_seen, "
            "source_id=COALESCE(listing_sources.source_id, excluded.source_id), "
            "source_url=COALESCE(excluded.source_url, listing_sources.source_url)",
            (kind, int(listing_id), str(source), source_id, source_url, now, now))
        return True
    except sqlite3.Error:
        # Provenance is additive metadata; never fail a listing write over it.
        return False


def _source_identity_rows(conn: sqlite3.Connection, kind: str,
                          source, source_id) -> list:
    """Rows already owning a primary or secondary upstream identity."""
    if not source or not source_id:
        return []
    table = {"x402": "services", "mcp": "mcp_servers",
             "a2a": "a2a_agents"}[kind]
    ids = {
        int(row["id"])
        for row in conn.execute(
            f"SELECT id FROM {table} WHERE source=? AND source_id=?",
            (str(source), str(source_id)),
        )
    }
    ids.update(
        int(row["listing_id"])
        for row in conn.execute(
            "SELECT listing_id FROM listing_sources "
            "WHERE kind=? AND source=? AND source_id=?",
            (kind, str(source), str(source_id)),
        )
    )
    if not ids:
        return []
    marks = ",".join("?" for _ in ids)
    return list(conn.execute(
        f"SELECT * FROM {table} WHERE id IN ({marks}) ORDER BY id",
        sorted(ids),
    ))


def sources_for(conn: sqlite3.Connection, kind: str, listing_id) -> list:
    """Every source that vouched for one listing, earliest first."""
    rows = conn.execute(
        "SELECT source, source_id, source_url, first_seen, last_seen "
        "FROM listing_sources WHERE kind=? AND listing_id=? "
        "ORDER BY first_seen, source",
        (kind, int(listing_id))).fetchall()
    return [dict(r) for r in rows]


def sources_for_many(conn: sqlite3.Connection, kind: str, ids) -> dict:
    """Bulk variant for list pages: {listing_id: [sources, ...]}."""
    wanted = [int(i) for i in ids if i is not None]
    if not wanted:
        return {}
    out: dict = {}
    for start in range(0, len(wanted), 400):
        chunk = wanted[start:start + 400]
        marks = ",".join("?" * len(chunk))
        for r in conn.execute(
            "SELECT listing_id, source, source_id, source_url, first_seen, last_seen "
            f"FROM listing_sources WHERE kind=? AND listing_id IN ({marks}) "
            "ORDER BY first_seen, source", [kind] + chunk):
            d = dict(r)
            out.setdefault(d.pop("listing_id"), []).append(d)
    return out


def listing_sources(conn: sqlite3.Connection, kind: str, listing_id: int) -> list:
    """All directories this listing was found in, oldest first."""
    rows = conn.execute(
        "SELECT source, source_url, first_seen, last_seen FROM listing_sources "
        "WHERE kind=? AND listing_id=? ORDER BY first_seen, source",
        (kind, listing_id),
    ).fetchall()
    return [{"source": r["source"], "source_url": r["source_url"],
             "first_seen": r["first_seen"], "last_seen": r["last_seen"]}
            for r in rows]


# Our own intake channels and bookkeeping markers: not places where an entry is listed.
_NOT_LISTING_LOCATIONS = frozenset({"submission", "manual", "manual-seed", "owner-migration", "safety-scan",
                                    "mcp-keepalive", "official-remote", "a2a", "mcp", "x402"})
_LISTING_NAMES = {"wellknown": "wellknown.network"}


def known_listings(conn: sqlite3.Connection, kind: str, listing_id: int) -> list:
    """Directories and registries where this entry has been seen listed, oldest first (never a full list)."""
    from .stats import _SOURCE_LINKS
    out = []
    for s in listing_sources(conn, kind, listing_id):
        if s["source"] in _NOT_LISTING_LOCATIONS:
            continue
        directory = s["source"].removesuffix("-paid")
        url = s["source_url"] or ""
        out.append({"directory": directory,
                    "name": _LISTING_NAMES.get(directory) or _SOURCE_LINKS.get(directory, (directory,))[0],
                    "url": url if url.lower().startswith(("https://", "http://")) else None,
                    "first_seen": s["first_seen"], "last_seen": s["last_seen"]})
    return out


def attach_known_listings(conn: sqlite3.Connection, kind: str, rows: list) -> list:
    for row in rows:
        if isinstance(row, dict) and row.get("id"):
            row["known_listings"] = known_listings(conn, kind, int(row["id"]))
    return rows


def _as_int(value):
    """int(value) or None -- upstream sends counts as str, float and None."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


PLAIN_TEXT_FIELDS = ("name", "description")
_HTML_ENTITY = re.compile(r"&(?:#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});")


def _decode_entity(match: re.Match) -> str:
    # Bare "&region=" in a URL is no entity; only complete ones that decode to printable text count.
    text = html.unescape(match.group(0))
    if not text or text == match.group(0) or any(
            ch == "\ufffd" or (unicodedata.category(ch) == "Cc" and ch not in "\t\n\r")
            for ch in text):
        return match.group(0)
    return text


def plain_text(value):
    """Listing text with HTML entities decoded once (x402scan sends page titles as "Apps &amp; Tools")."""
    if not isinstance(value, str) or "&" not in value:
        return value
    return _HTML_ENTITY.sub(_decode_entity, value)


def _plain_row_text(row: dict) -> None:
    for field in PLAIN_TEXT_FIELDS:
        if row.get(field):
            row[field] = plain_text(row[field])


@functools.lru_cache(maxsize=262144)
def _exact_endpoint(url: str) -> str:
    """HTTP endpoint key preserving path case and query semantics.

    Pure function of the string; cached because compatibility lookups re-check
    the same stored addresses (idna encoding) for every miss on a shared host.
    """
    return exact_endpoint(url)


def _authority_prefix(column: str, key: str) -> tuple[str, list]:
    """Indexed stand-in for `column LIKE '<authority>%' COLLATE NOCASE`.

    Uses the lower(column) expression indexes (ASCII case folding, like NOCASE)
    with a half-open range, so a miss no longer scans the whole table.
    """
    low = _endpoint_authority(key).lower()
    if not low:
        return "0", []
    high = low[:-1] + chr(ord(low[-1]) + 1)
    return "(lower(%s) >= ? AND lower(%s) < ?)" % (column, column), [low, high]


# An Apify Actor's standby host (<user>--<actor>.apify.actor) serves that one Actor. The Apify Store source lists
# the standby root; the official registry and other directories list the MCP path the Actor's build declares, /mcp.
# 2026-12-15: 379 Actors were listed twice that way. 214 of the pairs appeared on 12-14 alone, when the Store source
# proposed 1,294 Actors in one night and 1,293 were written at their roots; 158 had built up since June.
# Later that day the listings were moved to the declared address and new ones are written there
# (intake_gate.apify_mcp_address); the Store still names the root every night, so the two stay one address.
_APIFY_STANDBY_RE = re.compile(r"(https://[a-z0-9][a-z0-9-]*\.apify\.actor)(?:/|/mcp/?)\Z")


def _apify_standby_twins(key: str) -> list:
    """The other address of the same Apify Actor: its /mcp for the standby root, the root for its /mcp."""
    match = _APIFY_STANDBY_RE.match(key)
    if match is None:
        return []
    root = match.group(1) + "/"
    return [root + "mcp", root + "mcp/"] if key == root else [root]


def _slash_variants(key: str) -> list:
    """The addresses that are one A2A/MCP listing with `key`, itself first: the same address with/without a
    trailing slash (sources disagree on it), then, for an Apify Actor's standby host, its root and its /mcp."""
    if not key or "?" in key or ";" in key:
        return [key]
    return [key, key[:-1] if key.endswith("/") else key + "/"] + _apify_standby_twins(key)


def same_listing_address(a: str, b: str) -> bool:
    """A2A/MCP address equality: the exact key, ignoring a trailing slash; an Apify Actor's standby root and
    its /mcp are one address too."""
    key = _exact_endpoint(b or "")
    return bool(key) and _exact_endpoint(a or "") in _slash_variants(key)


_FOLD_TABLES = {"a2a": "a2a_agents", "mcp": "mcp_servers"}


def listing_fold_survivor(conn, kind: str, row: dict):
    """The A2A/MCP listing a copy was folded into, when a source sends that copy again.

    Looked up by the identity the copy had; an address folded into a listing at another address (a second
    remote of one registry entry, listing_folds.registry_remote_plan, or the address the listing left,
    listing_folds.left_address_plan) is also found when a source that never listed the copy sends it. The
    address lookup is limited to those folds: a same-address copy is found by the ordinary endpoint match, and
    its address may since have gone to another listing.
    """
    lookups = []
    if row.get("source") and row.get("source_id"):
        lookups.append(("source=? AND source_id=?", [str(row["source"]), str(row["source_id"])], False))
    endpoint = _exact_endpoint(row.get("endpoint_url") or "")
    if endpoint:
        variants = _slash_variants(endpoint) if lookups else [endpoint]
        lookups.append(("absorbed_url IN (%s)" % ",".join("?" * len(variants)), variants, bool(lookups)))
    for where, params, other_address_only in lookups:
        for (survivor_id,) in conn.execute(
                "SELECT survivor_id FROM listing_folds WHERE kind=? AND %s ORDER BY folded_at DESC" % where,
                [kind, *params]).fetchall():
            survivor = conn.execute("SELECT * FROM %s WHERE id=?" % _FOLD_TABLES[kind],
                                    (survivor_id,)).fetchone()
            if survivor is None:
                continue
            if other_address_only and (
                    same_listing_address(survivor["endpoint_url"] or "", endpoint)
                    or (survivor["source"], str(survivor["source_id"])) == (row.get("source"), str(row.get("source_id")))):
                continue  # in the second case the listing's own source moves it to that address
            return survivor
    return None


def touch_fold_survivor(conn, kind: str, survivor, row: dict) -> int:
    """A source still lists a copy folded into `survivor`: one more source line and a fresh last_seen.

    Never rewrites the survivor's data or a source row it already has.
    """
    lid, now = int(survivor["id"]), int(time.time())
    source, source_id = row.get("source"), row.get("source_id")
    if source and not (source_id and any(int(o["id"]) != lid for o in
                                         _source_identity_rows(conn, kind, source, source_id))):
        conn.execute("INSERT OR IGNORE INTO listing_sources (kind, listing_id, source, source_id, source_url, "
                     "first_seen, last_seen) VALUES (?,?,?,?,?,?,?)",
                     (kind, lid, str(source), source_id, row.get("source_url"), now, now))
        conn.execute("UPDATE listing_sources SET last_seen=? WHERE kind=? AND listing_id=? AND source=? "
                     "AND source_id IS ?", (now, kind, lid, str(source), source_id))
    conn.execute("UPDATE %s SET last_seen=MAX(COALESCE(last_seen, 0), ?) WHERE id=?" % _FOLD_TABLES[kind],
                 (now, lid))
    return lid


def resolve_folded_slug(conn, kind: str, slug: str):
    """Current slug of the listing an A2A/MCP slug was folded into, or None."""
    row = conn.execute(
        "SELECT t.slug FROM listing_folds f JOIN %s t ON t.id=f.survivor_id "
        "WHERE f.kind=? AND f.absorbed_slug=? ORDER BY f.folded_at DESC LIMIT 1" % _FOLD_TABLES[kind],
        (kind, slug or "")).fetchone()
    return row[0] if row and row[0] != slug else None


def visible_source_endpoint_warnings(conn) -> list[dict]:
    """Takedown-gated rendering data for read-only watchdog observations."""
    from .source_lifecycle import visible_warning_rows
    return visible_warning_rows(conn)


def _endpoint_authority(url: str) -> str:
    key = _exact_endpoint(url)
    if not key:
        return ""
    scheme_end = key.find("://") + 3
    path_start = len(key)
    for separator in ("/", "?", ";"):
        position = key.find(separator, scheme_end)
        if position >= 0:
            path_start = min(path_start, position)
    return key[:path_start]


def _site_origins(origin: str) -> list[str]:
    """An origin, then the same host under the other scheme: http:// and https:// of one host, on their
    default ports, are one site (mcp.shapers.si was listed once under each, 2026-12-28)."""
    scheme, _, authority = origin.partition("://")
    if ":" in authority.rpartition("]")[2] or scheme not in ("http", "https"):
        return [origin]
    return [origin, ("http" if scheme == "https" else "https") + "://" + authority]


def without_scheme(url: str) -> str:
    """An address as both schemes of its site write it (_site_origins)."""
    return _exact_endpoint(url or "").partition("://")[2]


def listed_mcp_address(conn, guess: str) -> str | None:
    """The MCP server the directory lists where a source guessed one: at that very address, else the only
    healthy one of the site. None when it lists neither, and on a host that several operators share."""
    key, origin = _exact_endpoint(guess or ""), _endpoint_authority(guess or "")
    if not key or is_shared_host(conn, (urlparse(key).hostname or "").lower()):
        return None
    listed = {row[0]: row[1] for row in conn.execute(
        "SELECT endpoint_url, health FROM mcp_servers WHERE endpoint_url >= ? AND endpoint_url < ?",
        (origin, origin + "\U0010ffff")) if _endpoint_authority(row[0]) == origin}
    for variant in _slash_variants(key):
        if variant in listed:
            return variant
    healthy = [address for address, health in listed.items() if health == "ok"]
    return healthy[0] if len(healthy) == 1 else None


def _find_exact_endpoint_row(conn, table: str, columns: tuple[str, ...],
                             url: str, exclude_id: int | None = None):
    if table not in _SLUG_TABLES or not columns:
        raise ValueError("invalid endpoint table")
    key = _exact_endpoint(url)
    if not key:
        return None
    # A2A/MCP: an address with or without a trailing slash is one listing (2026-12-01).
    variants = _slash_variants(key) if table in _FOLD_TABLES.values() else [key]
    for candidate in variants:
        exact_where = " OR ".join("%s=?" % column for column in columns)
        exact_params: list[Any] = [candidate] * len(columns)
        if exclude_id is not None:
            exact_where = "(%s) AND id<>?" % exact_where
            exact_params.append(int(exclude_id))
        exact = conn.execute(
            "SELECT * FROM %s WHERE %s ORDER BY id LIMIT 1"
            % (table, exact_where), exact_params,
        ).fetchone()
        if exact is not None:
            return exact
    keys = set(variants)
    # Compatibility for rows stored before write-time canonicalization.
    clauses = []
    params: list[Any] = []
    for column in columns:
        clause, clause_params = _authority_prefix(column, key)
        clauses.append(clause)
        params.extend(clause_params)
    if exclude_id is not None:
        clauses = ["(%s)" % " OR ".join(clauses), "id<>?"]
        params.append(int(exclude_id))
        where = " AND ".join(clauses)
    else:
        where = " OR ".join(clauses)
    return next((row for row in conn.execute(
        "SELECT * FROM %s WHERE %s ORDER BY id" % (table, where), params
    ) if any(_exact_endpoint(row[column] or "") in keys for column in columns)),
        None)


def _ensure_unique_slug(conn, table: str, row: dict, identity: str) -> None:
    slug = str(row.get("slug") or "").strip() or "unnamed"
    existing = conn.execute(
        "SELECT id FROM %s WHERE slug=?" % table, (slug,)
    ).fetchone()
    if existing is None:
        row["slug"] = slug
        return
    suffix = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:8]
    candidate = "%s-%s" % (slug, suffix)
    counter = 2
    while conn.execute(
            "SELECT 1 FROM %s WHERE slug=?" % table,
            (candidate,)).fetchone():
        candidate = "%s-%s-%d" % (slug, suffix, counter)
        counter += 1
    row["slug"] = candidate


# ---------------------------------------------------------------- intake gate
# 2026-12-01: a new listing, or a new address for an existing one, is written only once the
# agent review approves it (directory/intake_gate.py). Until then it waits in
# intake_candidates. What may be listed is the reviewer's call; nothing here judges it.
INTAKE_TABLES = {"x402": "services", "mcp": "mcp_servers", "a2a": "a2a_agents"}
INTAKE_ADDRESS = {"x402": "url", "mcp": "endpoint_url", "a2a": "endpoint_url"}
INTAKE_UNREACHABLE_RECHECK = 7 * 86400  # an address that did not answer is looked at again when re-proposed
# A site without an x402 payment requirement is refused as it was that day. Of 4,744 such sites still without a
# listing 242 asked for a payment on 2027-01-01: some had begun to sell since, at the very address refused. A
# crawl that names one again after this long has it asked once more, without the model (intake_gate). Not what a
# person refused: their reason is often another one (a second deployment of a listed service, a staging host).
# They come due over the 30 days after that, by their id: 3,000 refusals are of the three days from 12-01.
INTAKE_REFUSED_RECHECK = 30 * 86400
INTAKE_NO_PAYMENT = ("not_x402", "not_a_service")  # the verdicts that say so; a takedown or a tunnel stays refused


def intake_gate_on(conn) -> bool:
    return get_meta(conn, "intake_gate") == "on"


def intake_address(kind: str, row: dict) -> str:
    address = row.get(INTAKE_ADDRESS[kind]) or (row.get("card_url") if kind == "a2a" else None)
    return _exact_endpoint(address or "") if address else ""


def _intake_payload(row: dict, now: int) -> str:
    from .source_lifecycle import receipt_payload
    stored = {k: v for k, v in row.items() if k not in ("updated_at", "last_seen")}
    if stored.get("created_at") == now:
        stored.pop("created_at")  # set when it is written, not when it was first proposed
    # The receipt of a registry or card fetch waits with the proposal; intake_gate.write_candidate reads it
    # back when the review approves. Anything else under that key is not kept.
    receipt = receipt_payload(stored.pop("_endpoint_observation", None))
    if receipt is not None:
        stored["_endpoint_observation"] = receipt
    return json.dumps(stored, ensure_ascii=False, default=str)


def intake_hold(conn, kind: str, row: dict, now: int, src: tuple, listing_id: int | None = None):
    """Keep a proposal for review. None: write it now (approved). An int: the listing it was
    written under after the review moved it to another address. Otherwise raises IntakeHeld."""
    address = intake_address(kind, row)
    if not address:
        return None  # nothing to review: catalog-only rows carry no address
    cand = conn.execute("SELECT * FROM intake_candidates WHERE kind=? AND address=?",
                        (kind, address)).fetchone()
    source = [src[0], src[1], src[2]] if src and src[0] else None
    if cand is None:
        cur = conn.execute(
            "INSERT INTO intake_candidates(kind,address,source,source_id,row_json,sources_json,state,"
            "listing_id,first_seen,last_seen) VALUES(?,?,?,?,?,?,'pending',?,?,?)",
            (kind, address, row.get("source"), row.get("source_id"), _intake_payload(row, now),
             json.dumps([source] if source else []), listing_id, now, now))
        raise IntakeHeld(kind, cur.lastrowid)
    sources = json.loads(cand["sources_json"] or "[]")
    if source and source not in sources:
        sources.append(source)
    if cand["state"] == "approved":
        return None
    if cand["state"] == "redirected" and cand["listing_id"]:
        target = conn.execute("SELECT id FROM %s WHERE id=?" % INTAKE_TABLES[kind],
                              (cand["listing_id"],)).fetchone()
        if target is not None:
            conn.execute("UPDATE intake_candidates SET last_seen=?,seen=seen+1,sources_json=? WHERE id=?",
                         (now, json.dumps(sources[:50]), cand["id"]))
            _record_source(conn, kind, int(target[0]), src)
            return int(target[0])
    reopen = cand["state"] in ("redirected", "error") or (
        cand["state"] == "unreachable" and now - int(cand["reviewed_at"] or 0) >= INTAKE_UNREACHABLE_RECHECK) or (
        cand["state"] == "rejected" and row.get("source") == "submission") or (  # a submission asks again
        kind == "x402" and cand["state"] == "rejected" and cand["verdict"] in INTAKE_NO_PAYMENT
        and '"submission"' not in (cand["sources_json"] or "") and '"resolved_by"' not in (cand["review_json"] or "")
        and now - int(cand["reviewed_at"] or 0) >= INTAKE_REFUSED_RECHECK + int(cand["id"]) % 30 * 86400)
    same_source = (cand["source"], cand["source_id"]) == (row.get("source"), row.get("source_id"))
    # An approval writes the row of the candidate's own source. Once that source has a listing, another one
    # naming the old address must not put its old row back to review: the listing moved back to it (three
    # did, 12-17 to 12-26).
    if (reopen and not same_source and row.get("source") != "submission" and cand["source"] and cand["source_id"]
            and _source_identity_rows(conn, kind, cand["source"], cand["source_id"])):
        reopen = False
    conn.execute(
        "UPDATE intake_candidates SET last_seen=?,seen=seen+1,sources_json=?,"
        "row_json=CASE WHEN ? THEN ? ELSE row_json END,"
        "state=CASE WHEN ? THEN 'pending' ELSE state END,listing_id=COALESCE(?,listing_id) WHERE id=?",
        (now, json.dumps(sources[:50]), same_source, _intake_payload(row, now), reopen, listing_id,
         cand["id"]))
    raise IntakeHeld(kind, int(cand["id"]))


def intake_review_request_path() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(DEFAULT_DB_PATH)), "intake-review.kick")


def request_intake_review() -> None:
    """Have the intake review run now (2026-12-02): agent-tools-intake-review.path starts it while this file
    exists, and the run deletes the file first, so a request made during a run gets a run of its own. Call it
    after the proposal's transaction has committed."""
    try:
        with open(intake_review_request_path(), "w", encoding="utf-8") as fh:
            fh.write("%d\n" % int(time.time()))
    except OSError as exc:
        logging.getLogger(__name__).warning("intake review request not written: %s", exc)


# Same parameter names crawlers._remote_endpoint drops; here for every source (12-02: an Agenstry row carried
# someone's working ?APIKEY= into MCP #62017's address, its page and the daily health check).
_URL_SECRET_PARAM = re.compile(r"key|token|secret|passw|pwd|auth|sig|session|credential|access", re.I)


def strip_pasted_credentials(url: str) -> tuple[str, bool]:
    """(address without its query, True) when a parameter named like a credential carries a value that looks
    like one (8+ characters, not a plain word such as "required"); otherwise (address, False)."""
    try:
        p = urlparse(url)
        params = parse_qsl(p.query, keep_blank_values=True)
    except ValueError:
        return url, False
    if any(_URL_SECRET_PARAM.search(k) and len(v) >= 8 and not v.isalpha() for k, v in params):
        return p._replace(query="", fragment="").geturl(), True
    return url, False


def _drop_pasted_credentials(kind: str, row: dict) -> None:
    for col in ("endpoint_url", "card_url") if kind == "a2a" else ("endpoint_url",):
        if row.get(col):
            row[col], dropped = strip_pasted_credentials(str(row[col]))
            if dropped and kind == "mcp":
                row["auth_method"] = row.get("auth_method") or "required"


def _intake_address_change(conn, kind: str, existing, row: dict, now: int, src: tuple) -> None:
    """A source moved an existing listing to a new address: keep the stored one until the
    review approves the move."""
    col = INTAKE_ADDRESS[kind]
    new, old = row.get(col) or "", existing[col] or ""
    if not new or new == old:
        return
    try:
        landed = intake_hold(conn, kind, dict(row), now, src, listing_id=int(existing["id"]))
    except IntakeHeld:
        landed = -1
    if landed is not None:  # waiting, or the review already sent this address elsewhere
        row[col] = existing[col]


def upsert_service(conn: sqlite3.Connection, row: dict) -> tuple:
    """Insert/update an x402 service. Dedup on (source, source_id) then slug.

    Rewrites `row` in place: JSON columns are encoded and `slug` may be
    corrected to the one already holding this endpoint. Read anything you
    still need as a Python value before calling, or pass a copy.
    """
    approved = bool(row.pop("_intake_approved", False))
    set_change_source(conn, "source:%s" % (row.get("source") or "unknown"))
    _plain_row_text(row)
    assert_listing_not_retired(conn, "x402", row)
    now = int(time.time())
    # Capture provenance before dedup logic can rewrite it (first-source-wins).
    _src = (row.get("source"), row.get("source_id"), row.get("source_url"))
    if row.get("url"):
        canonical_url = _exact_endpoint(row["url"])
        if not canonical_url:
            raise MetadataValidationError("invalid service endpoint")
        row["url"] = canonical_url
    if row.get("mcp_url"):
        from .ingestion import is_url_template
        if is_url_template(row["mcp_url"]):
            # The second address is optional and a route template is not an address (/score/:address,
            # /mcp/{tenant}): the listing is kept without it. Health checks a listing at its mcp_url, so six
            # listings showed degraded whatever their paid resource did (12-09), and a source wrote one back.
            row["mcp_url"] = None
    if row.get("mcp_url"):
        canonical_mcp_url = _exact_endpoint(row["mcp_url"])
        if not canonical_mcp_url:
            raise MetadataValidationError("invalid MCP endpoint")
        row["mcp_url"] = canonical_mcp_url
    guessed_link = bool(row.pop("_mcp_url_guessed", False))
    row.setdefault("created_at", now)
    row["updated_at"] = now
    row["last_seen"] = now
    row["chains"] = _to_json(row.get("chains"))
    row["tags"] = _to_json(row.get("tags"))
    row["resource_samples"] = _to_json(row.get("resource_samples"))
    row["payment"] = _to_json(row.get("payment"))
    row["call_info"] = _to_json(row.get("call_info"))
    row["quality"] = _to_json(row.get("quality"))
    # facilitator is a scalar identifier (preset name / URL); some pay-skills
    # PAY.md frontmatter carries a nested x402 facilitator object that sqlite
    # cannot bind. Coerce any stray dict/list to a string.
    _fac = row.get("facilitator")
    if isinstance(_fac, dict):
        row["facilitator"] = _fac.get("url") or _fac.get("name") or _fac.get("id") or _to_json(_fac)
    elif isinstance(_fac, (list, tuple)):
        row["facilitator"] = _to_json(_fac)

    cur = conn.cursor()
    source_existing = None
    source_identity_rows = []
    # 1) same source identity
    if row.get("source") and row.get("source_id"):
        source_identity_rows = _source_identity_rows(
            conn, "x402", row["source"], row["source_id"]
        )
        source_existing = (source_identity_rows[0]
                           if source_identity_rows else None)
        if len(source_identity_rows) > 1:
            return False, int(source_existing["id"])
    # 2) same paid endpoint, regardless of source. upsert_mcp_server has always
    #    done this, which is why mcp_servers holds 32k endpoints with only 128
    #    duplicate groups while services had grown 17,011 rows across 2,192
    #    endpoints by the 2026-09-16 merge. Without this step every directory
    #    that lists the same URL mints its own row, and the merge regenerates
    #    itself on the next crawl.
    endpoint_existing = _find_exact_endpoint_row(
        conn, "services", ("url",), row.get("url") or ""
    )
    if endpoint_existing is None and row.get("url"):
        # An endpoint folded into its seller's listing stays there: record
        # who vouched for it, but never re-mint it or rewrite the survivor
        # with this path's metadata.
        survivor = folded_survivor(conn, row["url"])
        if survivor is not None:
            _record_source(conn, "x402", int(survivor["id"]), _src)
            return False, int(survivor["id"])
    if (source_existing is not None and endpoint_existing is not None
            and source_existing["id"] != endpoint_existing["id"]):
        return False, int(source_existing["id"])
    if (source_existing is not None
            and source_existing["source"] != row.get("source")):
        _record_source(conn, "x402", int(source_existing["id"]), _src)
        return False, int(source_existing["id"])
    if source_existing is None and endpoint_existing is not None:
        if endpoint_existing["source"] == row.get("source"):
            source_existing = endpoint_existing
        else:
            _record_source(conn, "x402", int(endpoint_existing["id"]), _src)
            return False, int(endpoint_existing["id"])
    existing = source_existing or endpoint_existing
    if guessed_link:
        # A guess is not shown as the MCP address and replaces none: it says where to look for the server.
        # Of 232 guessed links 157 did not answer as an MCP server: site roots, paid routes (2026-12-28).
        row["mcp_url"] = (existing["mcp_url"] if existing is not None else None) or listed_mcp_address(
            conn, row["mcp_url"])

    cols = [
        "slug", "name", "name_zh", "url", "description", "description_zh",
        "category", "chains", "price_min", "price_max", "currency",
        "facilitator", "mcp_url", "openapi_url", "well_known_url",
        "source", "source_id", "tags", "region",
        "health", "health_checked", "last_seen",
        "confidence", "tx_30d", "resource_count", "resource_samples", "resources_text",
        "payment", "call_info", "quality",
        "created_at", "updated_at",
    ]

    if existing is None:
        if not approved and intake_gate_on(conn):
            landed = intake_hold(conn, "x402", row, now, _src)
            if landed is not None:
                return False, landed
        _ensure_unique_slug(
            conn, "services", row,
            "%s\0%s" % (row.get("source"), row.get("source_id")),
        )
        placeholders = ",".join(["?"] * len(cols))
        cur.execute(
            f"INSERT INTO services ({','.join(cols)}) VALUES ({placeholders})",
            [row.get(c) for c in cols],
        )
        new_id = cur.lastrowid
        _record_source(conn, "x402", new_id, _src)
        return True, new_id
    else:
        row["created_at"] = existing["created_at"]
        if int(existing["owner_verified"] or 0):
            cur.execute(
                "UPDATE services SET last_seen=?,updated_at=? WHERE id=?",
                (now, now, existing["id"]),
            )
            _record_source(conn, "x402", existing["id"], _src)
            return False, int(existing["id"])
        # Crawlers refresh discovery metadata; probes own the measured fields.
        # A crawl that simply has nothing to say about a field must not blank
        # what a probe established -- that is how 252 on-chain tx counts and,
        # worse, freshly backfilled payTo addresses were being wiped every
        # six hours.
        for field in ("health", "health_checked", "tx_30d", "payment",
                      "resource_count", "resource_samples", "resources_text",
                      "well_known_url",
                      "confidence"):
            if row.get(field) is None:
                row[field] = existing[field]
        # Sources disagree wildly on what counts as a resource: for scvd.store
        # on one day pay-skills-pr said 1 (its parse failed and it fell back to
        # a synthetic sample), our own descriptor read said 43, x402scan said
        # 190. Before endpoint dedup each source kept its own row and its own
        # number; now they share one, so the last crawler of the night would
        # decide. Only reverify_x402, which reads the descriptor and writes this
        # column directly, may lower it.
        _new_rc, _old_rc = _as_int(row.get("resource_count")), _as_int(existing["resource_count"])
        if _new_rc is not None and _old_rc is not None and _new_rc < _old_rc:
            row["resource_count"] = existing["resource_count"]
            row["resource_samples"] = existing["resource_samples"]
        row["quality"] = _keep_external_quality(row.get("quality"), existing["quality"])
        for field, value in known_words(existing, row).items():
            row[field] = value  # a source that knows only the host does not take away what another one told
        _keep_live_quote(row, existing)
        _restore_owner_edits(row, existing)
        row["slug"] = existing["slug"]  # the page keeps its address when a source renames or moves the listing
        if not approved and intake_gate_on(conn):
            _intake_address_change(conn, "x402", existing, row, now, _src)
        set_clause = ",".join(f"{c}=?" for c in cols if c != "created_at")
        params = [row.get(c) for c in cols if c != "created_at"]
        params.append(existing["id"])
        cur.execute(f"UPDATE services SET {set_clause} WHERE id=?", params)
        _record_source(conn, "x402", existing["id"], _src)
        return False, int(existing["id"])


def merge_service_declarations(conn: sqlite3.Connection, service_id: int,
                               found: dict, source: str) -> bool:
    """Store seller-declared interfaces (``bazaar.merge`` rules) on one row.

    Only keys the listing owns (its URL and resource samples) are kept, so a
    feed entry for another path on the same host never lands on this card.
    Returns whether declaration content or source changed, not just the last
    observation time. Caller owns the transaction.
    """
    from . import bazaar
    row = conn.execute(
        "SELECT url, resource_samples, call_info, declared FROM services WHERE id=?",
        (int(service_id),)).fetchone()
    if row is None:
        return False
    owned = bazaar.listing_keys(dict(row))
    found = {k: v for k, v in (found or {}).items() if k in owned}
    if not found:
        return False
    merged, changed = bazaar.merge_with_changes(row["declared"], found, source, int(time.time()))
    encoded = json.dumps(merged, ensure_ascii=False, sort_keys=True)
    if encoded != (row["declared"] or ""):
        conn.execute("UPDATE services SET declared=? WHERE id=?", (encoded, int(service_id)))
    return changed


def row_to_dict(row) -> dict:
    d = dict(row)
    for k in ("chains", "tags", "resource_samples", "payment", "call_info", "quality", "owner_declaration",
              "declared"):
        if d.get(k):
            try:
                d[k] = json.loads(d[k])
            except (TypeError, json.JSONDecodeError):
                pass
    if "links" in d:
        d["links"] = stored_links(d["links"])
    _apply_resource_prices(d)
    return d


# Solana USDC mint; the shared stablecoin registry is EVM-only.
_SOLANA_USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def _resource_accept_usd(acc: dict) -> float | None:
    """USD price of one stored accept, only when its asset is a known
    stablecoin contract. Stored accepts come in three shapes (raw v2
    ``amount``, raw v1 ``maxAmountRequired``, crawler summary
    ``max_amount_required``); an ``estimated_usd`` written by an older crawl is
    ignored because it divided any token, SOL included, by 10**6.
    """
    from .crawlers import CALL_USD_MAX, _stablecoin_metadata
    raw = acc.get("amount")
    for key in ("maxAmountRequired", "max_amount_required"):
        if raw in (None, ""):
            raw = acc.get(key)
    if raw in (None, ""):
        return None
    try:
        amount = float(str(raw))
    except (TypeError, ValueError):
        return None
    if amount <= 0:
        return None
    meta = _stablecoin_metadata(acc)
    network = str(acc.get("network") or "").lower()
    if meta is not None:
        usd = amount / (10 ** meta[1])
    elif (str(acc.get("asset") or "") == _SOLANA_USDC_MINT
            and (network == "solana" or network.startswith("solana:5eykt4"))):
        usd = amount / 1e6
    else:
        return None
    return usd if usd <= CALL_USD_MAX else None


def _is_upto(acc: dict) -> bool:
    return str(acc.get("scheme") or "").strip().lower() == "upto"


def _apply_resource_prices(d: dict) -> None:
    """Expose each advertised resource's own price and keep the headline span
    covering all of them.

    An origin often sells several endpoints at different prices. Some crawls
    only priced the first one, so the listing showed e.g. "$1 / call" for an
    origin selling $1/$2/$3/$5 resources, and importers applied that one price
    to every child resource. Each sample now carries ``price_usd`` read from its
    own accepts[], and price_min/price_max are widened (never narrowed: the
    sample list is capped and can miss the dearest tier) to include them.
    A listing whose owner declared the interface keeps the price of that declaration.

    An amount asked under the x402 ``upto`` scheme is the most one call can
    cost, not what a call costs: the client authorises that much and the seller
    settles what the call used. It was shown as a fixed "$X / call" (36
    listings on 2026-12-21; 44 more offer `exact` next to it and keep a fixed
    price). A sample priced only by such terms carries
    ``price_scheme: "upto"``; the listing carries ``price_upto``: "all" when
    every price it shows is such a ceiling, "some" when part of them are.

    The listing's own address costs what its 402 asked for when it was last read
    (`payment`, when live_quote_at is set), whatever a directory's copy says.
    """
    samples = d.get("resource_samples")
    samples = [s for s in samples if isinstance(s, dict)] if isinstance(samples, list) else []
    prices: list[float] = []
    ceilings: list[bool] = []
    payment = d.get("payment")
    asked = payment.get("accepts") if d.get("live_quote_at") and isinstance(payment, dict) else None
    if asked:
        own_url = _exact_endpoint(d.get("url") or "")
        at_own = [s for s in samples if _exact_endpoint(str(s.get("url") or "")) == own_url]
        for sample in at_own:
            sample.update(accepts=asked, accepts_source="402")
        if not at_own:
            samples = [*samples, {"accepts": asked}]
    for sample in samples:
        own = []
        upto = 0
        for acc in sample.get("accepts") or []:
            if isinstance(acc, dict):
                usd = _resource_accept_usd(acc)
                if usd is not None:
                    own.append(usd)
                    upto += _is_upto(acc)
        if own:
            sample["price_usd"] = min(own)
            if max(own) != min(own):
                sample["price_max_usd"] = max(own)
            if upto == len(own):
                sample["price_scheme"] = "upto"
            prices.extend(own)
            ceilings.append(upto == len(own))
    if not ceilings and d.get("price_min") is not None:
        # No resource is priced: the headline is the listing's own payment terms.
        terms = payment.get("accepts") or [payment] if isinstance(payment, dict) else []
        named = [acc for acc in terms if isinstance(acc, dict) and acc.get("scheme")]
        if named:
            ceilings = [all(_is_upto(acc) for acc in named)]
    if any(ceilings):
        d["price_upto"] = "all" if all(ceilings) else "some"
    from .owner_declarations import has_verified_interface
    if not prices or has_verified_interface(d):
        return
    lo, hi = min(prices), max(prices)
    cur_lo, cur_hi = d.get("price_min"), d.get("price_max")
    d["price_min"] = lo if cur_lo is None else min(float(cur_lo), lo)
    d["price_max"] = hi if cur_hi is None else max(float(cur_hi), hi)


# ---------------------------------------------------------------------------
# Query expansion (P1-3)
#
# Agents say "twitter" but services index "X" or "推特"; agents say "巨鲸"
# but the listing reads "whale". Build a small, hand-curated synonym map and
# OR-expand each token at query time. Keep it deliberately small — false
# friends in a synonym set are worse than a missed recall.
# ---------------------------------------------------------------------------
_SYNONYM_GROUPS: list[list[str]] = [
    # social / twitter
    ["twitter", "x", "推特", "tweet", "tweets"],
    # crypto market roles
    ["whale", "whales", "巨鲸", "大户"],
    ["airdrop", "空投"],
    ["nft", "non-fungible", "藏品"],
    ["wallet", "钱包"],
    ["price", "quote", "报价", "价格"],
    ["swap", "交换", "兑换"],
    ["balance", "余额"],
    ["transfer", "转账", "send"],
    ["dex", "去中心化交易所"],
    ["cex", "中心化交易所", "exchange", "交易所"],
    ["onchain", "on-chain", "链上"],
    # chains
    ["solana", "sol"],
    ["ethereum", "eth"],
    ["base", "basechain"],
    # search / discovery
    ["search", "find", "查找", "搜索"],
    ["news", "新闻", "资讯"],
    ["weather", "天气"],
    ["image", "picture", "图片", "图像"],
    ["video", "视频"],
    ["translate", "translation", "翻译"],
    ["llm", "language model", "大模型"],
]
_SYNONYM_MAP: dict[str, list[str]] = {}
for _g in _SYNONYM_GROUPS:
    for _t in _g:
        _SYNONYM_MAP[_t.lower()] = _g


_FTS_STOPWORDS = {
    "a", "an", "and", "api", "for", "in", "key", "of", "pack",
    "quota", "the", "to", "with", "mini", "compatible", "service",
}


def _query_tokens(q: str) -> list[str]:
    if not q:
        return []
    cleaned = []
    for ch in q.lower():
        if ch.isalnum() or ch == " " or "一" <= ch <= "鿿":
            cleaned.append(ch)
        else:
            cleaned.append(" ")
    return [t for t in "".join(cleaned).split() if t]


SEARCH_SORTS = ("default", "relevance", "quality", "newest", "name")


def effective_search_sort(q: str | None, sort: str) -> str:
    if sort not in SEARCH_SORTS:
        raise ValueError("unsupported search sort: %s" % sort)
    if sort in ("default", "relevance"):
        return "relevance" if _query_tokens(q or "") else "default"
    return sort


def _search_order(sort: str, alias: str, default_order: str,
                  relevance_expr: str | None = None,
                  priority_expr: str | None = None) -> str:
    if sort not in SEARCH_SORTS:
        raise ValueError("unsupported search sort: %s" % sort)
    if sort == "relevance" and relevance_expr:
        priority = "%s ASC, " % priority_expr if priority_expr else ""
        return (priority + "%s ASC, CASE %s.health WHEN 'ok' THEN 0 "
                "WHEN 'degraded' THEN 1 WHEN 'unknown' THEN 2 "
                "WHEN 'down' THEN 3 ELSE 4 END ASC, "
                "COALESCE(%s.quality_score, -1) DESC, %s.id ASC"
                % (relevance_expr, alias, alias, alias))
    if sort == "quality":
        return ("COALESCE(%s.quality_score, -1) DESC, %s.id DESC"
                % (alias, alias))
    if sort == "newest":
        return ("COALESCE(%s.created_at, 0) DESC, %s.id DESC" % (alias, alias))
    if sort == "name":
        return ("LOWER(COALESCE(%s.name, '')) ASC, %s.id ASC" % (alias, alias))
    return default_order


def _search_priority_sql(fts_table: str, alias: str) -> str:
    return ("CASE WHEN %s.id IN (SELECT rowid FROM %s WHERE %s MATCH ?) THEN 0 "
            "WHEN %s.id IN (SELECT rowid FROM %s WHERE %s MATCH ?) THEN 1 "
            "ELSE 2 END" % (alias, fts_table, fts_table, alias, fts_table, fts_table))


# ---- a web address typed as a query
# The text index holds names, descriptions, tags and tools, no addresses. On 2026-12-23 none of 20 listed MCP
# servers was found by its own address ("No matching MCP servers ... submit a server"), and 3 by their host.
AT_ADDRESS = -1  # search_priority of a listing found by the address typed; the text matches have 0, 1 and 2
_ADDRESS_HOST = re.compile(r"(?:[a-z0-9_-]+\.)+(?:[a-z]{2,63}|xn--[a-z0-9-]+)\Z|\d{1,3}(?:\.\d{1,3}){3}\Z")
_ADDRESS_COLUMNS = {"x402": ("url", "mcp_url"), "mcp": ("endpoint_url",), "a2a": ("endpoint_url", "card_url")}
# Past these a host, or a site, is a platform: its other listings are other people's and no answer to the address typed.
_HOST_LISTINGS, _SITE_HOSTS = 50, 5


def _typed_address(q: str | None) -> str:
    """The address when a query is one web address or a host name alone, else ""."""
    text = (q or "").strip(" \t\r\n<>\"'`,")
    if not text or any(ch.isspace() for ch in text) or "@" in re.split(r"[/?#]", text.split("//", 1)[-1])[0]:
        return ""
    address = _exact_endpoint(text)
    return address if _ADDRESS_HOST.match(_url_host(address)) else ""


def _plain_host(host: str) -> str:
    return host[4:] if host.startswith("www.") and "." in host[4:] else host


def listed_at(conn, kind: str, q: str | None) -> dict[int, float]:
    """{listing id: distance} when a query is a web address: under 1 the listing at it (0 as typed, more with another
    scheme, www. or trailing slash), 1 another one on its host, 2 one below that host, 3 one elsewhere on the site.
    Empty for any other query, and when we list nothing there.

    A full address finds the listing at it. Without one, and for a host alone, it finds what the host has: people
    look themselves up by their domain, and the server at mcp.example.com/mcp is theirs whether they type
    example.com, docs.example.com or /sse in place of /mcp. A code-only server is found by its repository.
    """
    address = _typed_address(q)
    if not address:
        return {}
    host, rest = _plain_host(_url_host(address)), _plain_host(address.split("://", 1)[1])
    whole_host = rest.partition("/")[2] == ""
    places = [("id", column, _KIND_TABLE[kind], "%s > ''" % column) for column in _ADDRESS_COLUMNS[kind]]
    folded = (("survivor_id", "absorbed_url", "listing_folds", "kind='%s'" % kind) if kind in _FOLD_TABLES
              else ("survivor_id", "absorbed_url", "service_folds", "absorbed_url > ''"))
    typed = address[:len(address) - len(rest)]  # "https://" or "https://www."
    same = [variant.lower() for start in dict.fromkeys((typed, "https://", "https://www.", "http://", "http://www."))
            for variant in _slash_variants(start + rest)]
    found: dict[int, float] = {}

    def look_up(lid, column, table, where):
        for listing, url in conn.execute("SELECT %s, lower(%s) FROM %s WHERE %s AND lower(%s) IN (%s)" % (
                lid, column, table, where, column, ",".join("?" * len(same))), same):
            found[listing] = min(found.get(listing, 1), same.index(url) / len(same))

    for place in places:
        look_up(*place)
    if not found:  # nobody has the address now; it may have been folded into a listing at another one
        look_up(*folded)
    if found and not whole_host:
        return found
    from .popularity import github_repo
    if repository := github_repo(address):
        return {row[0]: 0 for row in conn.execute("SELECT id FROM mcp_servers WHERE source='github' "
                                                  "AND lower(source_id)=?", (repository,))} if kind == "mcp" else {}
    from .a2a_readiness import _site
    site, elsewhere, other_hosts = _site(host), {}, set()
    for lid, column, table, where in (*places, folded):
        for listing, url in conn.execute("SELECT %s, %s FROM %s WHERE %s AND %s LIKE ?" % (
                lid, column, table, where, column), ("%" + site + "%",)):
            there = _plain_host(_url_host(url))
            if there == host or there.endswith("." + host):
                found[listing] = min(found.get(listing, 2), 1 if there == host else 2)
            elif there == site or there.endswith("." + site):
                elsewhere[listing] = 3
                other_hosts.add(there)
    if found:
        return found if whole_host or len(found) <= _HOST_LISTINGS else {}
    return elsewhere if len(other_hosts) <= _SITE_HOSTS else {}


def _listed_anywhere(conn, q: str | None) -> bool:
    """Whether an address typed as a query is one we list. Its words are then not relaxed into a wider search:
    "https", "com" and "mcp" alone match thousands of listings."""
    return any(listed_at(conn, kind, q) for kind in _ADDRESS_COLUMNS)


def _address_first(conn, kind: str, alias: str, q, sort: str, default_order: str, filters: list, params: list,
                   limit: int, offset: int, by_text) -> list:
    """One page of a search: the listings at the address typed as the query, then what its words match.

    `by_text(filters, params, limit, offset)` runs the text search; for any other query it is all that runs.
    """
    found = listed_at(conn, kind, q)
    if not found:
        return by_text(filters, params, limit, offset)
    table = _KIND_TABLE[kind]
    ids = [row[0] for row in conn.execute(
        "SELECT %s.id FROM %s %s WHERE %s ORDER BY %s" % (
            alias, table, alias, " AND ".join(["%s.id IN (SELECT value FROM json_each(?))" % alias, *filters]),
            _search_order(sort, alias, default_order)), [json.dumps(list(found)), *params])]
    if sort == "relevance":
        ids.sort(key=found.get)
    page = ids[offset:offset + limit]
    by_id = {row["id"]: dict(row) for row in conn.execute(
        "SELECT * FROM %s WHERE id IN (SELECT value FROM json_each(?))" % table, (json.dumps(page),))}
    rows = [dict(by_id[listing], search_priority=AT_ADDRESS, search_rank=found[listing] * 1e6 + place)
            for place, listing in enumerate(page, offset) if listing in by_id]
    if len(rows) < limit:
        rows += by_text([*filters, "%s.id NOT IN (SELECT value FROM json_each(?))" % alias],
                        [*params, json.dumps(ids)], limit - len(rows), max(0, offset - len(ids)))
    return rows


def _fts_literal(value: str, prefix: bool = False) -> str:
    """A literal FTS5 phrase; punctuation must never become query syntax."""
    escaped = str(value).replace('"', '""')
    return '"%s"%s' % (escaped, "*" if prefix else "")


def _expand_fts_query(q: str) -> str | None:
    """Turn a free-text query into a strict FTS5 MATCH expression.

    Tokens are AND-ed for precision; callers can fall back to
    _expand_fts_query_relaxed() when a long natural-language query returns 0.
    """
    tokens = _query_tokens(q)
    if not tokens:
        return None
    groups: list[str] = []
    for t in tokens:
        syns = _SYNONYM_MAP.get(t)
        if syns:
            quoted = [_fts_literal(s) for s in syns]
            groups.append("(" + " OR ".join(quoted) + ")")
        else:
            groups.append(_fts_literal(t))
    return " AND ".join(groups)


def _expand_fts_query_relaxed(q: str) -> str | None:
    """Recall-oriented FTS query for long agent intent strings.

    Keeps distinctive tokens, expands known synonyms, and ORs terms so one
    wrong model/version word does not zero out otherwise relevant services.
    """
    tokens = _query_tokens(q)
    terms: list[str] = []
    seen: set[str] = set()
    for t in tokens:
        if len(t) < 3 and not any(ch.isdigit() for ch in t):
            continue
        if t in _FTS_STOPWORDS:
            continue
        syns = _SYNONYM_MAP.get(t) or [t]
        for s in syns:
            sl = str(s).lower().strip()
            if not sl or sl in seen:
                continue
            seen.add(sl)
            terms.append(_fts_literal(sl, prefix=(" " not in sl and len(sl) >= 4)))
        if len(terms) >= 12:
            break
    if len(terms) < 2:
        return None
    return " OR ".join(terms)


def _match_reason(row: dict, q: str | None) -> list[str]:
    """Human-readable ranking signals so agents see WHY a row was returned."""
    reasons: list[str] = []
    tx = row.get("tx_30d") or 0
    if row.get("health") == "ok" and tx > 0:
        reasons.append("popular+healthy")
    if row.get("health") == "ok":
        reasons.append("health=ok")
    elif row.get("health"):
        reasons.append(f"health={row['health']}")
    if row.get("payto_payers_30d"):
        reasons.append(f"payers_30d={int(row['payto_payers_30d'])}")
    if tx:
        reasons.append(f"tx_30d={int(tx)}")
    conf = row.get("confidence")
    if conf is not None:
        reasons.append(f"confidence={conf:.2f}")
    if row.get("category"):
        reasons.append(f"category={row['category']}")
    snip = row.get("match_snippet")
    if snip:
        reasons.append(f"matched: {snip}")
    elif row.get("search_priority") == AT_ADDRESS:
        reasons.append("listed at this address")
    elif q:
        # No FTS hit (shouldn't happen when q is set & joined) — still show
        # the user-issued query for debugging.
        reasons.append(f"query={q!r}")
    return reasons


_ROUTE_WORD = re.compile(r"[^\W_]+")
# Routes named with one search result.
MATCHED_ROUTES_MAX = 3


def _route_address(url) -> str:
    """Address identity that also ignores one trailing slash, like cards._address."""
    identity = exact_endpoint(str(url or "").strip())
    return identity if "?" in identity else identity.rstrip("/")


def _singular(word: str) -> str:
    """A plain plural as its singular. The index stems words; a route's words are compared here."""
    if len(word) > 4 and word.isascii() and word.isalpha():
        if word.endswith("ies"):
            return word[:-3] + "y"
        if word.endswith(("ches", "shes", "sses", "xes", "zes")):
            return word[:-2]
        if word.endswith("s") and not word.endswith(("ss", "us", "is")):
            return word[:-1]
    return word


def _url_host(url) -> str:
    try:
        return (urlparse(str(url or "")).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""


def _route_text(sample: dict) -> str:
    """What a route says of itself: its path and query, then its description, lower-cased."""
    url = str(sample.get("url") or "").strip()
    path = re.sub(r"^[a-z][a-z0-9+.-]*://[^/?#]*", "", url, flags=re.I)
    return (path + " " + str(sample.get("description") or "")).lower()


def _route_is_template(url) -> bool:
    from .ingestion import is_url_template
    return is_url_template(str(url or ""))


def _public_route(row: dict, sample: dict) -> dict:
    """One paid route as a search result names it: where, how, what it costs and an example."""
    from . import bazaar
    url = str(sample.get("url") or "").strip()
    declared = bazaar.for_url(row, url)
    declared = declared if isinstance(declared, dict) and declared.get("type") == "http" else None
    method = str(sample.get("method") or (declared or {}).get("method") or "").upper()
    out: dict[str, Any] = {"url": url}
    if _route_is_template(url):
        # /pools/{id}, /pools/:id: the shape of an address, to be filled in before it is called.
        out["url_template"] = True
    if method in ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"):
        out["method"] = method
    if sample.get("description"):
        out["description"] = str(sample["description"])[:300]
    for field in ("price_usd", "price_max_usd", "price_scheme"):
        if sample.get(field) is not None:
            out[field] = sample[field]
    if method == "POST":
        # The body the seller's descriptor declares and the route quoted for, else the one its
        # own 402 gives (x402 bazaar extension): the same order the call example follows.
        if isinstance(sample.get("probe_body"), dict):
            out["example_body"] = sample["probe_body"]
        elif declared and declared.get("method") == "POST" and bazaar.probe_body(declared) is not None:
            out["example_body"] = declared["body"]
    elif method == "GET" and declared and declared.get("method") == "GET":
        example = bazaar.query_url(url, declared)
        if example != url:
            out["example_url"] = example
    return out


# Words of a question that say nothing about what is asked for. A route is named when it has
# at least half of the query's other words, so these must not count among them.
_ROUTE_STOPWORDS = _FTS_STOPWORDS | {
    "about", "access", "all", "any", "are", "as", "at", "be", "by", "can", "do", "does", "fetch",
    "from", "get", "give", "how", "i", "into", "is", "it", "its", "me", "my", "need", "on", "or",
    "our", "per", "please", "retrieve", "some", "that", "their", "this", "use", "using", "via",
    "want", "we", "what", "when", "where", "which", "who", "you", "your",
}


def matched_routes(row: dict, q: str | None, limit: int = MATCHED_ROUTES_MAX) -> list[dict]:
    """The paid routes of a listing that the words of a query single out, best first.

    One site is one listing; its paid addresses are the listing's routes, and the listing
    address is one of them or a free page. A search that found the listing by the words of
    one route was still answered with the listing address (Plutonus, 2026-12-21: a search for
    "Douyin" returned the address of its redirect verifier, the other of its two routes; 7,716
    of 13,758 listings had more than one stored route).

    Each word of the query (stop words aside, synonyms included) counts for the routes whose
    path or description has it; a word that every route has tells none apart and is left out.
    The routes with the most words are returned, in the seller's order (address templates
    last), when that is at least half of the query's words that the listing's name does not
    already account for. Nothing is returned when no route gets that far, or when the listing
    address is among the best: it then stays the answer. A long question finds listings by any
    one of its words; a route is not named on the strength of one word in five.
    """
    tokens: list[str] = []
    for token in _query_tokens(q or ""):
        if token not in _ROUTE_STOPWORDS and token not in tokens:
            tokens.append(token)
    tokens = tokens[:12]
    samples = row.get("resource_samples")
    host = _url_host(row.get("url"))
    routes = [sample for sample in samples if isinstance(sample, dict)
              and str(sample.get("url") or "").lower().startswith(("http://", "https://"))
              and _url_host(sample["url"]) == host
              ] if isinstance(samples, list) and host else []
    if not tokens or not routes:
        return []
    texts = [_route_text(sample) for sample in routes]
    words = [{_singular(word) for word in _ROUTE_WORD.findall(text)} for text in texts]

    def has(text: str, known: set, variant: str) -> bool:
        variant = variant.lower()
        # A phrase or a word in another script is looked for as written.
        if not variant.isascii() or not variant.isalnum():
            return variant in text
        return _singular(variant) in known

    name = str(row.get("name") or "").lower()
    name_words = {_singular(word) for word in _ROUTE_WORD.findall(name)}
    unnamed = 0
    scores = [0] * len(routes)
    for token in tokens:
        variants = _SYNONYM_MAP.get(token) or [token]
        unnamed += not any(has(name, name_words, variant) for variant in variants)
        hits = [i for i in range(len(routes)) if any(has(texts[i], words[i], variant) for variant in variants)]
        if not hits or (len(routes) > 1 and len(hits) == len(routes)):
            continue
        for i in hits:
            scores[i] += 1
    best = max(scores)
    if not best or best * 2 < unnamed:
        return []
    here = _route_address(row.get("url"))
    picked = [i for i, score in enumerate(scores) if score == best]
    if any(_route_address(routes[i]["url"]) == here for i in picked):
        return []
    picked.sort(key=lambda i: _route_is_template(routes[i]["url"]))
    return [_public_route(row, routes[i]) for i in picked[:max(1, int(limit))]]


def _alone_on_site(conn, row: dict) -> bool:
    """The listing is the only x402 listing of its host ("www." aside).

    Where a host carries several listings (a gateway, a marketplace, sellers paid at different
    addresses), each of them is one of the host's services and the routes its descriptor lists
    belong to the host: none of them is this listing's to be answered with.
    """
    try:
        parts = urlparse(str(row.get("url") or ""))
        host = (parts.hostname or "").lower().rstrip(".")
        port = ":%d" % parts.port if parts.port else ""
    except ValueError:
        return False
    if not host:
        return False
    site = host[4:] if host.startswith("www.") else host
    for scheme in ("https", "http"):
        for name in (site, "www." + site):
            clause, params = _authority_prefix("url", "%s://%s%s/" % (scheme, name, port))
            for other in conn.execute("SELECT id, url FROM services WHERE " + clause, params):
                if other["id"] == row.get("id"):
                    continue
                there = _url_host(other["url"])
                if (there[4:] if there.startswith("www.") else there) == site:
                    return False
    return True


def _add_service_chain_filter(where, params, chain):
    if not chain:
        return
    networks = [chain]
    if chain.lower() == "solana":
        from .crawlers import _SOLANA_MAINNETS
        networks = sorted(_SOLANA_MAINNETS)
    where.append("(" + " OR ".join("s.chains LIKE ?" for _ in networks) + ")")
    params.extend(f'%"{network}"%' for network in networks)


def search(conn, q=None, category=None, chain=None, region=None, health=None,
           min_confidence=None, has_mcp: bool = False,
           limit=50, offset=0, sort: str = "default",
           declared: bool = False, declared_method: str | None = None,
           with_routes: bool = False):
    """Search the directory.

    Returns a list of dict rows. Each row gets two extra synthetic fields:
      - match_snippet : FTS5 snippet of the matched text (only when q given)
      - match_reason  : list[str] of human-readable ranking signals
                        (e.g. ["health=ok", "tx_30d=7500", "matched: ..."])
    With `with_routes`, a row whose paid routes the query singles out also gets
      - matched_resources : those routes, best first (matched_routes), when the
                            listing is the only one of its host
    """
    # Select s.* plus an FTS snippet when we have a query. The snippet
    # uses [[ and ]] as match markers (less likely to collide with code).
    select_cols = ["s.*"]
    source = " FROM services s"
    where: list[str] = []
    params: list = []

    sort = effective_search_sort(q, sort)
    fts_query = None
    if q:
        fts_query = _expand_fts_query(q)

    service_rank = "bm25(services_fts, 10.0, 5.0, 1.0, 1.0, 2.0, 2.0)"
    match: list[str] = []
    if fts_query is not None:
        # Use snippet() with a moderate token window — column -1 = any column.
        select_cols.append(
            "snippet(services_fts, -1, '[[', ']]', '…', 12) AS match_snippet"
        )
        if sort == "relevance":
            select_cols.append(_search_priority_sql("services_fts", "s") + " AS search_priority")
            select_cols.append(service_rank + " AS search_rank")
        source += " JOIN services_fts f ON f.rowid = s.id"
        match.append("services_fts MATCH ?")

    if category:
        where.append("s.category=?"); params.append(category)
    _add_service_chain_filter(where, params, chain)
    if region:
        where.append("s.region=?"); params.append(region)
    if health:
        where.append("s.health=?"); params.append(health)
    if min_confidence is not None:
        where.append("s.confidence >= ?"); params.append(float(min_confidence))
    if has_mcp:
        where.append("s.mcp_url IS NOT NULL AND s.mcp_url != ''")
    # Seller-declared call interface (x402 bazaar extension).
    if declared or declared_method:
        where.append("s.declared IS NOT NULL AND s.declared NOT IN ('', '{}')")
    if declared_method:
        where.append("s.declared LIKE ?")
        params.append('%"method": "' + str(declared_method).upper() + '"%')
    # Quality-aware ordering (P1-4):
    #   1. healthy AND has real 30-day traffic — the strongest "this thing
    #      actually works" signal we have. Bumped above bare health=ok so
    #      a popular service outranks an idle-but-up one.
    #   2. healthy at all
    #   3. has a confidence score (means x402scan saw it)
    #   4. confidence value
    #   5. distinct EIP-3009 payers, then payments (tx_30d)
    #   6. recency
    service_default_order = (
        "CASE s.health WHEN 'ok' THEN 0 WHEN 'degraded' THEN 1 "
        "WHEN 'unknown' THEN 2 WHEN 'down' THEN 3 ELSE 4 END ASC, "
        "(s.health='ok' AND COALESCE(s.tx_30d,0) > 0) DESC, "
        "(s.confidence IS NOT NULL) DESC, "
        "s.confidence DESC, "
        "COALESCE(s.payto_payers_30d, 0) DESC, "
        "COALESCE(s.tx_30d, 0) DESC, "
        "s.updated_at DESC, s.id ASC"
    )
    order = _search_order(
        sort, "s", service_default_order,
        service_rank if fts_query is not None else None,
        "search_priority" if sort == "relevance" and fts_query is not None else None)

    def by_text(filters, params, limit, offset):
        conditions = [*match, *filters]
        matched = source + (" WHERE " + " AND ".join(conditions) if conditions else "")
        page_sql = "SELECT " + ", ".join(select_cols) + matched + " ORDER BY " + order + " LIMIT ? OFFSET ?"

        def fetch_page(expression):
            bindings = []
            if expression is not None:
                if sort == "relevance":
                    bindings.extend(["{name name_zh} : (" + expression + ")",
                                     "{description description_zh} : (" + expression + ")"])
                bindings.append(expression)
            return conn.execute(page_sql, [*bindings, *params, limit, offset]).fetchall()

        rows = fetch_page(fts_query)
        if not rows and q and fts_query is not None:
            relaxed = _expand_fts_query_relaxed(q)
            if relaxed and (not offset or not conn.execute(
                    "SELECT 1" + matched + " LIMIT 1", [fts_query, *params]).fetchone()) \
                    and not _listed_anywhere(conn, q):
                rows = fetch_page(relaxed)
        return rows

    rows = _address_first(conn, "x402", "s", q, sort, service_default_order, where, params, limit, offset, by_text)
    out: list[dict] = []
    for r in rows:
        d = row_to_dict(r)
        # Strip empty/None snippet so it doesn't pollute output
        if d.get("match_snippet") in (None, "", "…"):
            d.pop("match_snippet", None)
        d["match_reason"] = _match_reason(d, q)
        if with_routes and q:
            try:
                routes = matched_routes(d, q)
                if routes and _alone_on_site(conn, d):
                    d["matched_resources"] = routes
            except Exception:  # noqa: BLE001 - an extra on a result must never break the search
                logging.getLogger(__name__).exception("matched routes failed for x402 id=%s", d.get("id"))
        out.append(d)
    return out


def get_by_slug(conn, slug):
    row = conn.execute("SELECT * FROM services WHERE slug=?", (slug,)).fetchone()
    if not row:
        return None
    out = row_to_dict(row)
    out["known_listings"] = known_listings(conn, "x402", int(out["id"]))
    _attach_readiness(conn, "x402", out)
    _attach_peer(conn, "x402", out)
    _attach_measured(conn, "x402", out)
    _attach_popularity(conn, "x402", out)
    return out


def _attach_readiness(conn, kind: str, out: dict) -> None:
    """Full readiness breakdown for one MCP/x402 listing, recomputed from the
    row and its probe history (only score + grade are stored)."""
    from . import listing_readiness
    try:
        fn = (listing_readiness.for_mcp_row if kind == "mcp"
              else listing_readiness.for_x402_row)
        out["readiness"] = fn(conn, out)
    except Exception:  # noqa: BLE001 - a display extra must never break a page
        import logging
        logging.getLogger(__name__).exception("readiness breakdown failed for %s id=%s", kind, out.get("id"))


def _attach_peer(conn, kind: str, out: dict) -> None:
    """Where this listing stands among reachable peers of the same protocol,
    from the latest daily statistics snapshot. Display only."""
    from . import stats
    try:
        peer = stats.peer_position(stats.latest_on(conn), kind,
                                   out.get("readiness"), out.get("latency_ms"))
        if peer:
            out["peer"] = peer
    except Exception:  # noqa: BLE001 - a display extra must never break a page
        import logging
        logging.getLogger(__name__).exception("peer position failed for %s id=%s", kind, out.get("id"))


def _attach_measured(conn, kind: str, out: dict) -> None:
    """Our own 30-day probe record and tools list as page text."""
    from . import measured
    try:
        measured.attach(conn, kind, out)
    except Exception:  # noqa: BLE001 - a display extra must never break a page
        import logging
        logging.getLogger(__name__).exception("measured summary failed for %s id=%s", kind, out.get("id"))


def _attach_popularity(conn, kind: str, out: dict) -> None:
    """External adoption signals (GitHub, npm, Tranco); display only."""
    from . import popularity
    try:
        out["popularity"] = popularity.for_listing(conn, kind, out)
    except Exception:  # noqa: BLE001 - a display extra must never break a page
        import logging
        logging.getLogger(__name__).exception("popularity failed for %s id=%s", kind, out.get("id"))


GATEWAY_MIN_LISTINGS = 3


def _reviewed_shared(conn, origin: str) -> bool:
    """The host was reviewed as shared by several operators (github.com, npm)."""
    host = origin.split("://", 1)[1].split(":", 1)[0].lower()
    row = conn.execute("SELECT verdict FROM shared_hosts WHERE host=?",
                       (host,)).fetchone()
    return bool(row) and row["verdict"] == "shared"


def is_gateway_origin(conn, origin: str) -> bool:
    """An origin fronting many independent services, not one seller's API.

    Reviewed shared hosts (github.com, npm) and origins that the MCP or A2A
    directory already lists as several separate servers/agents (pipeworx,
    m2mcent, tooloracle ...) keep one x402 row per service: those rows mirror
    distinct listings, and folding them would bury each tool.
    """
    origin = _endpoint_authority(origin or "")
    if not origin:
        return False
    if _reviewed_shared(conn, origin):
        return True
    like = origin + "/%"
    for sql in ("SELECT endpoint_url FROM mcp_servers WHERE endpoint_url = ? "
                "COLLATE NOCASE OR endpoint_url LIKE ? COLLATE NOCASE",
                "SELECT COALESCE(endpoint_url, card_url) FROM a2a_agents "
                "WHERE COALESCE(endpoint_url, card_url) = ? COLLATE NOCASE "
                "OR COALESCE(endpoint_url, card_url) LIKE ? COLLATE NOCASE"):
        n = sum(1 for (u,) in conn.execute(sql, (origin, like))
                if _endpoint_authority(u or "") == origin)
        if n >= GATEWAY_MIN_LISTINGS:
            return True
    return False


def folded_survivor(conn, url: str) -> dict | None:
    """The listing an x402 endpoint was folded into, if it was."""
    key = _exact_endpoint(url or "")
    if not key:
        return None
    row = conn.execute(
        "SELECT s.* FROM service_folds f JOIN services s ON s.id=f.survivor_id "
        "WHERE f.absorbed_url=? ORDER BY f.folded_at DESC LIMIT 1", (key,)).fetchone()
    return row_to_dict(row) if row else None


def find_same_origin_service(conn, url: str, pay_to: str | None,
                              exclude_id: int | None = None) -> dict | None:
    """Oldest x402 row on the same origin that advertises the same payTo.

    One origin selling many paid paths is one service: crawlers already list
    it once with its advertised resources. A submission for another path of
    that origin, paid to the same address, belongs to that row rather than a
    new one. Without a payTo match the origin may be a shared host, so no row
    is returned.

    An origin that also hosts several MCP servers or A2A agents
    (is_gateway_origin) keeps one x402 row for each server it mirrors, and a
    submission never joins one of those. It does join a row that a crawl or an
    earlier submission brought and that is paid to the same address: that row
    is the seller's own list of paid paths. Until 2026-12-18 nothing was
    joined on such an origin, and radarbg.com, one seller with 16 MCP servers
    and 1,166 paid paths, got a new listing for every path it submitted. A
    host reviewed as shared by several operators is still left alone.
    """
    pay_to = str(pay_to or "").strip().lower()
    origin = _endpoint_authority(url or "")
    if not pay_to or not origin or _reviewed_shared(conn, origin):
        return None
    for site in _site_origins(origin):
        mirrors_apart = is_gateway_origin(conn, site)
        for row in conn.execute(
                "SELECT * FROM services WHERE (url = ? COLLATE NOCASE OR url LIKE ? "
                "COLLATE NOCASE) ORDER BY id", (site, site + "/%")):
            if exclude_id is not None and int(row["id"]) == int(exclude_id):
                continue
            if _endpoint_authority(row["url"] or "") != site:
                continue
            if mirrors_apart and row["source"] in ("mcp", "a2a"):
                continue
            try:
                pay = json.loads(row["payment"] or "null") or {}
            except (TypeError, ValueError):
                continue
            seen = {str(pay.get("pay_to") or "").strip().lower()} if isinstance(pay, dict) else set()
            for acc in (pay.get("accepts") or []) if isinstance(pay, dict) else []:
                if isinstance(acc, dict):
                    seen.add(str(acc.get("payTo") or acc.get("pay_to") or "").strip().lower())
            if pay_to in seen:
                return row_to_dict(row)
    return None


def resolve_moved_service_slug(conn, slug: str) -> str | None:
    """Current slug for an x402 slug that no longer has its own row.

    Two ways a public link outlives its row: an approval email built the
    "<host>-sub<id>" slug before upsert folded the submission into an existing
    endpoint row, and a merge absorbed a duplicate (its slug is kept as an
    'x402' source on the survivor). Both leave a listing_sources pointer.
    """
    m = re.fullmatch(r".+-sub(\d+)", slug or "")
    # merges record the absorbed slug as source 'x402', id 'x402:<slug>'
    folded = conn.execute(
        "SELECT s.slug FROM service_folds f JOIN services s ON s.id=f.survivor_id "
        "WHERE f.absorbed_slug=?", (slug or "",)).fetchone()
    if folded and folded[0] != slug:
        return folded[0]
    probes = [("x402", "x402:" + (slug or "")), ("x402", slug)]
    if m:
        probes.insert(0, ("submission", "sub:" + m.group(1)))
    for source, source_id in probes:
        row = conn.execute(
            "SELECT s.slug FROM listing_sources ls JOIN services s "
            "ON s.id=ls.listing_id WHERE ls.kind='x402' AND ls.source=? "
            "AND ls.source_id=? ORDER BY ls.first_seen LIMIT 1",
            (source, source_id)).fetchone()
        if row and row[0] != slug:
            return row[0]
    # A submission row folded into the origin's single listing by a merge:
    # its pointer collapsed into the survivor's one 'submission' source, so
    # fall back to the submission's own URL and the only row on that origin.
    if m:
        sub = conn.execute("SELECT payload FROM submissions WHERE id=?",
                           (int(m.group(1)),)).fetchone()
        try:
            sub_url = (json.loads(sub[0]) or {}).get("url") if sub else None
        except (TypeError, ValueError):
            sub_url = None
        origin = _endpoint_authority(sub_url or "")
        if origin:
            rows = [r for r in conn.execute(
                "SELECT slug, url FROM services WHERE url = ? COLLATE NOCASE "
                "OR url LIKE ? COLLATE NOCASE", (origin, origin + "/%"))
                if _endpoint_authority(r[1] or "") == origin]
            if len(rows) == 1 and rows[0][0] != slug:
                return rows[0][0]
    return None


def list_categories(conn):
    rows = conn.execute(
        """SELECT category, COUNT(*) AS n
           FROM services
           WHERE category IS NOT NULL AND category != ''
           GROUP BY category
           ORDER BY n DESC"""
    ).fetchall()
    return [{"category": r["category"], "count": r["n"]} for r in rows]


def save_stats_snapshot(conn, snap: dict) -> None:
    day = time.strftime("%Y-%m-%d", time.gmtime(int(snap["generated_at"])))
    conn.execute(
        "INSERT INTO stats_snapshots(day, generated_at, json) VALUES (?,?,?) "
        "ON CONFLICT(day) DO UPDATE SET generated_at=excluded.generated_at, json=excluded.json",
        (day, int(snap["generated_at"]), json.dumps(snap, separators=(",", ":"))))


def latest_stats_snapshot(conn) -> dict | None:
    try:
        row = conn.execute("SELECT json FROM stats_snapshots ORDER BY day DESC LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        return None
    return json.loads(row[0]) if row else None


def stats_history(conn, days: int = 90) -> list[tuple[str, dict]]:
    """[(day, kpis)] oldest first; only the small KPI block of each snapshot.

    Days before the first stored snapshot come from `stats_kpi_backfill` and
    carry only the metrics that could be rebuilt (each has `"backfill": True`
    at the top level).
    """
    try:
        rows = conn.execute(
            "SELECT day, json_extract(json,'$.kpis') FROM stats_snapshots "
            "ORDER BY day DESC LIMIT ?", (int(days),)).fetchall()
    except sqlite3.OperationalError:
        return []
    out = [(r[0], json.loads(r[1] or "{}")) for r in reversed(rows)]
    if out and len(out) < days:
        first = out[0][0]
        try:
            older = conn.execute(
                "SELECT day, kpis FROM stats_kpi_backfill WHERE day < ? "
                "ORDER BY day DESC LIMIT ?", (first, int(days) - len(out))).fetchall()
        except sqlite3.OperationalError:
            older = []
        out = [(r[0], {**json.loads(r[1] or "{}"), "backfill": True})
               for r in reversed(older)] + out
    return out


def save_kpi_backfill(conn, rows: dict[str, dict], method: str) -> int:
    """Upsert backfilled KPI days; days that have a real snapshot are skipped."""
    real = {r[0] for r in conn.execute("SELECT day FROM stats_snapshots")}
    now = int(time.time())
    old = {r[0]: json.loads(r[1] or "{}") for r in conn.execute(
        "SELECT day, kpis FROM stats_kpi_backfill")}
    keep = []
    for d, k in sorted(rows.items()):
        if d in real:
            continue
        # Merge per protocol and metric: a later run may no longer have the
        # raw probes for an old day, so it must not drop what was rebuilt then.
        merged = {kind: dict(v) for kind, v in old.get(d, {}).items() if isinstance(v, dict)}
        for kind, v in k.items():
            merged.setdefault(kind, {}).update(v)
        keep.append((d, json.dumps(merged, separators=(",", ":")), method, now))
    # Upsert only: raw probes are pruned, so a later run must not drop older days.
    conn.executemany("INSERT INTO stats_kpi_backfill(day, kpis, method, generated_at) "
                     "VALUES (?,?,?,?) ON CONFLICT(day) DO UPDATE SET kpis=excluded.kpis, "
                     "method=excluded.method, generated_at=excluded.generated_at", keep)
    return len(keep)


def stats(conn):
    cur = conn.cursor()
    total, last_probe_at = cur.execute("SELECT COUNT(*), MAX(health_checked) FROM services").fetchone()
    healthy = cur.execute("SELECT COUNT(*) AS n FROM services WHERE health='ok'").fetchone()["n"]
    by_chain_rows = cur.execute("SELECT chains FROM services WHERE chains IS NOT NULL").fetchall()
    chains = {}
    for r in by_chain_rows:
        try:
            for c in json.loads(r["chains"]):
                chains[c] = chains.get(c, 0) + 1
        except Exception:
            pass
    return {"total": total, "healthy": healthy, "by_chain": chains, "last_probe_at": last_probe_at}


def record_crawl_start(conn, source):
    cur = conn.execute(
        "INSERT INTO crawl_runs (source, started_at, status) VALUES (?, ?, 'running')",
        (source, int(time.time())),
    )
    conn.commit()
    return int(cur.lastrowid)


def log_tool_call(conn, tool, args=None, result_n=None, result_slug=None,
                  client_name=None, client_ip=None):
    conn.execute(
        "INSERT INTO tool_calls (ts, tool, args, result_n, result_slug, "
        "client_name, client_ip) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (int(time.time()), tool, _to_json(args) if args is not None else None,
         result_n, result_slug, client_name, client_ip),
    )
    conn.commit()


def bump_mcp_method(conn, method, day=None, n=1):
    """Increment the daily counter for an MCP JSON-RPC method seen at the
    /mcp-discovery entry. Lightweight telemetry: bounded rows (days x methods),
    no per-request row growth. Caller commits (via writer())."""
    if not method:
        return
    if day is None:
        day = time.strftime("%Y-%m-%d", time.gmtime())
    conn.execute(
        "INSERT INTO mcp_method_stats (day, method, n) VALUES (?, ?, ?) "
        "ON CONFLICT(day, method) DO UPDATE SET n = n + excluded.n",
        (day, str(method)[:64], int(n)),
    )


_CLIENT_SEEN_TTL = 86400.0


def remember_mcp_client(conn, ip, name):
    """Associate an MCP clientInfo name with a peer IP.

    The stateless transport hands us clientInfo on `initialize` and nothing on
    the `tools/call` that follows, so the link is kept here instead of in the
    session. Rows expire, keeping the table at roughly one row per active peer.
    Caller commits (via writer())."""
    if not ip or not name:
        return
    now = time.time()
    conn.execute(
        "INSERT INTO mcp_client_seen (ip, client_name, ts) VALUES (?, ?, ?) "
        "ON CONFLICT(ip) DO UPDATE SET client_name = excluded.client_name, "
        "ts = excluded.ts",
        (str(ip)[:64], str(name)[:128], now),
    )
    conn.execute("DELETE FROM mcp_client_seen WHERE ts < ?", (now - _CLIENT_SEEN_TTL,))


def recent_mcp_client(conn, ip, max_age=_CLIENT_SEEN_TTL):
    """Best-guess clientInfo name last seen from `ip`. Shared NAT can mislabel."""
    if not ip:
        return None
    row = conn.execute(
        "SELECT client_name, ts FROM mcp_client_seen WHERE ip = ?", (str(ip)[:64],)
    ).fetchone()
    if row is None or (time.time() - (row[1] or 0)) > max_age:
        return None
    return row[0] or None


def log_page_view(conn, kind, slug, ref=None, client_ip=None, ua=None):
    """Record a real-browser detail-page view (fired by a JS beacon, so bots
    that don't execute JS never reach here)."""
    conn.execute(
        "INSERT INTO page_views (ts, kind, slug, ref, client_ip, ua) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (int(time.time()), kind, slug, ref, client_ip, ua),
    )
    conn.commit()


def hit_rate_limit(conn, key: str, limit: int, window_seconds: int,
                   now: int | None = None) -> dict:
    """Increment a fixed-window counter and return the rate-limit state."""
    now = int(time.time() if now is None else now)
    limit = int(limit)
    window_seconds = max(1, int(window_seconds))
    window_start = now - (now % window_seconds)
    reset_at = window_start + window_seconds
    if limit <= 0:
        return {
            "allowed": True,
            "limit": limit,
            "remaining": None,
            "reset_at": reset_at,
            "retry_after": 0,
        }

    # Keep the table small without doing expensive maintenance on every row.
    conn.execute(
        "DELETE FROM rate_limits WHERE updated_at < ?",
        (now - max(86400 * 7, window_seconds * 2),),
    )
    row = conn.execute(
        "SELECT count FROM rate_limits WHERE key=? AND window_start=?",
        (key, window_start),
    ).fetchone()
    current = int(row["count"] if row else 0)
    if current >= limit:
        return {
            "allowed": False,
            "limit": limit,
            "remaining": 0,
            "reset_at": reset_at,
            "retry_after": max(1, reset_at - now),
        }

    new_count = current + 1
    if row:
        conn.execute(
            "UPDATE rate_limits SET count=?, updated_at=? WHERE key=? AND window_start=?",
            (new_count, now, key, window_start),
        )
    else:
        conn.execute(
            "INSERT INTO rate_limits (key, window_start, count, updated_at) VALUES (?, ?, ?, ?)",
            (key, window_start, new_count, now),
        )
    return {
        "allowed": True,
        "limit": limit,
        "remaining": max(0, limit - new_count),
        "reset_at": reset_at,
        "retry_after": 0,
    }


def record_crawl_finish(conn, run_id, added, updated, errors=(), status="ok"):
    err_text = "\n".join(errors) if errors else None
    conn.execute(
        "UPDATE crawl_runs SET finished_at=?, added=?, updated=?, errors=?, status=? WHERE id=?",
        (int(time.time()), added, updated, err_text, status, run_id),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Submissions (P3-3): self-service service registration via MCP `register`.
# The HTTP /api/v1/submit endpoint also lands here. payload is opaque JSON.
# ---------------------------------------------------------------------------

def _canonical_origin(url: str) -> str | None:
    """Return scheme://host (lowercased) — used to dedup near-identical URLs."""
    key = exact_endpoint(url)
    if not key:
        return None
    parsed = urlparse(key)
    return "%s://%s" % (parsed.scheme, parsed.netloc)


def _canonical_endpoint(url: str) -> str | None:
    """scheme://host/path (lowercased host, trailing slash trimmed).

    The dedup key is the endpoint, not the origin: one provider commonly sells
    several paid endpoints under the same domain, and each is its own service.
    """
    return _exact_endpoint(url or "") or None


class RetiredListingError(ValueError):
    def __init__(self, retirement):
        self.retirement = dict(retirement)
        super().__init__("listing retired: %s/%s" % (
            self.retirement.get("kind"), self.retirement.get("slug")))


# Why a listing was retired. The code is what reports and filters use; the
# free-text reason stays as the public note. Add a code here before using it.
RETIREMENT_REASONS = {
    "tunnel_unstable": "Temporary tunnel address that changes on restart or is no longer reachable",
    "duplicate": "Duplicate of another listing for the same service",
    "superseded": "Replaced by another listing for the same service (new address or owner replacement)",
    "owner_withdrawn": "Withdrawn by its verified operator",
    "owner_removal_request": "Removed at the operator's request",
    "service_discontinued": "The service was shut down or no longer serves requests",
    "not_a_service": "Not a callable service of this kind",
    "other": "Other",
}


def retirement_reason_code(code) -> str:
    code = str(code or "").strip()
    if code not in RETIREMENT_REASONS:
        raise ValueError("unknown retirement reason code: %r (one of %s)"
                         % (code, ", ".join(RETIREMENT_REASONS)))
    return code


def _legacy_retirement_code(reason: str, actor: str) -> str:
    """Code for a retirement recorded before codes existed (one-time backfill)."""
    text = (reason or "").lower()
    actor = (actor or "").lower()
    if "migration" in text:
        return "superseded"
    if actor.startswith("auto:stale-tunnel") or "tunnel" in text or "hostc.app" in text:
        return "tunnel_unstable"
    if text.startswith("withdrawn by verified operator"):
        return "owner_withdrawn"
    if text == "owner_removal_request" or "requested removal" in text and "retired" not in text:
        return "owner_removal_request"
    if ("discontinued" in text or "maintenance" in text or "has been retired" in text
            or "no longer serve" in text or "is disabled" in text):
        return "service_discontinued"
    if "not a separate" in text:
        return "not_a_service"
    if ("replaced by" in text or "superseded by" in text and "duplicate" not in text
            or "migration" in text or "now runs at" in text):
        return "superseded"
    if "duplicate" in text or "obsolete" in text or "listing removed; the direct" in text:
        return "duplicate"
    return "other"


_RETIREMENT_TABLES = {
    "x402": ("services", ("url", "mcp_url")),
    "mcp": ("mcp_servers", ("endpoint_url",)),
    "a2a": ("a2a_agents", ("endpoint_url", "card_url")),
}


def _retirement_urls(kind: str, row: dict) -> list[str]:
    if kind not in _RETIREMENT_TABLES:
        raise ValueError("unknown listing kind: %s" % kind)
    values = []
    for column in _RETIREMENT_TABLES[kind][1]:
        value = str(row.get(column) or "").strip()
        if value and value not in values:
            values.append(value)
    return values


def _privacy_secret() -> bytes:
    # The key now only signs claim-invitation digests (claim_invites._secret).
    value = os.getenv("PRIVACY_SUPPRESSION_KEY")
    if not value:
        raise RuntimeError("PRIVACY_SUPPRESSION_KEY is not set")
    return value.encode("utf-8")


_PRIVACY_KEY_META = "privacy_suppression_key_id"
_PRIVACY_KEY_SENTINEL = b"agent-tools.cloud privacy suppression key v1"


def _privacy_key_id() -> str:
    return hmac.new(
        _privacy_secret(), _PRIVACY_KEY_SENTINEL, hashlib.sha256
    ).hexdigest()


def bind_privacy_suppression_key(conn) -> str:
    """Bind the configured key to this DB, or reject a mismatched key."""
    key_id = _privacy_key_id()
    row = conn.execute("SELECT value FROM meta WHERE key=?",
                       (_PRIVACY_KEY_META,)).fetchone()
    if row is not None:
        if not hmac.compare_digest(str(row[0] or ""), key_id):
            raise RuntimeError("PRIVACY_SUPPRESSION_KEY does not match this database")
        return key_id
    conn.execute(
        "INSERT INTO meta(key,value,updated_at) VALUES(?,?,?)",
        (_PRIVACY_KEY_META, key_id, int(time.time())),
    )
    return key_id


def _verify_privacy_suppression_key(conn) -> None:
    row = conn.execute("SELECT value FROM meta WHERE key=?",
                       (_PRIVACY_KEY_META,)).fetchone()
    if row is None:
        raise RuntimeError("the key is not bound to this database")
    if not hmac.compare_digest(str(row[0] or ""), _privacy_key_id()):
        raise RuntimeError("PRIVACY_SUPPRESSION_KEY does not match this database")


# An operator asking to be removed means the address stays off the directory in
# every form; other retirements only stop their own kind from re-adding the row.
_ADDRESS_BLOCKS_EVERY_KIND = ("owner_removal_request", "owner_withdrawn")


def find_active_retirement(conn, kind: str, slug: str | None = None,
                           urls=()):
    if kind not in _RETIREMENT_TABLES:
        raise ValueError("unknown listing kind: %s" % kind)
    if slug:
        row = conn.execute(
            "SELECT * FROM retired_listings WHERE status='active' AND kind=? "
            "AND lower(slug)=lower(?) ORDER BY retired_at DESC LIMIT 1",
            (kind, str(slug).strip())).fetchone()
        if row is not None:
            return row
    normalized = sorted({key for value in urls
                         if (key := _canonical_endpoint(str(value or "")))})
    if not normalized:
        return None
    marks = ",".join("?" * len(normalized))
    every_kind = ",".join("?" * len(_ADDRESS_BLOCKS_EVERY_KIND))
    candidates = conn.execute(
        "SELECT r.id, r.reason_code FROM retired_listings r WHERE r.status='active' "
        "AND (r.kind=? OR r.reason_code IN (%s)) AND EXISTS (SELECT 1 FROM "
        "retired_listing_urls u WHERE u.retirement_id=r.id AND u.normalized_url IN (%s)) "
        "ORDER BY r.retired_at DESC" % (every_kind, marks),
        [kind, *_ADDRESS_BLOCKS_EVERY_KIND, *normalized]).fetchall()
    for retirement_id, reason_code in candidates:
        if reason_code != "owner_removal_request":
            matched = [url for (url,) in conn.execute(
                "SELECT normalized_url FROM retired_listing_urls WHERE retirement_id=? "
                "AND normalized_url IN (%s)" % marks, [retirement_id, *normalized])]
            # An address that a live listing still uses belongs to that listing: what a
            # duplicate shared with its survivor, or a withdrawn listing with another one of
            # its owner. Blocking it freezes that listing.
            if all(_url_in_live_use(conn, kind, url) for url in matched):
                continue
        return conn.execute("SELECT * FROM retired_listings WHERE id=?",
                            (retirement_id,)).fetchone()
    return None


def _url_in_live_use(conn, kind: str, url: str) -> bool:
    table, columns = _RETIREMENT_TABLES[kind]
    for column in columns:
        if conn.execute("SELECT 1 FROM %s WHERE %s=? LIMIT 1" % (table, column),
                        (url,)).fetchone():
            return True
    # Rows stored before write-time canonicalization.
    clauses, params = [], []
    for column in columns:
        clause, clause_params = _authority_prefix(column, url)
        clauses.append(clause)
        params.extend(clause_params)
    rows = conn.execute("SELECT %s FROM %s WHERE %s" % (", ".join(columns), table,
                                                       " OR ".join(clauses)), params)
    return any(_canonical_endpoint(value or "") == url for row in rows for value in row)


def get_retired_listing(conn, kind: str, slug: str):
    row = conn.execute(
        "SELECT * FROM retired_listings WHERE status='active' AND kind=? "
        "AND lower(slug)=lower(?) ORDER BY retired_at DESC LIMIT 1",
        (kind, slug)).fetchone()
    if row is None:
        return None
    out = dict(row)
    try:
        out["snapshot"] = json.loads(out.get("snapshot") or "{}")
    except (TypeError, json.JSONDecodeError):
        out["snapshot"] = {}
    return out


def assert_listing_not_retired(conn, kind: str, row: dict) -> None:
    retired = find_active_retirement(
        conn, kind, row.get("slug"), _retirement_urls(kind, row))
    if retired is not None:
        raise RetiredListingError(retired)
    if row.get("source") and row.get("source_id"):
        identity_hash = hashlib.sha256(str(row["source_id"]).encode()).hexdigest()
        retired = conn.execute(
            "SELECT retired_listings.* FROM owner_retired_sources sources "
            "JOIN retired_listings ON retired_listings.id=sources.retirement_id "
            "WHERE retired_listings.status='active' AND sources.kind=? AND sources.source=? "
            "AND sources.identity_hash=? LIMIT 1", (kind, row["source"], identity_hash)).fetchone()
        if retired is not None:
            raise RetiredListingError(retired)


def _listing_snapshot(conn, kind: str, row) -> dict:
    listing_id = int(row["id"])
    sources = [dict(r) for r in conn.execute(
        "SELECT * FROM listing_sources WHERE kind=? AND listing_id=?",
        (kind, listing_id))]
    edits = [dict(r) for r in conn.execute(
        "SELECT * FROM listing_edits WHERE kind=? AND listing_id=?",
        (kind, listing_id))]
    snapshot = {"row": dict(row), "sources": sources, "edits": edits}
    if kind == "x402":
        snapshot["paytos"] = [dict(r) for r in conn.execute(
            "SELECT * FROM service_paytos WHERE service_id=?", (listing_id,))]
        snapshot["health_history"] = [dict(r) for r in conn.execute(
            "SELECT * FROM health_history WHERE service_id=?", (listing_id,))]
    elif kind == "mcp":
        snapshot["health_history"] = [dict(r) for r in conn.execute(
            "SELECT * FROM mcp_health_history WHERE server_id=?", (listing_id,))]
    return snapshot


def record_retirement_snapshot(conn, kind: str, snapshot: dict, reason: str,
                               actor: str, requested_by: str | None = None,
                               request_email: str | None = None,
                               submission_id: int | None = None, *,
                               reason_code: str) -> dict:
    reason_code = retirement_reason_code(reason_code)
    # A process that started before the column existed still records the code.
    _migrate_retirement_reason_codes(conn)
    row = dict(snapshot.get("row") or {})
    slug = str(row.get("slug") or "").strip()
    if kind not in _RETIREMENT_TABLES or not slug:
        raise ValueError("retirement snapshot needs a known kind and slug")
    urls = _retirement_urls(kind, row)
    original_url = urls[0] if urls else None
    normalized_url = _canonical_endpoint(original_url) if original_url else None
    now = int(time.time())
    conn.execute(
        "INSERT INTO retired_listings(kind,slug,name,original_url,normalized_url,"
        "reason,reason_code,requested_by,request_email,submission_id,snapshot,status,"
        "retired_at,retired_by,restored_at,restored_by) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?, 'active',?,?,NULL,NULL) "
        "ON CONFLICT(kind,slug) DO UPDATE SET "
        "name=excluded.name,original_url=excluded.original_url,"
        "normalized_url=excluded.normalized_url,reason=excluded.reason,"
        "reason_code=excluded.reason_code,"
        "requested_by=excluded.requested_by,request_email=excluded.request_email,"
        "submission_id=excluded.submission_id,snapshot=excluded.snapshot,"
        "status='active',retired_at=excluded.retired_at,retired_by=excluded.retired_by,"
        "restored_at=NULL,restored_by=NULL",
        (kind, slug, row.get("name"), original_url, normalized_url, reason,
         reason_code, requested_by, request_email, submission_id,
         json.dumps(snapshot, ensure_ascii=False, default=str), now, actor))
    retirement_id = conn.execute(
        "SELECT id FROM retired_listings WHERE kind=? AND slug=?",
        (kind, slug)).fetchone()[0]
    conn.execute("DELETE FROM retired_listing_urls WHERE retirement_id=?",
                 (retirement_id,))
    for original in urls:
        normalized = _canonical_endpoint(original)
        if normalized:
            conn.execute(
                "INSERT OR IGNORE INTO retired_listing_urls"
                "(retirement_id,normalized_url,original_url) VALUES(?,?,?)",
                (retirement_id, normalized, original))
    conn.execute(
        "INSERT INTO listing_retirement_events"
        "(retirement_id,action,actor,note,created_at) VALUES(?,?,?,?,?)",
        (retirement_id, "retire", actor, reason, now))
    return dict(conn.execute(
        "SELECT * FROM retired_listings WHERE id=?", (retirement_id,)).fetchone())


def retire_listing(conn, kind: str, slug: str, reason: str, actor: str,
                   requested_by: str | None = None,
                   request_email: str | None = None,
                   submission_id: int | None = None, *,
                   reason_code: str) -> dict:
    reason_code = retirement_reason_code(reason_code)
    if kind not in _RETIREMENT_TABLES:
        raise ValueError("unknown listing kind: %s" % kind)
    table = _RETIREMENT_TABLES[kind][0]
    row = conn.execute("SELECT * FROM %s WHERE slug=?" % table, (slug,)).fetchone()
    if row is None:
        existing = get_retired_listing(conn, kind, slug)
        if existing is not None:
            return existing
        raise ValueError("listing not found: %s/%s" % (kind, slug))
    snapshot = _listing_snapshot(conn, kind, row)
    retired = record_retirement_snapshot(
        conn, kind, snapshot, reason, actor, requested_by, request_email,
        submission_id, reason_code=reason_code)
    listing_id = int(row["id"])
    conn.execute("DELETE FROM listing_sources WHERE kind=? AND listing_id=?",
                 (kind, listing_id))
    conn.execute("DELETE FROM listing_edits WHERE kind=? AND listing_id=?",
                 (kind, listing_id))
    if kind == "x402":
        conn.execute("DELETE FROM health_history WHERE service_id=?", (listing_id,))
        conn.execute("DELETE FROM service_paytos WHERE service_id=?", (listing_id,))
    elif kind == "mcp":
        conn.execute("DELETE FROM mcp_health_history WHERE server_id=?", (listing_id,))
    conn.execute("DELETE FROM %s WHERE id=?" % table, (listing_id,))
    if submission_id is not None:
        conn.execute(
            "UPDATE submissions SET status='retired', note=?, reviewed_at=? WHERE id=?",
            (reason, int(time.time()), submission_id))
    return retired


def unlist_listing(conn, kind: str, slug: str, state: str, verdict: str, reason: str) -> int:
    """Take a listing off the directory without a takedown record. Its address stays in
    intake_candidates as `state` ("rejected", or "unreachable" to be looked at again after a week),
    so a source proposing it again is handled like any reviewed proposal."""
    if state not in ("rejected", "unreachable"):
        raise ValueError("unlist state must be rejected or unreachable")
    table = _RETIREMENT_TABLES[kind][0]
    row = conn.execute("SELECT * FROM %s WHERE slug=?" % table, (slug,)).fetchone()
    if row is None:
        raise ValueError("listing not found: %s/%s" % (kind, slug))
    row = dict(row)
    listing_id = int(row["id"])
    now = int(time.time())
    address = intake_address(kind, row)
    if address:
        sources = [list(s) for s in conn.execute(
            "SELECT source,source_id,source_url FROM listing_sources WHERE kind=? AND listing_id=? "
            "ORDER BY first_seen LIMIT 50", (kind, listing_id))] or [
            [row.get("source"), row.get("source_id"), row.get("source_url")]]
        conn.execute(
            "INSERT INTO intake_candidates(kind,address,source,source_id,row_json,sources_json,state,verdict,"
            "reason,first_seen,last_seen,reviewed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(kind,address) DO UPDATE SET state=excluded.state,verdict=excluded.verdict,"
            "reason=excluded.reason,listing_id=NULL,reviewed_at=excluded.reviewed_at",
            (kind, address, row.get("source"), row.get("source_id"),
             _intake_payload({k: v for k, v in row.items() if k != "id"}, now), json.dumps(sources),
             state, verdict, reason[:300], now, now, now))
    conn.execute("DELETE FROM listing_sources WHERE kind=? AND listing_id=?", (kind, listing_id))
    conn.execute("DELETE FROM listing_edits WHERE kind=? AND listing_id=?", (kind, listing_id))
    if kind == "x402":
        conn.execute("DELETE FROM health_history WHERE service_id=?", (listing_id,))
        conn.execute("DELETE FROM service_paytos WHERE service_id=?", (listing_id,))
    elif kind == "mcp":
        conn.execute("DELETE FROM mcp_health_history WHERE server_id=?", (listing_id,))
    conn.execute("DELETE FROM %s WHERE id=?" % table, (listing_id,))
    return listing_id


def restore_retired_listing(conn, kind: str, slug: str, actor: str,
                            note: str | None = None) -> dict:
    retired = get_retired_listing(conn, kind, slug)
    if retired is None:
        raise ValueError("active retirement not found: %s/%s" % (kind, slug))
    snapshot = retired.get("snapshot") or {}
    row = dict(snapshot.get("row") or {})
    if not row:
        raise ValueError("retirement snapshot is empty")
    table = _RETIREMENT_TABLES[kind][0]
    columns = {r[1] for r in conn.execute("PRAGMA table_info(%s)" % table)}
    values = {key: value for key, value in row.items() if key in columns}
    original_id = values.get("id")
    if original_id is not None and conn.execute(
            "SELECT 1 FROM %s WHERE id=?" % table, (original_id,)).fetchone():
        values.pop("id", None)
    names = list(values)
    conn.execute(
        "INSERT INTO %s(%s) VALUES(%s)" % (
            table, ",".join(names), ",".join("?" * len(names))),
        [values[name] for name in names])
    listing_id = values.get("id") or conn.execute(
        "SELECT id FROM %s WHERE slug=?" % table, (slug,)).fetchone()[0]
    for source in snapshot.get("sources") or []:
        conn.execute(
            "INSERT OR REPLACE INTO listing_sources"
            "(kind,listing_id,source,source_id,source_url,first_seen,last_seen) "
            "VALUES(?,?,?,?,?,?,?)",
            (kind, listing_id, source.get("source"), source.get("source_id"),
             source.get("source_url"), source.get("first_seen"),
             source.get("last_seen")))
    for edit in snapshot.get("edits") or []:
        conn.execute(
            "INSERT INTO listing_edits"
            "(kind,listing_id,user_id,ownership_id,field,old_value,new_value,applied_at,via) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (kind, listing_id, edit.get("user_id"), edit.get("ownership_id"),
             edit.get("field"), edit.get("old_value"), edit.get("new_value"),
             edit.get("applied_at"), edit.get("via")))
    if kind == "x402":
        for payto in snapshot.get("paytos") or []:
            conn.execute(
                "INSERT OR REPLACE INTO service_paytos"
                "(service_id,chain,address,first_seen,last_seen) VALUES(?,?,?,?,?)",
                (listing_id, payto.get("chain"), payto.get("address"),
                 payto.get("first_seen"), payto.get("last_seen")))
        for history in snapshot.get("health_history") or []:
            conn.execute(
                "INSERT INTO health_history(service_id,checked_at,status,latency_ms,http_status) "
                "VALUES(?,?,?,?,?)",
                (listing_id, history.get("checked_at"), history.get("status"),
                 history.get("latency_ms"), history.get("http_status")))
    elif kind == "mcp":
        for history in snapshot.get("health_history") or []:
            conn.execute(
                "INSERT INTO mcp_health_history(server_id,checked_at,status,latency_ms) "
                "VALUES(?,?,?,?)",
                (listing_id, history.get("checked_at"), history.get("status"),
                 history.get("latency_ms")))
    now = int(time.time())
    conn.execute(
        "UPDATE retired_listings SET status='restored',restored_at=?,restored_by=? "
        "WHERE id=?", (now, actor, retired["id"]))
    conn.execute(
        "INSERT INTO listing_retirement_events"
        "(retirement_id,action,actor,note,created_at) VALUES(?,?,?,?,?)",
        (retired["id"], "restore", actor, note, now))
    if retired.get("submission_id") is not None:
        conn.execute(
            "UPDATE submissions SET status='approved', note=?, reviewed_at=? WHERE id=?",
            (note or "Restored by staff", now, retired["submission_id"]))
    return dict(conn.execute("SELECT * FROM %s WHERE id=?" % table,
                             (listing_id,)).fetchone())


def list_retirements(conn, status: str | None = "active") -> list[dict]:
    if status is None:
        rows = conn.execute(
            "SELECT * FROM retired_listings ORDER BY retired_at DESC").fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM retired_listings WHERE status=? ORDER BY retired_at DESC",
            (status,)).fetchall()
    return [dict(row) for row in rows]


def find_service_by_url(conn, url: str) -> dict | None:
    """Best-effort lookup: a services row registering this exact endpoint,
    or the listing it was folded into."""
    row = _find_exact_endpoint_row(
        conn, "services", ("url", "mcp_url"), url
    )
    return row_to_dict(row) if row else folded_survivor(conn, url)


def find_service_by_primary_url(conn, url: str) -> dict | None:
    """Find only a paid service URL (or the listing it was folded into);
    protocol aliases are not paid identity."""
    row = _find_exact_endpoint_row(conn, "services", ("url",), url)
    return row_to_dict(row) if row else folded_survivor(conn, url)


def find_owner_locked_listing(conn, kind: str, url: str | None = None,
                              slug: str | None = None,
                              alternate_url: str | None = None) -> dict | None:
    """Return an owner-verified listing at an exact protocol endpoint.

    `slug` remains in the call signature for compatibility and response links;
    it is not an endpoint identity and must never authorize or lock a row.
    """
    table, columns = {
        "x402": ("services", ("url",)),
        "mcp": ("mcp_servers", ("endpoint_url",)),
        "a2a": ("a2a_agents", ("card_url", "endpoint_url")),
    }[kind]
    keys = {
        key for value in (url, alternate_url)
        if (key := _exact_endpoint(value or ""))
    }
    if not keys:
        return None
    exact_clauses = []
    exact_params = []
    for column in columns:
        for key in keys:
            exact_clauses.append("%s=?" % column)
            exact_params.append(key)
    row = conn.execute(
        "SELECT * FROM %s WHERE owner_verified=1 AND (%s) ORDER BY id LIMIT 1"
        % (table, " OR ".join(exact_clauses)), exact_params,
    ).fetchone()
    if row is not None:
        if kind == "x402":
            return row_to_dict(row)
        if kind == "mcp":
            return mcp_row_to_dict(row)
        return a2a_row_to_dict(row)

    # Compatibility for owner rows stored before write-time canonicalization.
    authorities = {_endpoint_authority(key): key for key in keys}
    url_clauses = []
    url_params = []
    for column in columns:
        for key in authorities.values():
            clause, clause_params = _authority_prefix(column, key)
            url_clauses.append(clause)
            url_params.extend(clause_params)
    where = " OR ".join(url_clauses)
    params = url_params
    row = next((candidate for candidate in conn.execute(
        "SELECT * FROM %s WHERE owner_verified=1 AND (%s) ORDER BY id"
        % (table, where), params
    ) if any(
        _exact_endpoint(candidate[column] or "") in keys
        for column in columns
    )), None)
    if row is None:
        return None
    if kind == "x402":
        return row_to_dict(row)
    if kind == "mcp":
        return mcp_row_to_dict(row)
    return a2a_row_to_dict(row)


def endpoint_owner_locked(conn, kind: str, url: str,
                          slug: str | None = None) -> bool:
    if not url:
        return False
    return find_owner_locked_listing(conn, kind, url, slug) is not None


def count_recent_submissions(conn, client_ip: str | None,
                             since_seconds: int = 86400) -> int:
    """Count pending submissions from `client_ip` in the last N seconds.

    Uses json_extract on the payload — we store client_ip inside the payload
    JSON so we don't need a schema change.
    """
    if not client_ip:
        return 0
    cutoff = int(time.time()) - since_seconds
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM submissions "
        "WHERE created_at >= ? AND status = 'pending' "
        "AND json_extract(payload, '$._client_ip') = ?",
        (cutoff, client_ip),
    ).fetchone()
    return int(row["n"] if row else 0)


def find_pending_submission(conn, url: str) -> dict | None:
    """Return a pending submission with the same canonical origin, if any."""
    origin = _canonical_origin(url)
    if not origin:
        return None
    rows = conn.execute(
        "SELECT id, payload, created_at FROM submissions "
        "WHERE status IN ('pending', 'queued') ORDER BY id DESC"
    ).fetchall()
    for row in rows:
        try:
            payload = json.loads(row["payload"])
        except (TypeError, json.JSONDecodeError):
            continue
        if (_canonical_origin(payload.get("url") or "") == origin):
            return dict(row)
    return None


def create_submission(conn, payload: dict) -> int:
    """Insert a submission row. payload is stored verbatim as JSON."""
    cur = conn.execute(
        "INSERT INTO submissions (payload, status, created_at) "
        "VALUES (?, 'pending', ?)",
        (json.dumps(payload, ensure_ascii=False), int(time.time())),
    )
    conn.commit()
    return int(cur.lastrowid)


def list_submissions(conn, status: str = "pending", limit: int = 50) -> list[dict]:
    rows = conn.execute(
        "SELECT id, payload, status, note, created_at, reviewed_at "
        "FROM submissions WHERE status = ? "
        "ORDER BY id DESC LIMIT ?",
        (status, limit),
    ).fetchall()
    out: list[dict] = []
    for r in rows:
        d = dict(r)
        try:
            d["payload"] = json.loads(d["payload"])
        except Exception:
            pass
        out.append(d)
    return out


def mark_submission(conn, sub_id: int, status: str, note: str | None = None):
    conn.execute(
        "UPDATE submissions SET status=?, note=?, reviewed_at=? WHERE id=?",
        (status, note, int(time.time()), sub_id),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# A2A agents (P0): separate table from `services`. Lifecycle, health probe
# and schema differ from x402 services, so we never merge them; the unified
# resource search (P1) is a read-time union instead.
# ---------------------------------------------------------------------------

_A2A_COLS = [
    "slug", "name", "description", "provider_name", "provider_url",
    "card_url", "endpoint_url", "homepage_url", "documentation_url",
    "protocol_version", "preferred_transport",
    "skills", "skill_names", "capabilities",
    "default_input_modes", "default_output_modes", "auth_schemes",
    "x402_supported", "price_hint_usd", "payto",
    "source", "source_id",
    "health", "health_checked", "latency_ms",
    "last_seen", "last_success_at", "confidence",
    "created_at", "updated_at",
]

_A2A_JSON_COLS = (
    "skills", "capabilities", "default_input_modes",
    "default_output_modes", "auth_schemes",
)


def a2a_row_to_dict(row) -> dict:
    d = dict(row)
    for k in _A2A_JSON_COLS:
        if d.get(k):
            try:
                d[k] = json.loads(d[k])
            except (TypeError, json.JSONDecodeError):
                pass
    if "links" in d:
        d["links"] = stored_links(d["links"])
    if isinstance(d.get("x402_quote"), str):
        d["x402_quote"] = json.loads(d["x402_quote"])
    _sf = _safety_mark(d.get("name"), d.get("description"), d.get("skill_names"))
    if _sf:
        d["safety"] = _sf
    raw = d.pop("readiness_json", None)
    if raw:
        try:
            from . import listing_readiness
            d["readiness"] = listing_readiness.apply_age_decay(json.loads(raw))
        except (TypeError, json.JSONDecodeError):
            pass
    return d


def a2a_skill_names(skills) -> str | None:
    """Flat text of skill ids/names/descriptions/tags, for FTS."""
    names: list[str] = []
    if isinstance(skills, list):
        for sk in skills:
            if isinstance(sk, dict):
                for key in ("name", "id", "description"):
                    v = sk.get(key)
                    if v:
                        names.append(str(v))
                tags = sk.get("tags")
                if isinstance(tags, list):
                    names.extend(str(t) for t in tags)
            elif sk:
                names.append(str(sk))
    return " ".join(names) if names else None


# Fields an owner-verified A2A listing takes from its own live Agent Card.
# upsert_a2a_agent leaves owner-verified rows alone (a crawled third-party
# copy must not overwrite them), so without this their skills froze at
# claim time. Endpoint, card URL, slug and x402 fields are never touched here.
OWNED_CARD_FIELDS = (
    "name", "description", "provider_name", "provider_url", "homepage_url",
    "documentation_url", "protocol_version", "preferred_transport", "skills",
    "capabilities", "default_input_modes", "default_output_modes", "auth_schemes",
)


def owned_card_refresh(existing, card_row: dict, declared=()) -> dict:
    """Column values to store for an owner-verified listing from its own card.

    Only when the card (served from the listing's own card URL) still declares
    the stored endpoint. Fields the owner corrected by hand stay as they are;
    unchanged and empty card values are left out.
    """
    stored = _exact_endpoint(existing["endpoint_url"] or "")
    endpoints = {_exact_endpoint(u) for u in (card_row.get("endpoint_url"), *declared)
                 if isinstance(u, str) and u}
    if not stored or stored not in endpoints:
        return {}
    try:
        edited = set(json.loads(existing["owner_edited"] or "[]"))
    except (TypeError, ValueError):
        edited = set(OWNED_CARD_FIELDS)
    out = {}
    for field in OWNED_CARD_FIELDS:
        if field in edited:
            continue
        value = card_row.get(field)
        if field in PLAIN_TEXT_FIELDS:
            value = plain_text(value)
        if value in (None, "", [], {}):
            continue
        value = _to_json(value) if field in _A2A_JSON_COLS else value
        if value != existing[field]:
            out[field] = value
    if "skills" in out:
        out["skill_names"] = a2a_skill_names(card_row.get("skills"))
    return out


def card_address_blocker(listing: dict, new: str, taken: dict, refused: dict) -> str | None:
    """Why an A2A listing may not move to `new`, the address its own card names now; None when it may.
    `taken` maps listed endpoint and card addresses to their listing id. `refused` maps the addresses the
    intake review turned down to None, and those it recorded as some listing's old address to that listing's
    id (a listing may go back to an address of its own)."""
    key = _exact_endpoint(new or "")
    if not key:
        return "not an address"
    if same_listing_address(key, listing["endpoint_url"] or ""):
        return "same address"
    if int(listing["owner_verified"] or 0) or (listing["owner_edited"] or "[]") != "[]":
        return "claimed or owner-edited"
    forms = _slash_variants(key)
    if any(taken.get(form) not in (None, listing["id"]) for form in forms):
        return "another listing is at that address"
    if any(form in refused and refused[form] != listing["id"] for form in forms):
        return "the review refused that address"
    return None


def follow_card_address(conn, listing_id: int, stored: str, new: str, now: int | None = None) -> str:
    """Move an A2A listing to the address its own card names now (2026-12-15); "moved", or why not.

    For the daily health check, which has read the card from the listing's own card address, found that it no
    longer names `stored`, and got an answer at `new`. Until then a listing kept its first address for good:
    169 listed an address their card had dropped, 57 of them one that no longer worked while the card's did.

    The intake candidate at the old address becomes "redirected" to this listing, so a source that still names
    the old address keeps the stored one (intake_hold) instead of moving the listing back. A candidate waiting
    at the new address is settled as approved. wellknown.network identities attached to the listing get the
    old address recorded as covered by it (wellknown_binding.cover_left_address), so their next report of the
    old address is not held for review."""
    now = int(now or time.time())
    row = conn.execute("SELECT id, name, endpoint_url, card_url, source, source_id, owner_verified, owner_edited, "
                       "created_at FROM a2a_agents WHERE id=?", (int(listing_id),)).fetchone()
    if row is None or (row["endpoint_url"] or "") != (stored or ""):
        return "changed meanwhile"
    key = _exact_endpoint(new or "")
    if not key:
        return "not an address"
    forms = _slash_variants(key)
    other = _find_exact_endpoint_row(conn, "a2a_agents", ("endpoint_url", "card_url"), key, exclude_id=row["id"])
    taken = {key: int(other["id"])} if other is not None else {}
    at_new = conn.execute("SELECT id, address, state, listing_id FROM intake_candidates WHERE kind='a2a' "
                          "AND address IN (%s)" % ",".join("?" * len(forms)), forms).fetchall()
    refused = {c["address"]: (c["listing_id"] if c["state"] == "redirected" else None)
               for c in at_new if c["state"] in ("rejected", "redirected")}
    blocker = card_address_blocker(dict(row), key, taken, refused)
    if blocker:
        return blocker
    reason = "条目自己的名片把地址改成了 %s，健康检查在新地址得到应答，条目已改到新地址" % key
    note = json.dumps({"moved": {"by": "official:a2a-card", "at": now, "from": stored, "to": key}}, ensure_ascii=False)
    old_key = _exact_endpoint(stored or "")
    old_forms = _slash_variants(old_key) if old_key else []
    at_old = conn.execute("SELECT id FROM intake_candidates WHERE kind='a2a' AND address IN (%s)"
                          % ",".join("?" * len(old_forms)), old_forms).fetchall() if old_forms else []
    if at_old:
        conn.executemany("UPDATE intake_candidates SET state='redirected', listing_id=?, reason=?, reviewed_at=? "
                         "WHERE id=?", [(row["id"], reason, now, c["id"]) for c in at_old])
    elif old_key:
        conn.execute(
            "INSERT INTO intake_candidates(kind,address,source,source_id,row_json,sources_json,state,verdict,reason,"
            "listing_id,review_json,first_seen,last_seen,reviewed_at) VALUES('a2a',?,?,?,?,?,'redirected','a2a',?,?,?,?,?,?)",
            (old_key, row["source"], row["source_id"],
             json.dumps({"name": row["name"], "endpoint_url": stored, "card_url": row["card_url"],
                         "source": row["source"], "source_id": row["source_id"]}, ensure_ascii=False),
             json.dumps([[row["source"], row["source_id"], None]] if row["source"] else []),
             reason, row["id"], note, int(row["created_at"] or now), now, now))
    conn.executemany("UPDATE intake_candidates SET state='approved', listing_id=?, reason=?, reviewed_at=? WHERE id=?",
                     [(row["id"], reason, now, c["id"]) for c in at_new])
    conn.execute("UPDATE a2a_agents SET endpoint_url=?, updated_at=?, x402_asked=NULL WHERE id=?", (key, now, row["id"]))
    from . import wellknown_binding  # it imports this module
    wellknown_binding.cover_left_address(conn, "a2a", row["id"], stored)
    return "moved"


def upsert_a2a_agent(conn: sqlite3.Connection, row: dict) -> tuple:
    """Insert/update an A2A agent. Dedup on (source, source_id) then slug.

    `skills` may be a list of dicts; we also derive `skill_names` (a flat
    text blob) so FTS can match skill ids/names/tags without parsing JSON.

    Rewrites `row` in place, including `slug`; routes.py relies on reading
    the corrected slug back. Pass a copy if you need the original.
    """
    approved = bool(row.pop("_intake_approved", False))
    set_change_source(conn, "source:%s" % (row.get("source") or "unknown"))
    _plain_row_text(row)
    _drop_pasted_credentials("a2a", row)
    folded = listing_fold_survivor(conn, "a2a", row)
    if folded is not None:
        # The source still lists a copy that was folded into this listing; the survivor keeps its own data.
        return False, touch_fold_survivor(conn, "a2a", folded, row)
    assert_listing_not_retired(conn, "a2a", row)
    now = int(time.time())
    _src = (row.get("source"), row.get("source_id"), row.get("source_url"))
    row.setdefault("created_at", now)
    row["updated_at"] = now
    row["last_seen"] = now
    for field in ("endpoint_url", "card_url"):
        if row.get(field):
            canonical_endpoint = _exact_endpoint(row[field])
            if not canonical_endpoint:
                raise MetadataValidationError("invalid A2A %s" % field)
            row[field] = canonical_endpoint

    # derive skill_names blob for FTS if not explicitly supplied
    if not row.get("skill_names"):
        row["skill_names"] = a2a_skill_names(row.get("skills"))

    row["x402_supported"] = 0
    for k in _A2A_JSON_COLS:
        row[k] = _to_json(row.get(k))

    cur = conn.cursor()
    existing = None
    existing_by_source_id = False
    source_identity_rows = []
    if row.get("source") and row.get("source_id"):
        source_identity_rows = _source_identity_rows(
            conn, "a2a", row["source"], row["source_id"]
        )
        existing = source_identity_rows[0] if source_identity_rows else None
        existing_by_source_id = existing is not None
        if len(source_identity_rows) > 1:
            return False, int(existing["id"])
    endpoint_rows = {}
    for endpoint in (row.get("endpoint_url"), row.get("card_url")):
        endpoint_existing = _find_exact_endpoint_row(
            conn, "a2a_agents", ("endpoint_url", "card_url"), endpoint or ""
        )
        if endpoint_existing is not None:
            endpoint_rows[int(endpoint_existing["id"])] = endpoint_existing
    if len(endpoint_rows) > 1:
        return False, int(existing["id"] if existing is not None
                          else min(endpoint_rows))
    endpoint_existing = next(iter(endpoint_rows.values()), None)
    if (existing is not None and endpoint_existing is not None
            and existing["id"] != endpoint_existing["id"]):
        return False, int(existing["id"])
    if existing is not None and existing["source"] != row.get("source"):
        _record_source(conn, "a2a", int(existing["id"]), _src)
        return False, int(existing["id"])
    if existing is None and endpoint_existing is not None:
        if endpoint_existing["source"] == row.get("source"):
            existing = endpoint_existing
            existing_by_source_id = True
        else:
            _record_source(conn, "a2a", int(endpoint_existing["id"]), _src)
            return False, int(endpoint_existing["id"])
    existing = existing or endpoint_existing

    if existing is None:
        if not approved and intake_gate_on(conn):
            landed = intake_hold(conn, "a2a", row, now, _src)
            if landed is not None:
                return False, landed
        _ensure_unique_slug(
            conn, "a2a_agents", row,
            "%s\0%s" % (row.get("source"), row.get("source_id")),
        )
        placeholders = ",".join(["?"] * len(_A2A_COLS))
        cur.execute(
            f"INSERT INTO a2a_agents ({','.join(_A2A_COLS)}) VALUES ({placeholders})",
            [row.get(c) for c in _A2A_COLS],
        )
        new_id = cur.lastrowid
        _record_source(conn, "a2a", new_id, _src)
        return True, new_id

    if row.pop("_snapshot_fallback", False) and existing_by_source_id:
        cur.execute(
            "UPDATE a2a_agents SET last_seen=?,updated_at=? WHERE id=?",
            (now, now, existing["id"]),
        )
        _record_source(conn, "a2a", existing["id"], _src)
        return False, int(existing["id"])

    row["created_at"] = existing["created_at"]
    if int(existing["owner_verified"] or 0):
        cur.execute(
            "UPDATE a2a_agents SET last_seen=?,updated_at=? WHERE id=?",
            (now, now, existing["id"]),
        )
        _record_source(conn, "a2a", existing["id"], _src)
        return False, int(existing["id"])
    row["slug"] = existing["slug"]  # the page keeps its address when a source renames or moves the listing
    # A metadata-only refresh has nothing to say about the last probe, and
    # "nothing to say" is not "wipe it". latency_ms feeds the perf component of
    # the score, so losing it silently cost verified-looking agents 20 points.
    for _keep in ("health", "health_checked", "last_success_at", "latency_ms"):
        if row.get(_keep) is None:
            row[_keep] = existing[_keep]
    row["x402_supported"] = existing["x402_supported"]
    # As for MCP: a slash-only variant must not flip a stored address our probe found healthy.
    for field in ("endpoint_url", "card_url"):
        old, new = existing[field] or "", row.get(field) or ""
        if old and new and old != new and old.rstrip("/") == new.rstrip("/") and existing["health"] == "ok":
            row[field] = old
    if not approved and intake_gate_on(conn):
        _intake_address_change(conn, "a2a", existing, row, now, _src)
    _restore_owner_edits(row, existing)
    if (len(source_identity_rows) == 1 and existing["source"] == row.get("source")
            and existing["source_id"] == row.get("source_id")):
        from .source_lifecycle import record_primary_observation
        row["_stale_warning_count"] = record_primary_observation(conn, "a2a", existing, row, held=approved)
    set_clause = ",".join(f"{c}=?" for c in _A2A_COLS if c != "created_at")
    params = [row.get(c) for c in _A2A_COLS if c != "created_at"]
    params.append(existing["id"])
    cur.execute(f"UPDATE a2a_agents SET {set_clause} WHERE id=?", params)
    _record_source(conn, "a2a", existing["id"], _src)
    return False, int(existing["id"])


def search_a2a(conn, q=None, health=None, x402_only=False,
               access=None, limit=50, offset=0, sort: str = "default"):
    """Search A2A agents. Ranks healthy + x402-capable + confident first."""
    sort = effective_search_sort(q, sort)
    select_cols = ["a.*"]
    source = " FROM a2a_agents a"
    match: list[str] = []
    text_params: list = []
    where: list[str] = []
    params: list = []
    fts_query = _expand_fts_query(q) if q else None

    a2a_rank = "bm25(a2a_fts, 10.0, 1.0, 3.0, 2.0)"
    if fts_query is not None:
        select_cols.append(
            "snippet(a2a_fts, -1, '[[', ']]', '…', 12) AS match_snippet"
        )
        if sort == "relevance":
            select_cols.append(_search_priority_sql("a2a_fts", "a") + " AS search_priority")
            select_cols.append(a2a_rank + " AS search_rank")
            text_params.extend(["name : (" + fts_query + ")",
                                "description : (" + fts_query + ")"])
        source += " JOIN a2a_fts f ON f.rowid = a.id"
        match.append("a2a_fts MATCH ?")
        text_params.append(fts_query)

    if health:
        where.append("a.health=?"); params.append(health)
    if x402_only:
        where.append("a.x402_supported=1")
    if access in ("open", "key", "x402"):
        where.append(_access_case("a", "a2a") + "=?"); params.append(access)
    a2a_default_order = (
        "CASE a.health WHEN 'ok' THEN 0 WHEN 'degraded' THEN 1 "
        "WHEN 'unknown' THEN 2 WHEN 'down' THEN 3 ELSE 4 END ASC, "
        "a.x402_supported DESC, "
        "(a.confidence IS NOT NULL) DESC, "
        "a.confidence DESC, "
        "a.updated_at DESC"
    )
    order = _search_order(
        sort, "a", a2a_default_order,
        a2a_rank if fts_query is not None else None,
        "search_priority" if sort == "relevance" and fts_query is not None else None)

    def by_text(filters, params, limit, offset):
        conditions = [*match, *filters]
        return conn.execute(
            "SELECT " + ", ".join(select_cols) + source
            + (" WHERE " + " AND ".join(conditions) if conditions else "")
            + " ORDER BY " + order + " LIMIT ? OFFSET ?", [*text_params, *params, limit, offset]).fetchall()

    rows = _address_first(conn, "a2a", "a", q, sort, a2a_default_order, where, params, limit, offset, by_text)
    out: list[dict] = []
    for r in rows:
        d = a2a_row_to_dict(r)
        if d.get("match_snippet") in (None, "", "…"):
            d.pop("match_snippet", None)
        out.append(d)
    return out


def get_a2a_by_slug(conn, slug):
    row = conn.execute("SELECT * FROM a2a_agents WHERE slug=?", (slug,)).fetchone()
    if not row:
        return None
    out = a2a_row_to_dict(row)
    out["known_listings"] = known_listings(conn, "a2a", int(out["id"]))
    _attach_peer(conn, "a2a", out)
    _attach_measured(conn, "a2a", out)
    _attach_popularity(conn, "a2a", out)
    return out


def _norm_endpoint(url: str) -> str:
    """Backward-compatible name for the exact endpoint dedup key."""
    return _exact_endpoint(url)


def find_mcp_by_endpoint(conn, endpoint: str) -> dict | None:
    """The row a submitted endpoint would land on, using upsert's own key."""
    row = _find_exact_endpoint_row(
        conn, "mcp_servers", ("endpoint_url",), endpoint
    )
    return dict(row) if row else None


API_KEY_PREFIX = "atc_live_"
_TOUCH_EVERY = 3600          # last_used_at is for the owner's benefit, not billing


def _api_key_hash(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def create_api_key(conn, user_id: int, name: str | None = None) -> str:
    """Mint a key and return the plaintext, which is never stored or shown again."""
    raw = API_KEY_PREFIX + secrets.token_urlsafe(32)
    conn.execute(
        "INSERT INTO api_keys(user_id, name, key_hash, key_prefix, created_at) "
        "VALUES (?,?,?,?,?)",
        (user_id, name, _api_key_hash(raw), raw[:len(API_KEY_PREFIX) + 6],
         int(time.time())))
    return raw


def api_key_row(conn, raw: str):
    """The live key row a presented secret belongs to, or None."""
    raw = (raw or "").strip()
    if not raw.startswith(API_KEY_PREFIX):
        return None
    return conn.execute(
        "SELECT * FROM api_keys WHERE key_hash=? AND revoked_at IS NULL",
        (_api_key_hash(raw),)).fetchone()


def touch_api_key(key_id: int, last_used_at) -> None:
    """Record use at most hourly. Never let bookkeeping break authentication."""
    now = int(time.time())
    if last_used_at and now - int(last_used_at) < _TOUCH_EVERY:
        return
    try:
        with writer() as conn:
            conn.execute("UPDATE api_keys SET last_used_at=? WHERE id=?",
                         (now, key_id))
    except Exception:  # noqa: BLE001 - bookkeeping must never break auth
        pass


def list_api_keys(conn, user_id: int) -> list:
    rows = conn.execute(
        "SELECT id, name, key_prefix, created_at, last_used_at, revoked_at "
        "FROM api_keys WHERE user_id=? ORDER BY created_at DESC",
        (user_id,)).fetchall()
    return [dict(r) for r in rows]


def revoke_api_key(conn, key_id: int, user_id: int) -> bool:
    """Revoke one of this account's keys. Rows are kept so audit links survive."""
    cur = conn.execute(
        "UPDATE api_keys SET revoked_at=? WHERE id=? AND user_id=? "
        "AND revoked_at IS NULL", (int(time.time()), key_id, user_id))
    return cur.rowcount > 0


def find_a2a_by_card_url(conn, card_url: str) -> dict | None:
    if not card_url:
        return None
    row = _find_exact_endpoint_row(
        conn, "a2a_agents", ("card_url",), card_url
    )
    return a2a_row_to_dict(row) if row else None


def a2a_stats(conn):
    cur = conn.cursor()
    total, last_probe_at = cur.execute("SELECT COUNT(*), MAX(health_checked) FROM a2a_agents").fetchone()
    healthy = cur.execute(
        "SELECT COUNT(*) AS n FROM a2a_agents WHERE health='ok'"
    ).fetchone()["n"]
    x402 = cur.execute(
        "SELECT COUNT(*) AS n FROM a2a_agents WHERE x402_supported=1"
    ).fetchone()["n"]
    conformant = cur.execute(
        "SELECT COUNT(*) AS n FROM a2a_agents WHERE conformance='pass'"
    ).fetchone()["n"]
    new_7d = cur.execute(
        "SELECT COUNT(*) AS n FROM a2a_agents "
        "WHERE created_at >= strftime('%s', 'now', '-7 days')"
    ).fetchone()["n"]

    def _host(url):
        h = urlparse(url).netloc.lower().split("@")[-1].split(":")[0]
        return h[4:] if h.startswith("www.") else h
    doms, dom_healthy, dom_conf, dom_x402 = set(), set(), set(), set()
    for r in cur.execute(
        "SELECT endpoint_url, card_url, homepage_url, provider_url, "
        "health, conformance, x402_supported FROM a2a_agents"
    ).fetchall():
        host = None
        for u in (r["endpoint_url"], r["card_url"], r["homepage_url"], r["provider_url"]):
            if u:
                host = _host(u if "//" in u else "https://" + u)
                if host:
                    break
        if not host:
            continue
        doms.add(host)
        if r["health"] == "ok":
            dom_healthy.add(host)
        if r["conformance"] == "pass":
            dom_conf.add(host)
        if r["x402_supported"] == 1:
            dom_x402.add(host)
    _acc = {r["t"]: r["n"] for r in cur.execute(
        "SELECT " + _access_case("a2a_agents", "a2a") + " AS t, COUNT(*) AS n "
        "FROM a2a_agents GROUP BY t").fetchall()}
    return {"total": total, "healthy": healthy, "x402_capable": x402, "last_probe_at": last_probe_at,
            "conformant": conformant, "new_7d": new_7d,
            "access_open": _acc.get("open", 0), "access_key": _acc.get("key", 0),
            "access_x402": _acc.get("x402", 0),
            "domains": len(doms), "healthy_domains": len(dom_healthy),
            "conformant_domains": len(dom_conf), "x402_domains": len(dom_x402)}


# ---------------------------------------------------------------------------
# MCP servers: standalone directory (PulseMCP / official registry import).
# Kept separate from `services` so non-x402 MCP servers never pollute the
# x402 service search; the unified resource search (P1) unions them at read
# time alongside x402 services that also expose an mcp_url.
# ---------------------------------------------------------------------------

_MCP_COLS = [
    "slug", "name", "description", "homepage_url", "endpoint_url",
    "transport", "auth_method", "cost_hint", "source_code_url",
    "package_registry", "package_name", "package_download_count",
    "github_stars", "tags", "license", "repo_pushed_at",
    "x402_supported", "source", "source_id", "source_url", "kind", "quality",
    "health", "health_checked", "latency_ms", "http_status",
    "last_seen", "last_success_at", "confidence",
    "created_at", "updated_at",
]

_MCP_JSON_COLS = ("tags", "quality")


def mcp_row_to_dict(row) -> dict:
    from . import mcp_pricing
    d = dict(row)
    d["pricing"] = mcp_pricing.read(d.get("pricing"), d.get("endpoint_url"))
    if "links" in d:
        d["links"] = stored_links(d["links"])
    for k in _MCP_JSON_COLS:
        if d.get(k):
            try:
                d[k] = json.loads(d[k])
            except (TypeError, json.JSONDecodeError):
                pass
    # tools_json holds the server's advertised tools [{name, description}];
    # parsed here for display but kept out of _MCP_JSON_COLS so the crawl
    # upsert path never serializes/overwrites it (only health probing does).
    if d.get("tools_json"):
        try:
            d["tools"] = json.loads(d["tools_json"])
        except (TypeError, json.JSONDecodeError):
            pass
    from . import mcp_server_card
    d.pop("card_tools", None)
    _sf = _safety_mark(d.get("name"), d.get("description"), " ".join(
        x for x in (d.pop("tools_text", None), mcp_server_card.text(d.pop("server_card_json", None))) if x))
    if _sf:
        d["safety"] = _sf
    if "auth_discovery_json" in d:
        raw = d.pop("auth_discovery_json")
        try:
            d["auth_discovery"] = json.loads(raw) if raw else None
        except (TypeError, json.JSONDecodeError):
            d["auth_discovery"] = None
    # Column left in existing databases by the removed MCP credential test.
    d.pop("credential_test_json", None)
    if _is_code_only(d):
        # Code-only rows are never probed or graded: whatever an earlier run
        # stored (or the scorer's floor) must not reach the API as a grade.
        for k in ("readiness_score", "readiness_grade", "readiness_checked",
                  "quality_score"):
            if k in d:
                d[k] = None
    return d


def _is_code_only(d) -> bool:
    """True for a code-only MCP row; rows read without the endpoint column
    are not judged (they keep whatever they carry)."""
    return "endpoint_url" in d and not (d.get("endpoint_url") or "").strip()


def get_meta(conn: sqlite3.Connection, key: str, default=None):
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value, updated_at) VALUES(?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
        "updated_at=excluded.updated_at",
        (key, value, int(time.time())),
    )


def delete_mcp_by_source(conn: sqlite3.Connection, source: str, source_id: str) -> int:
    cur = conn.execute(
        "DELETE FROM mcp_servers WHERE source=? AND source_id=?",
        (source, source_id),
    )
    return cur.rowcount


def set_mcp_registry_remotes(conn: sqlite3.Connection, source_id: str, urls) -> int:
    """Replace the addresses recorded for one official MCP Registry entry; an empty list forgets the entry."""
    endpoints = list(dict.fromkeys(e for e in (_exact_endpoint(u or "") for u in urls or ()) if e))
    conn.execute("DELETE FROM mcp_registry_remotes WHERE source_id=?", (str(source_id),))
    now = int(time.time())
    conn.executemany("INSERT OR IGNORE INTO mcp_registry_remotes (source_id, endpoint, seen_at) VALUES (?,?,?)",
                     [(str(source_id), e, now) for e in endpoints])
    return len(endpoints)


def mcp_source_ids(conn: sqlite3.Connection, source: str) -> list:
    """Return all source_id values currently stored for a given MCP source."""
    rows = conn.execute(
        "SELECT source_id FROM mcp_servers WHERE source=? AND source_id IS NOT NULL",
        (source,),
    ).fetchall()
    return [r[0] for r in rows]


def mcp_endpoint_urls(conn: sqlite3.Connection) -> list:
    """Return all non-empty endpoint_url values across all MCP servers.

    Used as the "known" set for incremental crawls: endpoints are stable
    primary keys even when cross-source dedup drifts the source column.
    """
    rows = conn.execute(
        "SELECT endpoint_url FROM mcp_servers "
        "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''",
    ).fetchall()
    return [r[0] for r in rows]


def _seen_by_other_source(conn: sqlite3.Connection, listing_id: int, now: int) -> None:
    """Any directory still listing a server keeps it fresh, not only its first source."""
    conn.execute("UPDATE mcp_servers SET last_seen=MAX(COALESCE(last_seen, 0), ?) "
                 "WHERE id=?", (now, listing_id))


def upsert_mcp_server(conn: sqlite3.Connection, row: dict) -> tuple:
    """Insert/update an MCP server. Dedup on (source, source_id) then slug.

    Rewrites `row` in place, including `slug`; routes.py relies on reading
    the corrected slug back. Pass a copy if you need the original.
    """
    approved = bool(row.pop("_intake_approved", False))
    set_change_source(conn, "source:%s" % (row.get("source") or "unknown"))
    _plain_row_text(row)
    _drop_pasted_credentials("mcp", row)
    folded = listing_fold_survivor(conn, "mcp", row)
    if folded is not None:
        # The source still lists a copy that was folded into this listing; the survivor keeps its own data.
        return False, touch_fold_survivor(conn, "mcp", folded, row)
    assert_listing_not_retired(conn, "mcp", row)
    now = int(time.time())
    # Must be read before the cross-source branch below rewrites row["source"]
    # to the first-seen owner -- that rewrite is what used to discard the fact
    # that a second directory also indexes this endpoint.
    _src = (row.get("source"), row.get("source_id"), row.get("source_url"))
    catalog_observation = (row.get("kind") == "catalog"
                           and row.get("endpoint_url") is None)
    row.setdefault("created_at", now)
    row["updated_at"] = now
    row["last_seen"] = now
    if row.get("endpoint_url"):
        canonical_endpoint = _exact_endpoint(row["endpoint_url"])
        if not canonical_endpoint:
            raise MetadataValidationError("invalid MCP endpoint")
        row["endpoint_url"] = canonical_endpoint
    row["x402_supported"] = 0
    row["kind"] = "callable" if (row.get("endpoint_url") or "").strip() else "catalog"
    for k in _MCP_JSON_COLS:
        row[k] = _to_json(row.get(k))

    cur = conn.cursor()
    _sel = "SELECT * FROM mcp_servers "
    source_existing = None
    source_identity_rows = []
    # 1) same source identity
    if row.get("source") and row.get("source_id"):
        source_identity_rows = _source_identity_rows(
            conn, "mcp", row["source"], row["source_id"]
        )
        source_existing = (source_identity_rows[0]
                           if source_identity_rows else None)
        if len(source_identity_rows) > 1:
            return False, int(source_existing["id"])
    # 2) same callable endpoint, regardless of source (normalised: lower + no
    #    trailing slash). Lets the same server discovered on multiple
    #    directories collapse onto one row.
    endpoint_existing = _find_exact_endpoint_row(
        conn, "mcp_servers", ("endpoint_url",),
        row.get("endpoint_url") or "",
    )
    if (source_existing is not None and endpoint_existing is not None
            and source_existing["id"] != endpoint_existing["id"]):
        return False, int(source_existing["id"])
    if (source_existing is not None
            and source_existing["source"] != row.get("source")):
        if _record_source(conn, "mcp", int(source_existing["id"]), _src):
            _seen_by_other_source(conn, int(source_existing["id"]), now)
        return False, int(source_existing["id"])
    if source_existing is None and endpoint_existing is not None:
        if endpoint_existing["source"] == row.get("source"):
            source_existing = endpoint_existing
        else:
            if _record_source(conn, "mcp", int(endpoint_existing["id"]), _src):
                _seen_by_other_source(conn, int(endpoint_existing["id"]), now)
            return False, int(endpoint_existing["id"])
    existing = source_existing or endpoint_existing

    if existing is None:
        if not approved and intake_gate_on(conn):
            landed = intake_hold(conn, "mcp", row, now, _src)
            if landed is not None:
                return False, landed
        _ensure_unique_slug(
            conn, "mcp_servers", row,
            "%s\0%s" % (row.get("source"), row.get("source_id")),
        )
        placeholders = ",".join(["?"] * len(_MCP_COLS))
        cur.execute(
            f"INSERT INTO mcp_servers ({','.join(_MCP_COLS)}) VALUES ({placeholders})",
            [row.get(c) for c in _MCP_COLS],
        )
        new_id = cur.lastrowid
        _record_source(conn, "mcp", new_id, _src)
        return True, new_id

    row["created_at"] = existing["created_at"]
    if (int(existing["owner_verified"] or 0)
            or (catalog_observation and existing["endpoint_url"])):
        # A local/catalog observation does not establish that a previously
        # discovered remote endpoint disappeared. Preserve its transport,
        # ownership, measurements and metadata; refresh observation only.
        assert_listing_not_retired(conn, "mcp", dict(existing))
        cur.execute(
            "UPDATE mcp_servers SET last_seen=?,updated_at=? WHERE id=?",
            (now, now, existing["id"]),
        )
        _record_source(conn, "mcp", existing["id"], _src)
        return False, int(existing["id"])
    # metadata-only refresh must not reset a previously probed health
    if row.get("_partial_metadata"):
        identity_fields = {"id", "slug", "source", "source_id", "source_url", "kind",
                           "endpoint_url", "created_at", "updated_at", "last_seen"}
        for field in _MCP_COLS:
            if field not in identity_fields and row.get(field) is None:
                row[field] = existing[field]
    # Nor does a source without a description take away the one there is (the server's own words, jobs._apply_mcp_official).
    for _keep in ("health", "health_checked", "last_success_at",
                  "latency_ms", "http_status", "description"):
        if row.get(_keep) is None:
            row[_keep] = existing[_keep]
    if row.get("quality") is None:
        row["quality"] = existing["quality"]
    else:
        row["quality"] = _keep_external_quality(row.get("quality"), existing["quality"])
    _restore_owner_edits(row, existing)
    row["kind"] = "callable" if (row.get("endpoint_url") or "").strip() else "catalog"
    row["slug"] = existing["slug"]  # the page keeps its address when a source renames or moves the listing
    # package_download_count is only provided by pulsemcp; don't let a re-crawl
    # from another source (which never carries it) wipe a stored value.
    if row.get("package_download_count") is None:
        row["package_download_count"] = existing["package_download_count"]
    # x402_supported is owned by directory.reverify_x402 (real 402 probe).
    # Metadata re-crawls preserve its latest authoritative value.
    row["x402_supported"] = existing["x402_supported"]
    # Sources disagree on a trailing slash (wellknown.network dropped it on
    # 2026-11-11, chiark and the registry still publish it) and many servers
    # answer only one form. When the stored form is the one our probe last
    # found healthy, a slash-only variant must not flip it to the broken one.
    _old_ep = existing["endpoint_url"] or ""
    _new_ep = row.get("endpoint_url") or ""
    if (_old_ep and _new_ep and _old_ep != _new_ep
            and _old_ep.rstrip("/") == _new_ep.rstrip("/")
            and existing["health"] == "ok"):
        row["endpoint_url"] = _old_ep
    if not approved and intake_gate_on(conn):
        _intake_address_change(conn, "mcp", existing, row, now, _src)
        row["kind"] = "callable" if (row.get("endpoint_url") or "").strip() else "catalog"
    cols = [c for c in _MCP_COLS if c != "created_at"]
    set_clause = ",".join(f"{c}=?" for c in cols)
    params = [row.get(c) for c in cols]
    params.append(existing["id"])
    if (len(source_identity_rows) == 1 and existing["source"] == row.get("source")
            and existing["source_id"] == row.get("source_id")):
        from .source_lifecycle import record_primary_observation
        row["_stale_warning_count"] = record_primary_observation(conn, "mcp", existing, row, held=approved)
    cur.execute(f"UPDATE mcp_servers SET {set_clause} WHERE id=?", params)
    _record_source(conn, "mcp", existing["id"], _src)
    return False, int(existing["id"])


def _access_case(alias, kind):
    """SQL CASE -> access tier: 'x402' (agent self-pays per call) / 'key'
    (a human must provision an API key/OAuth first) / 'open' (no credentials).
    Encodes the directory's 'who provisions access' axis.

    For MCP this is resources._mcp_auth in SQL: a listing that names no credential is judged by its last
    anonymous probe, and a server that answered 401 or 403 is not open unless its owner says it is. Until
    2026-12-22 the "Open" filter, the counts and the badges of the HTML directory read the stated method
    alone and filed 20,959 servers that refuse anonymous callers under "Open: no credentials" (23% of the
    hosted listings); the unified API had applied the probe since 2026-11-26 to all but 15 of them.
    """
    a = alias
    if kind == "mcp":
        stated = f"lower(trim(COALESCE({a}.auth_method,'')))"
        return (
            f"CASE WHEN {a}.x402_supported=1 THEN 'x402' "
            f"WHEN {stated} NOT IN ('','open','none','public','public-discovery','[]','null') THEN 'key' "
            f"WHEN {a}.http_status IN (401,403) AND NOT ("
            f"{stated} IN ('open','none','public','public-discovery') "
            f"AND COALESCE({a}.owner_edited,'') LIKE '%\"auth_method\"%') THEN 'key' "
            f"ELSE 'open' END"
        )
    return (
        f"CASE WHEN {a}.x402_supported=1 THEN 'x402' "
        # The card declares a key but requires none, and an unsigned message got
        # a substantive reply (a2a_access.py): callable without a human key.
        f"WHEN {a}.anon_access='open' THEN 'open' "
        f"WHEN {a}.auth_schemes IS NOT NULL AND ("
        f"lower({a}.auth_schemes) LIKE '%key%' OR lower({a}.auth_schemes) LIKE '%bearer%' "
        f"OR lower({a}.auth_schemes) LIKE '%oauth%' OR lower({a}.auth_schemes) LIKE '%token%' "
        f"OR lower({a}.auth_schemes) LIKE '%auth%' OR lower({a}.auth_schemes) LIKE '%secret%' "
        f"OR lower({a}.auth_schemes) LIKE '%credential%') THEN 'key' ELSE 'open' END"
    )


MCP_SCOPES = ("remote", "code", "all")


def mcp_scope_sql(scope: str | None, alias: str = "") -> str | None:
    """SQL predicate for one MCP sub-directory.

    "remote" = has an endpoint we can call and probe; "code" = code-only
    (repository / package, no remote endpoint; stored as kind='catalog').
    Keyed on the endpoint rather than `kind` so rows written before the
    column existed are classified the same way."""
    col = f"{alias}.endpoint_url" if alias else "endpoint_url"
    if scope == "code":
        return f"COALESCE({col},'')=''"
    if scope == "all":
        return None
    return f"COALESCE({col},'')!=''"


def search_mcp(conn, q=None, health=None, x402_only=False, kind=None,
               access=None, limit=50, offset=0, sort: str = "default",
               scope: str = "remote"):
    """Search standalone MCP servers. Ranks healthy + remotely callable first.

    `scope` picks the sub-directory: remote (default), code or all."""
    sort = "default" if scope == "code" and sort == "stars" else effective_search_sort(q, sort)
    select_cols = ["m.*"]
    source = " FROM mcp_servers m"
    match: list[str] = []
    text_params: list = []
    where: list[str] = []
    params: list = []
    fts_query = _expand_fts_query(q) if q else None

    mcp_rank = "bm25(mcp_fts, 10.0, 1.0, 2.0, 3.0)"
    if fts_query is not None:
        select_cols.append("snippet(mcp_fts, -1, '[[', ']]', '…', 12) AS match_snippet")
        if sort == "relevance":
            select_cols.append(_search_priority_sql("mcp_fts", "m") + " AS search_priority")
            select_cols.append(mcp_rank + " AS search_rank")
            text_params.extend(["name : (" + fts_query + ")",
                                "description : (" + fts_query + ")"])
        source += " JOIN mcp_fts f ON f.rowid = m.id"
        match.append("mcp_fts MATCH ?")
        text_params.append(fts_query)

    if health:
        where.append("m.health=?"); params.append(health)
    if x402_only:
        where.append("m.x402_supported=1")
    if access in ("open", "key", "x402"):
        where.append(_access_case("m", "mcp") + "=?"); params.append(access)
    if kind:
        where.append("m.kind=?"); params.append(kind)
    scope_sql = mcp_scope_sql(scope, "m")
    if scope_sql:
        where.append(scope_sql)
    if scope == "code":
        # No probe, grade or endpoint to rank on: popularity, then freshness.
        mcp_default_order = (
            "(m.github_stars IS NOT NULL) DESC, m.github_stars DESC, "
            "(m.package_download_count IS NOT NULL) DESC, m.package_download_count DESC, "
            "m.updated_at DESC, m.id ASC")
    else:
        mcp_default_order = None
    mcp_default_order = mcp_default_order or (
        "CASE m.health WHEN 'ok' THEN 0 WHEN 'degraded' THEN 1 "
        "WHEN 'unknown' THEN 2 WHEN 'down' THEN 3 ELSE 4 END ASC, "
        "(m.endpoint_url IS NOT NULL AND m.endpoint_url != '') DESC, "
        "(m.confidence IS NOT NULL) DESC, "
        "m.confidence DESC, "
        "(m.github_stars IS NOT NULL) DESC, m.github_stars DESC, "
        "m.updated_at DESC"
    )
    order = _search_order(
        sort, "m", mcp_default_order,
        mcp_rank if fts_query is not None else None,
        "search_priority" if sort == "relevance" and fts_query is not None else None)

    def by_text(filters, params, limit, offset):
        conditions = [*match, *filters]
        return conn.execute(
            "SELECT " + ", ".join(select_cols) + source
            + (" WHERE " + " AND ".join(conditions) if conditions else "")
            + " ORDER BY " + order + " LIMIT ? OFFSET ?", [*text_params, *params, limit, offset]).fetchall()

    rows = _address_first(conn, "mcp", "m", q, sort, mcp_default_order, where, params, limit, offset, by_text)
    out: list[dict] = []
    for r in rows:
        d = mcp_row_to_dict(r)
        if d.get("match_snippet") in (None, "", "…"):
            d.pop("match_snippet", None)
        out.append(d)
    return out


def mcp_search_keys(conn, q=None, chain=None, health=None,
                    scope: str = "remote") -> tuple[set[str], set[str]]:
    """Complete per-source MCP identities, without loading tool descriptions."""
    fts_query = _expand_fts_query(q) if q else None

    def mcp_keys(match_query=None, at_address=None):
        sql = "SELECT m.endpoint_url, m.slug FROM mcp_servers m"
        where = []
        params = []
        scope_sql = mcp_scope_sql(scope, "m")
        if scope_sql:
            where.append(scope_sql)
        if at_address:
            where.append("m.id IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(list(at_address)))
        elif match_query is not None:
            # Full-text match first (CROSS JOIN fixes the order). With health= the
            # planner otherwise walks idx_mcp_health and probes mcp_fts once per
            # row: 15 s for any term on the production catalogue.
            sql = ("SELECT m.endpoint_url, m.slug FROM mcp_fts "
                   "CROSS JOIN mcp_servers m ON m.id = mcp_fts.rowid")
            where.append("mcp_fts MATCH ?")
            params.append(match_query)
        if health:
            where.append("m.health=?")
            params.append(health)
        if where:
            sql += " WHERE " + " AND ".join(where)
        return {(row["endpoint_url"] or row["slug"] or "").lower()
                for row in conn.execute(sql, params)}

    def service_keys(match_query=None, at_address=None):
        sql = "SELECT s.mcp_url, s.url, s.slug FROM services s"
        where = ["s.mcp_url IS NOT NULL AND s.mcp_url != ''"]
        params = []
        if at_address:
            where.append("s.id IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(list(at_address)))
        elif match_query is not None:
            sql = ("SELECT s.mcp_url, s.url, s.slug FROM services_fts "
                   "CROSS JOIN services s ON s.id = services_fts.rowid")
            where.append("services_fts MATCH ?")
            params.append(match_query)
        _add_service_chain_filter(where, params, chain)
        if health:
            where.append("s.health=?")
            params.append(health)
        sql += " WHERE " + " AND ".join(where)
        return {((row["mcp_url"] or "").strip() or row["url"] or row["slug"] or "").lower()
                for row in conn.execute(sql, params)}

    keys = mcp_keys(fts_query)
    if at_address := listed_at(conn, "mcp", q):
        keys |= mcp_keys(at_address=at_address)
    if scope == "code":
        # x402 services that expose an mcp_url are remote by definition.
        return keys, set()
    matched_services = service_keys(fts_query)
    if at_address := listed_at(conn, "x402", q):
        matched_services |= service_keys(at_address=at_address)
    if not matched_services and fts_query is not None:
        relaxed = _expand_fts_query_relaxed(q)
        if relaxed and not _listed_anywhere(conn, q):
            matched_services = service_keys(relaxed)
    return keys, matched_services


def count_mcp_search(conn, q=None, chain=None, health=None, scope: str = "remote") -> int:
    mcp_keys, service_keys = mcp_search_keys(conn, q=q, chain=chain, health=health, scope=scope)
    return len(mcp_keys | service_keys)


def get_mcp_by_slug(conn, slug):
    row = conn.execute("SELECT * FROM mcp_servers WHERE slug=?", (slug,)).fetchone()
    if not row:
        return None
    from . import mcp_server_card
    out = mcp_row_to_dict(row)
    out["server_card"] = mcp_server_card.shown(row)
    out["known_listings"] = known_listings(conn, "mcp", int(out["id"]))
    if not _is_code_only(out):
        _attach_readiness(conn, "mcp", out)
        _attach_peer(conn, "mcp", out)
    _attach_measured(conn, "mcp", out)
    _attach_popularity(conn, "mcp", out)
    return out


def hosted_by_repository(conn) -> dict:
    """GitHub repository ("owner/repo", lowercase) -> the hosted MCP listings that name it as their source
    code, reachable ones first: [{"slug", "name"}].

    For the code-only page of the same repository. A server with a hosted endpoint keeps two listings, the
    hosted one and the code-only one (code_mcp.py); the code-only page said "no hosted endpoint, so you
    install and run it yourself" for all of them (15,462 on 2026-12-22). There is no index on the repository
    address, so callers read the whole map once and keep it (routes._hosted_for_repository).
    """
    from .popularity import github_repo
    out: dict = {}
    for r in conn.execute(
            "SELECT slug, name, source_code_url FROM mcp_servers "
            f"WHERE {mcp_scope_sql('remote')} AND source_code_url LIKE '%github.com/%' "
            "ORDER BY (health IN ('ok','degraded')) DESC, COALESCE(quality_score,0) DESC, id"):
        key = github_repo(r["source_code_url"])
        if key:
            out.setdefault(key, []).append({"slug": r["slug"], "name": r["name"]})
    return out


def mcp_stats(conn):
    """Counts for the remote MCP directory; `code_only` is the separate
    code-only sub-directory (never part of total/healthy/... )."""
    cur = conn.cursor()
    _remote = mcp_scope_sql("remote")
    total, last_probe_at, healthy, mean_p95 = cur.execute(
        "SELECT COUNT(*), MAX(health_checked), COUNT(CASE WHEN health='ok' THEN 1 END), "
        f"AVG(latency_p95_ms) FROM mcp_servers WHERE {_remote}").fetchone()
    code_only = cur.execute(
        f"SELECT COUNT(*) AS n FROM mcp_servers WHERE {mcp_scope_sql('code')}").fetchone()["n"]
    x402 = cur.execute(
        f"SELECT COUNT(*) AS n FROM mcp_servers WHERE x402_supported=1 AND {_remote}"
    ).fetchone()["n"]
    conformant = cur.execute(
        f"SELECT COUNT(*) AS n FROM mcp_servers WHERE conformance='pass' AND {_remote}"
    ).fetchone()["n"]
    new_7d = cur.execute(
        "SELECT COUNT(*) AS n FROM mcp_servers "
        f"WHERE created_at >= strftime('%s', 'now', '-7 days') AND {_remote}"
    ).fetchone()["n"]

    # Distinct host domains per metric: a single domain can expose several MCP
    # services (different paths), so every stat carries both a server count and
    # a domain count. We bucket each metric's distinct domains in one pass.
    def _host(url: str) -> str:
        host = urlparse(url).netloc.lower().split("@")[-1].split(":")[0]
        return host[4:] if host.startswith("www.") else host

    dom_all, dom_healthy, dom_conf, dom_x402 = set(), set(), set(), set()
    for r in cur.execute(
        "SELECT endpoint_url AS u, health, conformance, x402_supported "
        "FROM mcp_servers "
        "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''"
    ).fetchall():
        host = _host(r["u"])
        if not host:
            continue
        dom_all.add(host)
        if r["health"] == "ok":
            dom_healthy.add(host)
        if r["conformance"] == "pass":
            dom_conf.add(host)
        if r["x402_supported"] == 1:
            dom_x402.add(host)

    _acc = {r["t"]: r["n"] for r in cur.execute(
        "SELECT " + _access_case("mcp_servers", "mcp") + " AS t, COUNT(*) AS n "
        f"FROM mcp_servers WHERE {_remote} GROUP BY t").fetchall()}
    return {"total": total, "healthy": healthy, "remote_callable": total, "last_probe_at": last_probe_at,
            "code_only": code_only,
            "conformant": conformant, "x402_capable": x402, "new_7d": new_7d,
            "access_open": _acc.get("open", 0), "access_key": _acc.get("key", 0),
            "access_x402": _acc.get("x402", 0),
            "domains": len(dom_all),
            "healthy_domains": len(dom_healthy),
            "conformant_domains": len(dom_conf),
            "x402_domains": len(dom_x402),
            "avg_p95_ms": int(mean_p95) if mean_p95 is not None else None}


def mcp_p95_latency(conn, server_id: int, days: int = 14):
    """P95 of recent successful-probe latencies for one MCP server, or None."""
    cutoff = int(time.time()) - days * 86400
    vals = [r[0] for r in conn.execute(
        "SELECT latency_ms FROM mcp_health_history "
        "WHERE server_id=? AND checked_at>=? AND latency_ms IS NOT NULL "
        "AND status='ok'", (server_id, cutoff)).fetchall()]
    if not vals:
        return None
    vals.sort()
    # Daily probes give ~14 samples, where a plain p95 is the maximum: always drop at least the slowest.
    return int(vals[max(0, len(vals) - 1 - max(1, len(vals) // 20))])


def _mcp_descriptor_parts(row) -> list:
    """What the server tells an agent about itself, as (label, weight, present).

    Replaces the old `confidence` term, which was 100% re-exported from
    whichever registry happened to list the server.
    """
    def _filled(key, blanks=("", "[]", "{}")):
        v = row.get(key)
        return v is not None and str(v).strip() not in blanks

    return [
        ("Advertises its tools", 8.0, (row.get("tool_count") or 0) > 0),
        ("Tool metadata captured", 5.0, _filled("tools_json")),
        ("Source or package published", 4.0,
         _filled("source_code_url") or _filled("package_name")),
        ("Transport declared", 3.0, _filled("transport")),
    ]


def probe_health(row) -> str | None:
    """The last probe's own verdict: a listing still failing shows "degraded" for its first 14 days."""
    d = row if isinstance(row, dict) else dict(row)
    health = d.get("health")
    return "down" if health == "degraded" and d.get("down_since") else health


def mcp_quality_score(row, p95_ms=None):
    """0..100 = availability(25) + conformance(25) + performance(30)
    + descriptor(20).

    Performance is continuous so the many healthy sub-300ms servers no longer
    all tie at full marks: full 30 at p95<=50ms, linearly down to 0 at
    >=2000ms (no p95 data => 0).
    """
    d = row if isinstance(row, dict) else dict(row)
    if p95_ms is None:
        p95_ms = d.get("latency_p95_ms")
    health = probe_health(d)
    avail = 25 if health == "ok" else (
        10 if health == "degraded" else 0)
    conf = 25 if d.get("conformance") == "pass" else (
        10 if d.get("conformance") == "partial" else 0)
    if p95_ms is None:
        perf = 0.0
    elif p95_ms <= 50:
        perf = 30.0
    elif p95_ms >= 2000:
        perf = 0.0
    else:
        perf = 30.0 * (2000 - p95_ms) / (2000 - 50)
    desc = sum(w for _l, w, ok in _mcp_descriptor_parts(d) if ok)
    score = _with_owner_bonus(avail + conf + perf + desc, d)
    # A server our own scanner flagged must not sit in the top grades, whatever
    # else it scores. Held to C when suspicious, to E when malicious.
    verdict = d.get("safety_verdict")
    if verdict == "malicious":
        score = min(score, _band_ceiling("mcp", "E"))
    elif verdict == "suspicious":
        score = min(score, _band_ceiling("mcp", "C"))
    return round(score, 2)


# ---------------------------------------------------------------------------
# Unified rating: one 0-100 score + letter grade across all three resource
# types, so every page can show a "Top Rated" leaderboard and grade column.
#   MCP  -> existing quality_score (availability + conformance + performance)
#   A2A  -> availability(40) + conformance(30) + trust/confidence(30)
#   x402 -> availability(40) + trust/confidence(30) + on-chain demand(30)
# All three are availability-first and reuse signals we already probe/compute,
# mirroring the chiark-style quality model. No new crawl.
# ---------------------------------------------------------------------------
# Cut at percentiles of each type's live distribution (x402 and A2A re-cut on
# 2026-11-12 to keep each grade's share when the scorers gained new blocks): A ~5%, B+ ~15%, B ~35%,
# C+ ~50%, C ~70%, D ~80%. Bands are per-type because the three scorers measure
# different things -- one shared ladder left MCP unable to reach A at all while
# 62% of A2A agents sat there. "A" means top of its own kind.
_GRADE_BANDS_BY_KIND = {
    "x402": ((70, "A"), (65, "B+"), (55, "B"), (46, "C+"), (36, "C"), (9, "D")),
    "mcp": ((95, "A"), (88, "B+"), (72, "B"), (56, "C+"), (40, "C"), (20, "D")),
    "a2a": ((92, "A"), (90, "B+"), (85, "B"), (80, "C+"), (61, "C"), (55, "D")),
}
_GRADE_BANDS = _GRADE_BANDS_BY_KIND["x402"]


def grade_letter(score100, kind: str = "x402") -> str:
    s = score100 or 0
    for lo, g in _GRADE_BANDS_BY_KIND.get(kind, _GRADE_BANDS):
        if s >= lo:
            return g
    return "E"


def _a2a_card_parts(row) -> list:
    """Agent-card completeness as (label, weight, present).

    Replaces the old `confidence` term, which was a hardcoded 0.60 for 95.8%
    of agents -- a constant 18 points that separated nobody from anybody.
    """
    def _filled(key, blanks=("", "[]", "{}")):
        v = row.get(key)
        return v is not None and str(v).strip() not in blanks

    skills = row.get("skills")
    if isinstance(skills, str):
        try:
            skills = json.loads(skills)
        except (TypeError, json.JSONDecodeError):
            skills = None
    n_skills = len(skills) if isinstance(skills, list) else 0

    return [
        ("Skills declared", 8.0, n_skills > 0),
        ("Three or more skills", 4.0, n_skills >= 3),
        ("Callable endpoint published", 6.0, _filled("endpoint_url")),
        ("Capabilities declared", 4.0, _filled("capabilities")),
        ("Protocol version identified", 3.0, _filled("protocol_version")),
        ("Auth scheme declared", 3.0, _filled("auth_schemes")),
        ("Documentation published", 2.0, _filled("documentation_url")),
    ]


def _a2a_perf(latency_ms) -> float:
    """0..20. Card completeness is a checklist most agents pass, so without a
    continuous term the top three quarters of the catalogue all tie."""
    if latency_ms is None:
        return 0.0
    if latency_ms <= 50:
        return 20.0
    if latency_ms >= 1500:
        return 0.0
    return 20.0 * (1500 - latency_ms) / (1500 - 50)


def _score_a2a(row) -> float:
    d = row if isinstance(row, dict) else dict(row)
    health = probe_health(d)
    reachable = health in ("ok", "degraded")
    avail = 30 if health == "ok" else (
        12 if health == "degraded" else 0)
    conf = 20 if d.get("conformance") == "pass" else (
        8 if d.get("conformance") == "partial" else 0)
    card = sum(w for _l, w, ok in _a2a_card_parts(d) if ok) * (15.0 / 30.0)
    # Readiness is the one continuous signal most agents do not max out, so
    # it is what separates the agents that pass every checklist item.
    ready = 15.0 * _x402_ready(d) if reachable else 0.0
    score = avail + conf + card + _a2a_perf(d.get("latency_ms")) + ready
    # The owner bonus is folded in rather than added on top, so a claimed
    # agent that was already perfect does not tie with every other one at 100.
    if d.get("owner_verified"):
        score = score * (100.0 - _OWNER_BONUS) / 100.0 + _OWNER_BONUS
    return round(score, 1)


# A dead endpoint cannot be recommended today whatever it earned before, so
# its grade is held to the top of the D band.
# Read from the bands (top of D) so the cap follows when they are re-cut.

# A claimed listing has someone accountable for it, which is worth a nudge but
# not a promotion: most of the catalogue was crawled and its operators have
# never heard of us, so this has to stay small enough to be an incentive rather
# than a penalty on everyone else. Applied before the down/safety caps.
_OWNER_BONUS = 3.0


def _with_owner_bonus(score: float, row: dict) -> float:
    if not row.get("owner_verified"):
        return score
    return min(100.0, score + _OWNER_BONUS)

# "Top-graded" everywhere means A or B+, so the counters read the band instead
# of a copy of its value that goes stale when the bands move.
def _bplus(kind: str) -> int:
    return next(lo for lo, g in _GRADE_BANDS_BY_KIND[kind] if g == "B+")


def _band_ceiling(kind: str, grade: str) -> float:
    """Highest score that still lands in `grade` -- derived from the bands so
    caps follow when the bands move."""
    bands = _GRADE_BANDS_BY_KIND[kind]
    for i, (lo, g) in enumerate(bands):
        if g == grade:
            return 100.0 if i == 0 else bands[i - 1][0] - 0.1
    return bands[-1][0] - 0.1   # "E"



# availability / payability / demand / performance / readiness / trust.
# Demand is still the largest block -- paying customers are the scarce signal --
# but with only the first three, every healthy service past the demand caps
# tied at 100. The extra blocks are measured on every healthy service, so the
# top of the table spreads out without loosening the demand caps.
_W_AVAIL, _W_PAY, _W_DEMAND = 20.0, 15.0, 35.0
_W_PERF, _W_READY, _W_TRUST = 10.0, 15.0, 5.0

# Latency of the last probe: full marks at or under the first, none at the
# second, linear between.
_X402_FAST_MS, _X402_SLOW_MS = 200, 2000

# Transfers per distinct payer above which receipts look like one buyer's loop
# rather than a market; the discount bottoms out at half.
_CONCENTRATION_RATIO = 20.0


# Chain ids whose tokens carry no value; declaring one is not a settlement
# capability, and its balance says nothing about real demand.
_TESTNET_NETWORKS = {
    "eip155:84532", "84532", "base-sepolia",
    "eip155:11155111", "11155111", "sepolia",
    "eip155:80002", "80002", "amoy", "polygon-amoy",
    "solana:devnet", "devnet", "solana-devnet",
}


def _is_usable_payto(addr: str) -> bool:
    """False for an address that exists but cannot receive funds.

    A burn or all-zero address is worse than a missing one: the listing reads
    as payable, so scoring it as an address on record points agents at money
    they would lose.
    """
    a = (addr or "").strip().lower()
    if not a:
        return False
    if a.startswith("0x"):
        body = a[2:]
        if len(body) != 40 or set(body) == {"0"}:
            return False
        if body.endswith("dead") and set(body[:-4]) == {"0"}:
            return False
    return True


def _payto_of(row) -> str:
    """The payTo a row advertises, wherever the descriptor happened to put it."""
    pay = row.get("payment")
    if isinstance(pay, str):
        try:
            pay = json.loads(pay)
        except (TypeError, json.JSONDecodeError):
            pay = None
    if not isinstance(pay, dict):
        return ""
    accepts = pay.get("accepts")
    first = (accepts[0] if isinstance(accepts, list) and accepts
             and isinstance(accepts[0], dict) else {})
    return str(pay.get("pay_to") or pay.get("payTo")
               or first.get("payTo") or first.get("pay_to") or "")


def network_id(net) -> str:
    """A comparable chain id from the shapes descriptors use in the wild.

    Seen as a bare string, as an int chain id, and as an object carrying
    caip2 / chainId / name. Lowercasing the latter two raised AttributeError
    and killed the reverify mirror step after its work had already committed.
    """
    if isinstance(net, dict):
        net = net.get("caip2") or net.get("chainId") or net.get("name") or ""
    if isinstance(net, (list, tuple)):
        net = net[0] if net else ""
        if isinstance(net, dict):
            net = net.get("caip2") or net.get("chainId") or net.get("name") or ""
    return str(net or "").strip().lower()


def _payability_parts(row) -> list:
    """The five payability signals as (label, weight, present) triples.

    Replaces the former `confidence` term, which was 62% another directory's
    score, 11% a hardcoded 0.8 and 27% absent -- it measured which crawler
    found the listing, not the service.
    """
    pay = row.get("payment")
    if isinstance(pay, str):
        try:
            pay = json.loads(pay)
        except (TypeError, json.JSONDecodeError):
            pay = None
    if not isinstance(pay, dict):
        pay = {}
    accepts = pay.get("accepts")
    first = (accepts[0] if isinstance(accepts, list) and accepts
             and isinstance(accepts[0], dict) else {})
    addr = str(pay.get("pay_to") or pay.get("payTo")
               or first.get("payTo") or first.get("pay_to") or "")
    net = network_id(pay.get("network") or first.get("network")
                     or pay.get("chains") or pay.get("networks"))
    return [
        ("Answers a real HTTP 402 challenge", 15.0, bool(row.get("x402_ok"))),
        ("Publishes a /.well-known/x402 descriptor", 5.0,
         bool(row.get("well_known_url"))),
        ("Payment address on record", 5.0, _is_usable_payto(addr)),
        ("Settlement network declared", 3.0,
         bool(net) and net not in _TESTNET_NETWORKS),
        ("Price declared", 2.0, any(v is not None for v in (
            pay.get("max_amount_usdc"), pay.get("price_min_usd"),
            first.get("maxAmountRequired"), first.get("price")))),
    ]


def _payability(row) -> float:
    """0..1 for "can an agent actually pay this", from our own probes only."""
    return sum(w for _l, w, ok in _payability_parts(row) if ok) / 30.0


def _demand_counts(row) -> tuple:
    """(payers, transfers) of the latest 30-day window, split across every
    listing that shares the payTo, so ten listings on one wallet do not each
    claim the wallet's whole demand."""
    if row.get("payto_checked"):
        tx = row.get("payto_tx_30d")
        if tx is None:
            tx = row.get("tx_30d")
    else:
        tx = row.get("tx_30d") or row.get("payto_tx_30d")
    payers = row.get("payto_payers_30d") or 0
    n = max(1, int(row.get("payto_shared") or 1))
    return payers / n, (tx or 0) / n


def _concentration(payers: float, tx: float) -> float:
    """1.0, falling to 0.5 as transfers per payer climb past the ratio."""
    import math
    if payers <= 0 or tx <= 0:
        return 1.0
    ratio = tx / payers
    if ratio <= _CONCENTRATION_RATIO:
        return 1.0
    return max(0.5, 1.0 - 0.25 * math.log10(ratio / _CONCENTRATION_RATIO))


def _demand(row) -> float:
    """0..1 from on-chain USDC receipts, weighted 2:1 toward distinct payers.

    Payer count is the harder number to fake, which is why the design note
    ranks it above raw transfer count. Caps stay at 1000 payers / 10k
    transfers; a shared wallet is split and a single-buyer loop discounted.
    """
    import math
    payers, tx = _demand_counts(row)
    f = 0.0
    if payers > 0:
        f += (2 / 3) * min(1.0, math.log10(payers + 1) / 3.0)
    if tx > 0:
        f += (1 / 3) * min(1.0, math.log10(tx + 1) / 4.0)
    return f * _concentration(payers, tx)


def _x402_perf(row) -> float:
    """0..1 from the last probe latency; only a reachable endpoint earns it."""
    lat = row.get("latency_ms")
    if probe_health(row) not in ("ok", "degraded") or lat is None:
        return 0.0
    if lat <= _X402_FAST_MS:
        return 1.0
    if lat >= _X402_SLOW_MS:
        return 0.0
    return (_X402_SLOW_MS - lat) / (_X402_SLOW_MS - _X402_FAST_MS)


def _x402_ready(row) -> float:
    """0..1 readiness score; scored only while the endpoint is reachable, so a
    dead listing does not climb on paperwork."""
    if probe_health(row) not in ("ok", "degraded"):
        return 0.0
    r = row.get("readiness_score")
    try:
        return max(0.0, min(1.0, float(r) / 100.0)) if r is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


def _score_x402(row) -> float:
    d = row if isinstance(row, dict) else dict(row)
    health = probe_health(d)
    avail = {"ok": 1.0, "degraded": 0.45, "unknown": 0.22}.get(health, 0.0)
    score = (_W_AVAIL * avail + _W_PAY * _payability(d)
             + _W_DEMAND * _demand(d) + _W_PERF * _x402_perf(d)
             + _W_READY * _x402_ready(d)
             + (_W_TRUST if d.get("owner_verified") else 0.0))
    if health == "down":
        score = min(score, _band_ceiling("x402", "D"))
    return round(score, 1)


def score_breakdown(row) -> dict:
    """Per-signal explanation of an x402 grade, for the public detail page."""
    d = row if isinstance(row, dict) else dict(row)
    health = probe_health(d)
    avail_f = {"ok": 1.0, "degraded": 0.45, "unknown": 0.22}.get(health, 0.0)

    http_status = d.get("http_status")
    avail_note = {
        "ok": "Endpoint responded" + (f" (HTTP {http_status})" if http_status else ""),
        "degraded": "Reachable but returned "
                    + (f"HTTP {http_status}" if http_status else "an error"),
        "down": "Endpoint did not respond",
    }.get(health, "Not probed yet")

    pay_parts = _payability_parts(d)
    # A signal we never looked for is not a signal we looked for and missed.
    # Until a verification pass finishes, x402_ok and payment are both NULL and
    # none of the five payability signals has been measured.
    pay_unmeasured = d.get("x402_ok") is None and not d.get("payment")
    payers = d.get("payto_payers_30d")
    tx = (d.get("payto_tx_30d") if d.get("payto_checked")
          and d.get("payto_tx_30d") is not None
          else d.get("tx_30d") or d.get("payto_tx_30d"))
    if d.get("payto_checked") and d.get("payto_tx_30d") is None:
        demand_note = ("Not measured: payments on this listing's chain cannot yet be "
                       "told apart from plain transfers (no EIP-3009)")
    elif d.get("payto_checked"):
        demand_note = (f"{payers or 0} distinct payers, {tx or 0} EIP-3009 USDC payments "
                       "in the last 30 days")
        shared = int(d.get("payto_shared") or 1)
        if shared > 1:
            demand_note += (f"; the wallet is shared by {shared} listings, "
                            f"so each is credited 1/{shared}")
        sp, st = _demand_counts(d)
        if _concentration(sp, st) < 1.0:
            demand_note += ("; discounted because most transfers come from "
                            "few payers")
    elif any(ok for lbl, _w, ok in pay_parts if lbl == "Payment address on record"):
        demand_note = "Payment address on record, not yet queried on-chain"
    elif not _payto_of(d):
        demand_note = "No payment address on record, so demand cannot be measured"
    else:
        demand_note = ("Payment address is a burn or placeholder address, "
                       "so demand cannot be measured")

    def _ago(ts):
        if not ts:
            return None
        mins = max(0, int((time.time() - ts) / 60))
        if mins < 60:
            return f"{mins} min ago"
        if mins < 60 * 48:
            return f"{mins // 60} h ago"
        return f"{mins // 1440} d ago"

    return {
        "score": _score_x402(d),
        "grade": grade_letter(_score_x402(d)),
        "capped": health == "down",
        "components": [
            {"name": "Availability", "max": _W_AVAIL,
             "points": round(_W_AVAIL * avail_f, 1), "note": avail_note},
            {"name": "Payability", "max": _W_PAY,
             "points": round(_W_PAY * _payability(d), 1), "note": None,
             "parts": [{"label": l, "ok": ok,
                        "state": "yes" if ok
                        else ("unknown" if pay_unmeasured else "no")}
                       for l, _w, ok in pay_parts]},
            {"name": "Demand", "max": _W_DEMAND,
             "points": round(_W_DEMAND * _demand(d), 1), "note": demand_note,
             "unmeasured": not d.get("payto_checked")},
            {"name": "Performance", "max": _W_PERF,
             "points": round(_W_PERF * _x402_perf(d), 1),
             "note": (f"Last probe answered in {d.get('latency_ms')} ms "
                      f"(full marks at {_X402_FAST_MS} ms or less)"
                      if health in ("ok", "degraded")
                      and d.get("latency_ms") is not None
                      else "No latency from a reachable probe yet")},
            {"name": "Readiness", "max": _W_READY,
             "points": round(_W_READY * _x402_ready(d), 1),
             "note": (f"Agent readiness {round(float(d['readiness_score']))}/100"
                      if d.get("readiness_score") is not None
                      else "Not assessed yet")},
            {"name": "Owner verified", "max": _W_TRUST,
             "points": _W_TRUST if d.get("owner_verified") else 0.0,
             "note": ("Operator proved control of this domain"
                      if d.get("owner_verified")
                      else "Nobody has claimed this listing yet")},
        ],
        "health_checked": _ago(d.get("health_checked")),
        "payto_checked": _ago(d.get("payto_checked")),
    }


def rate_row(kind: str, row) -> tuple:
    """Return (score_0_100, grade_letter) for a resource row dict/Row."""
    d = row if isinstance(row, dict) else dict(row)
    if kind == "mcp":
        s = float(d.get("quality_score") or 0)
    elif kind == "a2a":
        s = d.get("quality_score")
        s = _score_a2a(d) if s is None else float(s)
    else:  # x402
        s = _score_x402(d)
    return s, grade_letter(s, kind)


_EXPORT_SPECS = {
    "x402": ("services", row_to_dict),
    "mcp": ("mcp_servers", mcp_row_to_dict),
    "a2a": ("a2a_agents", a2a_row_to_dict),
}


def export_listings(conn: sqlite3.Connection, kind: str, after_id: int = 0,
                    limit: int = 500) -> list[dict]:
    """Keyset-paginated bulk export ordered by id.

    search() ranks rows with a multi-tier ORDER BY that no index can satisfy,
    so LIMIT/OFFSET degrades to O(offset) as callers page deeper. Bulk mirrors
    do not need ranking, so this walks the primary key and stays index-backed
    at any depth.
    """
    spec = _EXPORT_SPECS.get(kind)
    if spec is None:
        raise ValueError(f"unknown kind: {kind!r}")
    table, to_dict = spec
    rows = conn.execute(
        f"SELECT * FROM {table} WHERE id > ? ORDER BY id LIMIT ?",
        (int(after_id), int(limit)),
    ).fetchall()
    return [to_dict(r) for r in rows]


def record_service_paytos(conn: sqlite3.Connection, observed: dict,
                         ts: int) -> int:
    """Remember which payTo addresses each service advertised, and when.

    ``observed`` maps service_id -> [(chain, address), ...] as parsed from
    that service's own verified payment descriptor.
    """
    rowsn = 0
    for sid, keys in observed.items():
        for chain, addr in keys:
            conn.execute(
                "INSERT INTO service_paytos(service_id, chain, address, "
                "first_seen, last_seen) VALUES(?,?,?,?,?) "
                "ON CONFLICT(service_id, chain, address) DO UPDATE SET "
                "last_seen=excluded.last_seen",
                (sid, chain, addr, ts, ts),
            )
            rowsn += 1
    return rowsn


def record_payto_activity(conn: sqlite3.Connection, results: dict, ts: int) -> int:
    """Store per-address on-chain results: {(chain, address): result}.

    Only successful reads are stored; a failed read keeps the previous row.
    """
    n = 0
    for (chain, addr), res in results.items():
        if not res or not res.get("ok"):
            continue
        measured = not res.get("unmeasured")
        conn.execute(
            "INSERT INTO payto_activity(chain, address, tx_30d, payers_30d, raw_tx_30d, "
            "measured, checked_at) VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(chain, address) DO UPDATE SET tx_30d=excluded.tx_30d, "
            "payers_30d=excluded.payers_30d, raw_tx_30d=excluded.raw_tx_30d, "
            "measured=excluded.measured, checked_at=excluded.checked_at",
            (chain, addr,
             int(res.get("tx") or 0) if measured else None,
             int(res.get("payers") or 0) if measured else None,
             res.get("raw_tx"), int(measured), ts))
        if measured and "daily" in res:
            from .crawlers import pattern_fields
            f = pattern_fields(res)
            conn.execute(
                "UPDATE payto_activity SET daily_json=?, max_window_tx=?, amount_sum_usd=?, "
                "distinct_amounts=?, top_amount_share=?, daily_usd_json=?, weekly_payers_json=?, "
                "first_paid_at=CASE WHEN ? IS NULL THEN first_paid_at "
                "WHEN first_paid_at IS NULL OR ? < first_paid_at THEN ? ELSE first_paid_at END, "
                "pattern_since=COALESCE(pattern_since, ?) WHERE chain=? AND address=?",
                (f["daily_json"], f["max_window_tx"], f["amount_sum_usd"], f["distinct_amounts"],
                 f["top_amount_share"], f["daily_usd_json"], f["weekly_payers_json"],
                 f["first_paid_at"], f["first_paid_at"], f["first_paid_at"], ts, chain, addr))
        n += 1
    return n


def record_onchain_weeks(conn: sqlite3.Connection, rows: list, ts: int) -> int:
    """Store the weeks of a full sweep: (week, scope, payments, amount_usd, payers, paid_addresses, addresses)."""
    conn.executemany(
        "INSERT INTO onchain_weeks(week, scope, payments, amount_usd, payers, paid_addresses, addresses, "
        "measured_at) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(week, scope) DO UPDATE SET "
        "payments=excluded.payments, amount_usd=excluded.amount_usd, payers=excluded.payers, "
        "paid_addresses=excluded.paid_addresses, addresses=excluded.addresses, measured_at=excluded.measured_at",
        [(*row, ts) for row in rows])
    return len(rows)


# A payTo last seen this long ago no longer counts as shared.
_PAYTO_SHARED_WINDOW = 30 * 86400


def update_payto_shared(conn, now: int | None = None) -> int:
    """services.payto_shared = how many reachable listings advertise the same
    wallet (largest over the listing's own wallets), from the last 30 days.

    Only ok/degraded listings count: crawlers leave dead copies behind, and a
    wallet with 2 live listings and 127 dead ones must split by 2, not 129.
    Only EVM hex addresses are case-folded; base58 (Solana) is case-sensitive.
    """
    changes, shared = payto_shared_changes(conn, now)
    for i in range(0, len(changes), 1000):
        conn.executemany("UPDATE services SET payto_shared=? WHERE id=?",
                         changes[i:i + 1000])
    return shared


def payto_shared_changes(conn, now: int | None = None) -> tuple[list[tuple], int]:
    """(new payto_shared, id) for each service whose value differs from what
    update_payto_shared would store, and how many services share a wallet.
    Only reads, so the aggregate can run off the write lock."""
    since = int(now or time.time()) - _PAYTO_SHARED_WINDOW
    key = "CASE WHEN {0} LIKE '0x%' THEN lower({0}) ELSE {0} END"
    rows = conn.execute(
        "SELECT p.service_id sid, MAX(c.n) n FROM service_paytos p JOIN ("
        " SELECT q.chain, " + key.format("q.address") + " a,"
        " COUNT(DISTINCT q.service_id) n"
        " FROM service_paytos q JOIN services s ON s.id=q.service_id"
        " WHERE q.last_seen>=? AND s.health IN ('ok','degraded') AND s.down_since IS NULL"
        " GROUP BY 1, 2"
        ") c ON c.chain=p.chain AND c.a=" + key.format("p.address") + " "
        "WHERE p.last_seen>=? GROUP BY p.service_id", (since, since)).fetchall()
    want = {r["sid"]: int(r["n"]) for r in rows if (r["n"] or 0) > 1}
    have = {r[0]: r[1] for r in conn.execute(
        "SELECT id, payto_shared FROM services WHERE payto_shared IS NOT NULL")}
    changes = [(n, sid) for sid, n in want.items() if have.get(sid) != n]
    changes += [(None, sid) for sid in have if sid not in want]
    return changes, len(want)


def _scored(row, score) -> tuple:
    d = dict(row)
    old = d.pop("quality_score")
    return score(d), d["id"], old


def _service_scores(conn) -> list[tuple]:
    rows = conn.execute(
        "SELECT id, health, x402_ok, well_known_url, payment, tx_30d, "
        "payto_tx_30d, payto_payers_30d, payto_checked, payto_shared, "
        "latency_ms, readiness_score, owner_verified, quality_score, down_since FROM services").fetchall()
    return [_scored(r, _score_x402) for r in rows]


def _a2a_scores(conn) -> list[tuple]:
    return [_scored(r, _score_a2a) for r in conn.execute("SELECT * FROM a2a_agents")]


def _mcp_scores(conn) -> list[tuple]:
    rows = conn.execute(
        "SELECT id, health, conformance, latency_p95_ms, tool_count, tools_json, "
        "source_code_url, package_name, transport, safety_verdict, "
        "owner_verified, quality_score, down_since FROM mcp_servers").fetchall()
    return [_scored(r, mcp_quality_score) for r in rows]


def rescore_services(conn) -> int:
    """Recompute and store services.quality_score.

    The homepage counter and the leaderboard read this column instead of
    re-deriving the formula in SQL, which is how the two used to drift apart.
    """
    update_payto_shared(conn)
    updates = [(score, id_) for score, id_, _ in _service_scores(conn)]
    for start in range(0, len(updates), 1000):
        conn.executemany("UPDATE services SET quality_score=? WHERE id=?",
                         updates[start:start + 1000])
    return len(updates)


def rescore_a2a(conn) -> int:
    ups = [(score, id_) for score, id_, _ in _a2a_scores(conn)]
    for i in range(0, len(ups), 1000):
        conn.executemany("UPDATE a2a_agents SET quality_score=? WHERE id=?",
                         ups[i:i + 1000])
    return len(ups)


def rescore_mcp(conn) -> int:
    ups = [(score, id_) for score, id_, _ in _mcp_scores(conn)]
    for i in range(0, len(ups), 1000):
        conn.executemany("UPDATE mcp_servers SET quality_score=? WHERE id=?",
                         ups[i:i + 1000])
    return len(ups)


SCORE_TABLES = (("services", _service_scores), ("mcp_servers", _mcp_scores),
                ("a2a_agents", _a2a_scores))


def rescore_changed(table: str, scores, *, chunk: int = 2000) -> tuple[int, int]:
    """Score on a read connection, then write only changed scores, a chunk per
    transaction. Returns (rows scored, rows written); a row whose score changed
    meanwhile keeps the newer value."""
    with closing(connect(read_only=True)) as conn:
        scored = scores(conn)
    changed = [row for row in scored if row[0] != row[2]]
    for start in range(0, len(changed), chunk):
        def op(part=changed[start:start + chunk]):
            with writer() as conn:
                conn.executemany(f"UPDATE {table} SET quality_score=? "
                                 "WHERE id=? AND quality_score IS ?", part)
        with_retry(op)
    return len(scored), len(changed)


def attach_ratings(kind: str, rows: list) -> list:
    """Annotate each row dict in-place with unrounded score (0-10) + grade."""
    for d in rows:
        if kind == "mcp" and _is_code_only(d):
            d["score"] = d["score100"] = d["grade"] = None
            continue
        s100, g = rate_row(kind, d)
        d["score"] = s100 / 10.0
        d["score100"] = s100
        d["grade"] = g
    return rows


def grade_mix_all(conn) -> dict:
    """A/B+ share per type, read from each table's stored quality_score so the
    counter cannot drift away from the Python scorer."""
    cur = conn.cursor()
    out = {}
    # MCP: quality_score already stored. A/B+ == score >= 70.
    r = cur.execute(
        "SELECT COUNT(*) n, SUM(CASE WHEN quality_score>=? THEN 1 ELSE 0 END) ap "
        "FROM mcp_servers WHERE health='ok'", (_bplus("mcp"),)).fetchone()
    n, ap = (r["n"] or 0), (r["ap"] or 0)
    out["mcp"] = {"a_plus": ap, "share": round(100 * ap / n) if n else 0}
    r = cur.execute(
        "SELECT COUNT(*) n, "
        "SUM(CASE WHEN COALESCE(quality_score,0)>=? THEN 1 ELSE 0 END) ap "
        "FROM a2a_agents WHERE health='ok'", (_bplus("a2a"),)).fetchone()
    n, ap = (r["n"] or 0), (r["ap"] or 0)
    out["a2a"] = {"a_plus": ap, "share": round(100 * ap / n) if n else 0}
    r = cur.execute(
        "SELECT COUNT(*) n, "
        "SUM(CASE WHEN COALESCE(quality_score,0)>=? THEN 1 ELSE 0 END) ap "
        "FROM services WHERE health='ok'", (_bplus("x402"),)).fetchone()
    n, ap = (r["n"] or 0), (r["ap"] or 0)
    out["x402"] = {"a_plus": ap, "share": round(100 * ap / n) if n else 0}
    return out


def top_rated(conn, kind: str, limit: int = 20) -> list:
    """Highest-rated healthy resources of a type, annotated with score+grade."""
    if kind == "mcp":
        raw = conn.execute(
            "SELECT * FROM mcp_servers WHERE health='ok' "
            f"AND {mcp_scope_sql('remote')} "
            "AND slug!='agent-tools-x402-directory' "
            "ORDER BY quality_score DESC, confidence DESC, updated_at DESC "
            "LIMIT ?", (limit,)).fetchall()
        rows = [mcp_row_to_dict(r) for r in raw]
        return attach_ratings("mcp", rows)
    if kind == "a2a":
        raw = conn.execute(
            "SELECT * FROM a2a_agents WHERE health='ok' ORDER BY "
            "COALESCE(quality_score,0) DESC, updated_at DESC LIMIT ?",
            (limit,)).fetchall()
        return attach_ratings("a2a", [a2a_row_to_dict(r) for r in raw])
    # x402
    raw = conn.execute(
        "SELECT * FROM services WHERE health='ok' ORDER BY "
        "COALESCE(quality_score,0) DESC, COALESCE(payto_payers_30d,0) DESC, "
        "COALESCE(tx_30d,0) DESC, updated_at DESC LIMIT ?", (limit,)).fetchall()
    return attach_ratings("x402", [dict(r) for r in raw])


# Curated topic keywords used to bucket MCP servers (which carry no tags).
# Each keyword is also a working full-text search term, so a category link
# (/mcp?q=<keyword>) returns exactly the servers counted here.
_MCP_TOPIC_KEYWORDS = (
    "search", "web", "data", "database", "finance", "payment", "crypto",
    "wallet", "trading", "blockchain", "weather", "maps", "github", "code",
    "deploy", "ai", "llm", "image", "video", "audio", "pdf", "document",
    "email", "calendar", "news", "social", "api", "automation", "security",
    "analytics", "translation", "knowledge",
)


def mcp_categories(conn, min_count=3):
    """Bucket MCP servers by curated topic keyword (name + description).

    Returns [{category, count}] sorted by count desc. Each `category` is a
    searchable keyword: link to /mcp?q=<category> to see the matching servers.
    """
    rows = conn.execute(
        f"SELECT name, description FROM mcp_servers WHERE {mcp_scope_sql('remote')}"
    ).fetchall()
    counts = {k: 0 for k in _MCP_TOPIC_KEYWORDS}
    for r in rows:
        text = ((r["name"] or "") + " " + (r["description"] or "")).lower()
        for k in _MCP_TOPIC_KEYWORDS:
            if k in text:
                counts[k] += 1
    out = [{"category": k, "count": c} for k, c in counts.items() if c >= min_count]
    out.sort(key=lambda d: (-d["count"], d["category"]))
    return out


def a2a_categories(conn, min_count=1):
    """Aggregate A2A agents by skill tag.

    Returns [{category, count}] where count is the number of agents that
    expose at least one skill carrying that tag. Link to /a2a?q=<category>.
    """
    rows = conn.execute(
        "SELECT skills FROM a2a_agents WHERE skills IS NOT NULL AND skills != ''"
    ).fetchall()
    counts: dict[str, int] = {}
    for r in rows:
        try:
            skills = json.loads(r["skills"])
        except (TypeError, json.JSONDecodeError):
            continue
        seen: set[str] = set()
        for s in (skills or []):
            if not isinstance(s, dict):
                continue
            for t in (s.get("tags") or []):
                t = str(t).strip().lower()
                if t:
                    seen.add(t)
        for t in seen:
            counts[t] = counts.get(t, 0) + 1
    out = [{"category": t, "count": c} for t, c in counts.items() if c >= min_count]
    out.sort(key=lambda d: (-d["count"], d["category"]))
    return out


SHARED_HOST_MIN_PATHS = 20


def _host_and_path(url: str) -> tuple[str, str]:
    try:
        u = urlparse(url or "")
    except ValueError:
        return "", ""
    host = (u.hostname or "").lower()
    if not host:
        return "", ""
    return host, (u.path or "/")


def refresh_shared_hosts(
    conn: sqlite3.Connection, min_paths: int = SHARED_HOST_MIN_PATHS
) -> int:
    """Rebuild the list of hosts that multiplex unrelated operators.

    Whole-host domain verification is refused on these: the listing author
    cannot change what the gateway returns, and the platform that can is not
    the author.
    """
    paths: dict[str, set] = {}
    listings: dict[str, int] = {}
    for sql in (
        "SELECT url FROM services WHERE url IS NOT NULL AND url != ''",
        "SELECT endpoint_url FROM mcp_servers "
        "WHERE endpoint_url IS NOT NULL AND endpoint_url != ''",
        "SELECT COALESCE(endpoint_url, card_url) FROM a2a_agents "
        "WHERE COALESCE(endpoint_url, card_url) IS NOT NULL",
    ):
        for row in conn.execute(sql):
            host, path = _host_and_path(row[0])
            if not host:
                continue
            paths.setdefault(host, set()).add(path)
            listings[host] = listings.get(host, 0) + 1

    # Path count only finds candidates. Whether the paths belong to unrelated
    # authors is a judgement call, so a human verdict outlives every refresh.
    existing = {
        r["host"]: dict(r)
        for r in conn.execute("SELECT * FROM shared_hosts")
    }
    now = int(time.time())
    candidate_hosts = {
        h for h, host_paths in paths.items() if len(host_paths) >= min_paths
    }
    reviewed_hosts = {
        host for host, row in existing.items()
        if row["verdict"] in ("shared", "single_operator")
    }
    rows = [
        (host, len(paths.get(host, set())), listings.get(host, 0),
         existing.get(host, {}).get("verdict", "unreviewed"), now)
        for host in sorted(candidate_hosts | reviewed_hosts)
    ]
    conn.execute("DELETE FROM shared_hosts")
    conn.executemany(
        "INSERT INTO shared_hosts(host, path_count, listing_count, verdict, "
        "updated_at) VALUES (?,?,?,?,?)",
        rows,
    )
    conn.commit()
    return len(rows)


def listings_for_host(conn: sqlite3.Connection, host: str) -> list[dict]:
    """Every listing served by a host, so a fresh claim can be handed its work.

    LIKE only narrows the scan; membership is decided by parsing the URL, since
    a substring match would also catch example.com.evil.net.
    """
    host = (host or "").strip().lower()
    if not host:
        return []
    out: list[dict] = []
    like = "%" + host + "%"
    for kind, table, col, path in (
            ("x402", "services", "url", "/services/%s"),
            ("mcp", "mcp_servers", "endpoint_url", "/mcp/servers/%s"),
            ("a2a", "a2a_agents", "COALESCE(endpoint_url, card_url)",
             "/a2a/agents/%s")):
        rows = conn.execute(
            "SELECT slug, name, %s AS u FROM %s WHERE lower(%s) LIKE ?"
            % (col, table, col), (like,)).fetchall()
        for r in rows:
            if _host_and_path(r["u"] or "")[0] != host:
                continue
            out.append({"kind": kind, "slug": r["slug"], "name": r["name"],
                        "view_url": path % r["slug"],
                        "edit_url": "/api/v1/listings/%s/%s" % (kind, r["slug"])})
    return out


def is_shared_host(conn: sqlite3.Connection, host: str) -> bool:
    """Whether whole-host verification must be refused for this host.

    Unreviewed candidates count as shared: over-refusing costs an email,
    under-refusing hands one party control over other people's listings.
    """
    if not host:
        return False
    row = conn.execute(
        "SELECT verdict FROM shared_hosts WHERE host = ?", (host.lower(),)
    ).fetchone()
    return bool(row) and row["verdict"] != "single_operator"


def realign_a2a_identity(conn: sqlite3.Connection, ids) -> int:
    """Rebuild the identity criterion of stored A2A readiness reports for the claim flag as it is now.

    The report is stored when a listing is probed and the flag moves when a claim is verified or lapses, so
    either write can leave the other behind: on 2026-12-21 three pages told their owners to claim the listing
    hours after the claim. Called in the transaction that moves the flag and in the one that stores reports.
    Returns how many reports changed.
    """
    from . import a2a_readiness
    ids = [int(i) for i in ids]
    rebuilt = []
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        for r in conn.execute(
                "SELECT id, COALESCE(owner_verified,0) AS _v, readiness_json FROM a2a_agents "
                "WHERE readiness_json IS NOT NULL AND id IN (%s)" % ",".join("?" * len(chunk)),
                chunk).fetchall():
            try:
                report = a2a_readiness.with_claim(json.loads(r["readiness_json"]), bool(r["_v"]))
            except (TypeError, ValueError):
                continue
            if report is not None:
                rebuilt.append((report["score"], report["grade"],
                                json.dumps(report, ensure_ascii=False, separators=(",", ":")), r["id"]))
    conn.executemany(
        "UPDATE a2a_agents SET readiness_score=?, readiness_grade=?, readiness_json=? WHERE id=?", rebuilt)
    return len(rebuilt)


def sync_owner_verified(conn: sqlite3.Connection) -> dict[str, int]:
    """Project verified domain claims onto the three listing tables.

    Stored rather than joined so the scorers keep taking a plain row. Rebuilt
    wholesale on every run: a partial update is how a projection starts lying.
    Rows whose flag moved are rescored here too -- a badge that appears hours
    before the score it earns reads like a bug. An A2A row's stored readiness
    report carries the flag as well (realign_a2a_identity), and its score feeds
    the quality score, so the report is rebuilt first.
    """
    from . import ownership
    claims = list(conn.execute(
        "SELECT host,scope_path,method FROM domain_ownership WHERE status='verified'"))
    hosts = {claim["host"] for claim in claims
             if claim["scope_path"] is None and claim["method"] in ownership.METHODS
             and not is_shared_host(conn, claim["host"])}
    scopes = {(claim["host"], form) for claim in claims
              if claim["scope_path"] is not None and claim["method"] in ownership.URL_METHODS
              for form in ownership.scope_forms(claim["scope_path"])}
    scoped_hosts = {host for host, _scope in scopes}
    out: dict[str, int] = {}
    for table, url_expr, score_fn in (
        ("services", "url", _score_x402),
        ("mcp_servers", "endpoint_url", mcp_quality_score),
        ("a2a_agents", "COALESCE(endpoint_url, card_url)", _score_a2a),
    ):
        marked: list[int] = []
        changed: list[int] = []
        for r in conn.execute(
                "SELECT id, %s AS _u, COALESCE(owner_verified,0) AS _v FROM %s"
                % (url_expr, table)):
            host, _ = _host_and_path(r["_u"] or "")
            flag = 1 if host in hosts else 0
            if not flag and host in scoped_hosts:
                try:
                    flag = int(ownership.claim_url_scope(r["_u"]) in scopes)
                except ownership.UnsafeTarget:
                    flag = 0
            if flag:
                marked.append(r["id"])
            if flag != r["_v"]:
                changed.append(r["id"])

        conn.execute(
            "UPDATE %s SET owner_verified=0 WHERE COALESCE(owner_verified,0)=1"
            % table)
        for i in range(0, len(marked), 500):
            chunk = marked[i:i + 500]
            conn.execute(
                "UPDATE %s SET owner_verified=1 WHERE id IN (%s)"
                % (table, ",".join("?" * len(chunk))), chunk)

        if table == "a2a_agents":
            realign_a2a_identity(conn, changed)
        for i in range(0, len(changed), 500):
            chunk = changed[i:i + 500]
            rows = conn.execute(
                "SELECT * FROM %s WHERE id IN (%s)"
                % (table, ",".join("?" * len(chunk))), chunk).fetchall()
            conn.executemany(
                "UPDATE %s SET quality_score=? WHERE id=?" % table,
                [(score_fn(dict(r)), r["id"]) for r in rows])

        out[table] = len(marked)
    conn.commit()
    return out

def key_user_login(provider_uid: str) -> str:
    # Hash of the random provider_uid: stable, and does not reveal signup order.
    return "agent-" + hashlib.sha256(provider_uid.encode()).hexdigest()[:12]


def backfill_key_user_logins(conn: sqlite3.Connection) -> None:
    rows = conn.execute(
        "SELECT id, provider_uid, login FROM users WHERE provider='domain'"
    ).fetchall()
    for uid, puid, login in rows:
        if not login or login == "agent-%d" % uid:
            conn.execute("UPDATE users SET login=? WHERE id=?",
                         (key_user_login(puid), uid))


def upsert_user(conn: sqlite3.Connection, provider: str, provider_uid: str,
                login: str | None = None, avatar_url: str | None = None,
                email: str | None = None, email_verified: bool = False) -> int:
    """Insert/refresh an OAuth identity, keyed on the provider's stable id.

    Not keyed on email: GitHub handles and addresses both change, the numeric
    id does not. `email` is contact information only -- it never authorises an
    edit.
    """
    now = int(time.time())
    row = conn.execute(
        "SELECT id FROM users WHERE provider=? AND provider_uid=?",
        (provider, provider_uid)).fetchone()
    if row is None:
        cur = conn.execute(
            "INSERT INTO users(provider, provider_uid, login, avatar_url, "
            "email, email_verified, status, created_at, last_login_at) "
            "VALUES (?,?,?,?,?,?,'active',?,?)",
            (provider, provider_uid, login, avatar_url, email,
             1 if email_verified else 0, now, now))
        conn.commit()
        return int(cur.lastrowid)
    conn.execute(
        "UPDATE users SET login=?, avatar_url=?, email=COALESCE(?, email), "
        "email_verified=?, last_login_at=? WHERE id=?",
        (login, avatar_url, email, 1 if email_verified else 0, now, row["id"]))
    conn.commit()
    return int(row["id"])


_EDITABLE_FIELDS = {
    "x402": ("name", "description", "category", "tags", "links", "url", "mcp_url",
             "method", "price_usdc", "resources", "well_known_url", "openapi_url", "call_example"),
    "mcp": ("name", "description", "tags", "links", "homepage_url", "endpoint_url", "cost_hint",
            "auth_method", "pricing"),
    "a2a": ("name", "description", "links", "homepage_url", "documentation_url",
            "provider_name", "endpoint_url", "card_url"),
}

# 改这些字段等于改这条 listing 指向谁，只接受该账号已验证过的 host。
_ENDPOINT_FIELDS = {
    "x402": ("url", "mcp_url"),
    "mcp": ("endpoint_url",),
    "a2a": ("endpoint_url", "card_url"),
}

# endpoint 一变，实测结论就不再适用于新地址，全部清空等待重测。
_MEASURED_RESET = {
    "x402": ("health", "health_checked", "latency_ms", "http_status", "x402_ok",
         "quality_score", "resource_count", "resource_samples", "payment",
            "call_info", "chains", "price_min", "price_max", "facilitator",
                "well_known_url", "descriptor_checked_at",
                 "openapi_url", "quality", "confidence", "currency", "conformance",
         "tx_30d",
             "payto_tx_30d", "payto_payers_30d", "payto_checked", "down_since",
             "last_seen", "latency_ms", "address_status", "address_checked"),
    "mcp": ("health", "health_checked", "latency_ms", "http_status", "tool_count",
            "tools_json", "tools_text", "latency_p95_ms", "quality_score",
            "conformance", "down_since", "last_success_at", "safety_verdict",
        "safety_score", "safety_reasons", "x402_supported", "auth_discovery_json",
            "auth_discovery_checked", "server_card_json", "card_tools"),
    "a2a": ("health", "health_checked", "latency_ms", "conformance",
        "quality_score", "down_since", "last_success_at",
        "x402_supported", "x402_asked", "x402_answer", "x402_quote", "price_hint_usd", "payto"),
}
_KIND_TABLE = {"x402": "services", "mcp": "mcp_servers", "a2a": "a2a_agents"}
# Only the field the measurements were taken against invalidates them. An x402
# listing is probed at `url`; `mcp_url` is a second address on the same service
# and moving it says nothing about the numbers gathered from the first.
_PRIMARY_ENDPOINT = {"x402": "url", "mcp": "endpoint_url", "a2a": "endpoint_url"}


MAX_OWNER_TAGS = 8
_OWNER_TAG = re.compile(r"[A-Za-z0-9][A-Za-z0-9 .&+/_-]{0,30}[A-Za-z0-9+]")


def stored_tags(value) -> list[str]:
    if isinstance(value, list):
        return [str(tag) for tag in value]
    try:
        parsed = json.loads(value) if value else []
    except (TypeError, json.JSONDecodeError):
        return []
    return [str(tag) for tag in parsed] if isinstance(parsed, list) else []


def normalize_owner_tags(value) -> list[str]:
    """Owner tags: a list or comma-separated text, short plain phrases only.

    Tags feed search, so they stay few and readable; duplicates differing only
    in case collapse to the first spelling.
    """
    if value is None:
        items = []
    elif isinstance(value, str):
        items = value.split(",")
    elif isinstance(value, list) and all(isinstance(item, str) for item in value):
        items = value
    else:
        raise ValueError("tags must be a list of text or comma-separated text")
    tags: list[str] = []
    seen: set[str] = set()
    for item in items:
        tag = " ".join(item.split())
        if not tag:
            continue
        if not _OWNER_TAG.fullmatch(tag):
            raise ValueError("tag %r must be 2-32 characters of letters, digits, "
                             "spaces or . & + / _ -" % tag[:40])
        if tag.lower() in seen:
            continue
        seen.add(tag.lower())
        tags.append(tag)
    if len(tags) > MAX_OWNER_TAGS:
        raise ValueError("at most %d tags" % MAX_OWNER_TAGS)
    return tags


MAX_OWNER_LINKS = 5


def stored_links(value) -> list[dict]:
    """Owner links as [{label, url}]; anything unreadable counts as none."""
    try:
        parsed = json.loads(value) if isinstance(value, str) and value else value
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [{"label": str(item.get("label") or ""), "url": item["url"]} for item in parsed
            if isinstance(item, dict) and isinstance(item.get("url"), str)]


def normalize_owner_links(value) -> list[dict]:
    """Owner links: up to five public https URLs, each with an optional short label.

    Accepts a list of {label, url} (or bare URLs) or text with one link per
    line, written "Label | https://..." or just the URL.
    """
    import unicodedata
    from urllib.parse import urlsplit
    from . import public_http
    if value is None or value == "":
        items = []
    elif isinstance(value, str):
        items = []
        for line in value.splitlines():
            label, sep, url = line.strip().rpartition("|")
            if url.strip():
                items.append({"label": label if sep else "", "url": url})
    elif isinstance(value, list):
        items = [{"label": "", "url": item} if isinstance(item, str) else item for item in value]
    else:
        raise ValueError("links must be a list of {label, url} or one 'Label | https://...' per line")
    links: list[dict] = []
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("url"), str) \
                or not isinstance(item.get("label") or "", str):
            raise ValueError("each link needs a url and an optional text label")
        url, label = item["url"].strip(), " ".join(item["label"].split()) if item.get("label") else ""
        if len(label) > 60 or any(unicodedata.category(ch) in ("Cc", "Cf") for ch in label):
            raise ValueError("link label %r must be plain text of at most 60 characters" % label[:40])
        try:
            parts = urlsplit(url)
            parts.port
        except ValueError:
            parts = None
        if (parts is None or parts.scheme.lower() != "https" or not parts.hostname or "@" in parts.netloc
                or len(url) > 500 or any(ch.isspace() or unicodedata.category(ch) in ("Cc", "Cf") for ch in url)
                or public_http.static_block_reason(url)):
            raise ValueError("link %r must be a public https URL" % url[:80])
        if all(link["url"] != url for link in links):
            links.append({"label": label, "url": url})
    if len(links) > MAX_OWNER_LINKS:
        raise ValueError("at most %d links" % MAX_OWNER_LINKS)
    return links


def owner_edit_state(conn, kind, listing_id, user_id, ownership_id):
    table = _KIND_TABLE[kind]
    current = conn.execute("SELECT * FROM %s WHERE id=?" % table, (listing_id,)).fetchone()
    if current is None:
        raise ValueError("listing no longer exists")
    user = conn.execute("SELECT status FROM users WHERE id=?", (user_id,)).fetchone()
    if user is None or user["status"] != "active":
        raise PermissionError("account is no longer active")
    from . import ownership as own
    target = current[_PRIMARY_ENDPOINT[kind]]
    if kind == "a2a" and not target:
        target = current["card_url"]
    ownership = own.owner_for_url(conn, target or "")
    if (ownership is None or ownership["id"] != ownership_id
            or ownership["user_id"] != user_id):
        raise PermissionError("verified ownership changed before the edit")
    assert_listing_not_retired(conn, kind, dict(current))
    return current, ownership


# Fields reverify sets from the seller's live 402 quotes (crawlers.verify_x402
# live_quotes). A directory's stored copy may only replace them when it is
# newer than our read; a copy with no date is treated as older. A price that is
# not official covers resources that were not asked (reverify_x402._own_quote_span):
# it follows the directories, with what the listing's own address asks kept in it.
LIVE_QUOTE_FIELDS = ("url", "price_min", "price_max", "currency", "payment", "chains")


def _keep_live_quote(row: dict, existing) -> None:
    try:
        official = json.loads(existing["official_fields"] or "[]")
    except (IndexError, KeyError, TypeError, ValueError):
        official = []
    if "payment" in official and "price_min" in official and existing["price_min"] is None:
        # Its own 402 is on file and asks for nothing with a dollar price we know: a testnet token, a mistyped
        # contract. A directory that divides any amount by a million put one back every night.
        row["price_min"] = row["price_max"] = None
        row["currency"] = existing["currency"]
    try:
        live_at = _as_int(existing["live_quote_at"])
    except (IndexError, KeyError):
        return
    if not live_at:
        return
    fields = LIVE_QUOTE_FIELDS
    if "payment" in official and "price_min" not in official:
        # Written as the directory has them, the price and the currency went back and forth between the
        # night's copy and the daily pass, and so did the listing's history (from 2026-12-29 to 12-30).
        from . import reverify_x402
        span = reverify_x402.span_in_directory_copy(row, existing)
        if span:
            row["price_min"], row["price_max"] = span
        row["currency"] = existing["currency"] or row.get("currency")
        fields = ("url", "payment", "chains")
    source_at = _as_int(row.get("source_updated_at"))
    if source_at is not None and source_at > live_at:
        return
    for field in fields:
        row[field] = existing[field]


def _restore_owner_edits(row: dict, existing) -> None:
    """Keep fields an owner corrected by hand.

    Upstream metadata is exactly what they were fixing, so a re-crawl must not
    undo it. Measured columns are untouched by this -- owners cannot edit them.
    """
    try:
        fields = json.loads(existing["owner_edited"] or "[]")
    except Exception:
        fields = []
    for field in fields:
        row[field] = existing[field]
    _keep_official(row, existing)


def _keep_official(row: dict, existing) -> None:
    """Directory crawls only fill what the listing's own endpoint did not state.

    Fields in official_fields were last set by our probe from the service
    itself (402 challenge, x402 descriptor, MCP initialize, A2A card); a
    directory's copy is older and less exact, so it may not replace them.
    A field the official side never stated keeps following the directories.
    """
    try:
        fields = json.loads(existing["official_fields"] or "[]")
    except (IndexError, KeyError, TypeError, ValueError):
        return
    for field in fields:
        try:
            if existing[field] is not None:
                row[field] = existing[field]
        except (IndexError, KeyError):
            continue


def mark_official(conn: sqlite3.Connection, table: str, listing_id: int, fields) -> None:
    """Record that `fields` of a listing now hold what the service itself states."""
    assert table in _SLUG_TABLES, table
    row = conn.execute(f"SELECT official_fields FROM {table} WHERE id=?", (listing_id,)).fetchone()
    if row is None:
        return
    try:
        current = set(json.loads(row[0] or "[]"))
    except (TypeError, ValueError):
        current = set()
    merged = current | set(fields)
    if merged != current:
        conn.execute(f"UPDATE {table} SET official_fields=? WHERE id=?",
                     (json.dumps(sorted(merged)), listing_id))


_SLUG_TABLES = frozenset({"services", "mcp_servers", "a2a_agents"})


# What a directory writes where it knows no description: its own name, a category, how it read the price, and
# the notice page of a tunnel.
_NO_DESCRIPTION = re.compile(
    r"\s*(?:$|Paid API listed on |\d+ paid API services listed on |x402 provider |Answers 402 via |conformance: "
    r"|Indexed from the CDP x402 Bazaar on |ngrok is the fastest way "
    r"|(?:Data & utilities|Crypto & on-chain|Markets & finance|AI, search & intelligence|Web & scraping)\s*$)")
# A 402 that describes the payment, or repeats the route, and not what is sold.
_PAYMENT_ONLY = re.compile(r"(?i)\s*(?:payment (?:of|for|required)\b|paid (?:resource|endpoint|api|content|access)\W*$"
                           r"|(?:GET|POST) /\S*\s*$)")
_DESCRIPTION_MIN = 12


def describe_by_challenge(conn: sqlite3.Connection, existing, text: str | None) -> bool:
    """Give an x402 listing that has no description the one its own 402 states.

    `existing` is the row before this reading: id, description, challenge_description, owner_edited and
    official_fields. A description taken from the 402 follows it when the seller changes it. 2027-01-01: 1,238
    listings said nothing about what they sell, and the 402 on file of 885 of them did.
    """
    text = (plain_text(text) or "").strip()
    if len(text) < _DESCRIPTION_MIN or _PAYMENT_ONLY.match(text):
        return False
    try:
        edited = json.loads(existing["owner_edited"] or "[]")
        official = json.loads(existing["official_fields"] or "[]")
    except (TypeError, ValueError):
        return False
    current = existing["description"] or ""
    ours = "description" in official and current == (plain_text(existing["challenge_description"]) or "").strip()
    if "description" in edited or current == text or not (ours or _NO_DESCRIPTION.match(current)):
        return False
    conn.execute("UPDATE services SET description=? WHERE id=?", (text, existing["id"]))
    mark_official(conn, "services", existing["id"], ("description",))
    return True


_GENERIC_NAMES = frozenset("a an and api apis app agent agents content data demo endpoint example for mcp of paid protected "
                           "resource resources server service services test the to tool tools with x402".split())


def _host_named(name, host: str) -> bool:
    bare = re.sub(r"^https?://", "", (name or "").strip().lower())
    return " " not in bare and bare.split("/")[0].removeprefix("www.") == host.removeprefix("www.")


def known_words(known, row) -> dict:
    """The name and description of `known` where `row`, about the same x402 address or site, has only its host for
    a name or a filler for a description."""
    from urllib.parse import urlsplit
    known, row = dict(known), dict(row)
    out, host = {}, (urlsplit(row.get("url") or "").hostname or "").lower()
    if _NO_DESCRIPTION.match(row.get("description") or "") and not _NO_DESCRIPTION.match(known.get("description") or ""):
        out["description"] = known["description"]
    if _host_named(row.get("name"), host) and known.get("name") and not _host_named(known["name"], host):
        out["name"] = known["name"]
    return out


def _names_a_service(name: str, host: str, resources: int) -> bool:
    """Whether a stated name is one of the service and tells more than the host: not a host, an identifier, a
    generic word, or a slug the host contains already ("hdx" at hdx.example.workers.dev). On a site with more paid
    resources a name that has no word of the host is taken for the one resource's ("Factorial" at
    combinatorics.example.com)."""
    words = re.findall(r"[^\W_]+", name.lower())
    told = [w for w in words if w not in _GENERIC_NAMES]
    if not 3 <= len(name) <= 80 or not told:
        return False
    if " " not in name and ("_" in name or "://" in name or re.fullmatch(r"[\w-]+(\.[\w-]+)+/?", name)):
        return False
    plain = re.sub(r"[^a-z0-9]", "", host)
    if resources > 1 and not any(len(w) >= 3 and w in plain for w in told):
        return False
    return name != name.lower() or " " in name or "".join(words) not in plain


def name_by_challenge(conn: sqlite3.Connection, ids=None) -> list:
    """Name the x402 listings that have only their host for a name as their own 402 names the service
    (`resource.serviceName`, kept by the health check). `ids`: only these. Returns the ids named.

    A name that two hosts under one parent domain state is the seller's, not the service's ("Locus x402 Services" on
    each host of paywithlocus.com), and the hosts tell those listings apart better. 2027-01-01: 3,533 of 12,251
    verified listings in service were named by their host; 116 of 300 asked state a name."""
    from urllib.parse import urlsplit
    rows, hosts = [], {}
    for row in conn.execute("SELECT id, url, name, challenge_name, resource_count, owner_edited FROM services "
                            "WHERE COALESCE(challenge_name,'')<>''").fetchall():
        host = (urlsplit(row["url"] or "").hostname or "").lower()
        stated = plain_text(row["challenge_name"]).strip()
        key = (stated.casefold(), host.partition(".")[2])
        hosts.setdefault(key, set()).add(host)
        rows.append((row, host, stated, key))
    wanted, named = None if ids is None else {int(i) for i in ids}, []
    for row, host, stated, key in rows:
        if ((wanted is not None and row["id"] not in wanted) or '"name"' in (row["owner_edited"] or "")
                or not _host_named(row["name"], host) or len(hosts[key]) > 1
                or not _names_a_service(stated, host, _as_int(row["resource_count"]) or 0)):
            continue
        conn.execute("UPDATE services SET name=? WHERE id=?", (stated, row["id"]))
        mark_official(conn, "services", row["id"], ("name",))
        named.append(row["id"])
    return named


def apply_listing_edits(conn: sqlite3.Connection, kind: str, listing_id: int,
                        user_id: int, ownership_id: int,
                        changes: dict,
                        via: str = "web") -> tuple[list[str], list[str]]:
    """Write owner edits and record each one in the public audit trail.

    Returns (applied, rejected_messages). An endpoint change is only accepted on
    a host this account already verified, and it wipes the measured columns so a
    listing cannot carry its reputation over to a different address.
    """
    set_change_source(conn, "owner:%s" % (via or "edit"))
    table = _KIND_TABLE[kind]
    allowed = _EDITABLE_FIELDS[kind]
    endpoints = _ENDPOINT_FIELDS.get(kind, ())
    current, ownership = owner_edit_state(conn, kind, listing_id, user_id, ownership_id)
    if "tags" in changes and "tags" in allowed:
        changes = dict(changes)
        try:
            tags = normalize_owner_tags(changes["tags"])
        except ValueError as exc:
            return [], [str(exc)]
        if tags == stored_tags(current["tags"]):
            changes.pop("tags")
        else:
            changes["tags"] = json.dumps(tags, ensure_ascii=False) if tags else ""
    if "links" in changes and "links" in allowed:
        changes = dict(changes)
        try:
            links = normalize_owner_links(changes["links"])
        except ValueError as exc:
            return [], [str(exc)]
        if links == stored_links(current["links"]):
            changes.pop("links")
        else:
            changes["links"] = json.dumps(links, ensure_ascii=False) if links else ""
    if kind == "mcp":
        from . import mcp_pricing
        changes = dict(changes)
        try:
            if "cost_hint" in changes:
                value = changes["cost_hint"]
                if value is not None and (not isinstance(value, str) or len(value) > 2000):
                    raise ValueError("Cost must be text of at most 2000 characters")
            if "auth_method" in changes:
                changes["auth_method"] = mcp_pricing.normalize_auth(changes["auth_method"], current["auth_method"])
            if "pricing" in changes:
                pricing = mcp_pricing.normalize(changes["pricing"])
                endpoint = changes.get("endpoint_url")
                if pricing and isinstance(endpoint, str) and _exact_endpoint(endpoint.strip()) != _exact_endpoint(current["endpoint_url"]):
                    if pricing != mcp_pricing.read(current["pricing"], current["endpoint_url"]):
                        raise ValueError("Save the new endpoint before declaring its pricing")
                    changes.pop("pricing")
                else:
                    changes["pricing"] = mcp_pricing.serialize(pricing, current["endpoint_url"])
        except ValueError as exc:
            return [], [str(exc)]
    from . import owner_declarations
    declaration_changes = {key: value for key, value in changes.items()
                           if kind == "x402" and key in owner_declarations.FIELDS}
    if declaration_changes:
        if not owner_declarations.has_domain_authority(conn, user_id, current['url']):
            return [], [owner_declarations.DOMAIN_AUTHORITY_ERROR]
        candidate = dict(current)
        if isinstance(changes.get("url"), str) and changes["url"].strip():
            candidate["url"] = _exact_endpoint(changes["url"].strip())
        if not owner_declarations.has_domain_authority(conn, user_id, candidate['url']):
            return [], [owner_declarations.DOMAIN_AUTHORITY_ERROR]
        try:
            owner_declarations.prepare(candidate, declaration_changes)
        except (owner_declarations.DeclarationError, ValueError) as exc:
            return [], [str(exc)]
    from . import ownership as own
    now = int(time.time())
    applied: list[str] = []
    rejected: list[str] = []
    endpoint_changed = False
    for field, value in changes.items():
        if field not in allowed:
            continue
        if kind == "x402" and field in owner_declarations.FIELDS:
            continue
        if value is not None and not isinstance(value, str):
            rejected.append("%s must be text" % field)
            continue
        new = (value or "").strip() or None
        old = current[field]
        if (old or None) == new:
            continue
        if field in endpoints:
            if new is None:
                rejected.append("%s cannot be empty" % field)
                continue
            new = _exact_endpoint(new)
            if not new:
                rejected.append("%s is not a valid URL" % field)
                continue
            if new == _exact_endpoint(old):
                continue
            host, _ = _host_and_path(new)
            if not own.may_edit(conn, user_id, new):
                rejected.append(
                    "%s: you have not verified control of %s" % (field, new))
                continue
            identity_columns = {
                "x402": (field,),
                "mcp": ("endpoint_url",),
                "a2a": ("endpoint_url", "card_url"),
            }[kind]
            occupant = _find_exact_endpoint_row(
                conn, table, identity_columns, new, exclude_id=listing_id
            )
            if occupant is not None:
                rejected.append(
                    "%s: endpoint is already used by %s"
                    % (field, occupant["slug"])
                )
                continue
            if field == _PRIMARY_ENDPOINT.get(kind):
                endpoint_changed = True
        conn.execute("UPDATE %s SET %s=? WHERE id=?" % (table, field),
                     (new, listing_id))
        conn.execute(
            "INSERT INTO listing_edits(kind, listing_id, user_id, ownership_id, "
            "field, old_value, new_value, applied_at, via) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (kind, listing_id, user_id, ownership_id, field, old, new, now,
             via))
        applied.append(field)
    if endpoint_changed:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(%s)" % table)}
        resets = sorted({c for c in _MEASURED_RESET.get(kind, ()) if c in cols})
        if resets:
            conn.execute(
                "UPDATE %s SET %s WHERE id=?"
                % (table, ", ".join("%s=NULL" % c for c in resets)),
                (listing_id,))
        if kind == "x402":
            conn.execute(
                "DELETE FROM service_paytos WHERE service_id=?", (listing_id,)
            )
            conn.execute("UPDATE services SET owner_declaration=NULL WHERE id=?", (listing_id,))
        elif kind == "mcp" and current["pricing"] and "pricing" not in applied:
            conn.execute("UPDATE mcp_servers SET pricing=NULL WHERE id=?", (listing_id,))
            conn.execute(
                "INSERT INTO listing_edits(kind, listing_id, user_id, ownership_id, "
                "field, old_value, new_value, applied_at, via) VALUES (?,?,?,?,?,?,?,?,?)",
                (kind, listing_id, user_id, ownership_id, "pricing", current["pricing"], None, now, via))
            applied.append("pricing")
    if applied:
        try:
            marked = set(json.loads(current["owner_edited"] or "[]"))
        except Exception:
            marked = set()
        marked.update(applied)
        conn.execute("UPDATE %s SET owner_edited=? WHERE id=?" % table,
                     (json.dumps(sorted(marked)), listing_id))
    if declaration_changes:
        fresh = conn.execute("SELECT * FROM services WHERE id=?", (listing_id,)).fetchone()
        if not owner_declarations.has_domain_authority(conn, user_id, fresh['url']):
            raise PermissionError(owner_declarations.DOMAIN_AUTHORITY_ERROR)
        try:
            declaration, changed_fields = owner_declarations.prepare(fresh, declaration_changes)
        except (owner_declarations.DeclarationError, ValueError) as exc:
            raise MetadataValidationError(str(exc)) from None
        if changed_fields:
            previous = owner_declarations.stored(fresh)
            for field in changed_fields:
                value = declaration['fields'].get(field)
                old = previous['fields'].get(field) if previous else None
                conn.execute("INSERT INTO listing_edits(kind,listing_id,user_id,ownership_id,field,old_value,new_value,applied_at,via) "
                             "VALUES(?,?,?,?,?,?,?,?,?)", (kind, listing_id, user_id, ownership_id,
                             field, _to_json(old), _to_json(value), now, via))
            conn.execute("UPDATE services SET owner_declaration=? WHERE id=?",
                         (json.dumps(declaration, ensure_ascii=False), listing_id))
            applied.extend(changed_fields)
    # 不在此提交：调用方的 db.writer() 负责，内部提交会让调用方无法组合事务。
    return applied, rejected


def listing_edit_history(conn: sqlite3.Connection, kind: str,
                         listing_id: int, limit: int = 50) -> list[dict]:
    """Public record of who changed what. Transparency is the anti-abuse."""
    return [dict(r) for r in conn.execute(
        "SELECT e.field, e.old_value, e.new_value, e.applied_at, u.login "
        "FROM listing_edits e LEFT JOIN users u ON u.id = e.user_id "
        "WHERE e.kind=? AND e.listing_id=? "
        "ORDER BY e.applied_at DESC LIMIT ?",
        (kind, listing_id, limit))]
