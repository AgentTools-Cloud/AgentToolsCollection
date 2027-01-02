"""A2A readiness score: eight criteria, 95 points scaled to 100.

Aligned with the public Agenstry conformance methodology (v1.1, CC BY 4.0) so
an operator sees the same levers on both sites. Differences, all documented in
`METHODOLOGY`:

* Agenstry's freshness criterion is not scored: all we could measure for it was
  how recently our own crawler re-read a third-party directory, not the agent.
* Live JSON-RPC is probed with a read-only `GetTask` / `tasks/get` for a random
  task id instead of `SendMessage`, so the probe never makes a third-party
  agent do work or spend money. Any well-formed JSON-RPC 2.0 reply counts.
* Verified identity uses what we can check: a declared provider plus our own
  domain-control claim. Company-registry checks are not implemented, so the
  top 2 points of that criterion are not reachable yet.
* Uptime needs five probes in 30 days before it is final; until then the
  observed ratio is shown as provisional.

The score is shown on its own and also contributes up to 15 of the 100 points
of the A2A quality score (see db._score_a2a), so it does affect
search order and leaderboards through that grade.
"""
from __future__ import annotations

import base64
import json
import logging
import re
import time
import uuid
from typing import Any, Callable
from urllib.parse import urlsplit

VERSION = "1.0"
WEIGHTS = {
    "valid_card": 10, "live_jsonrpc": 25, "protocol_version": 10,
    "signature": 10, "uptime": 15, "skills": 10, "identity": 10,
    "security": 5,
}
LABELS = {
    "valid_card": "Valid Agent Card",
    "live_jsonrpc": "Live JSON-RPC",
    "protocol_version": "Protocol version",
    "signature": "JWS signature",
    "uptime": "Uptime (30 days)",
    "skills": "Skill declaration",
    "identity": "Verified identity",
    "security": "Security declaration",
}
GRADES = ((90, "A"), (75, "B"), (60, "C"), (40, "D"))
UPTIME_WINDOW = 30 * 86400
UPTIME_MIN_PROBES = 5
RPC_TIMEOUT = 8.0
_VERSION_RE = re.compile(r"^v?(\d+)(?:\.(\d+))?(?:\.(\d+))?$", re.I)

METHODOLOGY = (
    "Eight criteria (95 points, scaled to 100), aligned with the public Agenstry "
    "conformance methodology v1.1 minus its freshness criterion. Live JSON-RPC is "
    "checked with a read-only GetTask/tasks/get "
    "call for a random task id; verified identity uses a declared provider plus "
    "agent-tools.cloud domain-control claims (company registries not yet checked); "
    "uptime is final after five probes in 30 days and leaves out probes the host "
    "refused (429, or a 403 that kept us out). Grades: A>=90, B>=75, C>=60, "
    "D>=40, F<40. It also feeds 15 points of the A2A quality grade."
)


def grade(score: float | None) -> str | None:
    if score is None:
        return None
    for lo, g in GRADES:
        if score >= lo:
            return g
    return "F"


def _crit(key: str, points: float, status: str, detail: str, **extra) -> dict:
    c = {"key": key, "label": LABELS[key], "points": round(float(points), 2),
         "max_points": WEIGHTS[key], "status": status, "detail": detail}
    c.update(extra)
    return c


def _interfaces(card: dict) -> list[dict]:
    out: list[dict] = []
    for key in ("supportedInterfaces", "additionalInterfaces", "interfaces"):
        items = card.get(key)
        if isinstance(items, list):
            out.extend(i for i in items if isinstance(i, dict))
    return out


def _version_tuple(v: str):
    m = _VERSION_RE.match(v.strip())
    return tuple(int(g or 0) for g in m.groups()) if m else None


def declared_versions(card: dict) -> list[str]:
    vs = [str(i.get("protocolVersion")).strip() for i in _interfaces(card)
          if i.get("protocolVersion")]
    if card.get("protocolVersion"):
        vs.append(str(card["protocolVersion"]).strip())
    return [v for v in vs if _version_tuple(v)]


def preferred_rpc(card: dict, card_url: str | None = None) -> tuple[str | None, str]:
    """(endpoint, 'v1'|'v03') to probe: first JSON-RPC 1.x interface, else 0.3."""
    for itf in _interfaces(card):
        binding = str(itf.get("protocolBinding") or itf.get("transport") or "JSONRPC").upper()
        vt = _version_tuple(str(itf.get("protocolVersion") or ""))
        if itf.get("url") and binding == "JSONRPC" and vt and vt[0] >= 1:
            return str(itf["url"]), "v1"
    url = card.get("url")
    if isinstance(url, str) and url:
        if card_url and url.startswith("/") and not url.startswith("//"):
            from urllib.parse import urljoin
            url = urljoin(card_url, url)
        return url, "v03"
    for itf in _interfaces(card):
        binding = str(itf.get("protocolBinding") or itf.get("transport") or "JSONRPC").upper()
        if itf.get("url") and binding == "JSONRPC":
            return str(itf["url"]), "v03"
    return None, "v03"


# --------------------------------------------------------------------------
# Card criteria
# --------------------------------------------------------------------------

def score_valid_card(card: Any) -> dict:
    if not isinstance(card, dict):
        return _crit("valid_card", 0, "fail", "No parseable Agent Card at the card URL.")
    findings = []
    for field in ("name", "description", "version"):
        if not (isinstance(card.get(field), str) and card[field].strip()):
            findings.append(f"missing {field}")
    if not (isinstance(card.get("skills"), list) and card["skills"]):
        findings.append("missing skills[]")
    if not isinstance(card.get("capabilities"), dict):
        findings.append("missing capabilities")
    for field in ("defaultInputModes", "defaultOutputModes"):
        if not (isinstance(card.get(field), list) and card[field]):
            findings.append(f"missing {field}")
    if not (_interfaces(card) or card.get("url")):
        findings.append("no endpoint (supportedInterfaces[] or url)")
    if not findings:
        return _crit("valid_card", 10, "pass", "Parseable Agent Card with the required fields.")
    pts = 10 - min(3, len(findings))
    c = _crit("valid_card", pts, "partial", f"{len(findings)} finding(s); one point each, at most three.")
    c["findings"] = findings
    return c


def score_protocol_version(card: Any) -> dict:
    if not isinstance(card, dict):
        return _crit("protocol_version", 0, "fail", "No card.")
    has_si = isinstance(card.get("supportedInterfaces"), list) and any(
        isinstance(i, dict) and i.get("protocolVersion") for i in card["supportedInterfaces"])
    vs = declared_versions(card)
    if not vs:
        return _crit("protocol_version", 0, "fail", "No A2A protocol version declared.")
    best = max(vs, key=_version_tuple)
    major = _version_tuple(best)[0]
    if major >= 1 and has_si:
        patch_form = best.count(".") >= 2
        if patch_form:
            return _crit("protocol_version", 9, "partial",
                         f"Declares A2A {best} in supportedInterfaces[]; use Major.Minor (e.g. 1.0).")
        return _crit("protocol_version", 10, "pass",
                     f"Declares A2A {best} with supportedInterfaces[] (v1 card shape).")
    if major >= 1:
        return _crit("protocol_version", 7, "partial",
                     f"Declares A2A {best} but without supportedInterfaces[] (pre-1.0 card shape).")
    return _crit("protocol_version", 5, "partial",
                 f"Declares pre-1.0 A2A {best}. Upgrade to v1.x for full points.")


def score_skills(card: Any) -> dict:
    skills = card.get("skills") if isinstance(card, dict) else None
    if not isinstance(skills, list) or not skills:
        return _crit("skills", 0, "fail", "No skills declared.")
    full = [s for s in skills if isinstance(s, dict) and s.get("id") and s.get("name")]
    if not full:
        return _crit("skills", 0, "fail", "Skills lack id/name.")
    pts = 10 if len(full) >= 3 else 5
    v1 = any((_version_tuple(v) or (0,))[0] >= 1 for v in declared_versions(card))
    untagged = [s for s in full if not s.get("tags") or not s.get("description")]
    if v1 and untagged and pts > 8:
        return _crit("skills", 8, "partial",
                     f"{len(full)} skills; {len(untagged)} lack tags or description (required in v1).")
    status = "pass" if pts == 10 else "partial"
    return _crit("skills", pts, status, f"Declares {len(full)} skill(s) with structured metadata.")


def score_security(card: Any) -> dict:
    if not isinstance(card, dict):
        return _crit("security", 0, "fail", "No card.")
    schemes = card.get("securitySchemes")
    items = list(schemes.values()) if isinstance(schemes, dict) else (
        schemes if isinstance(schemes, list) else [])
    items = [s for s in items if isinstance(s, dict)]
    text = json.dumps(items).lower()
    if items and ("mtls" in text or "mutualtls" in text):
        return _crit("security", 5, "pass", "Declares mutual TLS.")
    if items and "oauth2" in text and ("pkce" in text or "s256" in text):
        return _crit("security", 4, "pass", "Declares OAuth2 with PKCE.")
    if items:
        return _crit("security", 2, "partial", f"Declares {len(items)} security scheme(s).")
    reqs = card.get("securityRequirements", card.get("security"))
    if isinstance(reqs, list) and not reqs:
        return _crit("security", 2, "partial", "Explicitly declares no authentication (public).")
    return _crit("security", 0, "info", "Neither securitySchemes nor securityRequirements declared.")


# What still earns identity points, by what the listing already has. The same line used to be shown for
# every state ("Claim the listing and prove control of its domain"), also on the pages of claimed listings.
_DECLARE = {
    "a2a": "Declare provider.organization and provider.url in the Agent Card",
    "mcp": "Declare a source repository, package or homepage",
    "x402": "Publish /.well-known/x402 or an OpenAPI document",
}
# What a claimed listing's owner can do about it today.
_DECLARE_AS_OWNER = {
    "a2a": _DECLARE["a2a"],
    "mcp": "Add a homepage in the listing editor",
    "x402": _DECLARE["x402"] + ", or declare the paid interface in the listing editor",
}
_CLAIM = "Claim the listing and prove control of its domain."
_IDENTITY_DONE = "Nothing to do: the last 2 points need a company-registry check, which we do not run yet."


def identity_fix(kind: str, declared: bool, owner_verified: bool) -> str:
    """How a listing of `kind` wins back the identity points it lacks."""
    if declared:
        return _IDENTITY_DONE if owner_verified else _CLAIM
    if owner_verified:
        return _DECLARE_AS_OWNER[kind] + "."
    return _DECLARE[kind] + ", and claim the listing."


def identity_criterion(declared: bool, owner_verified: bool) -> dict:
    fix = identity_fix("a2a", declared, owner_verified)
    if declared and owner_verified:
        return _crit("identity", 8, "partial",
                     "Provider declared and domain control verified on agent-tools.cloud "
                     "(company-registry check not available yet).", fix=fix)
    if declared:
        return _crit("identity", 5, "partial",
                     "Provider declared; claim this listing to verify domain control.", fix=fix)
    if owner_verified:
        return _crit("identity", 3, "partial", "Domain control verified, but no provider in the card.", fix=fix)
    return _crit("identity", 0, "fail", "No provider organization/url declared.", fix=fix)


def score_identity(card: Any, owner_verified: bool) -> dict:
    prov = card.get("provider") if isinstance(card, dict) else None
    declared = isinstance(prov, dict) and bool(prov.get("organization")) and bool(prov.get("url"))
    return identity_criterion(declared, owner_verified)


def with_claim(report: Any, owner_verified: bool) -> dict | None:
    """A stored report rebuilt for the listing's claim flag as it is now; None when it already agrees.

    The report is written when the listing is probed, the flag moves when a claim is verified or lapses,
    and the card is not stored. Whether the card declares a provider is read back from the criterion:
    a declared provider scores 5 or more, an undeclared one 3 or less. The live measurements and their
    time are left alone.
    """
    criteria = report.get("criteria") if isinstance(report, dict) else None
    if not isinstance(criteria, list):
        return None
    at = next((i for i, c in enumerate(criteria) if isinstance(c, dict) and c.get("key") == "identity"), None)
    if at is None:
        return None
    try:
        declared = float(criteria[at].get("points") or 0) >= identity_criterion(True, False)["points"]
    except (TypeError, ValueError):
        return None
    rebuilt = identity_criterion(declared, bool(owner_verified))
    if rebuilt == criteria[at]:
        return None
    criteria = criteria[:at] + [rebuilt] + criteria[at + 1:]
    try:
        cap = sum(float(c["max_points"]) for c in criteria)
        score = round(sum(float(c["points"]) for c in criteria) * 100.0 / cap, 1)
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return None
    return dict(report, criteria=criteria, score=score, grade=grade(score))


# --------------------------------------------------------------------------
# Signature
# --------------------------------------------------------------------------

def _b64url_decode(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def _clean_empty(value):
    if isinstance(value, dict):
        out = {k: c for k, v in value.items() if (c := _clean_empty(v)) is not None}
        return out or None
    if isinstance(value, list):
        out = [c for v in value if (c := _clean_empty(v)) is not None]
        return out or None
    if isinstance(value, str) and not value:
        return None
    return value


def canonical_card(card: dict) -> bytes:
    """Canonical JSON of the card without `signatures`: empty values removed,
    keys sorted, no whitespace (the a2a-sdk rule applied to the raw JSON)."""
    body = _clean_empty({k: v for k, v in card.items() if k != "signatures"}) or {}
    return json.dumps(body, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def _sdk_canonical(card: dict) -> bytes | None:
    """Canonical payload exactly as the official a2a-sdk signer builds it
    (proto field presence + RFC 8785). None when the SDK is unavailable."""
    # The SDK logs a spec-compliance warning per card; the valid_card
    # criterion already reports those findings, so keep the job log quiet.
    logging.getLogger("a2a.utils.proto_utils").setLevel(logging.ERROR)
    try:
        from google.protobuf.json_format import ParseDict
        from a2a.types import AgentCard
        from a2a.utils import signing
        proto = ParseDict(card, AgentCard(), ignore_unknown_fields=True)
        return signing._canonicalize_agent_card(proto).encode("utf-8")
    except Exception:  # noqa: BLE001 - SDK missing or card not representable
        return None


_JCS_MAX_DEPTH = 128          # as the a2a-sdk: no plausible card nests this deep
_JCS_SAFE_INT = 2 ** 53 - 1   # beyond it an integer has no interoperable JSON form


def _jcs_number(x: float) -> str:
    """A float as ECMAScript prints it (RFC 8785 section 3.2.2.3)."""
    if x != x or x in (float("inf"), float("-inf")):
        raise ValueError("not a JSON number")
    if x == 0:
        return "0"
    sign = "-" if x < 0 else ""
    mantissa, _, exponent = repr(abs(x)).partition("e")   # repr: the shortest digits that round-trip
    whole, _, fraction = mantissa.partition(".")
    digits = whole + fraction
    point = len(whole) + (int(exponent) if exponent else 0)   # the value is 0.<digits> x 10^point
    stripped = digits.lstrip("0")
    point -= len(digits) - len(stripped)
    digits = stripped.rstrip("0") or "0"
    k = len(digits)
    if k <= point <= 21:
        return sign + digits + "0" * (point - k)
    if 0 < point <= 21:
        return sign + digits[:point] + "." + digits[point:]
    if -6 < point <= 0:
        return sign + "0." + "0" * (-point) + digits
    e = point - 1
    return (sign + digits[0] + ("." + digits[1:] if k > 1 else "")
            + "e" + ("+" if e >= 0 else "-") + str(abs(e)))


def _jcs(value: Any, depth: int = 1) -> str:
    """RFC 8785 (JSON Canonicalization Scheme) of a parsed JSON value."""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, int):
        if abs(value) > _JCS_SAFE_INT:
            raise ValueError("integer outside the range a JSON number represents exactly")
        return str(value)
    if isinstance(value, float):
        return _jcs_number(value)
    if depth > _JCS_MAX_DEPTH:
        raise ValueError("nesting too deep")
    if isinstance(value, list):
        return "[" + ",".join(_jcs(v, depth + 1) for v in value) + "]"
    if isinstance(value, dict):
        # Keys in UTF-16 code unit order, which is not code point order above the BMP.
        return "{" + ",".join(
            json.dumps(k, ensure_ascii=False) + ":" + _jcs(v, depth + 1)
            for k, v in sorted(value.items(), key=lambda kv: kv[0].encode("utf-16-be"))) + "}"
    raise ValueError(f"{type(value).__name__} has no JSON form")


def served_card(card: dict) -> bytes | None:
    """RFC 8785 of the card exactly as served, minus `signatures`: A2A 1.0
    section 8.4 as written (remove `signatures`, canonicalize, verify).

    Nothing else is dropped, which is where it parts from the a2a-sdk form:
    the SDK also removes empty values, so a card that publishes a required
    member empty -- "capabilities": {} -- has two different signing inputs.
    None when the card has no canonical form (unpaired surrogates, numbers
    without one, nesting past the limit).
    """
    try:
        return _jcs({k: v for k, v in card.items() if k != "signatures"}).encode("utf-8")
    except Exception:  # noqa: BLE001 - also RecursionError on a hostile card
        return None


def _legacy_sdk_canonical(card: dict) -> bytes | None:
    """What a2a-sdk releases signed before the SDK had an RFC 8785 serializer:
    the same proto dict with empty values dropped, through json.dumps -- so
    non-ASCII text as \\uXXXX escapes and numbers by repr. None without the SDK."""
    logging.getLogger("a2a.utils.proto_utils").setLevel(logging.ERROR)
    try:
        from google.protobuf.json_format import MessageToDict, ParseDict
        from a2a.types import AgentCard
        from a2a.utils import signing
        body = MessageToDict(ParseDict(card, AgentCard(), ignore_unknown_fields=True))
        body.pop("signatures", None)
        return json.dumps(signing._clean_empty(body), separators=(",", ":"),
                          sort_keys=True).encode("ascii")
    except Exception:  # noqa: BLE001 - SDK missing or card not representable
        return None


def canonical_variants(card: dict, legacy: bool = False) -> list[bytes]:
    """The signing inputs a signer may have used. A signature counts when it
    verifies over any of them: each is a function of the served card alone,
    so accepting several lets no one sign who does not hold the key.

    Until 2026-12-22 only the two that drop empty values were tried. Half of
    the signed cards whose key we could find (132 of 265 failures, GraphSheets
    among them) are signed over the card as served and were reported as
    "did not verify: InvalidSignatureError".

    `legacy` adds the form older a2a-sdk releases signed; our own card is not
    signed over it (card_signing).
    """
    out: list[bytes] = []
    try:
        cleaned = canonical_card(card)
    except Exception:  # noqa: BLE001 - NaN, unpaired surrogates: the card has no such form
        cleaned = None
    forms = [_sdk_canonical(card), cleaned, served_card(card)]
    if legacy:
        forms.append(_legacy_sdk_canonical(card))
    for payload in forms:
        if payload and payload not in out:
            out.append(payload)
    return out


_SITES = None


def _site(host: str) -> str:
    """Registrable domain (eTLD+1, private PSL entries included, offline list),
    so a2a.example.com and example.com match but two tenants of a shared
    hosting suffix such as *.onrender.com do not."""
    global _SITES
    if _SITES is None:
        import tldextract
        _SITES = tldextract.TLDExtract(cache_dir=None, suffix_list_urls=(),
                                       include_psl_private_domains=True)
    return _SITES(host).top_domain_under_public_suffix or host


def _same_site(a: str, b: str) -> bool:
    try:
        ha, hb = (urlsplit(a).hostname or "").lower(), (urlsplit(b).hostname or "").lower()
    except Exception:  # noqa: BLE001 - a `jku` that is a number, a list or no URL at all
        return False
    if not ha or not hb:
        return False
    return ha == hb or _site(ha) == _site(hb)


# Asymmetric JWS algorithms only: with a symmetric one the published "key"
# would let anyone sign.
_SIGNATURE_ALGS = ("ES256", "ES256K", "ES384", "ES512", "RS256", "RS384", "RS512",
                   "PS256", "PS384", "PS512", "EdDSA")

# Why a signature did not count, and what its publisher can do about it. The
# page used to answer every one of them with "Sign the Agent Card (JWS)".
_NOT_A_JWS = ("Publish each signature as a JWS: base64url `protected` and "
              "`signature` members.")
_PUBLISH_KEY = ("Publish the signing key in the JWKS under the kid the signature names "
                "(`jku`, or /.well-known/jwks.json on the card's host).")
_SIGNATURE_FIXES = {
    "malformed signature entry": _NOT_A_JWS,
    "unreadable protected header": _NOT_A_JWS,
    "signature is not a readable JWS": _NOT_A_JWS,
    "jku is not on the provider's site": "Serve the JWKS from the card's own site.",
    "signing key not found in JWKS": _PUBLISH_KEY,
    "signing key in the JWKS is not usable": _PUBLISH_KEY,
    "signature does not match the card as served": (
        "Sign the card as it is served: remove `signatures`, canonicalize with "
        "RFC 8785, sign (A2A 1.0 section 8.4)."),
}
_UNSUPPORTED_ALG_FIX = "Sign with an asymmetric JWS algorithm such as ES256 or EdDSA."
_NO_CANONICAL_FORM_FIX = ("Serve the card as JSON that RFC 8785 can canonicalize: no NaN or "
                          "Infinity, no unpaired surrogates.")


def score_signature(card: Any, card_url: str | None,
                    fetch_json: Callable[[str], Any] | None) -> dict:
    sigs = card.get("signatures") if isinstance(card, dict) else None
    if not isinstance(sigs, list) or not sigs:
        return _crit("signature", 0, "info", "Card is unsigned.")
    if fetch_json is None or not card_url:
        return _crit("signature", 3, "partial", "Card carries a signature that was not verified.")
    import jwt  # PyJWT
    payloads = canonical_variants(card, legacy=True)
    if not payloads:
        return _crit("signature", 3, "partial",
                     "Signature present but did not verify: the card has no canonical JSON form.",
                     fix=_NO_CANONICAL_FORM_FIX)
    reasons = []
    for sig in sigs[:3]:
        if not isinstance(sig, dict) or not sig.get("protected") or not sig.get("signature"):
            reasons.append("malformed signature entry"); continue
        try:
            header = json.loads(_b64url_decode(sig["protected"]))
        except Exception:
            header = None
        if not isinstance(header, dict):
            reasons.append("unreadable protected header"); continue
        alg, kid = header.get("alg"), header.get("kid")
        jku = header.get("jku") or (
            f"{urlsplit(card_url).scheme}://{urlsplit(card_url).netloc}/.well-known/jwks.json")
        if not _same_site(jku, card_url):
            reasons.append("jku is not on the provider's site"); continue
        if alg not in _SIGNATURE_ALGS:
            reasons.append(f"unsupported alg {alg}"); continue
        try:
            jwks = fetch_json(jku)
            keys = [k for k in (jwks or {}).get("keys", []) if isinstance(k, dict)]
            key = next((k for k in keys if not kid or k.get("kid") == kid), None)
            if key is None:
                reasons.append("signing key not found in JWKS"); continue
            pub = jwt.PyJWK(key, algorithm=alg).key
        except Exception:  # noqa: BLE001
            reasons.append("signing key in the JWKS is not usable"); continue
        unencoded = header.get("b64") is False  # RFC 7797
        last = "signature is not a readable JWS"
        for payload in payloads:
            try:
                if unencoded:
                    jwt.PyJWS().decode_complete(
                        f"{sig['protected']}..{sig['signature']}", key=pub,
                        algorithms=[alg], detached_payload=payload)
                else:
                    # Detached JWS (RFC 7515 App. F): re-attach the canonical
                    # payload base64url-encoded, as the a2a-sdk verifier does.
                    enc = base64.urlsafe_b64encode(payload).rstrip(b"=").decode()
                    jwt.PyJWS().decode_complete(
                        f"{sig['protected']}.{enc}.{sig['signature']}", key=pub,
                        algorithms=[alg])
                return _crit("signature", 10, "pass",
                             f"Signature verifies ({alg}, kid {kid or '-'}) against the provider JWKS.")
            except jwt.InvalidSignatureError:
                last = "signature does not match the card as served"
            except Exception:  # noqa: BLE001 - any failure is "not verified"
                pass
        reasons.append(last)
    shown = list(dict.fromkeys(reasons))  # two signatures that fail alike are one reason
    fix = _SIGNATURE_FIXES.get(shown[0]) or _UNSUPPORTED_ALG_FIX
    return _crit("signature", 3, "partial",
                 "Signature present but did not verify: " + ", ".join(shown[:3]) + ".", fix=fix)


# --------------------------------------------------------------------------
# Observed criteria
# --------------------------------------------------------------------------

# Answers that mean nothing is served at the address, whatever the transport: it is gone, or a gateway has
# no backend behind it. A 404 or a 500 is not one of them: the base address of an HTTP+JSON agent answers 404
# to a JSON-RPC call, and some agents answer 500 to a task id they do not know.
NO_ANSWER_STATUS = (410, 502, 503, 504)


def probe_jsonrpc(client, endpoint: str | None, flavour: str) -> dict:
    """Read-only liveness probe: GetTask/tasks/get for a random task id.

    Returns {"state": live|auth_gated|wrong_shape|unreachable, "latency_ms",
    "http_status"}. Never sends a message, so it cannot trigger agent work.

    "no_answer" is set when nothing answered at the address (no connection, a timeout, or a status in
    NO_ANSWER_STATUS); the daily health check counts that as a failed probe. "not_probed" is set when the card
    names no JSON-RPC address, so nothing was sent.
    """
    if not endpoint:
        return {"state": "unreachable", "latency_ms": None, "http_status": None,
                "detail": "no JSON-RPC endpoint", "not_probed": True}
    task_id = str(uuid.uuid4())
    if flavour == "v1":
        body = {"jsonrpc": "2.0", "id": 1, "method": "GetTask", "params": {"id": task_id}}
        headers = {"A2A-Version": "1.0", "Content-Type": "application/json"}
    else:
        body = {"jsonrpc": "2.0", "id": 1, "method": "tasks/get", "params": {"id": task_id}}
        headers = {"Content-Type": "application/json"}
    t0 = time.monotonic()
    try:
        r = client.post(endpoint, json=body, headers=headers, timeout=RPC_TIMEOUT)
    except Exception as exc:  # noqa: BLE001
        return {"state": "unreachable", "latency_ms": None, "http_status": None,
                "detail": type(exc).__name__, "no_answer": True}
    dt = int((time.monotonic() - t0) * 1000)
    sc = r.status_code
    if sc in (401, 402, 403, 407):
        return {"state": "auth_gated", "latency_ms": dt, "http_status": sc,
                "detail": f"HTTP {sc}"}
    try:
        data = r.json()
    except Exception:  # noqa: BLE001
        data = None
    if isinstance(data, dict) and data.get("jsonrpc") == "2.0" and (
            "result" in data or isinstance(data.get("error"), dict)):
        return {"state": "live", "latency_ms": dt, "http_status": sc,
                "detail": f"{body['method']} answered with JSON-RPC 2.0"}
    if sc in NO_ANSWER_STATUS:
        return {"state": "unreachable", "latency_ms": dt, "http_status": sc,
                "detail": f"HTTP {sc}", "no_answer": True}
    if sc >= 500 or sc == 404:
        return {"state": "unreachable", "latency_ms": dt, "http_status": sc,
                "detail": f"HTTP {sc}"}
    return {"state": "wrong_shape", "latency_ms": dt, "http_status": sc,
            "detail": f"HTTP {sc} without a JSON-RPC 2.0 envelope"}


_RPC_POINTS = {"live": 25, "auth_gated": 15, "wrong_shape": 5, "unreachable": 0}


def _latency_penalty(ms: int | None) -> int:
    if ms is None or ms <= 2500:
        return 0
    if ms <= 5000:
        return 1
    if ms <= 8000:
        return 2
    return 3


def score_live_jsonrpc(rpc: dict | None) -> dict:
    if not rpc:
        return _crit("live_jsonrpc", 0, "fail", "Not probed (no reachable card).")
    state = rpc.get("state", "unreachable")
    pts = _RPC_POINTS.get(state, 0)
    pen = _latency_penalty(rpc.get("latency_ms")) if pts else 0
    pts = max(0, pts - pen)
    status = {"live": "pass", "auth_gated": "partial", "wrong_shape": "partial"}.get(state, "fail")
    detail = {"live": "Endpoint answers A2A JSON-RPC",
              "auth_gated": "Endpoint requires authentication or payment",
              "wrong_shape": "Endpoint answers, but not with JSON-RPC 2.0",
              "unreachable": "Endpoint did not answer"}.get(state, state)
    if rpc.get("not_probed"):
        detail = "The card names no JSON-RPC address, so nothing was asked"
    if rpc.get("latency_ms") is not None:
        detail += f" ({rpc['latency_ms']} ms)"
    if pen:
        detail += f"; slow response -{pen}"
    return _crit("live_jsonrpc", pts, status, detail + ".")


def score_uptime(ok: int, total: int) -> dict:
    if total <= 0:
        return _crit("uptime", 0, "info", "No probes recorded yet.")
    ratio = ok / total
    pts = 15 * ratio
    if total < UPTIME_MIN_PROBES:
        return _crit("uptime", pts, "provisional",
                     f"{ok}/{total} probes succeeded; final after {UPTIME_MIN_PROBES} probes in 30 days.")
    status = "pass" if ratio >= 0.95 else ("partial" if ratio > 0 else "fail")
    return _crit("uptime", pts, status, f"{ok}/{total} probes succeeded over 30 days ({ratio:.0%}).")


# --------------------------------------------------------------------------
# Assembly
# --------------------------------------------------------------------------

def _card_declares_payment(card: Any) -> bool:
    if not isinstance(card, dict):
        return False
    blob = json.dumps(card.get("capabilities") or {}).lower()
    return any(f in blob for f in ("x402", "ap2", "mpp", "payment"))


def assess(card: Any, card_url: str | None, *, rpc: dict | None, uptime_ok: int,
           uptime_total: int, owner_verified: bool,
           x402_supported: bool, fetch_json: Callable[[str], Any] | None = None,
           now: int | None = None, sources=(), quoted: bool = False) -> dict:
    """`quoted`: the agent named its price when it was sent a message (a2a_payment.py)."""
    from . import listing_readiness as L
    now = int(now or time.time())
    criteria = [
        score_valid_card(card),
        score_live_jsonrpc(rpc),
        score_protocol_version(card),
        score_signature(card, card_url, fetch_json),
        score_uptime(uptime_ok, uptime_total),
        score_skills(card),
        score_identity(card, owner_verified),
        score_security(card),
    ]
    cap = sum(c["max_points"] for c in criteria)
    score = round(sum(c["points"] for c in criteria) * 100.0 / cap, 1)
    rpc_status = (rpc or {}).get("http_status")
    declared = _card_declares_payment(card)
    evidence = None
    if x402_supported or quoted or declared or rpc_status == 402:
        evidence = L.payment_evidence(challenge=quoted or rpc_status == 402, declared=declared,
                                      sources=L.source_names(sources))
    latency = (rpc or {}).get("latency_ms")
    return {"version": VERSION, "kind": "a2a", "score": score, "grade": grade(score),
            "max_score": 100, "applicable_max": cap, "checked_at": now,
            "criteria": criteria, "methodology": METHODOLOGY,
            "responsiveness": L.responsiveness(latency),
            "payment_evidence": evidence}
