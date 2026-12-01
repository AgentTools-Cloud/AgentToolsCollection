"""Sign-in: GitHub, or an access-key account that needs no GitHub. Identity only.

Logging in proves who you are and enables account-scoped actions such as paid
verification; it grants no listing edit rights on its own. Edit rights come from
`domain_ownership` -- a token published on the host that serves the listing.
Nothing here should ever be consulted to decide whether an edit is allowed.

Sessions are a signed cookie (stdlib HMAC, no extra dependency). The user row
is still read on every request so a blocked account loses access immediately
instead of when its cookie expires.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import time
from urllib.parse import urlencode, urlsplit
import uuid

import httpx
from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.concurrency import run_in_threadpool

from . import db, limits, owner_declarations, owner_lifecycle, ownership

log = logging.getLogger(__name__)

AUTHORIZE_URL = "https://github.com/login/oauth/authorize"
TOKEN_URL = "https://github.com/login/oauth/access_token"
API_URL = "https://api.github.com"
# Enough to identify the operator and mail them; no repo or write access.
SCOPE = "user:email"

SESSION_COOKIE = "atc_session"
STATE_COOKIE = "atc_oauth_state"
SESSION_MAX_AGE = 30 * 86400
STATE_MAX_AGE = 600
# Separate audience so a hub-readable credential can never act as a main-site session.
HUB_COOKIE = "atc_hub"
HUB_AUDIENCE = "hub.agent-tools.cloud"
# One-time hand-over of a freshly minted key from the sign-in POST to /account.
NEW_KEY_COOKIE = "atc_new_key"
NEW_KEY_AUDIENCE = "new-key"
EMAIL_AUDIENCE = "email-confirm"
EMAIL_CONFIRM_MAX_AGE = 86400
_EMAIL_RE = re.compile(
    r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]{1,64}@"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,63}")
_HOST_RE = re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?")
_NO_STORE = {"Cache-Control": "private, no-store"}

_TIMEOUT = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)

router = APIRouter()


def configured() -> bool:
    return bool(os.getenv("GITHUB_OAUTH_CLIENT_ID")
                and os.getenv("GITHUB_OAUTH_CLIENT_SECRET")
                and os.getenv("SESSION_SECRET"))


# --------------------------------------------------------------- cookies

def _secret() -> bytes:
    value = os.getenv("SESSION_SECRET")
    if not value:
        raise RuntimeError("SESSION_SECRET is not set")
    return value.encode("utf-8")


def sign(payload: dict, max_age: int) -> str:
    body = json.dumps({**payload, "exp": int(time.time()) + max_age},
                      separators=(",", ":")).encode("utf-8")
    b = base64.urlsafe_b64encode(body).decode("ascii").rstrip("=")
    sig = hmac.new(_secret(), b.encode("ascii"), hashlib.sha256).hexdigest()
    return "%s.%s" % (b, sig)


def unsign(value: str | None) -> dict | None:
    if not value or "." not in value:
        return None
    b, _, sig = value.rpartition(".")
    expected = hmac.new(_secret(), b.encode("ascii"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        data = json.loads(base64.urlsafe_b64decode(b + "=" * (-len(b) % 4)))
    except Exception:
        return None
    if not isinstance(data, dict) or int(data.get("exp", 0)) < time.time():
        return None
    return data


def _set_cookie(resp, name: str, value: str, max_age: int) -> None:
    resp.set_cookie(name, value, max_age=max_age, path="/",
                    httponly=True, secure=True, samesite="lax")


def _hub_domain() -> str | None:
    return os.getenv("HUB_COOKIE_DOMAIN", ".agent-tools.cloud").strip() or None


def _set_hub_cookie(resp, user_id: int) -> None:
    domain = _hub_domain()
    if not domain:
        return
    resp.set_cookie(HUB_COOKIE, sign({"uid": user_id, "aud": HUB_AUDIENCE},
                                     SESSION_MAX_AGE),
                    max_age=SESSION_MAX_AGE, path="/", domain=domain,
                    httponly=True, secure=True, samesite="lax")


def _clear_hub_cookie(resp) -> None:
    domain = _hub_domain()
    if domain:
        resp.delete_cookie(HUB_COOKIE, path="/", domain=domain)


# ------------------------------------------------------------- helpers

def _safe_next(target: str | None) -> str:
    """Only same-site relative paths, so the callback cannot be used to
    bounce a visitor to an attacker's site. The hub is the one allowed
    sibling, so sign-in from it can return there."""
    if target and target.startswith("https://"):
        hub = os.getenv("HUB_PUBLIC_URL", "https://hub.agent-tools.cloud").rstrip("/")
        parts = urlsplit(target)
        if (hub and parts.scheme == "https" and not parts.username
                and not parts.password and not parts.port
                and "%s://%s" % (parts.scheme, parts.netloc) == hub):
            return target
        return "/"
    if not target or not target.startswith("/") or target.startswith("//") \
            or "\\" in target:
        return "/"
    return target


def _redirect_uri(request: Request) -> str:
    base = os.getenv("PUBLIC_BASE_URL", "https://agent-tools.cloud").rstrip("/")
    return base + "/auth/github/callback"


def _uid_from_bearer(request: Request) -> int | None:
    """Resolve `Authorization: Bearer <key>` to an account id.

    A key is a second way to present an identity, not a second set of powers:
    whatever it reaches is still gated by domain_ownership further down.
    """
    scheme, _, raw = (request.headers.get("authorization") or "").partition(" ")
    raw = raw.strip()
    if scheme.lower() != "bearer" or not raw:
        return None
    try:
        with db.connect(read_only=True) as conn:
            row = db.api_key_row(conn, raw)
    except Exception:
        return None
    if row is None:
        return None
    db.touch_api_key(row["id"], row["last_used_at"])
    return int(row["user_id"])


def current_user(request: Request):
    """The caller's user row, or None. Never implies any edit right."""
    data = unsign(request.cookies.get(SESSION_COOKIE))
    uid = data.get("uid") if data and "aud" not in data else None
    if not uid:
        uid = _uid_from_bearer(request)
    if not uid:
        return None
    try:
        with db.connect(read_only=True) as conn:
            row = conn.execute("SELECT * FROM users WHERE id=?",
                               (uid,)).fetchone()
    except Exception:
        return None
    if row is None or row["status"] != "active":
        return None
    return row


# --------------------------------------------------------------- routes

@router.get("/auth/github/login", include_in_schema=False)
def github_login(request: Request, next: str = "/"):
    if not configured():
        raise HTTPException(503, "GitHub sign-in is not configured")
    state = secrets.token_urlsafe(24)
    params = {
        "client_id": os.getenv("GITHUB_OAUTH_CLIENT_ID"),
        "redirect_uri": _redirect_uri(request),
        "scope": SCOPE,
        "state": state,
        "allow_signup": "true",
    }
    resp = RedirectResponse(
        AUTHORIZE_URL + "?" + urlencode(params), status_code=302)
    _set_cookie(resp, STATE_COOKIE,
                sign({"state": state, "next": _safe_next(next)}, STATE_MAX_AGE),
                STATE_MAX_AGE)
    return resp


@router.get("/auth/github/callback", include_in_schema=False)
def github_callback(request: Request, code: str = "", state: str = "",
                    error: str = ""):
    if error:
        raise HTTPException(400, "GitHub sign-in was cancelled")
    if not configured():
        raise HTTPException(503, "GitHub sign-in is not configured")
    saved = unsign(request.cookies.get(STATE_COOKIE))
    if not saved or not code or not hmac.compare_digest(
            str(saved.get("state", "")), state):
        raise HTTPException(400, "Invalid or expired sign-in request")

    with httpx.Client(timeout=_TIMEOUT,
                      headers={"Accept": "application/json",
                               "User-Agent": "agent-tools.cloud"}) as client:
        tok = client.post(TOKEN_URL, data={
            "client_id": os.getenv("GITHUB_OAUTH_CLIENT_ID"),
            "client_secret": os.getenv("GITHUB_OAUTH_CLIENT_SECRET"),
            "code": code,
            "redirect_uri": _redirect_uri(request),
        })
        payload = tok.json() if tok.status_code == 200 else {}
        access = payload.get("access_token")
        if not access:
            log.warning("github token exchange failed: %s",
                        payload.get("error") or tok.status_code)
            raise HTTPException(400, "GitHub did not return an access token")

        auth = {"Authorization": "Bearer %s" % access,
                "Accept": "application/vnd.github+json",
                "User-Agent": "agent-tools.cloud"}
        me = client.get(API_URL + "/user", headers=auth)
        if me.status_code != 200:
            raise HTTPException(400, "Could not read your GitHub profile")
        me = me.json()
        emails = client.get(API_URL + "/user/emails", headers=auth)
        emails = emails.json() if emails.status_code == 200 else []

    # Only an address GitHub itself asserts as verified. Matching on an
    # unverified address would let anyone register it elsewhere and walk in.
    email = None
    if isinstance(emails, list):
        email = next((e.get("email") for e in emails
                      if isinstance(e, dict) and e.get("primary")
                      and e.get("verified")), None)

    def op():
        with db.writer() as conn:
            return db.upsert_user(
                conn, provider="github", provider_uid=str(me.get("id")),
                login=me.get("login"), avatar_url=me.get("avatar_url"),
                email=email, email_verified=bool(email))
    user_id = db.with_retry(op)

    resp = RedirectResponse(_safe_next(saved.get("next")), status_code=302)
    _set_cookie(resp, SESSION_COOKIE, sign({"uid": user_id}, SESSION_MAX_AGE),
                SESSION_MAX_AGE)
    _set_hub_cookie(resp, user_id)
    resp.delete_cookie(STATE_COOKIE, path="/")
    return resp


@router.get("/auth/hub", include_in_schema=False)
def hub_handoff(request: Request, next: str = ""):
    """Grant the hub credential to an already signed-in visitor, or sign in first."""
    target = _safe_next(next or os.getenv("HUB_PUBLIC_URL",
                                          "https://hub.agent-tools.cloud") + "/my")
    user = current_user(request) if unsign(
        request.cookies.get(SESSION_COOKIE)) else None
    if user is None:
        return RedirectResponse(
            "/auth/github/login?" + urlencode(
                {"next": "/auth/hub?" + urlencode({"next": target})}),
            status_code=302)
    resp = RedirectResponse(target, status_code=302)
    _set_hub_cookie(resp, int(user["id"]))
    resp.headers["Cache-Control"] = "private, no-store"
    return resp


@router.post("/auth/logout", include_in_schema=False)
@router.get("/auth/logout", include_in_schema=False)
def logout(next: str = "/"):
    resp = RedirectResponse(_safe_next(next), status_code=302)
    resp.delete_cookie(SESSION_COOKIE, path="/")
    _clear_hub_cookie(resp)
    return resp


def _claim_host(value: str | None) -> str:
    value = (value or "").strip().lower()
    return value if _HOST_RE.fullmatch(value) else ""


def _signin_url(next_path: str, host: str = "") -> str:
    params = {"next": next_path}
    if host:
        params["host"] = host
    return "/auth/signin?" + urlencode(params)


def _signin_page(request: Request, next_path: str, host: str = "",
                 error: str | None = None, status_code: int = 200):
    from .routes import TEMPLATES
    return TEMPLATES.TemplateResponse(
        request, "signin.html",
        {"request": request, "next": next_path, "host": host, "error": error,
         "github": configured()},
        status_code=status_code,
        headers={**_NO_STORE, "X-Robots-Tag": "noindex, nofollow"})


def _start_session(resp, user_id: int) -> None:
    _set_cookie(resp, SESSION_COOKIE, sign({"uid": user_id}, SESSION_MAX_AGE),
                SESSION_MAX_AGE)
    _set_hub_cookie(resp, user_id)


@router.get("/auth/signin", include_in_schema=False)
def signin_page(request: Request, next: str = "/account", host: str = ""):
    """GitHub, a new access-key account, or an existing key: all equal for claims."""
    target, host = _safe_next(next), _claim_host(host)
    if current_user(request) is not None:
        return RedirectResponse(target, status_code=302, headers=_NO_STORE)
    if host and target == "/account":
        target = "/account?" + urlencode({"host": host})
    return _signin_page(request, target, host)


@router.post("/auth/anonymous", include_in_schema=False)
def anonymous_signin(request: Request, next: str = Form("/account", max_length=2000),
                     host: str = Form("", max_length=300)):
    """The browser twin of POST /api/v1/keys: same account type, same IP budget."""
    from .routes import KEY_MINT_LIMIT_PER_DAY
    _require_same_origin_write(request, always=True)
    target, host = _safe_next(next), _claim_host(host)
    if not os.getenv("SESSION_SECRET"):
        raise HTTPException(503, "Sign-in is not configured")
    state = limits.check_ip_limits(limits.client_ip_from_request(request), "mint-key",
                                   (("day", KEY_MINT_LIMIT_PER_DAY, 86400),))
    if state:
        return _signin_page(request, target, host, status_code=429, error=(
            "Too many accounts were started from this network today. Sign in with "
            "GitHub, use a key you already have, or try again tomorrow."))

    def op():
        with db.writer() as conn:
            puid = secrets.token_hex(16)
            uid = db.upsert_user(conn, provider="domain", provider_uid=puid,
                                 login=db.key_user_login(puid))
            return uid, db.create_api_key(conn, uid, name="web sign-in")
    uid, key = db.with_retry(op)
    # Redirect rather than render, so reloading the page cannot mint another account.
    resp = RedirectResponse("/account" + ("?" + urlencode({"host": host}) if host else ""),
                            status_code=303, headers=_NO_STORE)
    _start_session(resp, uid)
    resp.set_cookie(NEW_KEY_COOKIE,
                    sign({"aud": NEW_KEY_AUDIENCE, "uid": uid, "key": key,
                          "next": target}, 600),
                    max_age=600, path="/account", httponly=True, secure=True,
                    samesite="lax")
    return resp


@router.post("/auth/key", include_in_schema=False)
def key_signin(request: Request, key: str = Form("", max_length=200),
               next: str = Form("/account", max_length=2000)):
    _require_same_origin_write(request, always=True)
    target = _safe_next(next)
    if not os.getenv("SESSION_SECRET"):
        raise HTTPException(503, "Sign-in is not configured")
    state = limits.check_ip_limits(limits.client_ip_from_request(request), "key-signin",
                                   (("hour", 20, 3600), ("day", 60, 86400)))
    if state:
        return _signin_page(request, target, status_code=429,
                            error="Too many sign-in attempts from this network. Try again later.")
    with db.connect(read_only=True) as conn:
        row = db.api_key_row(conn, key)
        user = (conn.execute("SELECT id, status FROM users WHERE id=?",
                             (row["user_id"],)).fetchone() if row is not None else None)
    if user is None or user["status"] != "active":
        return _signin_page(request, target, status_code=401,
                            error="That key is not valid. Keys start with atc_live_.")
    db.touch_api_key(row["id"], row["last_used_at"])
    resp = RedirectResponse(target, status_code=303, headers=_NO_STORE)
    _start_session(resp, int(user["id"]))
    return resp


# ------------------------------------------------------- account pages

def _require_user(request: Request):
    user = current_user(request)
    if user is None:
        raise HTTPException(401, "Sign in first")
    return user


def _ago(ts_val) -> str | None:
    if not ts_val:
        return None
    mins = max(0, int((time.time() - ts_val) / 60))
    if mins < 60:
        return "%d min ago" % mins
    if mins < 60 * 48:
        return "%d h ago" % (mins // 60)
    return "%d d ago" % (mins // 1440)


_DESCRIPTOR_INSTRUCTIONS = {
    "x402": (
        "Add a top-level field to the JSON you already serve at "
        "/.well-known/x402: "
        '"agentToolsVerify": "<the token above>"'
    ),
    "a2a": (
        "Add a top-level field to your agent card at "
        "/.well-known/agent-card.json (or /.well-known/agent.json): "
        '"agentToolsVerify": "<the token above>"'
    ),
}

_MCP_FILE_INSTRUCTION = (
    "Create a plain-text file at "
    "https://<your host>/.well-known/agent-tools-verify.txt containing only "
    "the token above. MCP servers do not need an x402 or A2A descriptor; "
    "do not create one just for verification."
)

_INSTRUCTIONS = {
    "descriptor": (
        "Add a top-level field to the descriptor you already serve at "
        "/.well-known/x402 (x402) or /.well-known/agent-card.json / "
        "/.well-known/agent.json (A2A): "
        '"agentToolsVerify": "<the token above>". '
        "If you have none of these, use the verification file instead."
    ),
    "wellknown_file": (
        "Serve the token as plain text at "
        "https://<your host>/.well-known/agent-tools-verify.txt"
    ),
    "dns_txt": (
        "Add a TXT record on _agent-tools.<your host> with the value "
        "atc-verify=<the token above>"
    ),
}


def _listing_counts(conn, hosts: list[str]) -> dict[str, int]:
    counts = {h: 0 for h in hosts}
    if not hosts:
        return counts
    for sql in (
        "SELECT url AS u FROM services WHERE url IS NOT NULL",
        "SELECT endpoint_url AS u FROM mcp_servers WHERE endpoint_url IS NOT NULL",
        "SELECT COALESCE(endpoint_url, card_url) AS u FROM a2a_agents "
        "WHERE COALESCE(endpoint_url, card_url) IS NOT NULL",
    ):
        for row in conn.execute(sql):
            host, _ = db._host_and_path(row["u"] or "")
            if host in counts:
                counts[host] += 1
    return counts


def _account_context(request: Request, user, issued=None, error=None, service_values=None,
                     new_key=None, email_notice=None) -> dict:
    with db.connect(read_only=True) as conn:
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM domain_ownership WHERE user_id=? "
            "AND status IN ('pending','verified') ORDER BY created_at DESC",
            (user["id"],))]
        verified = [r for r in rows if r["status"] == "verified"]
        counts = _listing_counts(conn, [r["host"] for r in verified if r["scope_path"] is None])
        service_listings = []
        for claim in verified:
            if claim["scope_path"] is not None:
                entries = ownership.listings_for_claim(conn, claim)
                claim["listing_count"] = len(entries)
                service_listings.extend(entries)
        managed = owner_lifecycle.managed_listings(conn, user["id"])
    for row in rows:
        row["target"] = ("https://%s%s" % (row["host"], row["scope_path"])
                         if row["scope_path"] is not None else row["host"])
        row["verify_url"] = ("/account/service-claims/%s/verify" % row["id"]
                             if row["scope_path"] is not None else "/account/domains/%s/verify" % row["id"])
        row["expired"] = (row["status"] == "pending" and row["scope_path"] is not None
                          and int(time.time()) - row["created_at"] > ownership.URL_PENDING_SECONDS)
        # Only this account sees its own tokens; they are public once published anyway.
        if not (row.get("token") and ownership.token_hash(row["token"]) == row["token_hash"]):
            row["token"] = None
        row["instruction"] = (ownership.url_publish_hint(row["target"], row["method"])
                              if row["scope_path"] is not None
                              else _INSTRUCTIONS.get(row["method"], ""))
    for r in verified:
        r["verified_ago"] = _ago(r["verified_at"])
        if r["scope_path"] is None:
            r["listing_count"] = counts.get(r["host"], 0)
    return {
        "request": request,
        "user": user,
        "verified": verified,
        "pending": [r for r in rows if r["status"] == "pending"],
        "managed_listings": managed,
        "service_listings": service_listings,
        "service_values": service_values or {"url": request.query_params.get("claim_url", "")},
        "claim_host": _claim_host(request.query_params.get("host")),
        "issued": issued,
        "error": error,
        "new_key": new_key,
        "email_notice": email_notice,
    }


@router.get("/account", include_in_schema=False)
def account_page(request: Request):
    from .routes import TEMPLATES
    user = current_user(request)
    if user is None:
        target = "/account" + ("?" + request.url.query if request.url.query else "")
        return RedirectResponse(
            _signin_url(target, _claim_host(request.query_params.get("host"))),
            status_code=302, headers=_NO_STORE)
    new_key = None
    handed = unsign(request.cookies.get(NEW_KEY_COOKIE))
    if handed and handed.get("aud") == NEW_KEY_AUDIENCE and handed.get("uid") == user["id"]:
        back = _safe_next(handed.get("next"))
        new_key = {"key": handed.get("key"),
                   "next": None if back == "/" or back.startswith("/account") else back}
    resp = TEMPLATES.TemplateResponse(request, "account.html",
                                      _account_context(request, user, new_key=new_key),
                                      headers={"Cache-Control": "private, no-store"})
    if NEW_KEY_COOKIE in request.cookies:
        resp.delete_cookie(NEW_KEY_COOKIE, path="/account", secure=True, httponly=True)
    return resp


def _email_page(request: Request, state: str, email: str | None = None,
                status_code: int = 200):
    from .routes import TEMPLATES
    return TEMPLATES.TemplateResponse(
        request, "email_confirm.html",
        {"request": request, "state": state, "email": email},
        status_code=status_code,
        headers={**_NO_STORE, "X-Robots-Tag": "noindex, nofollow",
                 "Referrer-Policy": "same-origin"})


@router.post("/account/email", include_in_schema=False)
def request_email_confirmation(request: Request, email: str = Form("", max_length=254)):
    """Optional contact address; used only for the claim-displaced notice."""
    from . import mailer
    from .routes import TEMPLATES
    user = _require_user(request)
    _require_same_origin_write(request)
    address = email.strip()

    def page(text, status_code=200):
        return TEMPLATES.TemplateResponse(
            request, "account.html",
            _account_context(request, user, email_notice={"ok": status_code == 200, "text": text}),
            status_code=status_code, headers={"Cache-Control": "private, no-store"})

    if user["email"] and user["email_verified"]:
        return page("This account already has a verified email.", 400)
    if not _EMAIL_RE.fullmatch(address):
        return page("Enter a valid email address.", 400)
    recipient = hashlib.sha256(address.lower().encode("utf-8")).hexdigest()[:32]
    for scope, identity, limit in (
            ("email-confirm-ip", limits.client_ip_from_request(request), 5),
            ("email-confirm-user", "user-%d" % int(user["id"]), 3),
            ("email-confirm-to", recipient, 2),
            ("email-confirm-all", "all", 200)):
        if limits.check_ip_limits(identity, scope, (("day", limit, 86400),)):
            return page("Too many confirmation emails today. Try again tomorrow.", 429)
    token = sign({"aud": EMAIL_AUDIENCE, "uid": int(user["id"]), "email": address},
                 EMAIL_CONFIRM_MAX_AGE)
    # In the fragment, so the token stays out of access logs and Referer headers.
    link = (os.getenv("PUBLIC_BASE_URL", "https://agent-tools.cloud").rstrip("/")
            + "/account/email/confirm#" + token)
    if not mailer.send_email_confirmation(address, link, user["login"]):
        return page("We could not send the email. Please try again later.", 502)
    return page("We sent a confirmation link to %s. It works for 24 hours." % address)


@router.get("/account/email/confirm", include_in_schema=False)
def email_confirm_page(request: Request):
    # A GET never confirms: mail scanners open links on their own.
    return _email_page(request, "confirm")


@router.post("/account/email/confirm", include_in_schema=False)
def email_confirm(request: Request, token: str = Form("", max_length=2000)):
    _require_same_origin_write(request, always=True)
    data = unsign(token) if token.isascii() else None
    if not data or data.get("aud") != EMAIL_AUDIENCE or not _EMAIL_RE.fullmatch(
            str(data.get("email") or "")):
        return _email_page(request, "invalid", status_code=400)

    def op():
        with db.writer() as conn:
            return conn.execute(
                "UPDATE users SET email=?, email_verified=1 WHERE id=? AND status='active'",
                (data["email"], int(data.get("uid") or 0))).rowcount
    if not db.with_retry(op):
        return _email_page(request, "invalid", status_code=400)
    return _email_page(request, "done", email=data["email"])


@router.post("/account/domains", include_in_schema=False)
def claim_domain(request: Request, host: str = Form(...),
                 method: str = Form("auto")):
    from . import ownership as own
    from .routes import TEMPLATES
    user = _require_user(request)
    host = (host or "").strip().lower()
    if "//" in host:                      # accept a pasted URL, not just a host
        host, _ = db._host_and_path(host)
    selected = {"method": method, "kind": ""}
    try:
        def op():
            with db.writer() as conn:
                chosen, kind = method, ""
                if method == "auto":
                    try:
                        normalized = own.normalize_host(host)
                    except own.UnsafeTarget:
                        normalized = host
                    kinds = {item["kind"] for item in db.listings_for_host(conn, normalized)}
                    chosen, kind = own.recommended_method(kinds)
                selected.update(method=chosen, kind=kind)
                return own.issue(conn, user["id"], host, chosen)
        oid, token = db.with_retry(op)
    except own.ClaimError as exc:
        return TEMPLATES.TemplateResponse(
            request, "account.html",
            _account_context(request, user, error=str(exc)),
            status_code=400)
    chosen, kind = selected["method"], selected["kind"]
    if chosen == "descriptor" and kind in _DESCRIPTOR_INSTRUCTIONS:
        instruction = _DESCRIPTOR_INSTRUCTIONS[kind]
    elif chosen == "wellknown_file" and kind == "mcp":
        instruction = _MCP_FILE_INSTRUCTION
    else:
        instruction = _INSTRUCTIONS.get(chosen, "")
    issued = {"id": oid, "host": host, "token": token,
              "instruction": instruction}
    return TEMPLATES.TemplateResponse(
        request, "account.html",
        _account_context(request, user, issued=issued))


@router.post("/account/service-claims", include_in_schema=False)
def claim_service(request: Request, url: str = Form(...), method: str = Form("")):
    from .routes import TEMPLATES, _limit_service_claim, _submission_write
    user = _require_user(request)
    _require_same_origin_write(request)
    _limit_service_claim(request, user)
    values = {"url": url, "method": method}
    try:
        target = ownership.resolve_service_url(url)
        selected = method or ownership.default_url_method(target)

        def persist(conn):
            return ownership.issue_url(conn, int(user["id"]), target, selected)

        claim_id, token = _submission_write(persist, busy_error="claim_busy")
    except ownership.ClaimError as exc:
        return TEMPLATES.TemplateResponse(
            request, "account.html", _account_context(request, user, error=str(exc), service_values=values),
            status_code=400, headers={"Cache-Control": "private, no-store"})
    issued = {"id": claim_id, "host": target, "token": token,
              "instruction": ownership.url_publish_hint(target, selected),
              "document": json.dumps({ownership.TOKEN_FIELD: token}, indent=2),
              "verify_url": "/account/service-claims/%s/verify" % claim_id}
    return TEMPLATES.TemplateResponse(
        request, "account.html", _account_context(request, user, issued=issued, service_values=values),
        headers={"Cache-Control": "private, no-store"})


@router.post("/account/service-claims/{ownership_id}/verify", include_in_schema=False)
@router.post("/account/domains/{ownership_id}/verify", include_in_schema=False)
def verify_domain(request: Request, ownership_id: int, token: str = Form(...),
                  gateway_api_key: str = Form("", max_length=200)):
    from . import ownership as own
    from .routes import TEMPLATES, _submission_write
    user = _require_user(request)
    token = (token or "").strip()
    gateway_key = (gateway_api_key or "").strip() or None
    conn = db.connect(read_only=True)
    try:
        row = conn.execute("SELECT user_id,host,scope_path,method FROM domain_ownership WHERE id=?",
                           (ownership_id,)).fetchone()
        if row is None or row["user_id"] != user["id"]:
            raise HTTPException(404, "No such claim")
        if request.url.path.startswith("/account/service-claims/") and row["scope_path"] is None:
            raise HTTPException(404, "No such service claim")
        if row["scope_path"] is not None:
            from .routes import _limit_service_claim
            _require_same_origin_write(request)
            _limit_service_claim(request, user, verify=True)
        if gateway_key is not None:
            prepared = own.prepare_claim_verification(
                conn, ownership_id, token, gateway_api_key=gateway_key)
        else:
            prepared = own.prepare_claim_verification(conn, ownership_id, token)
    finally:
        conn.close()
    del gateway_key, gateway_api_key

    if prepared.claim is None:
        ok, detail, notification = False, prepared.detail, None
    else:
        def persist(conn):
            result = own.apply_claim_verification(
                conn, ownership_id, token, verification=prepared)
            if result[0]:
                db.sync_owner_verified(conn)
            return result

        ok, detail, notification = _submission_write(persist, busy_error="claim_busy")
    if ok:
        own.notify_claim_displaced(notification)
        return RedirectResponse("/account", status_code=302)
    return TEMPLATES.TemplateResponse(
        request, "account.html",
        _account_context(request, user, error="Not verified yet: %s" % detail),
        status_code=400, headers={"Cache-Control": "private, no-store"})


# ------------------------------------------------------ owner edits

_KIND_LOOKUP = {
    "x402": ("services", "/services/%s"),
    "mcp": ("mcp_servers", "/mcp/servers/%s"),
    "a2a": ("a2a_agents", "/a2a/agents/%s"),
}
_LISTING_URL_COL = {
    "x402": "url",
    "mcp": "endpoint_url",
    "a2a": "COALESCE(endpoint_url, card_url)",
}
_FIELD_LABELS = {
    "name": "Name",
    "description": "Description",
    "category": "Category",
    "homepage_url": "Homepage URL",
    "documentation_url": "Documentation URL",
    "provider_name": "Provider name",
    "url": "Endpoint URL (must be verified)",
    "mcp_url": "MCP endpoint URL (must be verified)",
    "endpoint_url": "Endpoint URL (must be verified)",
    "card_url": "Agent Card URL (must be verified)",
    "method": "Primary HTTP method",
    "price_usdc": "Primary price (USDC)",
    "cost_hint": "Cost",
    "tags": "Tags (comma-separated, up to 8)",
    "links": "Links (up to 5, one per line: Label | https://… — for example your official site)",
    "auth_method": "Auth scheme (not credentials)",
    "pricing": "Operation pricing (JSON)",
    "resources": "Resources (JSON array)",
    "well_known_url": "x402 descriptor URL",
    "openapi_url": "OpenAPI URL",
}


def _require_same_origin_write(request: Request, always: bool = False) -> None:
    """`always` also covers requests without a session: sign-in forms, so another
    site cannot sign a visitor into an account it controls (login CSRF)."""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return
    if not always and not unsign(request.cookies.get(SESSION_COOKIE)):
        return

    def origin(value):
        try:
            parsed = urlsplit(value)
            if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
                return None
            return (parsed.scheme, parsed.hostname.lower(),
                    parsed.port or (443 if parsed.scheme == "https" else 80))
        except ValueError:
            return None

    expected = origin(os.getenv("PUBLIC_BASE_URL", "https://agent-tools.cloud"))
    supplied = origin(request.headers.get("origin") or request.headers.get("referer") or "")
    if expected is None or supplied != expected:
        raise HTTPException(403, "Cookie-authenticated writes require the same origin",
                            headers={"Cache-Control": "private, no-store"})


def _load_editable(request: Request, kind: str, slug: str):
    """Return (user, listing_row, host, ownership) or raise.

    Authorisation is the whole point of this function: being signed in is not
    enough, the account must hold a verified claim on the host that serves
    this listing.
    """
    if kind not in _KIND_LOOKUP:
        raise HTTPException(404, "Unknown listing type")
    with db.connect(read_only=True) as conn:
        suppressed = db.find_privacy_suppression_any(
            conn, kind, {"slug": slug})
    if suppressed is not None:
        raise HTTPException(
            404, "No such listing",
            headers={"X-Agent-Tools-Privacy-Suppressed": "1"})
    user = current_user(request)
    if user is None:
        return None, None, None, None
    _require_same_origin_write(request)
    table, _ = _KIND_LOOKUP[kind]
    with db.connect(read_only=True) as conn:
        row = conn.execute(
            "SELECT *, %s AS _listing_url FROM %s WHERE slug=?"
            % (_LISTING_URL_COL[kind], table), (slug,)).fetchone()
        if row is None:
            raise HTTPException(404, "No such listing")
        host, _ = db._host_and_path(row["_listing_url"] or "")
        owner = ownership.owner_for_url(conn, row["_listing_url"] or "")
    if owner is None or owner["user_id"] != user["id"]:
        raise HTTPException(403, "You have not verified control of %s" % (row["_listing_url"] or host))
    return user, row, host, owner


def may_edit_listing(request: Request, kind: str, listing_url: str) -> bool:
    """Used by the detail templates to decide whether to show an Edit link."""
    user = current_user(request)
    if user is None:
        return False
    with db.connect(read_only=True) as conn:
        return ownership.may_edit(conn, user["id"], listing_url)


def editable_values(kind, row, *, user_id):
    if kind == "x402":
        values = owner_declarations.editable_fields(row)
        values["tags"] = db.stored_tags(row["tags"])
        values["links"] = db.stored_links(row["links"])
        with db.connect(read_only=True) as conn:
            domain_scope = owner_declarations.has_domain_authority(conn, user_id, row["url"])
        return values if domain_scope else {name: value for name, value in values.items()
                                           if name not in owner_declarations.FIELDS}
    values = {name: row[name] for name in db._EDITABLE_FIELDS[kind]}
    if "tags" in values:
        values["tags"] = db.stored_tags(values["tags"])
    values["links"] = db.stored_links(values["links"])
    if kind == "mcp":
        from . import mcp_pricing
        value = values["pricing"]
        values["pricing"] = mcp_pricing.normalize(value) if isinstance(value, dict) else mcp_pricing.read(value, row["endpoint_url"])
    return values


async def verify_owner_listing(request, kind, row, user, owner):
    if kind != "x402":
        raise HTTPException(404, "Interface declaration verification is available for x402 listings only")
    with db.connect(read_only=True) as conn:
        if not owner_declarations.has_domain_authority(conn, user["id"], row["url"]):
            raise HTTPException(403, owner_declarations.DOMAIN_AUTHORITY_ERROR)
    if not owner_declarations.stored(row):
        raise HTTPException(422, "Save an interface declaration before verification")
    for identity, scope, windows in (
        ("owner:%s" % user["id"], "owner-declaration", (("minute", 2, 60), ("day", 20, 86400))),
        (limits.client_ip_from_request(request), "owner-declaration-ip", (("minute", 6, 60), ("day", 60, 86400))),
    ):
        state = limits.check_ip_limits(identity, scope, windows, db_path=db.DEFAULT_DB_PATH)
        if state:
            limits.raise_rate_limited(state, "Too many interface verification requests. Try again later.")
    try:
        return await run_in_threadpool(owner_declarations.verify_listing, row["id"], user["id"], owner["id"])
    except PermissionError:
        raise HTTPException(403, "Verified ownership or account status changed") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None


def _edit_context(request, kind, slug, user, row, host, saved=None, error=None):
    values = editable_values(kind, row, user_id=user["id"])
    fields = [
        {"name": f, "label": _FIELD_LABELS.get(f, f), "value": values[f],
         "multiline": f in ("description", "cost_hint", "pricing", "links")}
        for f in db._EDITABLE_FIELDS[kind] if f not in owner_declarations.FIELDS
    ]
    for field in fields:
        if field["name"] == "tags":
            field["value"] = ", ".join(field["value"] or [])
        elif field["name"] == "links":
            field["value"] = "\n".join("%s | %s" % (link["label"], link["url"]) if link["label"] else link["url"]
                                       for link in field["value"] or [])
    if kind == "mcp":
        from . import mcp_pricing
        for field in fields:
            if field["name"] == "pricing":
                field["value"] = json.dumps(values["pricing"], ensure_ascii=False, indent=2) if values["pricing"] else ""
            elif field["name"] == "auth_method":
                field["choices"] = mcp_pricing.auth_choices(field["value"])
    declaration = owner_declarations.public_state(row) if kind == "x402" else None
    interface_fields = []
    if kind == "x402":
        for name in owner_declarations.FIELDS:
            if name not in values:
                continue
            value = values[name]
            if name == "resources":
                value = json.dumps(value, ensure_ascii=False, indent=2) if value is not None else ""
            interface_fields.append({"name": name, "label": _FIELD_LABELS[name], "value": value})
    with db.connect(read_only=True) as conn:
        history = db.listing_edit_history(conn, kind, row["id"])
        domain_scope = owner_declarations.has_domain_authority(conn, user["id"], row["_listing_url"] or "")
    if not domain_scope:
        declaration = None
    for h in history:
        h["ago"] = _ago(h["applied_at"])
    return {
        "request": request, "user": user, "listing": row, "host": host,
        "verified_target": host if domain_scope else row["_listing_url"],
        "fields": fields, "history": history, "saved": saved, "error": error,
        "interface_fields": interface_fields if domain_scope else [], "declaration": declaration,
        "declaration_blocker": owner_declarations.BLOCKERS.get((declaration or {}).get("blocker")),
        "verify_url": "/listings/%s/%s/verify" % (kind, slug) if domain_scope else None,
        "lifecycle_url": "/listings/%s/%s/manage" % (kind, slug) if domain_scope else None,
        "back_url": _KIND_LOOKUP[kind][1] % slug,
    }


@router.get("/listings/{kind}/{slug}/edit", include_in_schema=False)
def edit_listing_form(request: Request, kind: str, slug: str):
    from .routes import TEMPLATES
    user, row, host, _owner = _load_editable(request, kind, slug)
    if user is None:
        return RedirectResponse(
            _signin_url("/listings/%s/%s/edit" % (kind, slug)),
            status_code=302, headers=_NO_STORE)
    return TEMPLATES.TemplateResponse(
        request, "edit_listing.html",
        _edit_context(request, kind, slug, user, row, host),
        headers={"Cache-Control": "private, no-store"})


@router.post("/listings/{kind}/{slug}/edit", include_in_schema=False)
async def edit_listing(request: Request, kind: str, slug: str):
    from .routes import TEMPLATES
    user, row, host, owner = _load_editable(request, kind, slug)
    if user is None:
        raise HTTPException(401, "Sign in first")
    form = await request.form()
    changes = {f: str(form.get(f) or "") for f in db._EDITABLE_FIELDS[kind]
               if f in form}
    if kind == "x402" and not owner_declarations.stored(row):
        changes = {name: value for name, value in changes.items()
                   if name not in owner_declarations.FIELDS or value.strip()}

    def op():
        with db.writer(immediate=True) as conn:
            return db.apply_listing_edits(conn, kind, row["id"], user["id"],
                                          owner["id"], changes, via="web")
    try:
        applied, rejected = db.with_retry(op)
    except PermissionError:
        raise HTTPException(403, "Verified ownership or account status changed") from None
    except ValueError as exc:
        applied, rejected = [], [str(exc)]

    with db.connect(read_only=True) as conn:
        table = _KIND_LOOKUP[kind][0]
        fresh = conn.execute(
            "SELECT *, %s AS _listing_url FROM %s WHERE id=?"
            % (_LISTING_URL_COL[kind], table), (row["id"],)).fetchone()
    return TEMPLATES.TemplateResponse(
        request, "edit_listing.html",
        _edit_context(request, kind, slug, user, fresh, host,
                      saved=applied or None,
                      error="; ".join(rejected) if rejected
                      else (None if applied else "Nothing changed.")),
        status_code=422 if rejected and not applied else 200,
        headers={"Cache-Control": "private, no-store"})


@router.post("/listings/{kind}/{slug}/verify", include_in_schema=False)
async def verify_listing_form(request: Request, kind: str, slug: str):
    user, row, _host, owner = _load_editable(request, kind, slug)
    if user is None:
        raise HTTPException(401, "Sign in first")
    await verify_owner_listing(request, kind, row, user, owner)
    return RedirectResponse("/listings/%s/%s/edit" % (kind, slug), status_code=303,
                            headers={"Cache-Control": "private, no-store"})


@router.get("/api/v1/me", include_in_schema=False)
def whoami(request: Request, kind: str | None = None, slug: str | None = None):
    """Everything about the visitor, kept out of the cacheable HTML.

    Detail pages are deliberately CDN-cached, so rendering a name or an Edit
    button into them either shows the wrong thing or -- worse -- lets one
    visitor's personalised page be served to everyone else.
    """
    user = current_user(request)
    if user is None:
        payload = {"signed_in": False}
    else:
        with db.connect(read_only=True) as conn:
            hosts = [host for host in ownership.hosts_for_user(conn, user["id"])
                     if ownership.owner_of_host(conn, host) is not None]
            urls = ownership.urls_for_user(conn, user["id"])
            can_edit = False
            if kind in _KIND_LOOKUP and slug:
                table = _KIND_LOOKUP[kind][0]
                row = conn.execute(
                    "SELECT %s AS target FROM %s WHERE slug=?" % (_LISTING_URL_COL[kind], table),
                    (slug,)).fetchone()
                if row is not None and db.find_privacy_suppression_any(conn, kind, {"slug": slug}) is None:
                    can_edit = ownership.may_edit(conn, user["id"], row["target"] or "")
        payload = {"signed_in": True, "login": user["login"],
                   "avatar_url": user["avatar_url"], "hosts": hosts, "urls": urls,
                   "can_edit_listing": can_edit}
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


def lifecycle_state(request, kind, slug, user):
    try:
        with db.connect(read_only=True) as conn:
            state = owner_lifecycle.state(conn, kind, slug, user["id"])
    except (owner_lifecycle.LifecycleBlocked, ownership.OwnershipBlocked) as exc:
        lifecycle_error(exc)
    if request.cookies.get(SESSION_COOKIE):
        state["csrf_token"] = sign({"purpose": "lifecycle", "uid": user["id"],
                                    "kind": kind, "slug": slug, "version": state["version"]}, 600)
    return state


def lifecycle_error(exc):
    code = getattr(exc, "code", "operation_conflict")
    messages = {
        "control_unavailable": "The published verification marker could not be confirmed. No changes were made; try again later.",
        "not_verified_owner": "This account does not hold a verified claim covering the listing.",
        "claim_changed": "The domain claim changed. Refresh the listing before retrying.",
        "credential_changed": "The API key was revoked or changed during the request.",
        "proof_expired": "The control check expired. Refresh the listing before retrying.",
        "listing_changed": "The listing changed. Refresh this page before retrying.",
        "service_unverified": "The service could not be verified. The listing remains withdrawn.",
        "shared_endpoint": "An endpoint or source identity is shared with another listing. Staff review is required.",
        "merge_target_in_use": "Other merged listings point to this primary. Restore those listings before withdrawing it.",
        "staff_review_required": "This withdrawal requires staff review and cannot be restored here.",
        "lifecycle_unavailable": "Listing management is temporarily unavailable. No changes were made.",
        "idempotency_conflict": "This request identifier belongs to another operation. Refresh before retrying.",
    }
    status = (503 if code in ("control_unavailable", "lifecycle_unavailable") else
              409 if code == "proof_expired" else 403 if isinstance(exc, ownership.OwnershipBlocked) else
              404 if code == "not_found" else 422 if code.startswith("invalid_")
              or code == "version_required" else 409)
    raise HTTPException(status, {"error": code, "message": messages.get(code, "The operation was not applied.")},
                        headers={"Cache-Control": "private, no-store"}) from None


def _lifecycle_request_guard(request, user, kind, slug, version, csrf_token):
    credential_id = None
    if request.cookies.get(SESSION_COOKIE):
        _require_same_origin_write(request)
        payload = unsign(csrf_token)
        if not payload or any(payload.get(key) != value for key, value in {
                "purpose": "lifecycle", "uid": user["id"], "kind": kind,
                "slug": slug, "version": version}.items()):
            raise HTTPException(403, {"error": "csrf_invalid"})
    else:
        scheme, _, raw = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() == "bearer":
            with db.connect(read_only=True) as conn:
                key = db.api_key_row(conn, raw.strip())
            if key is None or int(key["user_id"]) != int(user["id"]):
                raise HTTPException(401, {"error": "invalid_api_key"})
            credential_id = int(key["id"])
    for identity, scope, windows in (
            ("owner:%s" % user["id"], "owner-lifecycle", (("minute", 2, 60), ("day", 20, 86400))),
            (limits.client_ip_from_request(request), "owner-lifecycle-ip", (("minute", 6, 60), ("day", 60, 86400)))):
        state = limits.check_ip_limits(identity, scope, windows, db_path=db.DEFAULT_DB_PATH)
        if state:
            limits.raise_rate_limited(state, "Too many listing management requests. Try again later.")
    return credential_id


async def perform_lifecycle(request, user, kind, slug, action, version, request_id,
                            confirmed, source_slug=None, csrf_token=None,
                            target_slug=None, target_version=None):
    if confirmed is not True:
        raise HTTPException(422, {"error": "confirmation_required"})
    credential_id = _lifecycle_request_guard(request, user, kind, slug, version, csrf_token)
    with db.connect(read_only=True) as conn:
        try:
            owner_lifecycle.state(conn, kind, slug, user["id"])
        except (owner_lifecycle.LifecycleBlocked, ownership.OwnershipBlocked) as exc:
            lifecycle_error(exc)
    operations = {"retire": owner_lifecycle.retire, "restore": owner_lifecycle.restore,
                  "migration": owner_lifecycle.request_migration, "merge": owner_lifecycle.merge}
    if action not in operations:
        raise HTTPException(404, {"error": "not_found"})
    arguments = (kind, slug, user["id"], version, request_id)
    if action == "migration":
        arguments = (kind, slug, user["id"], source_slug, version, request_id)
    if action == "merge":
        arguments = (kind, slug, user["id"], version, request_id, target_slug, target_version)
    try:
        result = await run_in_threadpool(operations[action], *arguments, credential_id=credential_id)
    except (owner_lifecycle.LifecycleBlocked, ownership.OwnershipBlocked) as exc:
        lifecycle_error(exc)
    except db.RetiredListingError:
        raise HTTPException(409, {"error": "listing_changed"}) from None
    except ValueError:
        raise HTTPException(409, {"error": "operation_conflict"}) from None
    return result


@router.get("/listings/{kind}/{slug}/manage", include_in_schema=False)
def manage_listing(request: Request, kind: str, slug: str):
    from .routes import TEMPLATES
    user = current_user(request)
    if user is None:
        return RedirectResponse(_signin_url("/listings/%s/%s/manage" % (kind, slug)),
                                status_code=302, headers={"Cache-Control": "private, no-store"})
    state = lifecycle_state(request, kind, slug, user)
    if "csrf_token" not in state:
        state["csrf_token"] = sign({"purpose": "lifecycle", "uid": user["id"],
                                   "kind": kind, "slug": slug, "version": state["version"]}, 600)
    return TEMPLATES.TemplateResponse(request, "manage_listing.html", {
        "request": request, "user": user, "state": state, "request_id": uuid.uuid4().hex,
        "back_url": _KIND_LOOKUP[kind][1] % slug},
        headers={"Cache-Control": "private, no-store", "X-Robots-Tag": "noindex, nofollow"})


@router.post("/listings/{kind}/{slug}/manage", include_in_schema=False)
async def manage_listing_action(request: Request, kind: str, slug: str):
    user = current_user(request)
    if user is None:
        raise HTTPException(401, "Sign in first")
    form = await request.form()
    if not request.cookies.get(SESSION_COOKIE):
        raise HTTPException(403, {"error": "cookie_session_required"})
    target_slug, target_version = None, None
    if form.get("action") == "merge":
        selected = str(form.get("merge_target") or "").split(":", 1)
        if len(selected) == 2:
            target_slug, target_version = selected
    try:
        await perform_lifecycle(request, user, kind, slug, form.get("action"), form.get("version"),
                                form.get("request_id"), form.get("confirm") == "yes",
                                form.get("source_slug"), form.get("csrf_token"),
                                target_slug, target_version)
    except HTTPException as exc:
        if exc.status_code not in (409, 422, 429, 503):
            raise
        from .routes import TEMPLATES
        state = lifecycle_state(request, kind, slug, user)
        detail = exc.detail if isinstance(exc.detail, dict) else {"message": exc.detail}
        return TEMPLATES.TemplateResponse(request, "manage_listing.html", {
            "request": request, "user": user, "state": state, "request_id": uuid.uuid4().hex,
            "error": detail.get("message") or detail.get("error"),
            "back_url": _KIND_LOOKUP[kind][1] % slug}, status_code=exc.status_code,
            headers={"Cache-Control": "private, no-store", "X-Robots-Tag": "noindex, nofollow"})
    return RedirectResponse("/listings/%s/%s/manage" % (kind, slug), status_code=303,
                            headers={"Cache-Control": "private, no-store"})
