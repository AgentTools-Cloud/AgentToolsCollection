"""Does an A2A agent that declares a credential answer without one? (2026-12-06)

The access badge used to read only the schemes an Agent Card declares, so an
agent whose key is optional (Botpolis: "Without it you only get existing
verdicts") was shown as "human key". The card spec separates the two:
`securitySchemes` lists what an agent understands, the top-level `security`
lists what a caller must present. When a card declares schemes but requires
none, the health round sends one unsigned message and records what came back.

Rules:

* Only cards that declare a non-x402 scheme and whose `security` requires
  nothing are checked; a card that requires a scheme is taken at its word.
* One message per listing per RECHECK_DAYS (first checks spread over those
  days by listing id), never with credentials, short fixed text, blocking call. This does make the agent do a little work, which
  the liveness probe (tasks/get) deliberately avoids; it is limited to agents
  whose own card says a credential is not required.
* Only a substantive reply counts as "open". A reply whose only content is a
  short note asking for a key, an auth error, HTTP 401/403/407 or an
  auth-required task counts as "key". Everything else (other errors, failed
  tasks, timeouts, 402, 5xx) is "unknown" and changes nothing.
"""
from __future__ import annotations

import re
import time
import uuid
from typing import Any

PROMPT = "What can you do without an API key?"
RECHECK_DAYS = 7
TIMEOUT = 30.0
_AUTH_RE = re.compile(
    r"unauthori[sz]ed|unauthenticated|forbidden|api[ _-]?key|access[ _-]?token|"
    r"bearer|credential|authenticat|authori[sz]ation|sign[ -]?in|log[ -]?in|"
    r"register|not allowed|permission", re.I)
_SHORT_REPLY = 300  # characters; a longer reply carries more than an auth note


def _scheme_names(card: dict) -> list[str]:
    sec = card.get("securitySchemes")
    if isinstance(sec, dict):
        items = list(sec.items())
    elif isinstance(sec, list):
        items = [(str((s or {}).get("name") or ""), s) for s in sec if isinstance(s, dict)]
    else:
        return []
    out = []
    for name, value in items:
        labels = [name] + ([str(value.get(k) or "") for k in ("type", "scheme", "name")]
                           if isinstance(value, dict) else [])
        if not any("x402" in label.lower() for label in labels):
            out.append(str(name))
    return out


def requires_security(card: dict) -> bool:
    """True when the card's top-level `security` names at least one scheme."""
    sec = card.get("security")
    if isinstance(sec, dict):
        sec = [sec]
    if not isinstance(sec, list):
        return False
    # [] or [{}] means no requirement; any non-empty requirement object counts.
    return any(isinstance(item, dict) and item for item in sec)


def needs_check(card: Any) -> bool:
    return (isinstance(card, dict) and bool(_scheme_names(card))
            and not requires_security(card))


def due(last_checked: int | None, now: int, listing_id: int) -> bool:
    """Recheck every RECHECK_DAYS; a never-checked listing waits for its day.

    First checks are spread by listing id over RECHECK_DAYS days (about a
    seventh per daily health round) so a new rollout does not message every
    eligible agent at once; each listing then keeps its own weekly cycle.
    """
    if last_checked:
        return now - int(last_checked) >= RECHECK_DAYS * 86400
    return int(listing_id) % RECHECK_DAYS == (int(now) // 86400) % RECHECK_DAYS


def request_body(flavour: str) -> tuple[dict, dict]:
    mid = "agent-tools-access-" + uuid.uuid4().hex
    if flavour == "v1":
        body = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {
            "message": {"role": "ROLE_USER", "messageId": mid, "parts": [{"text": PROMPT}]},
            "configuration": {"blocking": True}}}
        return body, {"A2A-Version": "1.0", "Content-Type": "application/json"}
    body = {"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": {
        "message": {"kind": "message", "role": "user", "messageId": mid,
                    "parts": [{"kind": "text", "text": PROMPT}]},
        "configuration": {"blocking": True}}}
    return body, {"Content-Type": "application/json"}


def _parts(obj: Any) -> list:
    if not isinstance(obj, dict):
        return []
    parts = list(obj.get("parts") or [])
    for art in obj.get("artifacts") or []:
        if isinstance(art, dict):
            parts.extend(art.get("parts") or [])
    status = obj.get("status")
    if isinstance(status, dict) and isinstance(status.get("message"), dict):
        parts.extend(status["message"].get("parts") or [])
    return [p for p in parts if isinstance(p, dict)]


def _unwrap(result: Any) -> Any:
    # A2A 1.0 SendMessage wraps the reply in {"task": ...} or {"message": ...}.
    if isinstance(result, dict):
        for key in ("task", "message", "msg"):
            if isinstance(result.get(key), dict) and len(result) <= 2:
                return result[key]
    return result


def classify(http_status: int | None, data: Any) -> tuple[str, str]:
    """('open' | 'key' | 'unknown', short detail)."""
    if http_status in (401, 403, 407):
        return "key", f"HTTP {http_status}"
    if not (isinstance(data, dict) and data.get("jsonrpc") == "2.0"):
        return "unknown", f"HTTP {http_status} without a JSON-RPC reply"
    err = data.get("error")
    if isinstance(err, dict):
        text = f"{err.get('code')} {err.get('message') or ''} {err.get('data') or ''}"
        if _AUTH_RE.search(text):
            return "key", f"JSON-RPC error {err.get('code')}"
        return "unknown", f"JSON-RPC error {err.get('code')}"
    result = _unwrap(data.get("result"))
    if not isinstance(result, dict):
        return "unknown", "empty result"
    state = ""
    if isinstance(result.get("status"), dict):
        state = str(result["status"].get("state") or "").lower().replace("task_state_", "")
    if state.replace("_", "-") == "auth-required":
        return "key", "task state auth-required"
    if state in ("failed", "rejected", "canceled", "cancelled"):
        return "unknown", f"task state {state}"
    parts = _parts(result)
    texts = [str(p.get("text")) for p in parts if p.get("text")]
    other = [p for p in parts if not p.get("text")]
    if not parts:
        return "unknown", "reply without content"
    joined = " ".join(texts)
    if not other and len(joined) <= _SHORT_REPLY and _AUTH_RE.search(joined):
        return "key", "reply only asks for a credential"
    return "open", f"unsigned message answered ({len(joined)} chars, {len(other)} data part(s))"


def probe(client, endpoint: str | None, flavour: str) -> dict:
    """One unsigned message to `endpoint`; returns {"access", "detail", "http_status"}."""
    if not endpoint:
        return {"access": "unknown", "detail": "no JSON-RPC endpoint", "http_status": None}
    body, headers = request_body(flavour)
    t0 = time.monotonic()
    try:
        r = client.post(endpoint, json=body, headers=headers, timeout=TIMEOUT)
    except Exception as exc:  # noqa: BLE001 -- timeouts and refused hosts are just unknown
        return {"access": "unknown", "detail": type(exc).__name__, "http_status": None}
    try:
        data = r.json()
    except Exception:  # noqa: BLE001
        data = None
    access, detail = classify(r.status_code, data)
    return {"access": access, "detail": detail, "http_status": r.status_code,
            "latency_ms": int((time.monotonic() - t0) * 1000)}
