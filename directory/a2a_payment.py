"""Does an A2A agent ask for an x402 payment when a message arrives? (2027-01-02)

The x402 flag of an A2A listing came from the daily x402 pass alone, and that asks an address by GET. An agent
that charges for its messages has nothing to quote until one arrives: CountHatch answers GET with 405, and an
unpaid SendMessage with 402 and its price. On the day its operator wrote to us, 26 of 4,974 listings carried the
flag while the cards of about 900 healthy ones spoke of x402. Of 70 of those, asked with one message each, 11
named their price.

Rules:

* Only an agent whose own card speaks of x402 is asked: one short message that says it is automated and wants no
  work done, without credentials and without a payment.
* It counts when the answer asks this caller to pay, on terms that can be paid: HTTP 402; a task that waits for
  the payment, or the `x402.payment.required` of the A2A x402 extension; a JSON-RPC error carrying the terms.
  A reply that only describes what another address charges does not.
* An agent that named its price is asked again after PAID_DAYS, one that could not take the message (busy, rate
  limited, nobody behind it) the next day, any other after OTHER_DAYS. Only an answer without a price takes a
  price away at once; an error leaves it standing for OTHER_DAYS.
"""
from __future__ import annotations

import json
import uuid
from typing import Any

from . import a2a_access, crawlers, db

TEXT = ("Automated check by agent-tools.cloud: does this agent ask for payment before it answers? "
        "No work is needed.")
PAID_DAYS, OTHER_DAYS, BUSY_DAYS = 7, 30, 1
PER_PASS = 150
TIMEOUT = 25.0
PAID = ("HTTP 402", "asked for in the answer")
_DAY = 86400
_WAITS = ("input-required", "payment-required", "auth-required")
_BUSY_STATUS = (408, 425, 429)
_INTERNAL_ERROR = -32603  # NEAR's market: "this agent has no reachable backend right now, retry in a few minutes"


def speaks_of_x402(card: Any) -> bool:
    return isinstance(card, dict) and "x402" in json.dumps(card).lower()


def due(asked, answer, quote, now: int) -> bool:
    """`asked`, `answer` and `quote` as stored with the listing. A pass may start up to two hours earlier in the
    day than the one before."""
    if not asked:
        return True
    days = PAID_DAYS if quote else BUSY_DAYS if str(answer or "").startswith("busy") else OTHER_DAYS
    return now - int(asked) >= days * _DAY - 7200


def request(flavour: str, card: dict) -> tuple[dict, dict]:
    message_id = "agent-tools-payment-" + uuid.uuid4().hex
    capabilities = card.get("capabilities")
    declared = capabilities.get("extensions") if isinstance(capabilities, dict) else None
    extensions = [str(e.get("uri")) for e in declared or [] if isinstance(e, dict)
                  and "x402" in str(e.get("uri")).lower()] if isinstance(declared, list) else []
    headers = {"Content-Type": "application/json"}
    if flavour == "v1":
        headers["A2A-Version"] = "1.0"
        body = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {
            "message": {"role": "ROLE_USER", "messageId": message_id, "parts": [{"text": TEXT}]}}}
    else:
        body = {"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": {
            "message": {"kind": "message", "role": "user", "messageId": message_id,
                        "parts": [{"kind": "text", "text": TEXT}]}}}
    if extensions:
        headers["A2A-Extensions" if flavour == "v1" else "X-A2A-Extensions"] = ", ".join(extensions)
    return body, headers


def _required(obj: Any, bare: bool) -> dict | None:
    """The payment requirements under the extension's key, or (`bare`) `obj` itself when it is one."""
    if not isinstance(obj, dict):
        return None
    named = obj.get("x402.payment.required")
    for found in (named, obj if bare else None):
        if isinstance(found, dict) and isinstance(found.get("accepts"), list) and found["accepts"]:
            return found
    return None


def _demand(data: Any) -> dict | None:
    """The payment requirements a JSON-RPC answer puts to this caller."""
    if not isinstance(data, dict):
        return None
    if isinstance(data.get("error"), dict):
        return _required(data["error"].get("data"), bare=True)
    result = a2a_access._unwrap(data.get("result"))
    if not isinstance(result, dict):
        return None
    status = result.get("status") if isinstance(result.get("status"), dict) else {}
    said = status.get("message") if isinstance(status.get("message"), dict) else {}
    found = _required(said.get("metadata"), bare=False) or _required(result.get("metadata"), bare=False)
    state = str(status.get("state") or "").lower().replace("task_state_", "").replace("_", "-")
    if found is None and state in _WAITS:
        found = next(filter(None, (_required(part.get("data"), bare=True) for part in a2a_access._parts(result))), None)
    return found


def _json(response) -> Any:
    try:
        return response.json()
    except Exception:  # noqa: BLE001
        return None


def terms(response, endpoint: str) -> dict | None:
    """The payment an answer asks for, as crawlers reads it from a 402; None when it asks for none that can be paid."""
    if response.status_code == 402:
        payment = crawlers._challenge_payment(response, endpoint, same_origin=True)
        if payment:
            return payment
    required = _demand(_json(response))
    payment = crawlers._extract_payment(required) if required else None
    return payment if crawlers._valid_payment(payment) else None


def ask(client, endpoint: str | None, flavour: str, card: dict) -> dict:
    """One unpaid message to `endpoint`; {"payment": terms or None, "answer": short detail, "free": whether the
    agent answered it without naming a price}."""
    if not endpoint:
        return {"payment": None, "answer": "no JSON-RPC endpoint", "free": False}
    body, headers = request(flavour, card)
    try:
        response = client.post(endpoint, json=body, headers=headers, timeout=TIMEOUT)
    except Exception as exc:  # noqa: BLE001 -- a timeout or a refused host says nothing about payment
        return {"payment": None, "answer": "no answer: " + type(exc).__name__, "free": False}
    payment = terms(response, endpoint)
    if payment:
        return {"payment": payment, "answer": PAID[response.status_code != 402], "free": False}
    data = _json(response)
    error = data.get("error") if isinstance(data, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    status = response.status_code
    if status in _BUSY_STATUS or status >= 500 or code == _INTERNAL_ERROR:
        return {"payment": None, "answer": "busy: HTTP %d%s" % (status, " error %s" % code if code else ""), "free": False}
    if error or status >= 400 or not (isinstance(data, dict) and data.get("result")):
        return {"payment": None, "answer": "refused: HTTP %d%s" % (status, " error %s" % str(code)[:40] if code else ""),
                "free": False}
    return {"payment": None, "answer": "answered without asking for payment", "free": True}


def quote_after(stored, got: dict, now: int) -> str | None:
    """What to store as the listing's quote once `got` came back: the new terms, the stored ones while an error
    leaves them standing, or nothing."""
    payment = got["payment"]
    if payment:
        return json.dumps({"usd": payment.get("max_amount_usdc"), "currency": payment.get("currency"),
                           "networks": payment.get("networks") or [payment.get("network")],
                           "pay_to": payment.get("pay_to"), "at": now}, ensure_ascii=False)
    if got["free"] or not stored:
        return None
    try:
        return stored if now - int(json.loads(stored)["at"]) < OTHER_DAYS * _DAY else None
    except (KeyError, TypeError, ValueError):
        return None


def store(conn, listing_id: int, answer: str, quote: str | None, now: int) -> None:
    """The result of one ask. The daily x402 pass, which owns the flag, leaves it set while there is a quote."""
    before = conn.execute("SELECT x402_quote FROM a2a_agents WHERE id=?", (listing_id,)).fetchone()
    if before is None:
        return
    conn.execute("UPDATE a2a_agents SET x402_asked=?, x402_answer=?, x402_quote=? WHERE id=?",
                 (now, answer[:200], quote, listing_id))
    if quote:
        terms_now = json.loads(quote)
        conn.execute("UPDATE a2a_agents SET x402_supported=1, price_hint_usd=?, payto=? WHERE id=?",
                     (terms_now["usd"], terms_now["pay_to"], listing_id))
        db.mark_official(conn, "a2a_agents", listing_id, ("price_hint_usd", "payto"))
    elif before[0]:
        conn.execute("UPDATE a2a_agents SET price_hint_usd=NULL, payto=NULL WHERE id=?", (listing_id,))
