"""Sponsored paid verification: non-custodial flow, quote binding, no retries."""

import base64
import json
import time
from contextlib import closing
from unittest.mock import patch

import httpx

from directory import db, paid_verify as pv, public_http
from test_ingestion_pipeline import TemporaryDatabaseTestCase

from eth_account import Account
from eth_account.messages import encode_typed_data

URL = "https://api.vendor.example/data"
PAY_TO = "0x1111111111111111111111111111111111111111"
FACILITATOR = "0x" + "33" * 20
ACCOUNT = Account.create()  # throwaway key, never funded


def upto_challenge(**over):
    return challenge(req={"scheme": "upto", "amount": "2500", "maxTimeoutSeconds": 3600,
                          "extra": {"name": "USD Coin", "version": "2", "assetTransferMethod": "permit2",
                                    "facilitatorAddress": FACILITATOR}, **over})


def sign_permit2(typed):
    message = pv._to_ints(typed["types"], typed["primaryType"], typed["message"])
    signature = Account.sign_message(encode_typed_data(full_message={**typed, "message": message}), ACCOUNT.key)
    return "0x" + signature.signature.hex().removeprefix("0x")


def upto_chain(charged, nonce_word=None, event=True):
    """Base as it looks after the upto proxy moved `charged` for the authorization."""
    def topic(address):
        return "0x" + "0" * 24 + address[2:].lower()

    def chain(sent_nonce_word):
        logs = [{"address": pv.BASE_USDC, "topics": [pv.TRANSFER_TOPIC, topic(ACCOUNT.address), topic(PAY_TO)],
                 "data": hex(charged)}]
        if event:
            logs.append({"address": pv.UPTO_PROXY, "topics": [pv.SETTLED_TOPICS[0]], "data": "0x"})

        def rpc(method, params):
            if method == "eth_chainId":
                return hex(pv.BASE_CHAIN_ID)
            if method == "eth_getTransactionByHash":
                return {"input": "0x12345678" + (nonce_word or sent_nonce_word) + "0" * 64}
            return {"transactionHash": params[0], "status": "0x1", "blockNumber": "0x1", "logs": logs}
        return rpc
    return chain


def challenge(**over):
    req = {"scheme": "exact", "network": pv.BASE_NETWORK,
           "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
           "amount": "10000", "payTo": PAY_TO, "maxTimeoutSeconds": 60,
           "extra": {"name": "USD Coin", "version": "2"}}
    req.update(over.pop("req", {}))
    obj = {"x402Version": 2, "resource": {"url": URL}, "accepts": [req]}
    obj.update(over)
    return obj


def header(obj):
    return base64.b64encode(json.dumps(obj).encode()).decode()


def sign(typed):
    msg = dict(typed["message"])
    for key in ("value", "validAfter", "validBefore"):
        msg[key] = int(msg[key])
    signable = encode_typed_data(full_message={**typed, "message": msg})
    return "0x" + Account.sign_message(signable, ACCOUNT.key).signature.hex().removeprefix("0x")


class FakeEndpoint:
    """Stands in for pv._fetch so no test touches the network."""

    def __init__(self, quotes, paid=None, error=None):
        self.quotes = list(quotes)
        self.paid = paid or (200, {"content-type": "application/json"}, b'{"ok":true}')
        self.error = error
        self.calls = []
        self.requests = []

    def __call__(self, url, headers=None, request=None):
        self.calls.append((url, dict(headers or {})))
        self.requests.append(json.loads(json.dumps(request or {})))
        if headers and "PAYMENT-SIGNATURE" in headers:
            if self.error:
                raise self.error
            status, hdrs, body = self.paid
            return httpx.Response(status, headers=hdrs, content=body), body, 120
        obj = self.quotes.pop(0) if len(self.quotes) > 1 else self.quotes[0]
        return httpx.Response(402, headers={"PAYMENT-REQUIRED": header(obj)}), b"", 50


class PaidVerifyTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(public_http, "validate_url", return_value=None))
        with db.writer() as conn:
            self.uid = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','pv','pv','active',1)").lastrowid
            self.other = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','pv2','pv2','active',1)").lastrowid
            self.sid = conn.execute(
                "INSERT INTO services(slug,name,url,payment,source,source_id,created_at,updated_at) "
                "VALUES('vendor','Vendor',?,?,'manual','vendor',1,1)",
                (URL, json.dumps({"accepts": challenge()["accepts"]}))).lastrowid
            self.svc = {"id": self.sid, "url": URL,
                    "payment": {"accepts": challenge()["accepts"]}}

    def set_request(self, method, body=None, primary_url=URL):
        info = {"primary_url": primary_url, "method": method}
        if body is not None:
            info["probe_body"] = body
        encoded = json.dumps(info)
        with db.writer() as conn:
            conn.execute("UPDATE services SET call_info=? WHERE id=?", (encoded, self.sid))
        self.svc["call_info"] = encoded

    def run_flow(self, endpoint, settlement=(True, "verified"), **sign_over):
        with patch.object(pv, "_fetch", endpoint), patch.object(
                pv, "verify_onchain_settlement", return_value=settlement):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            sig = sign(quote["typed_data"])
            return quote, pv.execute(quote["id"], self.uid, sig)

    def row(self, vid):
        with closing(db.connect(read_only=True)) as conn:
            return dict(conn.execute("SELECT * FROM paid_verifications WHERE id=?", (vid,)).fetchone())

    def test_happy_path_pays_target_once_and_scores(self):
        receipt = header({"success": True, "transaction": "0x" + "ab" * 32, "network": pv.BASE_NETWORK})
        ep = FakeEndpoint([challenge()], paid=(200, {"content-type": "application/json",
                                                     "PAYMENT-RESPONSE": receipt}, b'{"ok":true}'))
        quote, res = self.run_flow(ep)
        self.assertEqual(quote["typed_data"]["message"]["to"], PAY_TO)
        self.assertEqual(quote["typed_data"]["domain"]["chainId"], 8453)
        self.assertEqual(res["status"], "succeeded")
        self.assertTrue(res["settled"])
        self.assertEqual(res["score"], 100)
        paid = [h for _, h in ep.calls if "PAYMENT-SIGNATURE" in h]
        self.assertEqual(len(paid), 1)
        payload = json.loads(base64.b64decode(paid[0]["PAYMENT-SIGNATURE"]))
        self.assertEqual(payload["payload"]["authorization"]["to"], PAY_TO)
        self.assertEqual(payload["accepted"]["amount"], "10000")

    def test_declared_post_template_is_used_for_quote_recheck_and_paid_call(self):
        body = {"model": "Public-Model", "messages": [{"role": "user", "content": "probe"}],
                "max_tokens": 1, "stream": False}
        self.set_request("POST", body)
        ep = FakeEndpoint([challenge()])
        quote, res = self.run_flow(ep)
        self.assertEqual(res["status"], "succeeded")
        self.assertEqual(quote["request_method"], "POST")
        self.assertEqual(len(quote["request_body_sha256"]), 64)
        self.assertEqual([r["method"] for r in ep.requests], ["POST", "POST", "POST"])
        self.assertTrue(all(r["body"] == body for r in ep.requests))
        self.assertEqual(sum("PAYMENT-SIGNATURE" in h for _, h in ep.calls), 1)

    def test_owner_style_post_resource_sample_is_supported(self):
        info = {"primary_url": URL, "method": "POST"}
        samples = [{"url": URL, "method": "POST", "probe_body": {}}]
        with db.writer() as conn:
            conn.execute("UPDATE services SET call_info=?,resource_samples=? WHERE id=?",
                         (json.dumps(info), json.dumps(samples), self.sid))
        self.svc.update(call_info=info, resource_samples=samples)
        ep = FakeEndpoint([challenge()])
        quote, res = self.run_flow(ep)
        self.assertEqual(res["status"], "succeeded")
        self.assertEqual(quote["request_method"], "POST")
        self.assertEqual([r["body"] for r in ep.requests], [{}, {}, {}])

    def test_changed_post_template_aborts_without_paying(self):
        self.set_request("POST", {"messages": [{"role": "user", "content": "one"}]})
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            self.set_request("POST", {"messages": [{"role": "user", "content": "two"}]})
            with self.assertRaises(pv.VerifyError) as caught:
                pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(caught.exception.code, "request_changed")
        self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))
        self.assertEqual(self.row(quote["id"])["status"], "failed_before_dispatch")

    def test_changed_endpoint_aborts_without_paying(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            with db.writer() as conn:
                conn.execute("UPDATE services SET url=? WHERE id=?",
                             ("https://new.vendor.example/data", self.sid))
            with self.assertRaises(pv.VerifyError) as caught:
                pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(caught.exception.code, "request_changed")
        self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))
        self.assertEqual(self.row(quote["id"])["status"], "failed_before_dispatch")

    def test_unsafe_request_templates_are_rejected_before_network(self):
        cases = [
            ({"method": "POST"}, "missing_probe_body"),
            ({"method": "POST", "probe_body": []}, "missing_probe_body"),
            ({"method": "DELETE"}, "unsupported_method"),
            ({"method": "GET", "primary_url": "https://other.example/x"}, "request_mismatch"),
            ({"method": "POST", "probe_body": {"text": "x" * pv.MAX_REQUEST_BODY_BYTES}},
             "request_too_large"),
        ]
        for info, code in cases:
            with self.subTest(code=code):
                svc = {**self.svc, "call_info": json.dumps(info)}
                ep = FakeEndpoint([challenge()])
                with patch.object(pv, "_fetch", ep):
                    with self.assertRaises(pv.VerifyError) as caught:
                        pv.prepare(self.uid, svc, ACCOUNT.address)
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(ep.calls, [])

    def test_legacy_get_record_remains_executable(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            with db.writer() as conn:
                row = conn.execute("SELECT requirements FROM paid_verifications WHERE id=?",
                                   (quote["id"],)).fetchone()
                payment = json.loads(row["requirements"])["payment"]
                conn.execute("UPDATE paid_verifications SET requirements=? WHERE id=?",
                             (json.dumps(payment), quote["id"]))
            res = pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(res["status"], "succeeded")
        self.assertEqual([r["method"] for r in ep.requests], ["GET", "GET", "GET"])

    def test_signature_and_body_are_not_stored(self):
        quote, _ = self.run_flow(FakeEndpoint([challenge()]))
        row = self.row(quote["id"])
        self.assertNotIn("signature", json.dumps(row).lower())
        self.assertNotIn('{"ok":true}', json.dumps(row))
        self.assertEqual(len(row["response_sha256"]), 64)

    def test_rejected_challenges(self):
        bad = [
            ({"req": {"network": "eip155:1"}}, "unsupported_payment"),
            ({"req": {"asset": "0x" + "22" * 20}}, "unsupported_payment"),
            ({"req": {"amount": "1000001"}}, "amount_too_high"),
            ({"req": {"scheme": "upto"}}, "unsupported_payment"),
            ({"req": {"extra": {"name": "USDC", "version": "2"}}}, "unsupported_payment"),
            ({"resource": {"url": "https://other.example/x"}}, "resource_mismatch"),
            ({"x402Version": 1}, "unsupported_challenge"),
        ]
        for over, code in bad:
            with self.subTest(code=code, over=over):
                with patch.object(pv, "_fetch", FakeEndpoint([challenge(**over)])):
                    with self.assertRaises(pv.VerifyError) as caught:
                        pv.prepare(self.uid, self.svc, ACCOUNT.address)
                self.assertEqual(caught.exception.code, code)

    def test_a_listing_a_run_could_only_fail_on_says_why_instead_of_the_button(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from directory import routes
        app = FastAPI()
        app.include_router(routes.router)
        client = TestClient(app, base_url="https://agent-tools.cloud")
        base = challenge()["accepts"][0]
        solana = {**base, "network": "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp",
                  "asset": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"}
        post = {"primary_url": URL, "method": "POST"}
        for change, said in (
                ({}, None),
                ({"payment": {"accepts": [solana, base]}}, None),
                ({"payment": {"accepts": [solana]}}, "unsupported_payment"),
                ({"payment": {"accepts": [solana]}, "official_fields": []}, None),  # as a directory copied it
                ({"payment": {"accepts": [{**base, "amount": "1000001"}]}}, "amount_too_high"),
                ({"x402_version": 1}, "unsupported_challenge"),
                ({"call_info": post}, "missing_probe_body"),
                ({"call_info": {**post, "probe_body": {"q": "tea"}}}, None)):
            with self.subTest(change=change):
                row = {"payment": {"accepts": [base]}, "official_fields": ["payment"], "x402_version": 2, "call_info": {},
                       **change}
                with db.writer() as conn:
                    conn.execute("UPDATE services SET payment=?, official_fields=?, x402_version=?, call_info=? WHERE id=?",
                                 (*(json.dumps(row[k]) for k in ("payment", "official_fields", "x402_version", "call_info")),
                                  self.sid))
                page = client.get("/services/vendor").text
                self.assertEqual('id="pv-start"' in page, said is None)
                self.assertEqual([k for k, text in pv.CANNOT_PAY.items() if text in page], [said] if said else [])

    def test_non_https_and_bad_payer(self):
        with self.assertRaises(pv.VerifyError) as c1:
            pv.prepare(self.uid, {"id": self.sid, "url": "http://api.vendor.example/x"}, ACCOUNT.address)
        self.assertEqual(c1.exception.code, "unsafe_url")
        with self.assertRaises(pv.VerifyError) as c2:
            pv.prepare(self.uid, self.svc, "0xnot-an-address")
        self.assertEqual(c2.exception.code, "bad_payer")

    def test_signature_from_another_wallet_is_refused_before_dispatch(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, "0x" + "33" * 20)
            with self.assertRaises(pv.VerifyError) as caught:
                pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(caught.exception.code, "bad_signature")
        self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))
        self.assertEqual(self.row(quote["id"])["status"], "prepared")

    def test_replay_is_refused(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            sig = sign(quote["typed_data"])
            pv.execute(quote["id"], self.uid, sig)
            with self.assertRaises(pv.VerifyError) as caught:
                pv.execute(quote["id"], self.uid, sig)
        self.assertEqual(caught.exception.code, "not_prepared")
        self.assertEqual(sum("PAYMENT-SIGNATURE" in h for _, h in ep.calls), 1)

    def test_equivalent_decimal_amounts_dispatch_once_without_changing_authorization(self):
        for prepared, fresh in (("000049", "49"), ("49", "000049")):
            with self.subTest(prepared=prepared, fresh=fresh):
                endpoint = FakeEndpoint([challenge(req={"amount": prepared}), challenge(req={"amount": fresh})])
                quote, result = self.run_flow(endpoint)
                self.assertEqual(result["status"], "succeeded")
                dispatched = [headers["PAYMENT-SIGNATURE"] for _, headers in endpoint.calls if "PAYMENT-SIGNATURE" in headers]
                self.assertEqual(len(dispatched), 1)
                payload = json.loads(base64.b64decode(dispatched[0]))
                self.assertEqual(payload["accepted"]["amount"], fresh)
                self.assertEqual(quote["typed_data"]["message"]["value"], prepared)
                self.assertEqual(payload["payload"]["authorization"], quote["typed_data"]["message"])

    def test_changed_quote_aborts_without_paying(self):
        for over in ({"req": {"amount": "20000"}}, {"req": {"payTo": "0x" + "44" * 20}}):
            with self.subTest(over=over):
                ep = FakeEndpoint([challenge(), challenge(**over)])
                with patch.object(pv, "_fetch", ep):
                    quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
                    with self.assertRaises(pv.VerifyError) as caught:
                        pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
                self.assertEqual(caught.exception.code, "quote_changed")
                self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))
                self.assertEqual(self.row(quote["id"])["status"], "failed_before_dispatch")

    def test_non_ascii_live_amount_aborts_without_paying(self):
        ep = FakeEndpoint([challenge(), challenge(req={"amount": "²"})])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            with self.assertRaises(pv.VerifyError) as caught:
                pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(caught.exception.code, "unsupported_payment")
        self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))
        self.assertEqual(self.row(quote["id"])["status"], "failed_before_dispatch")

    def test_transport_failure_is_indeterminate_and_not_retried(self):
        ep = FakeEndpoint([challenge()], error=httpx.ReadTimeout("slow"))
        _, res = self.run_flow(ep)
        self.assertEqual(res["status"], "indeterminate")
        self.assertEqual(sum("PAYMENT-SIGNATURE" in h for _, h in ep.calls), 1)

    def test_oversized_response_is_indeterminate(self):
        ep = FakeEndpoint([challenge()], error=pv.VerifyError("response_too_large", "big", 502))
        _, res = self.run_flow(ep)
        self.assertEqual(res["status"], "indeterminate")
        self.assertEqual(res["failure_code"], "response_too_large")

    def test_streaming_response_has_total_wall_clock_limit(self):
        class Response:
            status_code = 200
            headers = {}
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def iter_bytes(self):
                yield b"a"

        class Client:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def stream(self, *args, **kwargs): return Response()

        with patch.object(public_http, "client", return_value=Client()), \
                patch.object(pv.time, "monotonic", side_effect=[0.0, pv.MAX_REQUEST_SECONDS + 1]):
            with self.assertRaises(pv.VerifyError) as caught:
                pv._fetch(URL)
        self.assertEqual(caught.exception.code, "response_timeout")

    def test_deep_json_after_dispatch_reaches_terminal_state(self):
        deep = ("[" * 1100 + "0" + "]" * 1100).encode()
        ep = FakeEndpoint([challenge()], paid=(200, {"content-type": "application/json"}, deep))
        _, res = self.run_flow(ep)
        self.assertEqual(res["status"], "succeeded")
        self.assertNotEqual(self.row(res["id"])["status"], "dispatching")

    def test_post_dispatch_parser_exception_becomes_indeterminate(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep), patch.object(
                pv, "score", side_effect=RecursionError("deep")):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            res = pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertEqual(res["status"], "indeterminate")
        self.assertEqual(res["failure_code"], "invalid_response")

    def test_delivery_failure_and_rejection_scores(self):
        _, res = self.run_flow(FakeEndpoint([challenge()], paid=(503, {}, b"down")))
        self.assertEqual(res["status"], "delivery_failed")
        self.assertLessEqual(res["score"], 30)
        _, res = self.run_flow(FakeEndpoint([challenge()], paid=(402, {}, b"")))
        self.assertEqual(res["status"], "payment_rejected")

    def test_runs_that_cannot_show_delivery_are_not_listed(self):
        # A bearer token of the seller's own (401, no receipt) or an asynchronous job (202).
        for paid, status in (((401, {}, b'{"error":"UNAUTHORIZED"}'), "credential_required"),
                             ((403, {}, b"no"), "credential_required"),
                             ((202, {"content-type": "application/json"}, b'{"state":"queued"}'), "accepted_pending")):
            with self.subTest(paid=paid[0]):
                _, res = self.run_flow(FakeEndpoint([challenge()], paid=paid))
                self.assertEqual((res["status"], res["score"]), (status, None))
                self.assertIn("not shown on the listing", res["note"])
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNone(pv.public_summary(conn, self.sid))
        # Money moved and then refused is a failed delivery, and counted.
        receipt = header({"success": True, "transaction": "0x" + "ab" * 32})
        _, res = self.run_flow(FakeEndpoint([challenge()], paid=(401, {"PAYMENT-RESPONSE": receipt}, b"")))
        self.assertEqual(res["status"], "delivery_failed")
        with closing(db.connect(read_only=True)) as conn:
            self.assertEqual(pv.public_summary(conn, self.sid)["runs"], 1)

    def test_malformed_settlement_receipt_does_not_score_as_settled(self):
        receipts = [
            {"success": "false", "transaction": "0x" + "ab" * 32},
            {"success": True, "transaction": "0x1"},
            {"success": True, "transaction": "0x" + "zz" * 32},
        ]
        for receipt in receipts:
            with self.subTest(receipt=receipt):
                ep = FakeEndpoint([challenge()], paid=(200, {
                    "content-type": "application/json", "PAYMENT-RESPONSE": header(receipt)}, b'{}'))
                _, res = self.run_flow(ep)
                self.assertFalse(res["settled"])
                self.assertFalse(res["checks"]["settled"])

    def test_unverified_onchain_receipt_does_not_score_as_settled(self):
        receipt = header({"success": True, "transaction": "0x" + "ab" * 32})
        ep = FakeEndpoint([challenge()], paid=(200, {
            "content-type": "application/json", "PAYMENT-RESPONSE": receipt}, b'{}'))
        _, res = self.run_flow(ep, settlement=(False, "transfer_event_mismatch"))
        self.assertFalse(res["settled"])
        self.assertFalse(res["checks"]["settled"])
        self.assertEqual(res["checks"]["settlement_check"], "transfer_event_mismatch")

    def test_onchain_verification_binds_payer_nonce_recipient_and_amount(self):
        req = challenge()["accepts"][0]
        payer = ACCOUNT.address.lower()
        nonce = "0x" + "cd" * 32
        tx_hash = "0x" + "ab" * 32
        payer_topic = "0x" + "0" * 24 + payer[2:]
        pay_to_topic = "0x" + "0" * 24 + PAY_TO[2:].lower()
        receipt = {
            "transactionHash": tx_hash,
            "status": "0x1",
            "blockNumber": "0x123",
            "logs": [
                {"address": pv.BASE_USDC, "topics": [pv.AUTHORIZATION_USED_TOPIC,
                 payer_topic, nonce], "data": "0x"},
                {"address": pv.BASE_USDC, "topics": [pv.TRANSFER_TOPIC,
                 payer_topic, pay_to_topic], "data": hex(10000)},
            ],
        }
        def rpc(method, params):
            return hex(pv.BASE_CHAIN_ID) if method == "eth_chainId" else receipt
        with patch.object(pv, "_rpc", side_effect=rpc):
            self.assertEqual(pv.verify_onchain_settlement(req, payer, nonce, tx_hash),
                             (True, "verified"))
            receipt["logs"][1]["data"] = hex(9999)
            self.assertEqual(pv.verify_onchain_settlement(req, payer, nonce, tx_hash),
                             (False, "transfer_event_mismatch"))

    def test_onchain_verification_rejects_wrong_chain(self):
        req = challenge()["accepts"][0]
        with patch.object(pv, "_rpc", return_value="0x1"):
            self.assertEqual(pv.verify_onchain_settlement(
                req, ACCOUNT.address, "0x" + "11" * 32, "0x" + "22" * 32),
                (False, "wrong_chain"))

    def test_pending_settlement_can_be_refreshed_without_replaying_payment(self):
        receipt = header({"success": True, "transaction": "0x" + "ab" * 32})
        ep = FakeEndpoint([challenge()], paid=(200, {
            "content-type": "application/json", "PAYMENT-RESPONSE": receipt}, b'{}'))
        with patch.object(pv, "_fetch", ep), patch.object(
                pv, "verify_onchain_settlement", return_value=(False, "receipt_pending")):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            res = pv.execute(quote["id"], self.uid, sign(quote["typed_data"]))
        self.assertFalse(res["settled"])
        checked_at = res["checks"]["settlement_checked_at"]
        with patch.object(pv, "verify_onchain_settlement", return_value=(True, "verified")), \
                patch.object(pv.time, "time", return_value=checked_at + pv.SETTLEMENT_RETRY_SECONDS + 1):
            refreshed = pv.result(quote["id"], self.uid)
        self.assertTrue(refreshed["settled"])
        self.assertEqual(refreshed["checks"]["settlement_check"], "verified")
        self.assertEqual(sum("PAYMENT-SIGNATURE" in h for _, h in ep.calls), 1)

    def test_expired_authorization_is_not_dispatched(self):
        ep = FakeEndpoint([challenge()])
        with patch.object(pv, "_fetch", ep):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            sig = sign(quote["typed_data"])
            with patch.object(pv.time, "time", return_value=time.time() + 3600):
                with self.assertRaises(pv.VerifyError) as caught:
                    pv.execute(quote["id"], self.uid, sig)
        self.assertEqual(caught.exception.code, "expired")
        self.assertFalse(any("PAYMENT-SIGNATURE" in h for _, h in ep.calls))

    def test_other_user_cannot_execute_or_read(self):
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            for fn in (lambda: pv.execute(quote["id"], self.other, sign(quote["typed_data"])),
                       lambda: pv.result(quote["id"], self.other)):
                with self.assertRaises(pv.VerifyError) as caught:
                    fn()
                self.assertEqual(caught.exception.code, "not_found")

    def test_open_verification_cap(self):
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            for _ in range(3):
                pv.prepare(self.uid, self.svc, ACCOUNT.address)
            with self.assertRaises(pv.VerifyError) as caught:
                pv.prepare(self.uid, self.svc, ACCOUNT.address)
        self.assertEqual(caught.exception.code, "too_many_open")

    def test_prepare_expires_stale_open_records(self):
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            quotes = [pv.prepare(self.uid, self.svc, ACCOUNT.address) for _ in range(3)]
            with db.writer() as conn:
                conn.execute("UPDATE paid_verifications SET valid_before=1 WHERE user_id=?",
                             (self.uid,))
            fresh = pv.prepare(self.uid, self.svc, ACCOUNT.address)
        self.assertNotIn(fresh["id"], {q["id"] for q in quotes})
        with closing(db.connect(read_only=True)) as conn:
            expired = conn.execute(
                "SELECT COUNT(*) FROM paid_verifications WHERE user_id=? AND status='expired'",
                (self.uid,)).fetchone()[0]
        self.assertEqual(expired, 3)

    def test_stuck_dispatch_becomes_indeterminate(self):
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
        with db.writer() as conn:
            conn.execute("UPDATE paid_verifications SET status='dispatching', dispatched_at=1 WHERE id=?",
                         (quote["id"],))
            pv.expire_stale(conn)
        self.assertEqual(self.row(quote["id"])["status"], "indeterminate")

    def test_terminal_records_are_pruned_after_retention_window(self):
        self.run_flow(FakeEndpoint([challenge()]))
        cutoff = int(time.time()) + (pv.RETENTION_DAYS + 1) * 86400
        with db.writer() as conn:
            pv.expire_stale(conn, cutoff)
        with closing(db.connect(read_only=True)) as conn:
            count = conn.execute("SELECT COUNT(*) FROM paid_verifications").fetchone()[0]
        self.assertEqual(count, 0)

    def test_late_finish_cannot_overwrite_indeterminate(self):
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
        with db.writer() as conn:
            conn.execute("UPDATE paid_verifications SET status='dispatching', dispatched_at=1 WHERE id=?",
                         (quote["id"],))
            pv.expire_stale(conn)
        pv._finish(quote["id"], status="succeeded", http_status=200)
        row = self.row(quote["id"])
        self.assertEqual(row["status"], "indeterminate")
        self.assertIsNone(row["http_status"])

    def test_public_summary_counts_failures(self):
        self.run_flow(FakeEndpoint([challenge()]))
        self.run_flow(FakeEndpoint([challenge()], paid=(500, {}, b"x")))
        with closing(db.connect(read_only=True)) as conn:
            summary = pv.public_summary(conn, self.sid)
        self.assertEqual((summary["runs"], summary["succeeded"]), (2, 1))

    def test_public_summary_is_bound_to_current_listing_version(self):
        self.run_flow(FakeEndpoint([challenge()]))
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNotNone(pv.public_summary(conn, self.sid))
        with db.writer() as conn:
            conn.execute("UPDATE services SET url=? WHERE id=?",
                         ("https://new.vendor.example/data", self.sid))
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNone(pv.public_summary(conn, self.sid))

    def test_public_summary_is_bound_to_complete_payment_terms(self):
        self.run_flow(FakeEndpoint([challenge()]))
        changed = challenge()["accepts"][0]
        changed["scheme"] = "upto"
        with db.writer() as conn:
            conn.execute("UPDATE services SET payment=? WHERE id=?",
                         (json.dumps({"accepts": [changed]}), self.sid))
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNone(pv.public_summary(conn, self.sid))

    def test_legacy_self_reported_settlement_is_not_public(self):
        quote, _ = self.run_flow(FakeEndpoint([challenge()]))
        row = self.row(quote["id"])
        checks = json.loads(row["checks"])
        checks.pop("settlement_check", None)
        with db.writer() as conn:
            conn.execute("UPDATE paid_verifications SET settled=1,checks=? WHERE id=?",
                         (json.dumps(checks), quote["id"]))
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNone(pv.public_summary(conn, self.sid))

    def test_real_fetch_refuses_private_targets(self):
        with self.assertRaises(public_http.UnsafeURL):
            public_http._parse_url("https://127.0.0.1/x")
        with self.assertRaises(pv.VerifyError) as caught:
            with patch.object(public_http, "validate_url", side_effect=public_http.UnsafeURL("private")):
                pv.fetch_challenge("https://internal.example/x")
        self.assertEqual(caught.exception.code, "unsafe_url")



class PaidVerifyUptoTests(TemporaryDatabaseTestCase):
    """Metered prices: signed through Permit2 as a maximum, the charge read from the chain."""

    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(public_http, "validate_url", return_value=None))
        with db.writer() as conn:
            self.uid = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','pv','pv','active',1)").lastrowid
            sid = conn.execute(
                "INSERT INTO services(slug,name,url,payment,source,source_id,created_at,updated_at) "
                "VALUES('vendor','Vendor',?,?,'manual','vendor',1,1)",
                (URL, json.dumps({"accepts": upto_challenge()["accepts"]}))).lastrowid
        self.svc = {"id": sid, "url": URL, "payment": {"accepts": upto_challenge()["accepts"]}}

    def rows(self):
        with closing(db.connect(read_only=True)) as conn:
            return conn.execute("SELECT count(*) FROM paid_verifications").fetchone()[0]

    def pay(self, chain, settlement, quotes=None):
        """Quote, sign and execute with the chain answering `chain(nonce_word)`."""
        paid = (200, {"content-type": "application/json", "PAYMENT-RESPONSE": header(settlement)}, b'{"ok":true}')
        ep = FakeEndpoint(quotes or [upto_challenge()], paid=paid)
        with patch.object(pv, "_fetch", ep), patch.object(pv, "_allowance", return_value=2500):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
            nonce_word = format(int(quote["typed_data"]["message"]["nonce"]), "064x")
            with patch.object(pv, "_rpc", side_effect=chain(nonce_word)):
                return ep, quote, pv.execute(quote["id"], self.uid, sign_permit2(quote["typed_data"]))

    def test_typed_data_hashes_as_permit2_and_the_proxy_hash_it(self):
        from eth_abi import encode
        from eth_utils import keccak
        typed = pv.typed_data(upto_challenge()["accepts"][0], ACCOUNT.address, "0x" + "ab" * 32, 1000, 1300)
        name = lambda text: keccak(text=text)
        permitted = keccak(encode(["bytes32", "address", "uint256"],
                                  [name("TokenPermissions(address token,uint256 amount)"), pv.BASE_USDC, 2500]))
        witness = keccak(encode(["bytes32", "address", "address", "uint256"],
                                [name("Witness(address to,address facilitator,uint256 validAfter)"),
                                 PAY_TO, FACILITATOR, 1000]))
        struct = keccak(encode(
            ["bytes32", "bytes32", "address", "uint256", "uint256", "bytes32"],
            [name("PermitWitnessTransferFrom(TokenPermissions permitted,address spender,uint256 nonce,"
                  "uint256 deadline,Witness witness)TokenPermissions(address token,uint256 amount)"
                  "Witness(address to,address facilitator,uint256 validAfter)"),
             permitted, "0x4020A4f3b7b90ccA423B9fabCc0CE57C6C240002", int("ab" * 32, 16), 1300, witness]))
        domain = keccak(encode(["bytes32", "bytes32", "uint256", "address"],
                               [name("EIP712Domain(string name,uint256 chainId,address verifyingContract)"),
                                name("Permit2"), 8453, "0x000000000022D473030F116dDEE9F6B43aC78BA3"]))
        signable = encode_typed_data(full_message={
            **typed, "message": pv._to_ints(typed["types"], typed["primaryType"], typed["message"])})
        self.assertEqual(keccak(b"\x19" + signable.version + signable.header + signable.body),
                         keccak(b"\x19\x01" + domain + struct))

    def test_a_missing_permit2_approval_is_asked_for_before_anything_is_signed(self):
        with patch.object(pv, "_fetch", FakeEndpoint([upto_challenge()])), \
                patch.object(pv, "_allowance", return_value=2499):
            out = pv.prepare(self.uid, self.svc, ACCOUNT.address)
        self.assertTrue(out["approval_required"])
        self.assertNotIn("typed_data", out)
        self.assertEqual(out["approval"]["to"], pv.BASE_USDC)
        self.assertEqual(out["approval"]["data"],   # approve(Permit2, 2500)
                         "0x095ea7b3" + "0" * 24 + "000000000022d473030f116ddee9f6b43ac78ba3" + format(2500, "064x"))
        self.assertEqual(self.rows(), 0)

    def test_a_metered_call_is_paid_through_permit2_and_the_charge_read_from_the_chain(self):
        tx = "0x" + "ab" * 32
        ep, quote, res = self.pay(upto_chain(1100), {"success": True, "transaction": tx, "amount": "1100"})
        self.assertEqual((quote["scheme"], quote["typed_data"]["primaryType"]), ("upto", "PermitWitnessTransferFrom"))
        self.assertEqual((res["status"], res["settled"], res["amount_usd"], res["charged_usd"]),
                         ("succeeded", True, 0.0025, 0.0011))
        sent = json.loads(base64.b64decode(ep.calls[-1][1]["PAYMENT-SIGNATURE"]))
        authorization = sent["payload"]["permit2Authorization"]
        self.assertEqual(sent["accepted"]["scheme"], "upto")
        self.assertEqual(authorization["from"], ACCOUNT.address.lower())
        self.assertEqual(authorization["spender"], pv.UPTO_PROXY)
        self.assertEqual(authorization["permitted"]["amount"], "2500")
        self.assertEqual(authorization["witness"], {**authorization["witness"], "to": PAY_TO, "facilitator": FACILITATOR})

    def test_only_this_authorization_settling_within_the_maximum_counts(self):
        tx = "0x" + "ab" * 32
        for chain, reason in ((upto_chain(2501), "transfer_event_mismatch"),
                              (upto_chain(1100, nonce_word="f" * 64), "authorization_not_in_transaction"),
                              (upto_chain(1100, event=False), "settlement_event_missing")):
            with self.subTest(reason=reason):
                _ep, _quote, res = self.pay(chain, {"success": True, "transaction": tx, "amount": "1100"})
                self.assertEqual((res["settled"], res["checks"]["settlement_check"], res["charged_usd"]),
                                 (False, reason, None))

    def test_a_call_that_charged_nothing_has_no_transaction_to_check(self):
        _ep, _quote, res = self.pay(upto_chain(0), {"success": True, "transaction": "", "amount": "0"})
        self.assertEqual((res["status"], res["settled"], res["checks"]["settlement_check"], res["charged_usd"]),
                         ("succeeded", False, "zero_charge", 0.0))

    def test_a_new_facilitator_is_a_changed_quote(self):
        other = upto_challenge(extra={**upto_challenge()["accepts"][0]["extra"],
                                      "facilitatorAddress": "0x" + "44" * 20})
        with self.assertRaises(pv.VerifyError) as caught:
            self.pay(upto_chain(1100), {"success": True}, quotes=[upto_challenge(), other])
        self.assertEqual(caught.exception.code, "quote_changed")

    def test_upto_signs_as_the_reference_client_does(self):
        ep, quote, _res = self.pay(upto_chain(1100), {"success": True, "transaction": "0x" + "ab" * 32},
                                   quotes=[upto_challenge(), upto_challenge()])
        message = quote["typed_data"]["message"]
        self.assertEqual(message["witness"]["validAfter"], "0")
        self.assertAlmostEqual(int(message["deadline"]), time.time() + 3600, delta=30)
        # The quote itself is still only good for five minutes.
        self.assertLessEqual(quote["valid_before"], time.time() + pv.VALID_SECONDS + 1)
        sent = json.loads(base64.b64decode(ep.calls[-1][1]["PAYMENT-SIGNATURE"]))
        self.assertEqual(sent["resource"], upto_challenge()["resource"])
        self.assertEqual(sent["payload"]["permit2Authorization"]["deadline"], message["deadline"])

    def test_an_unsent_upto_quote_expires_after_five_minutes(self):
        with patch.object(pv, "_fetch", FakeEndpoint([upto_challenge()])), \
                patch.object(pv, "_allowance", return_value=2500):
            quote = pv.prepare(self.uid, self.svc, ACCOUNT.address)
        with db.writer() as conn:
            conn.execute("UPDATE paid_verifications SET created_at=created_at-? WHERE id=?",
                         (pv.VALID_SECONDS, quote["id"]))
        with self.assertRaises(pv.VerifyError) as caught:
            pv.execute(quote["id"], self.uid, sign_permit2(quote["typed_data"]))
        self.assertEqual(caught.exception.code, "expired")

    def test_exact_is_still_preferred_and_a_refusing_node_is_backed_up(self):
        both = challenge(accepts=upto_challenge()["accepts"] + challenge()["accepts"])
        self.assertEqual(pv.select_requirement(both, URL)["scheme"], "exact")
        asked = []

        def node(url, method, params):
            asked.append(url)
            if len(asked) == 1:
                raise ValueError("throttled")
            return "0x2105"
        with patch.object(pv, "_rpc_at", side_effect=node):
            self.assertEqual(pv._rpc("eth_chainId", []), "0x2105")
        self.assertEqual(asked, list(pv.BASE_RPC_URLS))


class PaidVerifyRouteTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from directory import auth, paid_verify_routes
        app = FastAPI()
        app.include_router(paid_verify_routes.router)
        self.client = TestClient(app, base_url="https://agent-tools.cloud")
        self.auth = auth
        import os
        self.enterContext(patch.dict(os.environ, {"SESSION_SECRET": "offline-test-session-secret",
                                                  "PUBLIC_BASE_URL": "https://agent-tools.cloud"}))
        with db.writer() as conn:
            self.uid = conn.execute(
                "INSERT INTO users(provider,provider_uid,login,status,created_at) "
                "VALUES('github','pvr','pvr','active',1)").lastrowid
            conn.execute("INSERT INTO services(slug,name,url,source,source_id,created_at,updated_at) "
                         "VALUES('vendor','Vendor',?,'manual','vendor',1,1)", (URL,))
        self.enterContext(patch.object(public_http, "validate_url", return_value=None))

    def cookie(self):
        return {self.auth.SESSION_COOKIE: self.auth.sign({"uid": self.uid}, 600)}

    def test_requires_sign_in(self):
        r = self.client.post("/api/v1/services/vendor/paid-verifications", json={"payer": ACCOUNT.address})
        self.assertEqual(r.status_code, 401)

    def test_cookie_write_requires_same_origin(self):
        r = self.client.post("/api/v1/services/vendor/paid-verifications", json={"payer": ACCOUNT.address},
                             cookies=self.cookie(), headers={"Origin": "https://evil.example"})
        self.assertEqual(r.status_code, 403)

    def test_full_flow_over_http(self):
        hdr = {"Origin": "https://agent-tools.cloud"}
        with patch.object(pv, "_fetch", FakeEndpoint([challenge()])):
            r = self.client.post("/api/v1/services/vendor/paid-verifications",
                                 json={"payer": ACCOUNT.address}, cookies=self.cookie(), headers=hdr)
            self.assertEqual(r.status_code, 201, r.text)
            self.assertEqual(r.headers["cache-control"], "private, no-store")
            q = r.json()
            r = self.client.post(f"/api/v1/paid-verifications/{q['id']}/execute",
                                 json={"signature": sign(q["typed_data"])}, cookies=self.cookie(), headers=hdr)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["status"], "succeeded")
        r = self.client.get(f"/api/v1/paid-verifications/{q['id']}", cookies=self.cookie())
        self.assertEqual(r.json()["status"], "succeeded")

    def test_unknown_service_404(self):
        r = self.client.post("/api/v1/services/nope/paid-verifications", json={"payer": ACCOUNT.address},
                             cookies=self.cookie(), headers={"Origin": "https://agent-tools.cloud"})
        self.assertEqual(r.status_code, 404)

    def test_prepare_rate_limited(self):
        hdr = {"Origin": "https://agent-tools.cloud"}
        codes = []
        with patch.object(pv, "_fetch", FakeEndpoint([challenge(req={"network": "eip155:1"})])):
            for _ in range(8):
                codes.append(self.client.post("/api/v1/services/vendor/paid-verifications",
                                              json={"payer": ACCOUNT.address}, cookies=self.cookie(),
                                              headers=hdr).status_code)
        self.assertIn(429, codes)



class PaidVerifyDocsTests(TemporaryDatabaseTestCase):
    def test_public_docs_describe_the_flow(self):
        import os
        import importlib.util
        from pathlib import Path
        # Load this checkout's server.py; other tests put /opt/mcpserver on sys.path.
        root = Path(__file__).resolve().parent.parent
        spec = importlib.util.spec_from_file_location("server_under_test", root / "server.py")
        server = importlib.util.module_from_spec(spec)
        with patch.dict(os.environ, {"SESSION_SECRET": "offline-test-session-secret"}):
            spec.loader.exec_module(server)
        from fastapi.testclient import TestClient
        client = TestClient(server.app, base_url="https://agent-tools.cloud")
        llms = client.get("/llms.txt").text
        for needle in ("/api/v1/services/{slug}/paid-verifications",
                       "/api/v1/paid-verifications/{id}/execute", "POST /api/v1/keys",
                       "public JSON probe_body", "AuthorizationUsed", "Evidence is hidden"):
            self.assertIn(needle, llms)
        manifest = client.get("/.well-known/agent-tools.json").json()
        self.assertIn("sponsored_paid_verification", manifest["capabilities"])
        self.assertEqual(manifest["endpoints"]["paid_verification"]["limits"]["network"], pv.BASE_NETWORK)
        self.assertEqual(manifest["endpoints"]["paid_verification"]["limits"]["methods"],
                         ["GET", "POST"])
        self.assertIn("AuthorizationUsed",
                  manifest["endpoints"]["paid_verification"]["notes"])
        spec = client.get("/openapi.json").json()
        self.assertIn("/api/v1/services/{slug}/paid-verifications", spec["paths"])
        self.assertIn("/api/v1/paid-verifications/{vid}/execute", spec["paths"])
        self.assertIn("paid-verifications", spec["info"]["x-guidance"])
        key_docs = spec["paths"]["/api/v1/keys"]["post"]["description"]
        normalized_key_docs = " ".join(key_docs.split())
        self.assertIn("sponsored paid verification", normalized_key_docs)
        self.assertIn("verified claim", normalized_key_docs)
        self.assertIn("account-scoped actions", client.get("/privacy").text)
        self.assertIn("no listing edit rights", client.get("/docs/claim").text)
        self.assertIn("retained for at most 90 days", client.get("/privacy").text)
        self.assertIn("not independently verified",
                  (root / "directory/templates/service.html").read_text())

    def test_service_card_carries_public_summary(self):
        from fastapi.testclient import TestClient
        from fastapi import FastAPI
        from directory import routes
        with db.writer() as conn:
            sid = conn.execute(
                "INSERT INTO services(slug,name,url,source,source_id,created_at,updated_at) "
                "VALUES('card','Card',?,'manual','card',1,1)", (URL,)).lastrowid
        app = FastAPI(); app.include_router(routes.router)
        card = TestClient(app).get("/api/v1/services/card").json()
        self.assertIn("paid_verification", card)
        self.assertIsNone(card["paid_verification"])


if __name__ == "__main__":
    import unittest
    unittest.main()
