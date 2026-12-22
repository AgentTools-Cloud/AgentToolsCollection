"""Nine-criterion A2A readiness score."""
import base64
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from directory import a2a, a2a_readiness as R  # noqa: E402

NOW = 1_800_000_000


def v1_card(**extra):
    card = {
        "name": "Demo", "description": "Demo agent", "version": "1.2.0",
        "supportedInterfaces": [{"url": "https://demo.example/a2a", "protocolBinding": "JSONRPC",
                                 "protocolVersion": "1.0"}],
        "provider": {"organization": "Demo Ltd", "url": "https://demo.example"},
        "capabilities": {"streaming": False},
        "defaultInputModes": ["text/plain"], "defaultOutputModes": ["text/plain"],
        "skills": [{"id": f"s{i}", "name": f"S{i}", "description": "d", "tags": ["t"]} for i in range(3)],
    }
    card.update(extra)
    return card


class FakeResp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeClient:
    def __init__(self, resp):
        self.resp, self.calls = resp, []

    def post(self, url, json=None, headers=None, timeout=None):
        self.calls.append((url, json, headers))
        if isinstance(self.resp, Exception):
            raise self.resp
        return self.resp


class CardCriteria(unittest.TestCase):
    def test_valid_card(self):
        self.assertEqual(R.score_valid_card(v1_card())["points"], 10)
        partial = R.score_valid_card({"name": "x", "skills": [{"id": "a"}]})
        self.assertEqual(partial["points"], 7)
        self.assertEqual(R.score_valid_card(None)["points"], 0)

    def test_protocol_version(self):
        self.assertEqual(R.score_protocol_version(v1_card())["points"], 10)
        patch = v1_card(supportedInterfaces=[{"url": "u", "protocolVersion": "1.0.0"}])
        self.assertEqual(R.score_protocol_version(patch)["points"], 9)
        self.assertEqual(R.score_protocol_version({"protocolVersion": "1.0"})["points"], 7)
        self.assertEqual(R.score_protocol_version({"protocolVersion": "0.3.0"})["points"], 5)
        self.assertEqual(R.score_protocol_version({"version": "2.0"})["points"], 0)
        dual = v1_card(protocolVersion="0.3.0", supportedInterfaces=[
            {"url": "u", "protocolVersion": "1.0"}, {"url": "u", "protocolVersion": "0.3"}])
        self.assertEqual(R.score_protocol_version(dual)["points"], 10)

    def test_skills(self):
        self.assertEqual(R.score_skills(v1_card())["points"], 10)
        two = v1_card(skills=[{"id": "a", "name": "A", "description": "d", "tags": ["x"]}] * 2)
        self.assertEqual(R.score_skills(two)["points"], 5)
        untagged = v1_card(skills=[{"id": f"s{i}", "name": "S"} for i in range(4)])
        self.assertEqual(R.score_skills(untagged)["points"], 8)
        self.assertEqual(R.score_skills({"skills": []})["points"], 0)

    def test_security(self):
        self.assertEqual(R.score_security(v1_card())["points"], 0)
        self.assertEqual(R.score_security(v1_card(securityRequirements=[]))["points"], 2)
        self.assertEqual(R.score_security(v1_card(securitySchemes={"k": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}}))["points"], 2)
        oauth = {"o": {"oauth2SecurityScheme": {"flows": {"authorizationCode": {"pkceRequired": True}}}}}
        self.assertEqual(R.score_security(v1_card(securitySchemes=oauth))["points"], 4)
        self.assertEqual(R.score_security(v1_card(securitySchemes={"m": {"mtlsSecurityScheme": {}}}))["points"], 5)

    def test_identity(self):
        self.assertEqual(R.score_identity(v1_card(), False)["points"], 5)
        self.assertEqual(R.score_identity(v1_card(), True)["points"], 8)
        self.assertEqual(R.score_identity({}, True)["points"], 3)

    def test_identity_advice_follows_what_the_listing_already_has(self):
        # One line used to serve every state, so 977 claimed listings were told to claim (2026-12-21).
        claim = "Claim the listing and prove control of its domain."
        self.assertEqual(R.score_identity(v1_card(), False)["fix"], claim)
        self.assertIn("Nothing to do", R.score_identity(v1_card(), True)["fix"])
        self.assertEqual(R.score_identity({}, True)["fix"],
                         "Declare provider.organization and provider.url in the Agent Card.")
        self.assertEqual(R.score_identity({}, False)["fix"],
                         "Declare provider.organization and provider.url in the Agent Card, and claim the listing.")
        for kind in ("a2a", "mcp", "x402"):
            for declared in (True, False):
                self.assertNotIn("laim", R.identity_fix(kind, declared, True), (kind, declared))


class SignatureTests(unittest.TestCase):
    def test_unsigned_and_unverified(self):
        self.assertEqual(R.score_signature(v1_card(), "https://demo.example/.well-known/agent-card.json", None)["points"], 0)
        signed = v1_card(signatures=[{"protected": "e30", "signature": "AA"}])
        self.assertEqual(R.score_signature(signed, "https://demo.example/c", None)["points"], 3)

    def _round_trip(self, unencoded: bool):
        import jwt
        from cryptography.hazmat.primitives.asymmetric import ec
        key = ec.generate_private_key(ec.SECP256R1())
        jwk = json.loads(jwt.algorithms.ECAlgorithm.to_jwk(key.public_key()))
        jwk["kid"] = "k1"
        card = v1_card()
        header = {"alg": "ES256", "typ": "JOSE", "kid": "k1",
                  "jku": "https://demo.example/.well-known/jwks.json"}
        # unencoded: RFC 7797 b64=false; otherwise a standard JWS with the
        # payload section dropped (what the a2a-sdk signer publishes).
        token = jwt.PyJWS().encode(R.canonical_card(card), key, algorithm="ES256",
                                   headers=header, is_payload_detached=unencoded)
        protected, _, signature = token.split(".")
        card["signatures"] = [{"protected": protected, "signature": signature}]
        fetch = lambda url: {"keys": [jwk]} if url.endswith("/.well-known/jwks.json") else None  # noqa: E731
        ok = R.score_signature(card, "https://demo.example/.well-known/agent-card.json", fetch)
        self.assertEqual(ok["points"], 10, ok["detail"])
        card["name"] = "Tampered"
        bad = R.score_signature(card, "https://demo.example/.well-known/agent-card.json", fetch)
        self.assertEqual(bad["points"], 3)

    def test_es256_round_trip_detached(self):
        self._round_trip(unencoded=False)

    URL = "https://demo.example/.well-known/agent-card.json"

    def _sign(self, card, payload, alg="ES256"):
        """`card` with one JWS over `payload`, and a fetch that serves the signer's JWKS."""
        import jwt
        from cryptography.hazmat.primitives.asymmetric import ec, ed25519
        if alg == "EdDSA":
            key = ed25519.Ed25519PrivateKey.generate()
            jwk = json.loads(jwt.algorithms.OKPAlgorithm.to_jwk(key.public_key()))
        else:
            key = ec.generate_private_key(ec.SECP256K1() if alg == "ES256K" else ec.SECP256R1())
            jwk = json.loads(jwt.algorithms.ECAlgorithm.to_jwk(key.public_key()))
        jwk["kid"] = "k1"
        token = jwt.PyJWS().encode(payload, key, algorithm=alg, headers={"typ": "JOSE", "kid": "k1"})
        protected, _, signature = token.split(".")
        signed = dict(card, signatures=[{"protected": protected, "signature": signature}])
        return signed, lambda url: {"keys": [jwk]} if url == "https://demo.example/.well-known/jwks.json" else None

    def test_card_signed_as_served_verifies(self):
        # GraphSheets, 2026-12-22: its card publishes a required member empty ("capabilities": {}) and is
        # signed over RFC 8785 of the card as served, which is what A2A 1.0 section 8.4 says. Only the two
        # forms that drop empty values were tried: "did not verify: InvalidSignatureError", for it and 131 more.
        card = v1_card(capabilities={}, description="Größe — naïve")
        served = json.dumps(card, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        self.assertNotEqual(served, R.canonical_card(card))
        signed, fetch = self._sign(card, served)
        ok = R.score_signature(signed, self.URL, fetch)
        self.assertEqual((ok["points"], ok["status"]), (10, "pass"), ok["detail"])
        self.assertNotIn("fix", ok)
        signed["name"] = "Tampered"
        bad = R.score_signature(signed, self.URL, fetch)
        self.assertEqual(bad["detail"],
                         "Signature present but did not verify: signature does not match the card as served.")
        self.assertIn("RFC 8785", bad["fix"])
        signed["signatures"] = signed["signatures"] * 2          # two that fail alike: one reason, said once
        self.assertEqual(R.score_signature(signed, self.URL, fetch)["detail"], bad["detail"])

    def test_rfc8785_serializer(self):
        for value, text in ((1.0, "1"), (-0.0, "0"), (1e21, "1e+21"), (1e20, "100000000000000000000"),
                            (1e-7, "1e-7"), (0.000001, "0.000001"), (1.5e-9, "1.5e-9"), (0.05, "0.05"),
                            (123.456, "123.456"), (-4.5, "-4.5"), (5e-324, "5e-324"), (2 ** 53 - 1, "9007199254740991")):
            self.assertEqual(R._jcs(value), text, value)
        # Keys in UTF-16 code unit order: U+1F600 is the surrogates D83D DE00 and sorts before U+E000.
        tricky = {"\ue000": 1, "\U0001f600": 2, "a": [None, True, False, "é\n\x01\"\\"], "b": {}}
        self.assertEqual(R._jcs(tricky), '{"a":[null,true,false,"é\\n\\u0001\\"\\\\"],"b":{},"\U0001f600":2,"\ue000":1}')
        deep = inner = {}
        for _ in range(200):
            inner["a"] = {}
            inner = inner["a"]
        for no_canonical_form in ({"a": float("nan")}, {"a": 2 ** 53}, {"a": "\ud800"}, {1: "x"}, deep):
            self.assertIsNone(R.served_card(no_canonical_form))
        try:
            from a2a.utils._jcs import canonicalize
        except ImportError:
            return
        for value in (tricky, v1_card(capabilities={}), [0.1, 1e16, 333333333.3333333, 1e-6, 2.5e-5, 1.7976931348623157e308]):
            self.assertEqual(R._jcs(value), canonicalize(value))

    def test_other_asymmetric_algorithms_verify(self):
        card = v1_card()
        for alg in ("ES256K", "EdDSA"):      # ES256K was "unsupported alg" until 2026-12-22
            signed, fetch = self._sign(card, R.canonical_card(card), alg=alg)
            res = R.score_signature(signed, self.URL, fetch)
            self.assertEqual(res["points"], 10, (alg, res["detail"]))

    def test_card_signed_by_an_older_sdk_verifies(self):
        card = v1_card(description="Größe — naïve")
        legacy = R._legacy_sdk_canonical(card)
        if legacy is None:
            self.skipTest("a2a-sdk not installed")
        self.assertIn(b"\\u2014", legacy)                       # json.dumps escapes; RFC 8785 does not
        self.assertNotIn(legacy, R.canonical_variants(card))    # our own card is not signed over it
        signed, fetch = self._sign(card, legacy)
        res = R.score_signature(signed, self.URL, fetch)
        self.assertEqual(res["points"], 10, res["detail"])

    def test_why_a_signature_did_not_count_and_what_to_do(self):
        card = v1_card()
        signed, fetch = self._sign(card, R.canonical_card(card))
        entry = signed["signatures"][0]
        b64 = lambda obj: base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")  # noqa: E731
        elsewhere = {"alg": "ES256", "kid": "k1", "jku": "https://evil.example/jwks.json"}
        for sig, jwks, reason, advice in (
                ({"signature": "AA"}, fetch, "malformed signature entry", "as a JWS"),
                # A header that is JSON but not an object used to raise AttributeError out of the check.
                ({"protected": b64([1]), "signature": "AA"}, fetch, "unreadable protected header", "as a JWS"),
                ({"protected": b64(elsewhere), "signature": "AA"}, fetch, "jku is not on the provider's site", "own site"),
                ({"protected": b64({"alg": "HS256", "kid": "k1"}), "signature": "AA"}, fetch,
                 "unsupported alg HS256", "asymmetric"),
                (entry, lambda url: {"keys": []}, "signing key not found in JWKS", "Publish the signing key"),
                (entry, lambda url: {"keys": [{"kid": "k1", "kty": "EC"}]},
                 "signing key in the JWKS is not usable", "Publish the signing key")):
            res = R.score_signature(dict(card, signatures=[sig]), self.URL, jwks)
            self.assertEqual((res["points"], res["detail"]),
                             (3, "Signature present but did not verify: %s." % reason))
            self.assertIn(advice, res["fix"], reason)

    def test_a_card_or_header_out_of_shape_is_a_reason_not_an_exception(self):
        # Each of these raised out of the check until 2026-12-22. A probe that raises stores nothing for
        # its listing that day (jobs.cmd_health_a2a logs it and moves on).
        card = v1_card()
        signed, fetch = self._sign(card, R.canonical_card(card))
        b64 = lambda obj: base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")  # noqa: E731
        for jku in (123, ["https://demo.example/jwks.json"], "https://[::1"):
            sig = {"protected": b64({"alg": "ES256", "kid": "k1", "jku": jku}), "signature": "AA"}
            res = R.score_signature(dict(card, signatures=[sig]), self.URL, fetch)
            self.assertEqual(res["detail"],
                             "Signature present but did not verify: jku is not on the provider's site.", jku)
        nan = dict(json.loads('{"name": "x", "extra": NaN}'), signatures=signed["signatures"])
        self.assertEqual(R.score_signature(nan, self.URL, fetch)["points"], 3)
        lone = dict(json.loads('{"name": "\\ud800"}'), signatures=signed["signatures"])
        res = R.score_signature(lone, self.URL, fetch)
        self.assertEqual((res["points"], res["detail"]),
                         (3, "Signature present but did not verify: the card has no canonical JSON form."))
        self.assertIn("RFC 8785", res["fix"])

    def test_es256_round_trip_unencoded_payload(self):
        self._round_trip(unencoded=True)

    def test_same_site_uses_registrable_domain(self):
        self.assertTrue(R._same_site("https://a2a.octagonai.co/jwks.json",
                                     "https://www.octagonai.co/card"))
        self.assertFalse(R._same_site("https://tripdedee.com/jwks.json",
                                      "https://sarupdee.com/card"))
        self.assertFalse(R._same_site("https://a.onrender.com/jwks.json",
                                      "https://b.onrender.com/card"))

    def test_foreign_jku_rejected(self):
        header = base64.urlsafe_b64encode(json.dumps(
            {"alg": "ES256", "kid": "k", "jku": "https://evil.example/jwks.json"}).encode()).decode().rstrip("=")
        card = v1_card(signatures=[{"protected": header, "signature": "AA"}])
        res = R.score_signature(card, "https://demo.example/c", lambda u: {"keys": []})
        self.assertEqual(res["points"], 3)
        self.assertIn("provider", res["detail"])


class RpcProbeTests(unittest.TestCase):
    def test_v1_probe_is_read_only_get_task(self):
        client = FakeClient(FakeResp(200, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32001, "message": "nf"}}))
        res = R.probe_jsonrpc(client, "https://demo.example/a2a", "v1")
        self.assertEqual(res["state"], "live")
        url, body, headers = client.calls[0]
        self.assertEqual(body["method"], "GetTask")
        self.assertEqual(headers["A2A-Version"], "1.0")

    def test_v03_probe_and_states(self):
        client = FakeClient(FakeResp(200, {"jsonrpc": "2.0", "id": 1, "result": {}}))
        self.assertEqual(R.probe_jsonrpc(client, "https://x/a2a", "v03")["state"], "live")
        self.assertEqual(client.calls[0][1]["method"], "tasks/get")
        self.assertEqual(R.probe_jsonrpc(FakeClient(FakeResp(401, None)), "https://x", "v1")["state"], "auth_gated")
        self.assertEqual(R.probe_jsonrpc(FakeClient(FakeResp(402, None)), "https://x", "v1")["state"], "auth_gated")
        self.assertEqual(R.probe_jsonrpc(FakeClient(FakeResp(200, ValueError())), "https://x", "v1")["state"], "wrong_shape")
        self.assertEqual(R.probe_jsonrpc(FakeClient(FakeResp(503, None)), "https://x", "v1")["state"], "unreachable")
        self.assertEqual(R.probe_jsonrpc(FakeClient(OSError()), "https://x", "v1")["state"], "unreachable")
        self.assertEqual(R.probe_jsonrpc(FakeClient(None), None, "v1")["state"], "unreachable")

    def test_no_answer_is_told_from_an_address_that_answered(self):
        def probe(resp):
            return R.probe_jsonrpc(FakeClient(resp), "https://x/a2a", "v03")

        for status in (410, 502, 503, 504):
            res = probe(FakeResp(status, {"error": "retired"}))
            self.assertEqual((res["state"], res.get("no_answer")), ("unreachable", True), status)
        self.assertTrue(probe(OSError()).get("no_answer"))
        # An HTTP+JSON base address answers 404 to JSON-RPC; a 500 can be the agent's own error.
        for status in (404, 500, 405, 429):
            self.assertFalse(probe(FakeResp(status, None)).get("no_answer"), status)
        # A JSON-RPC envelope is an answer whatever the HTTP status.
        enveloped = FakeResp(503, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "busy"}})
        self.assertEqual(probe(enveloped)["state"], "live")
        nothing = R.probe_jsonrpc(FakeClient(None), None, "v03")
        self.assertTrue(nothing.get("not_probed"))
        self.assertFalse(nothing.get("no_answer"))
        self.assertIn("nothing was asked", R.score_live_jsonrpc(nothing)["detail"])
        self.assertIn("did not answer", R.score_live_jsonrpc(probe(OSError()))["detail"])

    def test_live_points_and_latency(self):
        self.assertEqual(R.score_live_jsonrpc({"state": "live", "latency_ms": 300})["points"], 25)
        self.assertEqual(R.score_live_jsonrpc({"state": "live", "latency_ms": 6000})["points"], 23)
        self.assertEqual(R.score_live_jsonrpc({"state": "auth_gated", "latency_ms": 100})["points"], 15)
        self.assertEqual(R.score_live_jsonrpc(None)["points"], 0)

    def test_preferred_rpc(self):
        self.assertEqual(R.preferred_rpc(v1_card()), ("https://demo.example/a2a", "v1"))
        self.assertEqual(R.preferred_rpc({"url": "https://o/a2a", "protocolVersion": "0.3.0"}), ("https://o/a2a", "v03"))
        self.assertEqual(R.preferred_rpc({"url": "/a2a"}, "https://h/.well-known/agent-card.json"), ("https://h/a2a", "v03"))


class AssembleTests(unittest.TestCase):
    def test_uptime(self):
        self.assertEqual(R.score_uptime(0, 0)["points"], 0)
        prov = R.score_uptime(2, 2)
        self.assertEqual((prov["points"], prov["status"]), (15, "provisional"))
        self.assertEqual(R.score_uptime(9, 10)["points"], 13.5)

    def test_full_assessment_and_grade(self):
        rep = R.assess(v1_card(securityRequirements=[]), "https://demo.example/.well-known/agent-card.json",
                       rpc={"state": "live", "latency_ms": 200}, uptime_ok=10, uptime_total=10,
                       owner_verified=True, x402_supported=False, now=NOW)
        # 10 + 25 + 10 + 0 + 15 + 10 + 8 + 2 = 80 of 95
        self.assertEqual(rep["score"], round(80 * 100 / 95, 1))
        self.assertEqual(rep["applicable_max"], 95)
        self.assertEqual(rep["grade"], "B")
        self.assertEqual([c["key"] for c in rep["criteria"]], list(R.WEIGHTS))
        self.assertEqual(sum(R.WEIGHTS.values()), 95)
        self.assertEqual([R.grade(s) for s in (95, 80, 61, 45, 10)], ["A", "B", "C", "D", "F"])

    def test_stored_report_follows_the_claim_flag(self):
        def stored(card, claimed):
            return json.loads(json.dumps(R.assess(
                card, "https://demo.example/.well-known/agent-card.json", rpc={"state": "live", "latency_ms": 200},
                uptime_ok=10, uptime_total=10, owner_verified=claimed, x402_supported=False, now=NOW)))

        for card in (v1_card(), v1_card(provider=None)):
            before, after = stored(card, False), stored(card, True)
            self.assertEqual(R.with_claim(before, True), after)      # claimed after the probe
            self.assertEqual(R.with_claim(after, False), before)     # the claim lapsed
            self.assertIsNone(R.with_claim(before, False))
            self.assertIsNone(R.with_claim(after, True))
            self.assertGreater(after["score"], before["score"])
        # A report stored before the criterion carried its advice gains it; nothing else moves.
        old = stored(v1_card(), True)
        del next(c for c in old["criteria"] if c["key"] == "identity")["fix"]
        self.assertEqual(R.with_claim(old, True), stored(v1_card(), True))
        for broken in (None, {}, {"criteria": "x"}, {"criteria": [{"key": "uptime", "points": 1, "max_points": 15}]}):
            self.assertIsNone(R.with_claim(broken, True))

    def test_own_card_scores_card_criteria(self):
        card = a2a.own_agent_card()
        self.assertEqual(R.score_valid_card(card)["points"], 10)
        self.assertEqual(R.score_protocol_version(card)["points"], 10)
        self.assertEqual(R.score_skills(card)["points"], 10)


if __name__ == "__main__":
    unittest.main()
