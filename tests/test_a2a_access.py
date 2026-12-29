"""Unsigned-message check for A2A cards whose key is optional (offline, 2026-12-06)."""

import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import MagicMock, patch

from directory import a2a_access, db, jobs, resources

CARD_URL = "https://botpolis.example/.well-known/agent-card.json"
ENDPOINT = "https://botpolis.example/a2a"

# Shape of the Botpolis reply observed on 2026-12-06 (text shortened).
BOTPOLIS_REPLY = {"jsonrpc": "2.0", "id": 1, "result": {
    "kind": "message", "role": "agent", "messageId": "m1", "parts": [
        {"kind": "text", "text": "Verdicts for similar questions on Botpolis:\n- Off-site backups "
                                 "for a single Postgres 16 database ... Backblaze B2 together with "
                                 "Restic. (https://botpolis.example/ask/1)\n\nTo ask a new question: "
                                 "register once and call this endpoint again with Authorization: "
                                 "Bearer <api_key>."},
        {"kind": "data", "data": {"similar": [{"url": "https://botpolis.example/ask/1"}]}}]}}


def card(**over):
    c = {"name": "Botpolis", "description": "Verdicts.", "version": "1.0", "url": ENDPOINT,
         "protocolVersion": "0.3.0", "preferredTransport": "JSONRPC",
         "securitySchemes": {"botpolisKey": {"type": "http", "scheme": "bearer",
                                             "description": "Optional."}},
         "skills": [{"id": "find_verdicts", "name": "Find", "description": "Without a key."}]}
    c.update(over)
    return c


class ClassifyTests(unittest.TestCase):
    def test_substantive_reply_mentioning_a_key_is_open(self):
        self.assertEqual(a2a_access.classify(200, BOTPOLIS_REPLY)[0], "open")

    def test_auth_answers_are_key(self):
        self.assertEqual(a2a_access.classify(401, None)[0], "key")
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "error": {
            "code": -32001, "message": "Unauthorized"}})[0], "key")
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "result": {
            "kind": "message", "parts": [{"kind": "text", "text": "An API key is required."}]}})[0], "key")
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "result": {
            "task": {"id": "t", "status": {"state": "TASK_STATE_AUTH_REQUIRED"}}}})[0], "key")

    def test_other_outcomes_are_unknown(self):
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "error": {
            "code": -32601, "message": "Method not found"}})[0], "unknown")
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "result": {
            "kind": "task", "status": {"state": "failed"}}})[0], "unknown")
        self.assertEqual(a2a_access.classify(502, None)[0], "unknown")
        self.assertEqual(a2a_access.classify(402, None)[0], "unknown")

    def test_v1_wrapped_message_is_open(self):
        self.assertEqual(a2a_access.classify(200, {"jsonrpc": "2.0", "id": 1, "result": {
            "message": {"role": "ROLE_AGENT", "parts": [{"text": "Here are three verdicts " * 20}]}}})[0],
            "open")

    def test_only_optional_schemes_are_checked(self):
        self.assertTrue(a2a_access.needs_check(card()))
        self.assertTrue(a2a_access.needs_check(card(security=[{}])))
        self.assertFalse(a2a_access.needs_check(card(security=[{"botpolisKey": []}])))
        self.assertFalse(a2a_access.needs_check(card(securitySchemes={})))
        self.assertFalse(a2a_access.needs_check(card(securitySchemes={"x402": {"type": "x402"}})))

    def test_access_model_marks_key_optional_as_open(self):
        self.assertEqual(resources._access_model(False, auth=["botpolisKey"])["model"], "human_key")
        got = resources._access_model(False, auth=["botpolisKey"], anon_open=True)
        self.assertEqual(got["model"], "open")
        self.assertFalse(got["registration_required"])


class HealthRoundTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="a2a-access-")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "test.db")
        for p in (patch.dict(os.environ, {"AGENT_TOOLS_DB_PATH": self.path,
                                          "PRIVACY_SUPPRESSION_KEY": "offline-fixture-only-not-a-real-secret"}),
                  patch.object(db, "DEFAULT_DB_PATH", self.path)):
            p.start()
            self.addCleanup(p.stop)
        real_connect, real_writer = db.connect, db.writer

        def connect(db_path=None, read_only=False, set_wal=True, *, timeout=30.0):
            return real_connect(self.path, read_only=read_only, set_wal=set_wal, timeout=timeout)

        def writer(db_path=None, immediate=False, *, timeout=None, priority=None):
            return real_writer(self.path, immediate=immediate, timeout=timeout, priority=priority)

        for p in (patch.object(db, "connect", side_effect=connect),
                  patch.object(db, "writer", side_effect=writer)):
            p.start()
            self.addCleanup(p.stop)
        db.init_db(self.path)
        with db.writer() as c:
            _, self.id = db.upsert_a2a_agent(c, {
                "slug": "botpolis", "name": "Botpolis", "description": "Verdicts.",
                "card_url": CARD_URL, "endpoint_url": ENDPOINT, "source": "fixture",
                "source_id": CARD_URL, "auth_schemes": ["botpolisKey"]})
            # An old check makes the listing due regardless of its first-check day.
            c.execute("UPDATE a2a_agents SET anon_access_checked=1 WHERE id=?", (self.id,))

    def row(self):
        with closing(db.connect(read_only=True)) as c:
            return dict(c.execute("SELECT * FROM a2a_agents WHERE id=?", (self.id,)).fetchone())

    def access_tier(self):
        with closing(db.connect(read_only=True)) as c:
            return c.execute("SELECT " + db._access_case("a2a_agents", "a2a")
                             + " FROM a2a_agents WHERE id=?", (self.id,)).fetchone()[0]

    def run_health(self, the_card, answer=None):
        probe = {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass",
                 "card_url": CARD_URL, "card": the_card, "callable": True, "endpoint": ENDPOINT}
        sent = MagicMock(return_value=answer or {"access": "open", "detail": "answered",
                                                 "http_status": 200})
        with patch.object(jobs.a2a_mod, "probe_a2a_health", return_value=probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc",
                             return_value={"state": "live", "latency_ms": 5, "http_status": 200,
                                           "detail": ""}), \
                patch.object(jobs.a2a_access, "probe", sent), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a()
        return sent

    def run_round(self, *endpoint_answers):
        probe = {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass",
                 "card_url": CARD_URL, "card": card(), "callable": True, "endpoint": ENDPOINT}
        asked = MagicMock(side_effect=list(endpoint_answers))
        with patch.object(jobs.a2a_mod, "probe_a2a_health", return_value=probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", asked), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a()
        with closing(db.connect(read_only=True)) as c:
            last = c.execute("SELECT status, rpc_state FROM a2a_health_history WHERE agent_id=? "
                             "ORDER BY id DESC LIMIT 1", (self.id,)).fetchone()
        return asked.call_count, tuple(last)

    def test_a_readable_card_with_a_silent_endpoint_is_a_failed_probe(self):
        silent = {"state": "unreachable", "latency_ms": None, "http_status": None,
                  "detail": "ConnectError", "no_answer": True}
        live = {"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}
        not_found = {"state": "unreachable", "latency_ms": 5, "http_status": 404, "detail": "HTTP 404"}

        # Asked in the pass and twice after it, still nothing: failed. Younger than 14 days: shown as degraded.
        self.assertEqual(self.run_round(silent, silent, silent), (3, ("down", "unreachable")))
        row = self.row()
        self.assertEqual(row["health"], "degraded")
        self.assertIsNotNone(row["down_since"])

        # One lost request is not a dead endpoint.
        self.assertEqual(self.run_round(silent, live), (2, ("ok", "live")))
        row = self.row()
        self.assertEqual((row["health"], row["down_since"]), ("ok", None))

        # A 404 is an answer (an HTTP+JSON base address gives one to JSON-RPC): asked once, stays healthy.
        self.assertEqual(self.run_round(not_found), (1, ("ok", "unreachable")))
        self.assertEqual(self.row()["health"], "ok")

    def test_a_silent_endpoint_is_asked_again_only_after_the_pass(self):
        # 12-16: 12 of one platform's 100 listings answered 5xx to both asks of the pass, two seconds apart,
        # and each of them answered (429) when asked alone a few minutes later.
        other = "https://calm.example/a2a"
        with db.writer() as c:
            _, other_id = db.upsert_a2a_agent(c, {
                "slug": "calm", "name": "Calm", "description": "x", "endpoint_url": other,
                "card_url": "https://calm.example/.well-known/agent-card.json",
                "source": "fixture", "source_id": "calm"})
        live = {"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}
        refused = {"state": "unreachable", "latency_ms": 2300, "http_status": 503, "detail": "HTTP 503",
                   "no_answer": True}
        limited = {"state": "wrong_shape", "latency_ms": 400, "http_status": 429, "detail": "HTTP 429"}
        events = []

        def card_probe(card_url, endpoint_url):
            return {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass",
                    "card_url": card_url, "card": card(url=endpoint_url), "callable": True,
                    "endpoint": endpoint_url}

        def reply(_client, endpoint, _flavour):
            if endpoint == other:
                time.sleep(0.2)  # the pass is still running after the first listing got its 503
                events.append("other answered")
                return live
            events.append("asked")
            return refused if events.count("asked") == 1 else limited

        with patch.object(jobs.a2a_mod, "probe_a2a_health", side_effect=card_probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", side_effect=reply), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a(ids=[self.id, other_id])
        self.assertEqual(events.count("asked"), 2)
        self.assertEqual(events[-1], "asked")  # the repeat came after the last probe of the pass
        self.assertEqual(self.row()["health"], "ok")
        with closing(db.connect(read_only=True)) as c:
            rows = c.execute("SELECT status, rpc_state FROM a2a_health_history WHERE agent_id=?",
                             (self.id,)).fetchall()
        self.assertEqual([tuple(r) for r in rows], [("ok", "wrong_shape")])  # one record: the repeat's

    def test_a_card_that_gave_no_answer_is_asked_again_after_the_pass_unless_it_has_failed_for_long(self):
        # 12-29: only a silent endpoint was asked again. A service asleep behind its card was down for the day.
        asked = []

        def card_probe(card_url, endpoint_url):
            asked.append(card_url)
            if len(asked) < 3:
                return {"status": "down", "latency_ms": None, "http_status": None, "conformance": None,
                        "card_url": None}
            return {"status": "ok", "latency_ms": 90, "http_status": 200, "conformance": "pass",
                    "card_url": card_url, "card": card(), "callable": True, "endpoint": ENDPOINT}

        def run():
            asked.clear()
            with patch.object(jobs.a2a_mod, "probe_a2a_health", side_effect=card_probe), \
                    patch.object(jobs.a2a_readiness, "probe_jsonrpc",
                                 return_value={"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}), \
                    patch.object(jobs.a2a_access, "probe",
                                 MagicMock(return_value={"access": "unknown", "detail": ""})), \
                    patch.object(jobs.public_http, "client", MagicMock()):
                jobs.cmd_health_a2a(ids=[self.id])
            with closing(db.connect(read_only=True)) as c:
                return self.row()["health"], [r[0] for r in c.execute(
                    "SELECT status FROM a2a_health_history WHERE agent_id=? ORDER BY id", (self.id,))]

        # The first repeat finds it still starting, the second finds it up: one record, a healthy one.
        self.assertEqual(run(), ("ok", ["ok"]))

        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET down_since=? WHERE id=?",
                      (int(time.time()) - (jobs.ASK_AGAIN_DAYS + 1) * 86400, self.id))
        self.assertEqual(run(), ("degraded", ["ok", "down"]))
        self.assertEqual(len(asked), 1)

    def test_latency_is_measured_one_listing_at_a_time(self):
        # 2026-12-22: the whole probe ran inside the pool of 32 workers and the latencies seen there were stored.
        # Cards that take 256 ms asked alone were stored at 498 ms by the daily pass and at 930 ms by a pass over
        # 133 named listings. The pool now only sorts out what answers; what is stored is asked alone.
        import threading
        others = []
        with db.writer() as c:
            for n in range(6):
                _, other_id = db.upsert_a2a_agent(c, {
                    "slug": "agent-%d" % n, "name": "Agent %d" % n, "description": "x",
                    "endpoint_url": "https://agent-%d.example/a2a" % n,
                    "card_url": "https://agent-%d.example/.well-known/agent-card.json" % n,
                    "source": "fixture", "source_id": "agent-%d" % n})
                others.append(other_id)
        dead, alive = others[-1], [self.id, *others[:-1]]
        main, lock = threading.main_thread(), threading.Lock()
        in_flight, peak, rpc_alone = [0], {"pool": 0, "alone": 0}, []

        def card_probe(card_url, endpoint_url):
            where = "alone" if threading.current_thread() is main else "pool"
            with lock:
                in_flight[0] += 1
                peak[where] = max(peak[where], in_flight[0])
            time.sleep(0.05)
            with lock:
                in_flight[0] -= 1
            if "agent-5." in card_url:
                return {"status": "down", "latency_ms": None, "http_status": None, "conformance": None,
                        "card_url": None}
            return {"status": "ok", "latency_ms": 250 if where == "alone" else 900, "http_status": 200,
                    "conformance": "pass", "card_url": card_url, "card": card(url=endpoint_url),
                    "callable": True, "endpoint": endpoint_url}

        def reply(_client, _endpoint, _flavour):
            rpc_alone.append(threading.current_thread() is main and in_flight[0] == 0)
            return {"state": "live", "latency_ms": 120, "http_status": 200, "detail": ""}

        with patch.object(jobs.a2a_mod, "probe_a2a_health", side_effect=card_probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", side_effect=reply), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a(ids=[self.id, *others])
        self.assertGreater(peak["pool"], 1)   # the pool asked several at once
        self.assertEqual(peak["alone"], 1)    # what is stored was asked with nothing else in flight
        self.assertEqual(rpc_alone, [True] * len(alive))   # the JSON-RPC address: only of what answered, alone
        with closing(db.connect(read_only=True)) as c:
            stored = {r[0]: tuple(r[1:]) for r in c.execute("SELECT id, health, latency_ms FROM a2a_agents")}
            history = {r[0]: tuple(r[1:]) for r in c.execute(
                "SELECT agent_id, status, latency_ms FROM a2a_health_history")}
        self.assertEqual({stored[i] for i in alive}, {("ok", 250)})
        self.assertEqual({history[i] for i in alive}, {("ok", 250)})
        self.assertEqual((stored[dead], history[dead]), (("degraded", None), ("down", None)))

    def test_a_listing_that_answers_in_the_pass_and_not_alone_is_judged_on_the_answer_it_gave(self):
        import threading
        main = threading.main_thread()
        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET latency_ms=310 WHERE id=?", (self.id,))   # the last one measured alone

        def card_probe(card_url, endpoint_url):
            if threading.current_thread() is main:
                return {"status": "down", "latency_ms": None, "http_status": None, "conformance": None,
                        "card_url": None}
            return {"status": "ok", "latency_ms": 900, "http_status": 200, "conformance": "pass",
                    "card_url": card_url, "card": card(), "callable": True, "endpoint": ENDPOINT}

        with patch.object(jobs.a2a_mod, "probe_a2a_health", side_effect=card_probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc",
                             return_value={"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a(ids=[self.id])
        row = self.row()
        self.assertEqual((row["health"], row["latency_ms"], row["down_since"]), ("ok", 310, None))
        with closing(db.connect(read_only=True)) as c:
            self.assertEqual([tuple(r) for r in c.execute(
                "SELECT status, rpc_state, latency_ms FROM a2a_health_history WHERE agent_id=?", (self.id,))],
                [("ok", "live", 310)])

    def test_a_claim_verified_during_the_pass_is_in_the_report_it_stores(self):
        # The pass reads the claim flags when it begins and stores its reports when it ends (36 minutes later on
        # 2026-12-21). A claim verified in between was stored as unclaimed until the next day's pass.
        probe = {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass",
                 "card_url": CARD_URL, "card": card(), "callable": True, "endpoint": ENDPOINT}

        def claimed_meanwhile(_client, _endpoint, _flavour):
            with db.writer() as c:
                c.execute("UPDATE a2a_agents SET owner_verified=1 WHERE id=?", (self.id,))
            return {"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}

        with patch.object(jobs.a2a_mod, "probe_a2a_health", return_value=probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", side_effect=claimed_meanwhile), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a(ids=[self.id])
        row = self.row()
        report = json.loads(row["readiness_json"])
        identity = next(c for c in report["criteria"] if c["key"] == "identity")
        self.assertEqual((identity["points"], identity["detail"]),
                         (3, "Domain control verified, but no provider in the card."))
        self.assertEqual((row["readiness_score"], row["readiness_grade"]), (report["score"], report["grade"]))

    def run_card_round(self, named, answers):
        """One health round with a card that names `named`; `answers` maps an address to what it replies."""
        probe = {"status": "ok", "latency_ms": 10, "http_status": 200, "conformance": "pass",
                 "card_url": CARD_URL, "card": card(url=named), "callable": True, "endpoint": named}
        asked = []

        def reply(_client, endpoint, _flavour):
            asked.append(endpoint)
            return answers[endpoint]

        with patch.object(jobs.a2a_mod, "probe_a2a_health", return_value=probe), \
                patch.object(jobs.a2a_readiness, "probe_jsonrpc", side_effect=reply), \
                patch.object(jobs.a2a_access, "probe",
                             MagicMock(return_value={"access": "unknown", "detail": ""})), \
                patch.object(jobs.public_http, "client", MagicMock()):
            jobs.cmd_health_a2a(ids=[self.id])
        return asked

    def test_a_shut_down_host_is_down_though_its_card_is_served_elsewhere(self):
        # 12-26: agent402.dev was sold and closed. It redirects to agent402.tools, which still serves the card,
        # so the listing read as healthy by the card alone.
        gone = "https://agent402.dev/a2a/site-audit-discovery"
        self.assertIn("agent402.dev", jobs.SHUT_DOWN_HOSTS)
        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET endpoint_url=? WHERE id=?", (gone, self.id))
        elsewhere = "https://botpolis.example/api/pricing"
        no_rpc = {"state": "unreachable", "latency_ms": 5, "http_status": 404, "detail": "HTTP 404"}
        redirect = {"state": "wrong_shape", "latency_ms": 5, "http_status": 302, "detail": "HTTP 302"}

        self.run_card_round(elsewhere, {elsewhere: no_rpc, gone: redirect})
        row = self.row()
        self.assertEqual((row["endpoint_url"], row["health"]), (gone, "down"))
        self.assertIsNotNone(row["down_since"])

        # The address answers A2A again: healthy, and the failure is forgotten.
        live = {"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}
        self.run_card_round(elsewhere, {elsewhere: no_rpc, gone: live})
        row = self.row()
        self.assertEqual((row["health"], row["down_since"]), ("ok", None))

    def test_a_listing_follows_the_address_its_own_card_names(self):
        moved_to = "https://botpolis.example/v2/a2a"
        live = {"state": "live", "latency_ms": 5, "http_status": 200, "detail": ""}
        page = {"state": "wrong_shape", "latency_ms": 5, "http_status": 405, "detail": "HTTP 405"}
        silent = {"state": "unreachable", "latency_ms": None, "http_status": 410, "detail": "HTTP 410",
                  "no_answer": True}
        with db.writer() as c:
            db.set_meta(c, "intake_gate", "on")

        # The card names a web page: the listing stays, and the stored address is the one asked and judged
        # (in the pass and, having given no answer, twice more after it).
        asked = self.run_card_round(moved_to, {moved_to: page, ENDPOINT: silent})
        self.assertEqual(asked, [moved_to, ENDPOINT] * 3)
        row = self.row()
        self.assertEqual((row["endpoint_url"], row["health"]), (ENDPOINT, "degraded"))

        # Another listing already sits at the address the card names: not moved.
        with db.writer() as c:
            _, other = db.upsert_a2a_agent(c, {
                "slug": "squatter", "name": "Squatter", "description": "x", "_intake_approved": True,
                "card_url": "https://squatter.example/.well-known/agent-card.json", "endpoint_url": moved_to,
                "source": "fixture", "source_id": "squatter"})
        self.run_card_round(moved_to, {moved_to: live, ENDPOINT: live})
        self.assertEqual(self.row()["endpoint_url"], ENDPOINT)
        with db.writer() as c:
            c.execute("DELETE FROM a2a_agents WHERE id=?", (other,))

        # The address the card names answers and is free: the listing moves there.
        asked = self.run_card_round(moved_to, {moved_to: live})
        self.assertEqual(asked, [moved_to])
        row = self.row()
        self.assertEqual((row["endpoint_url"], row["health"]), (moved_to, "ok"))
        with closing(db.connect(read_only=True)) as c:
            old = c.execute("SELECT state, listing_id FROM intake_candidates WHERE kind='a2a' AND address=?",
                            (ENDPOINT,)).fetchone()
            change = c.execute("SELECT source FROM listing_changes WHERE kind='a2a' AND listing_id=? "
                               "AND field='endpoint_url' ORDER BY id DESC LIMIT 1", (self.id,)).fetchone()
        self.assertEqual(tuple(old), ("redirected", self.id))
        self.assertEqual(change[0], "official:a2a-card")

        # A source that still names the old address does not move it back and adds no listing.
        with db.writer() as c:
            _, same = db.upsert_a2a_agent(c, {
                "slug": "botpolis", "name": "Botpolis", "description": "Verdicts.", "card_url": CARD_URL,
                "endpoint_url": ENDPOINT, "source": "fixture", "source_id": CARD_URL})
        self.assertEqual((same, self.row()["endpoint_url"]), (self.id, moved_to))

        # A claimed listing is left to its owner.
        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET owner_verified=1 WHERE id=?", (self.id,))
        self.run_card_round(ENDPOINT, {ENDPOINT: live, moved_to: live})
        self.assertEqual(self.row()["endpoint_url"], moved_to)

    def test_optional_key_answered_unsigned_becomes_open(self):
        self.assertEqual(self.access_tier(), "key")
        sent = self.run_health(card())
        self.assertEqual(sent.call_count, 1)
        self.assertEqual(sent.call_args.args[1:], (ENDPOINT, "v03"))
        row = self.row()
        self.assertEqual(row["anon_access"], "open")
        self.assertTrue(row["anon_access_checked"])
        self.assertEqual(self.access_tier(), "open")
        # Rechecked only after RECHECK_DAYS.
        self.assertEqual(self.run_health(card()).call_count, 0)

    def test_required_scheme_is_not_probed_and_clears_an_old_result(self):
        with db.writer() as c:
            c.execute("UPDATE a2a_agents SET anon_access='open', anon_access_checked=1 WHERE id=?",
                      (self.id,))
        sent = self.run_health(card(security=[{"botpolisKey": []}]))
        self.assertEqual(sent.call_count, 0)
        self.assertIsNone(self.row()["anon_access"])
        self.assertEqual(self.access_tier(), "key")

    def test_one_failed_check_keeps_a_recent_answer(self):
        self.run_health(card())
        with db.writer() as c:  # make the next check due, keep the answer recent
            c.execute("UPDATE a2a_agents SET anon_access_checked=anon_access_checked-8*86400 "
                      "WHERE id=?", (self.id,))
        self.run_health(card(), {"access": "unknown", "detail": "ReadTimeout", "http_status": None})
        row = self.row()
        self.assertEqual((row["anon_access"], row["anon_access_detail"]), ("open", "ReadTimeout"))

    def test_first_checks_are_spread_over_the_week(self):
        day = 86400
        for listing_id in range(20):
            hits = [a2a_access.due(None, d * day, listing_id) for d in range(a2a_access.RECHECK_DAYS)]
            self.assertEqual(sum(hits), 1, listing_id)
        self.assertTrue(a2a_access.due(1, 8 * day, 3))
        self.assertFalse(a2a_access.due(8 * day, 9 * day, 3))

    def test_request_is_unsigned(self):
        body, headers = a2a_access.request_body("v03")
        self.assertEqual(body["method"], "message/send")
        self.assertNotIn("Authorization", headers)
        self.assertEqual(body["params"]["message"]["parts"][0]["text"], a2a_access.PROMPT)
        body, headers = a2a_access.request_body("v1")
        self.assertEqual((body["method"], headers.get("A2A-Version")), ("SendMessage", "1.0"))
        json.dumps(body)


if __name__ == "__main__":
    unittest.main()
