"""Agent review before a listing is written (directory/intake_gate.py, 2026-12-01). Offline: probes and
model calls are replaced; the database is a temporary file."""
import json
import time
from contextlib import closing
from unittest.mock import patch

from directory import db, ingestion, intake_gate, jobs, notices, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row, _upsert
from test_submission_routes import _client, _noop_public_url, _route_database


def _gate_on(path=None):
    with db.writer(path) as conn:
        db.set_meta(conn, "intake_gate", "on")


class GateTestCase(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        _gate_on()

    def candidates(self):
        return [dict(r) for r in self.query("SELECT * FROM intake_candidates ORDER BY id")]

    def listings(self, kind):
        return [dict(r) for r in self.query("SELECT * FROM %s ORDER BY id" % db.INTAKE_TABLES[kind])]

    def propose(self, kind, row):
        # Like every caller: the held signal is caught inside the transaction so the proposal commits.
        held = None
        with db.writer() as conn:
            try:
                return _upsert(kind)(conn, dict(row))
            except db.IntakeHeld as exc:
                held = exc
        raise held


class HoldTests(GateTestCase):
    def test_new_listings_wait_with_their_plain_data(self):
        for kind in ("x402", "mcp", "a2a"):
            with self.subTest(kind=kind):
                row = _row(kind, kind + "-new")
                with self.assertRaises(db.IntakeHeld):
                    self.propose(kind, row)
                self.assertEqual(self.listings(kind), [])
        held = self.candidates()
        self.assertEqual([(c["kind"], c["state"]) for c in held],
                         [("x402", "pending"), ("mcp", "pending"), ("a2a", "pending")])
        stored = json.loads(held[1]["row_json"])
        self.assertEqual((stored["name"], stored["description"], stored["endpoint_url"]),
                         ("mcp-new", "Fixture description", "https://mcp-new.example/mcp"))
        self.assertEqual(json.loads(held[1]["sources_json"]),
                         [["fixture", "identity-mcp-new", "https://catalog.example/records/mcp-new"]])

    def test_every_proposal_is_kept_once_with_all_its_sources(self):
        row = _row("mcp", "twice")
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", row)
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", dict(row, source="other", source_id="o-1", source_url="https://other.example/1"))
        (cand,) = self.candidates()
        self.assertEqual(cand["seen"], 2)
        self.assertEqual([s[0] for s in json.loads(cand["sources_json"])], ["fixture", "other"])

    def test_ingest_counts_held_rows_and_keeps_them(self):
        rows = [_row("mcp", "a"), _row("mcp", "b", "http://10.0.0.2/mcp"), _row("mcp", "c", "https://1.2.3.4/mcp")]
        result = self.ingest("mcp", rows)
        self.assertEqual((result["added"], result["held"], result["rejected"]), (0, 3, 0))
        self.assertEqual([c["address"] for c in self.candidates()],
                         ["https://a.example/mcp", "http://10.0.0.2/mcp", "https://1.2.3.4/mcp"])

    def test_gate_off_writes_directly(self):
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        created, _ = self.propose("mcp", _row("mcp", "direct"))
        self.assertTrue(created)
        self.assertEqual(self.candidates(), [])

    def test_a_new_address_for_a_listed_entry_waits_and_the_old_one_stays(self):
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        row = _row("mcp", "moving")
        self.propose("mcp", row)
        _gate_on()
        created, listing_id = self.propose("mcp", dict(row, endpoint_url="https://moved.example/mcp",
                                                       description="New words"))
        self.assertFalse(created)
        (listing,) = self.listings("mcp")
        self.assertEqual((listing["endpoint_url"], listing["description"]),
                         ("https://moving.example/mcp", "New words"))
        (cand,) = self.candidates()
        self.assertEqual((cand["address"], cand["listing_id"], cand["state"]),
                         ("https://moved.example/mcp", listing_id, "pending"))
        intake_gate.write_candidate(cand["id"], verdict="mcp")
        (listing,) = self.listings("mcp")
        self.assertEqual(listing["endpoint_url"], "https://moved.example/mcp")


class OutcomeTests(GateTestCase):
    def held(self, kind, label, endpoint=None, **extra):
        with self.assertRaises(db.IntakeHeld) as caught:
            self.propose(kind, _row(kind, label, endpoint, **extra))
        return caught.exception.candidate_id

    def test_written_listing_has_all_sources_and_a_review_record(self):
        cid = self.held("mcp", "good")
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", dict(_row("mcp", "good"), source="other", source_id="o-1",
                                     source_url="https://other.example/1"))
        listing_id = intake_gate.write_candidate(cid, verdict="mcp", reason="answers", review={"first": {}},
                                                 usage={"prompt_tokens": 10, "completion_tokens": 2})
        (listing,) = self.listings("mcp")
        self.assertEqual(listing["id"], listing_id)
        sources = {r["source"] for r in self.query("SELECT source FROM listing_sources WHERE kind='mcp'")}
        self.assertEqual(sources, {"fixture", "other"})
        (review,) = self.query("SELECT listing_id, mode, action FROM agent_reviews")
        self.assertEqual((review["listing_id"], review["mode"], review["action"]), (listing_id, "intake", "keep"))
        (cand,) = self.candidates()
        self.assertEqual((cand["state"], cand["listing_id"], cand["tokens_in"]), ("approved", listing_id, 10))
        created, again = self.propose("mcp", _row("mcp", "good", description="later"))
        self.assertEqual((created, again), (False, listing_id))

    def test_review_found_address_is_written_and_the_old_one_points_there(self):
        cid = self.held("mcp", "wrongpath")
        listing_id = intake_gate.write_candidate(cid, address="https://wrongpath.example/mcp/v2", verdict="mcp_other_address")
        (listing,) = self.listings("mcp")
        self.assertEqual(listing["endpoint_url"], "https://wrongpath.example/mcp/v2")
        self.assertEqual(self.candidates()[0]["state"], "redirected")
        created, landed = self.propose("mcp", dict(_row("mcp", "wrongpath"), source="third", source_id="t"))
        self.assertEqual((created, landed), (False, listing_id))
        self.assertEqual(len(self.listings("mcp")), 1)

    def test_refused_address_goes_on_the_takedown_list_in_plain_text(self):
        cid = self.held("mcp", "tunnel", "https://abc.free.pinggy.net/mcp")
        intake_gate.refuse_candidate(cid, "refused", "免费隧道一小时内失效", "expiring_tunnel")
        (record,) = [dict(r) for r in self.query("SELECT * FROM retired_listings")]
        self.assertEqual((record["slug"], record["retired_by"], record["reason_code"], record["original_url"]),
                         ("intake-%d" % cid, "agent:intake", "tunnel_unstable", "https://abc.free.pinggy.net/mcp"))
        snapshot = json.loads(record["snapshot"])
        self.assertEqual(snapshot["intake"]["proposed"]["name"], "tunnel")
        self.assertEqual(self.candidates()[0]["state"], "rejected")
        result = self.ingest("mcp", [_row("mcp", "tunnel", "https://abc.free.pinggy.net/mcp")])
        self.assertEqual((result["rejected"], result.get("held", 0)), (1, 0))
        with closing(db.connect(read_only=True)) as conn:
            self.assertIsNone(db.get_retired_listing(conn, "mcp", "intake-%d" % cid, public=True))
            self.assertIsNotNone(db.get_retired_listing(conn, "mcp", "intake-%d" % cid))

    def test_unreachable_is_looked_at_again_after_a_week(self):
        cid = self.held("x402", "down")
        intake_gate.set_state(cid, "unreachable", "unreachable", "连不上", {}, {})
        with self.assertRaises(db.IntakeHeld):
            self.propose("x402", _row("x402", "down"))
        self.assertEqual(self.candidates()[0]["state"], "unreachable")
        later = time.time() + db.INTAKE_UNREACHABLE_RECHECK + 60
        with patch.object(db.time, "time", return_value=later), self.assertRaises(db.IntakeHeld):
            self.propose("x402", _row("x402", "down"))
        self.assertEqual(self.candidates()[0]["state"], "pending")

    def test_a_person_can_reverse_a_refusal(self):
        cid = self.held("a2a", "person")
        intake_gate.refuse_candidate(cid, "not_a2a", "不是 A2A")
        listing_id = intake_gate.resolve(cid, True, reason="人工确认")
        self.assertEqual(self.listings("a2a")[0]["id"], listing_id)
        status = self.query("SELECT status FROM retired_listings")[0]["status"]
        self.assertEqual(status, "restored")

    def test_notice_counts_unsettled_proposals_without_addresses(self):
        cid = self.held("mcp", "unsure")
        intake_gate.set_state(cid, "manual", "undecidable", "证据不足", {}, {})
        with closing(db.connect(read_only=True)) as conn:
            rows = [r for r in notices._active_rows(conn, int(time.time())) if "收录前审查" in r["title"]]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["data"], {"listings": 1})
        self.assertNotIn("unsure.example", json.dumps(rows, ensure_ascii=False))


class RunTests(GateTestCase):
    def test_confirmed_ones_are_screened_the_rest_get_both_reviewers(self):
        for label in ("ok", "ip", "dead", "unsure", "notmcp"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
        ids = {c["address"].split("//")[1].split(".")[0]: c["id"] for c in self.candidates()}

        def collect(cand):
            row = intake_gate._review_row(cand)
            name = row["name"]
            return row, {"id": cand["id"], "endpoint_url": cand["address"],
                         "init": {"mcp_server": "x"} if name in ("ok", "ip") else {"err": "ConnectError"}}, \
                name in ("ok", "ip")

        def screen(kind, items):
            return {cand["id"]: {"id": cand["id"], "list": row["name"] == "ok"} for cand, row, _ in items}, \
                {"prompt_tokens": 100, "completion_tokens": 10}

        verdicts = {"ip": ({"verdict": "refused"}, {"verdict": "refused", "rule": "ip_address", "confidence": "high"}),
                    "dead": ({"verdict": "unreachable"}, {"verdict": "unreachable", "confidence": "high"}),
                    "unsure": ({"verdict": "mcp"}, {"verdict": "undecidable", "confidence": "low"}),
                    "notmcp": ({"verdict": "not_mcp"}, {"verdict": "not_mcp", "confidence": "high"})}

        def full_review(cand, row, rec, payload):
            first, second = verdicts[row["name"]]
            return {"first": first, "second": second, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "screen", screen),
              patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        self.assertEqual((result["write"], result["refuse"], result["unreachable"], result["manual"], result["screened"]),
                         (1, 2, 1, 1, 1))
        states = {c["id"]: c["state"] for c in self.candidates()}
        self.assertEqual([states[ids[k]] for k in ("ok", "ip", "dead", "unsure", "notmcp")],
                         ["approved", "rejected", "unreachable", "manual", "rejected"])
        self.assertEqual([r["slug"] for r in self.listings("mcp")], ["ok"])
        codes = {r["reason_code"] for r in self.query("SELECT reason_code FROM retired_listings")}
        self.assertEqual(codes, {"other", "not_a_service"})
        day = [dict(r) for r in self.query("SELECT * FROM internal_notices WHERE category='intake_review'")]
        self.assertEqual(len(day), 1)
        self.assertIn("写库 1", day[0]["summary"])

    def test_a_refusal_needs_both_reviewers(self):
        self.assertEqual(intake_gate.decide("mcp", {"verdict": "mcp"}, {"verdict": "not_mcp", "confidence": "high"},
                                            None), "manual")
        self.assertEqual(intake_gate.decide("mcp", {"verdict": "refused"},
                                            {"verdict": "discontinued", "confidence": "medium"}, None), "refuse")
        self.assertEqual(intake_gate.decide("a2a", None, {"verdict": "a2a_other_address", "confidence": "high",
                                                          "address": "https://x.example/a2a"}, None), "write_other")
        self.assertEqual(intake_gate.decide("x402", None, {"verdict": "x402_other_address", "confidence": "high",
                                                           "address": "https://x"}, "address_not_confirmed"), "manual")


class PromptTests(TemporaryDatabaseTestCase):
    def test_the_rules_are_in_the_prompts_not_in_code(self):
        for kind, (first, second, tools, screen) in intake_gate.PROMPTS.items():
            with self.subTest(kind=kind):
                for text in (first, second, screen):
                    self.assertIn("Listing rules of this directory", text)
                    for rule in intake_gate.RULES:
                        self.assertIn(rule, text)
                for text in (first, second):
                    self.assertIn('"refused"', text)
                    self.assertIn('"unreachable"', text)
                    self.assertNotIn("local or test address", text)
                self.assertIn("probe_", json.dumps(tools))


class X402SubmissionTests(GateTestCase):
    def test_verified_submission_waits_then_its_approval_lists_it(self):
        with db.writer() as conn:
            sub_id = db.create_submission(conn, {"name": "Paid", "url": "https://paid.example/api",
                                                 "contact": "x@example.com", "_source": "rest-submit"})
        verdict = {"status": "verified", "evidence": ["402"], "verified_url": "https://paid.example/api",
                   "payment": {"max_amount_usdc": 0.01, "pay_to": "0xabc"}}
        with (patch.object(jobs.crawlers, "verify_x402", return_value=verdict),
              patch.object(jobs.crawlers, "fetch_wellknown_resources", return_value={}),
              patch.object(jobs.crawlers, "check_health", return_value="ok"),
              patch.object(jobs.mailer, "send_admin_notification"),
              patch.object(jobs.mailer, "send_approval_email") as approval):
            first = jobs.review_submission(sub_id, "auto-review (test)")
            self.assertEqual(first["status"], "queued_for_review")
            self.assertEqual(self.query("SELECT status FROM submissions WHERE id=?", (sub_id,))[0]["status"], "queued")
            self.assertEqual(self.listings("x402"), [])
            approval.assert_not_called()
            (cand,) = self.candidates()
            self.assertIsNone(intake_gate.write_candidate(cand["id"], verdict="x402"))
        self.assertEqual(self.query("SELECT status FROM submissions WHERE id=?", (sub_id,))[0]["status"], "approved")
        self.assertEqual([r["url"] for r in self.listings("x402")], ["https://paid.example/api"])
        approval.assert_called_once()


def test_mcp_and_a2a_submissions_are_queued(tmp_path, monkeypatch):
    database = tmp_path / "directory.db"
    with _route_database(monkeypatch, database) as real_connect:
        _gate_on(str(database))
        monkeypatch.setattr(routes, "_require_public_url", _noop_public_url)
        monkeypatch.setattr(routes, "_enforce_submit_limit", lambda *_args: None)
        monkeypatch.setattr(routes.directory_crawlers, "url_retired", lambda _url: False)
        monkeypatch.setattr(routes.directory_crawlers, "probe_mcp_health",
                            lambda _url: {"status": "ok", "latency_ms": 5, "http_status": 200})
        monkeypatch.setattr(routes.directory_crawlers, "verify_x402",
                            lambda _url: {"status": "uncertain", "verified_url": None, "payment": None})
        monkeypatch.setattr(routes.directory_mailer, "send_admin_notification", lambda *_a, **_k: None)
        card_url = "https://agent.example.test/.well-known/agent-card.json"
        monkeypatch.setattr(routes.directory_a2a, "fetch_agent_card",
                            lambda *_args: ({"name": "Fixture", "url": "https://agent.example.test/a2a"}, card_url))
        client = _client()
        mcp = client.post("/api/v1/mcp/submit", json={"url": "https://submit.example.test/mcp",
                                                     "contact": "operator@example.test"})
        a2a = client.post("/api/v1/a2a/submit", json={"url": "https://agent.example.test/",
                                                     "contact": "operator@example.test"})
    assert mcp.status_code == 202, mcp.text
    assert mcp.json()["status"] == "queued_for_review"
    assert a2a.status_code == 202, a2a.text
    assert a2a.json()["status"] == "queued_for_review"
    with closing(real_connect(str(database), read_only=True)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM mcp_servers").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM a2a_agents").fetchone()[0] == 0
        kinds = sorted(r[0] for r in conn.execute("SELECT kind FROM intake_candidates"))
    assert kinds == ["a2a", "mcp"]
