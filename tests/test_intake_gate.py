"""Agent review before a listing is written (directory/intake_gate.py, 2026-12-01). Offline: probes and
model calls are replaced; the database is a temporary file."""
import json
import os
import time
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from urllib.parse import urlsplit

import httpx
from directory import db, ingestion, intake_gate, jobs, notices, routes
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row, _upsert
from test_submission_routes import _client, _noop_public_url, _route_database


def _gate_on(path=None):
    with db.writer(path) as conn:
        db.set_meta(conn, "intake_gate", "on")


_probe_written = intake_gate.probe_written


class GateTestCase(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        _gate_on()
        # The first health probe of what a run writes goes to the network: the ids are recorded instead.
        self.probed = []
        self.enterContext(patch.object(
            intake_gate, "probe_written",
            side_effect=lambda written: self.probed.append({k: sorted(v) for k, v in written.items()})
            or sum(len(v) for v in written.values())))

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

    def test_ingest_holds_new_rows_and_drops_rule_breakers(self):
        rows = [_row("mcp", "a"), _row("mcp", "b", "http://10.0.0.2/mcp"), _row("mcp", "c", "https://1.2.3.4/mcp"),
                _row("mcp", "d", "https://abc.lhr.life/mcp")]
        result = self.ingest("mcp", rows)
        self.assertEqual((result["added"], result["held"], result["rejected"]), (0, 1, 3))
        self.assertEqual([c["address"] for c in self.candidates()], ["https://a.example/mcp"])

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

    def test_another_source_naming_an_old_address_does_not_move_a_listing_back(self):
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        row = _row("mcp", "moving")
        self.propose("mcp", row)
        _gate_on()
        tunnel = dict(row, endpoint_url="https://tunnel.example/mcp")
        self.propose("mcp", tunnel)
        (old,) = self.candidates()
        intake_gate.set_state(old["id"], "unreachable", "unreachable", "连不上", {}, {})
        self.propose("mcp", dict(row, endpoint_url="https://stable.example/mcp"))
        intake_gate.write_candidate(self.candidates()[1]["id"], verdict="mcp")
        later = time.time() + db.INTAKE_UNREACHABLE_RECHECK + 60
        with patch.object(db.time, "time", return_value=later), self.assertRaises(db.IntakeHeld):
            self.propose("mcp", dict(tunnel, source="aggregator", source_id="agg-1"))
        self.assertEqual(self.candidates()[0]["state"], "unreachable")
        (listing,) = self.listings("mcp")
        self.assertEqual(listing["endpoint_url"], "https://stable.example/mcp")
        with patch.object(db.time, "time", return_value=later):
            self.propose("mcp", tunnel)  # the listing's own source naming it again is looked at
        self.assertEqual(self.candidates()[0]["state"], "pending")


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

    def test_a_person_can_write_it_at_another_address_and_the_old_one_points_there(self):
        cid = self.held("mcp", "wrongpath")
        listing_id = intake_gate.resolve(cid, True, address="https://wrongpath.example/mcp/v2")
        (listing,) = self.listings("mcp")
        self.assertEqual(listing["endpoint_url"], "https://wrongpath.example/mcp/v2")
        self.assertEqual(self.candidates()[0]["state"], "redirected")
        created, landed = self.propose("mcp", dict(_row("mcp", "wrongpath"), source="third", source_id="t"))
        self.assertEqual((created, landed), (False, listing_id))
        self.assertEqual(len(self.listings("mcp")), 1)

    def test_refused_address_stays_in_the_queue_crawls_skip_it_a_submission_asks_again(self):
        cid = self.held("mcp", "site")
        intake_gate.refuse_candidate(cid, "not_mcp", "是网站，不是 MCP")
        self.assertEqual(self.query("SELECT COUNT(*) AS n FROM retired_listings")[0]["n"], 0)
        result = self.ingest("mcp", [_row("mcp", "site", source="other")])
        self.assertEqual((result["added"], result["held"]), (0, 1))
        (cand,) = self.candidates()
        self.assertEqual((cand["state"], cand["verdict"], cand["seen"]), ("rejected", "not_mcp", 2))
        self.assertEqual(self.listings("mcp"), [])
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "site", source="submission"))
        self.assertEqual(self.candidates()[0]["state"], "pending")

    def test_unlisting_keeps_the_address_as_a_queue_record_not_a_takedown(self):
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        self.propose("mcp", _row("mcp", "gone"))
        _gate_on()
        (listing,) = self.listings("mcp")
        with db.writer() as conn:
            db.unlist_listing(conn, "mcp", listing["slug"], "rejected", "not_mcp", "复查：不是 MCP")
        self.assertEqual(self.listings("mcp"), [])
        self.assertEqual(self.query("SELECT COUNT(*) AS n FROM retired_listings")[0]["n"], 0)
        (cand,) = self.candidates()
        self.assertEqual((cand["address"], cand["state"], json.loads(cand["row_json"])["name"]),
                         ("https://gone.example/mcp", "rejected", "gone"))
        self.assertEqual([s[0] for s in json.loads(cand["sources_json"])], ["fixture"])
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "gone"))
        self.assertEqual((self.candidates()[0]["state"], self.listings("mcp")), ("rejected", []))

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

    def test_an_x402_site_refused_for_want_of_a_payment_is_asked_again_after_a_month(self):
        """2027-01-01: 242 of 4,744 refused sites asked for a payment by then; a refusal was for good."""
        for label, kind, verdict, later in (
                ("nopay", "x402", "not_x402", "pending"), ("nosite", "x402", "not_a_service", "pending"),
                ("closed", "x402", "service_discontinued", "rejected"), ("server", "mcp", "not_mcp", "rejected"),
                ("asked", "x402", "not_x402", "rejected"),    # someone submitted it: they submit it again
                ("byhand", "x402", "not_x402", "rejected")):  # a person's refusal stands
            with self.subTest(label=label):
                cid = self.held(kind, label, **({"source": "submission"} if label == "asked" else {}))
                if label == "byhand":
                    intake_gate.resolve(cid, False, reason="不重复收录：另一个部署")
                else:
                    intake_gate.refuse_candidate(cid, verdict, "不收")
                for after, state in ((29 * 86400, "rejected"), (60 * 86400, later)):
                    with patch.object(db.time, "time", return_value=time.time() + after), self.assertRaises(db.IntakeHeld):
                        self.propose(kind, _row(kind, label))
                    self.assertEqual({c["id"]: c["state"] for c in self.candidates()}[cid], state)

    def test_what_was_refused_in_one_night_does_not_come_due_in_one(self):
        ids = [self.held("x402", "night-%d" % n) for n in range(3)]
        for cid in ids:
            intake_gate.refuse_candidate(cid, "not_x402", "不收")
        due = {}
        for day in range(29, 61):
            for n, cid in enumerate(ids):
                with patch.object(db.time, "time", return_value=time.time() + day * 86400 + 60), \
                        self.assertRaises(db.IntakeHeld):
                    self.propose("x402", _row("x402", "night-%d" % n))
            for cand in self.candidates():
                if cand["state"] == "pending":
                    due.setdefault(cand["id"], day)
        self.assertEqual((len(due), len(set(due.values()))), (3, 3))
        self.assertTrue(all(30 <= day < 60 for day in due.values()))

    def test_a_person_can_reverse_a_refusal(self):
        cid = self.held("a2a", "person")
        intake_gate.refuse_candidate(cid, "not_a2a", "不是 A2A")
        listing_id = intake_gate.resolve(cid, True, reason="人工确认")
        self.assertEqual(self.listings("a2a")[0]["id"], listing_id)
        self.assertEqual(self.candidates()[0]["state"], "approved")

    def test_notice_counts_unsettled_proposals_without_addresses(self):
        cid = self.held("mcp", "unsure")
        intake_gate.set_state(cid, "manual", "undecidable", "证据不足", {}, {})
        with closing(db.connect(read_only=True)) as conn:
            rows = [r for r in notices._active_rows(conn, int(time.time())) if "收录前审查" in r["title"]]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["data"], {"listings": 1})
        self.assertNotIn("unsure.example", json.dumps(rows, ensure_ascii=False))


class RunTests(GateTestCase):
    def test_confirmed_ones_are_written_without_the_model_the_rest_get_both_reviewers(self):
        for label in ("ok", "late", "dead", "unsure", "notmcp"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
        ids = {c["address"].split("//")[1].split(".")[0]: c["id"] for c in self.candidates()}

        def collect(cand):
            row = intake_gate._review_row(cand)
            name = row["name"]
            init = {"ok": {"mcp_server": "x"}, "late": {"http": 401}, "unsure": {"http": 200}}.get(
                name, {"err": "ConnectError"})
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, name == "ok"

        verdicts = {"late": ({"verdict": "not_mcp"}, {"verdict": "mcp", "confidence": "high"}),
                    "dead": ({"verdict": "unreachable"}, {"verdict": "unreachable", "confidence": "high"}),
                    "unsure": ({"verdict": "mcp"}, {"verdict": "undecidable", "confidence": "low"}),
                    "notmcp": ({"verdict": "not_mcp"}, {"verdict": "not_mcp", "confidence": "high"})}
        reviewed = []

        def full_review(cand, row, rec, payload):
            reviewed.append(row["name"])
            first, second = verdicts[row["name"]]
            return {"first": first, "second": second, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        self.assertEqual(sorted(reviewed), ["dead", "late", "notmcp", "unsure"])
        self.assertEqual((result["write"], result["refuse"], result["unreachable"], result["manual"],
                          result["confirmed"], result["tokens_in"]), (2, 1, 1, 1, 1, 200))
        states = {c["id"]: c["state"] for c in self.candidates()}
        self.assertEqual([states[ids[k]] for k in ("ok", "late", "dead", "unsure", "notmcp")],
                         ["approved", "approved", "unreachable", "manual", "rejected"])
        self.assertEqual(sorted(r["slug"] for r in self.listings("mcp")), ["late", "ok"])
        models = {r["endpoint"].split("//")[1].split(".")[0]: r["model"] for r in self.query("SELECT * FROM agent_reviews")}
        self.assertEqual(models, {"ok": "agent:intake", "late": "test-model"})
        self.assertEqual(self.query("SELECT COUNT(*) AS n FROM retired_listings")[0]["n"], 0)
        day = [dict(r) for r in self.query("SELECT * FROM internal_notices WHERE category='intake_review'")]
        self.assertEqual(len(day), 1)
        self.assertIn("写库 2", day[0]["summary"])

    def test_rule_breakers_queued_before_the_rules_are_dropped_unrecorded(self):
        now = int(time.time())
        with db.writer() as conn:
            conn.execute("INSERT INTO intake_candidates(kind,address,row_json,sources_json,state,first_seen,last_seen) "
                         "VALUES('mcp','https://abc.lhr.life/mcp','{}','[]','pending',?,?)", (now, now))
        with (patch.object(intake_gate, "collect") as collect, patch.object(intake_gate, "full_review") as review,
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual(result["dropped"], 1)
        collect.assert_not_called()
        review.assert_not_called()
        self.assertEqual(self.candidates(), [])
        self.assertEqual(self.query("SELECT COUNT(*) AS n FROM retired_listings")[0]["n"], 0)

    def test_submissions_go_first_and_what_is_queued_during_the_run_is_reviewed_before_it_ends(self):
        for label, source in (("a", "fixture"), ("b", "fixture"), ("sub", "submission")):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label, source=source))
        seen = []

        def collect(cand):
            row = intake_gate._review_row(cand)
            seen.append(row["name"])
            if row["name"] == "a":
                with self.assertRaises(db.IntakeHeld):
                    self.propose("mcp", _row("mcp", "late"))
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": {"mcp_server": "x"}}, True

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review") as review,
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        review.assert_not_called()
        self.assertEqual((seen[0], sorted(seen[1:3]), seen[3:]), ("sub", ["a", "b"], ["late"]))
        self.assertEqual((result["selected"], result["confirmed"], result["write"]), (4, 4, 4))
        self.assertEqual({c["state"] for c in self.candidates()}, {"approved"})

    def _reopen(self, label, verdict="discontinued", days=8, kind="mcp", review=None, source="fixture"):
        """A candidate judged not answering `days` ago that a source has proposed again (db.intake_hold)."""
        with self.assertRaises(db.IntakeHeld):
            self.propose(kind, _row(kind, label, source=source))
        cand = [c for c in self.candidates() if "//%s." % label in c["address"]][0]
        then = int(time.time()) - days * 86400
        with db.writer() as conn:
            conn.execute("UPDATE intake_candidates SET state='unreachable',verdict=?,reason='old',reviewed_at=?,"
                         "first_seen=?,tokens_in=7,review_json=COALESCE(?,review_json) WHERE id=?",
                         (verdict, then, then - 86400, json.dumps(review) if review else None, cand["id"]))
        with self.assertRaises(db.IntakeHeld):
            self.propose(kind, _row(kind, label, source=source))
        return cand["id"]

    def test_new_proposals_are_reviewed_before_the_ones_looked_at_again(self):
        older = self._reopen("older", days=9)
        newer = self._reopen("newer", days=8)
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "fresh"))
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "sub", source="submission"))
        ids = {c["address"].split("//")[1].split(".")[0]: c["id"] for c in self.candidates()}
        self.assertEqual({c["state"] for c in self.candidates()}, {"pending"})
        self.assertEqual([c["id"] for c in intake_gate._next_batch(set(), 10)], [ids["sub"]])
        rest = [c["id"] for c in intake_gate._next_batch({ids["sub"]}, 10)]
        self.assertEqual(rest, [ids["fresh"], older, newer])  # the reopened ones have the oldest first_seen

    def test_an_unreachable_one_looked_at_again_stays_unreachable_without_the_model_while_nothing_answers(self):
        probes = {  # label -> (init, sse)
            "refused": ({"err": "ConnectError", "dead": True}, None),
            "gone": ({"http": 404}, {"http": 404}),
            "broken": ({"http": 503}, None),
            "sseonly": ({"http": 404}, {"http": 200}),   # the GET answers: something is there
            "gated": ({"http": 401}, None),
            "website": ({"http": 200}, None),
        }
        ids = {label: self._reopen(label, verdict="unreachable" if label == "refused" else "discontinued")
               for label in probes}
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "firsttime"))  # never reviewed: the reviewers see it even when silent
        ids["firsttime"] = [c["id"] for c in self.candidates() if "//firsttime." in c["address"]][0]
        probes["firsttime"] = ({"http": 404}, {"http": 404})

        def collect(cand):
            row = intake_gate._review_row(cand)
            init, sse = probes[row["name"]]
            rec = {"id": cand["id"], "endpoint_url": cand["address"], "init": init}
            if sse is not None:
                rec["sse"] = sse
            return row, rec, False

        reviewed = []

        def full_review(cand, row, rec, payload):
            reviewed.append(row["name"])
            return {"first": {"verdict": "not_mcp"}, "second": {"verdict": "not_mcp", "confidence": "high"},
                    "trace": [], "turns": 1, "problem": None, "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        before = int(time.time())
        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        self.assertEqual(sorted(reviewed), ["firsttime", "gated", "sseonly", "website"])
        self.assertEqual((result["silent"], result["unreachable"], result["refuse"], result["tokens_in"]), (3, 3, 4, 200))
        rows = {c["id"]: c for c in self.candidates()}
        for label, verdict, seen in (("refused", "unreachable", "没有连上（ConnectError）"),
                                     ("gone", "discontinued", "initialize 回 404，GET 回 404"),
                                     ("broken", "discontinued", "initialize 回 503")):
            cand = rows[ids[label]]
            self.assertEqual((cand["state"], cand["verdict"], cand["tokens_in"]), ("unreachable", verdict, 7), label)
            self.assertGreaterEqual(cand["reviewed_at"], before)  # another week before it is looked at again
            self.assertIn(seen, cand["reason"])
            self.assertEqual(list(json.loads(cand["review_json"])), ["evidence"])
        self.assertEqual({rows[ids[k]]["state"] for k in ("sseonly", "gated", "website", "firsttime")}, {"rejected"})
        self.assertEqual(self.listings("mcp"), [])

    def test_a_parked_one_where_something_answers_stays_unreachable_unless_the_reviewer_finds_it(self):
        decide = intake_gate.decide
        split = ({"verdict": "x402"}, {"verdict": "not_x402", "confidence": "high"})  # a descriptor is still served
        found = ({"verdict": "not_mcp"}, {"verdict": "mcp", "confidence": "low"})
        self.assertEqual(decide("x402", *split, None, None, True), "unreachable")
        self.assertEqual(decide("x402", *split, None, None), "manual")  # never set aside: a person looks
        self.assertEqual(decide("mcp", *found, None, None, True), "manual")
        self.assertEqual(decide("x402", {"verdict": "not_x402"}, split[1], None, None, True), "refuse")
        self.assertEqual(decide("x402", None, {"verdict": "x402", "confidence": "high"}, None, None, True), "write")
        waited = (("withdrawn", "discontinued"), ("blocked", "unreachable"), ("found", "discontinued"))
        ids = {label: self._reopen(label, verdict=verdict) for label, verdict in waited}
        ids["asked"] = self._reopen("asked", source="submission")
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "firsttime"))
        ids["firsttime"] = [c["id"] for c in self.candidates() if "//firsttime." in c["address"]][0]

        def collect(cand):
            row = intake_gate._review_row(cand)
            init = {"http": 200, "ct": "text/html"}  # a page answers: not the "nothing answers" case
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, False

        def full_review(cand, row, rec, payload):
            second = ({"verdict": "mcp", "confidence": "low", "reason": "its docs name this address"}
                      if row["name"] == "found" else
                      {"verdict": "not_mcp", "confidence": "high", "reason": "a parked domain page"})
            return {"first": {"verdict": "mcp"}, "second": second, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        before = int(time.time())
        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual((result["unreachable"], result["manual"], result["tokens_in"]), (2, 3, 250))
        rows = {c["id"]: c for c in self.candidates()}
        for label, verdict in waited[:2]:
            cand = rows[ids[label]]
            # under the verdict it waited with, so next week's look treats it as set aside again
            self.assertEqual((cand["state"], cand["verdict"]), ("unreachable", verdict), label)
            self.assertTrue(intake_gate._parked(cand))
            self.assertEqual(cand["reason"], intake_gate.STILL_NOT_IT % "a parked domain page")
            self.assertGreaterEqual(cand["reviewed_at"], before)
            review = json.loads(cand["review_json"])
            self.assertEqual(review["second"]["verdict"], "not_mcp")
            self.assertEqual(review["seen"], {"init": [200, None, "text/html", None], "sse": None})
        # found by the reviewer, asked for by someone, or never set aside before: a person looks
        self.assertEqual({rows[ids[k]]["state"] for k in ("found", "asked", "firsttime")}, {"manual"})
        self.assertEqual(self.listings("mcp"), [])

    def test_a_parked_one_the_probe_sees_unchanged_is_not_reviewed_again(self):
        same = {"init": [403, None, "text/html", None], "sse": None}
        kept = {"first": {"verdict": "mcp"}, "second": {"verdict": "not_mcp", "reason": "a block page"}, "seen": same}
        other = {"init": [404, None, None, None], "sse": [404, None, None, None]}
        ids = {"same": self._reopen("same", review=kept),
               "changed": self._reopen("changed", review=dict(kept, seen=other)),
               "unrecorded": self._reopen("unrecorded"),
               "asked": self._reopen("asked", review=kept, source="submission")}

        def collect(cand):
            row = intake_gate._review_row(cand)
            init = {"http": 403, "ct": "text/html", "snippet": "request %d blocked" % time.time_ns()}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, False

        reviewed = []

        def full_review(cand, row, rec, payload):
            reviewed.append(row["name"])
            return {"first": {"verdict": "undecidable"}, "trace": [], "turns": 1, "problem": None,
                    "second": {"verdict": "not_mcp", "confidence": "high", "reason": "still a block page"},
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        def run():
            with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
                  patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
                  patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
                return intake_gate.run(limit=10, workers=1)

        before = int(time.time())
        result = run()
        self.assertEqual(sorted(reviewed), ["asked", "changed", "unrecorded"])
        self.assertEqual((result["unchanged"], result["unreachable"], result["manual"], result["tokens_in"]),
                         (1, 3, 1, 150))
        rows = {c["id"]: c for c in self.candidates()}
        cand = rows[ids["same"]]
        self.assertEqual((cand["state"], cand["verdict"], cand["tokens_in"]), ("unreachable", "discontinued", 7))
        self.assertEqual(cand["reason"], intake_gate.UNCHANGED + "old")
        self.assertGreaterEqual(cand["reviewed_at"], before)  # another week before it is looked at again
        review = json.loads(cand["review_json"])
        self.assertEqual((review["second"]["reason"], review["seen"]), ("a block page", same))  # the last look's record
        self.assertEqual(review["evidence"]["ADDRESS"], {"host": "x"})  # with what the probe returned this time
        # what the reviewers were shown is kept for the next look
        for label in ("changed", "unrecorded"):
            self.assertEqual(json.loads(rows[ids[label]]["review_json"])["seen"], same, label)
        self.assertEqual(rows[ids["asked"]]["state"], "manual")  # someone asked: never set aside unseen

        # a week later nothing has changed for the three set aside: no reviewer is asked
        with db.writer() as conn:
            conn.execute("UPDATE intake_candidates SET reviewed_at=reviewed_at-8*86400 WHERE state='unreachable'")
        for label in ("same", "changed", "unrecorded"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
        del reviewed[:]
        result = run()
        self.assertEqual((reviewed, result["unchanged"], result.get("tokens_in")), ([], 3, None))
        again = {c["id"]: c for c in self.candidates()}
        self.assertEqual(again[ids["same"]]["reason"], intake_gate.UNCHANGED + "old")  # not prefixed twice
        self.assertEqual(again[ids["changed"]]["reason"],
                         intake_gate.UNCHANGED + intake_gate.STILL_NOT_IT % "still a block page")

    def test_the_day_s_token_figure_in_notice_is_what_the_day_s_runs_spent(self):
        # 12-18: 4,614 rows were set aside again without the model and kept the tokens of earlier weeks; Notice
        # added those in and showed 35.7 million input tokens for a day whose runs had used 4.4 million.
        self._reopen("gone")  # 7 input tokens last week; nothing answers now

        def collect(cand):
            row = intake_gate._review_row(cand)
            init = {"err": "ConnectError", "dead": True} if row["name"] == "gone" else {"http": 200}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, False

        def full_review(cand, row, rec, payload):
            verdict = {"verdict": "not_mcp", "confidence": "high"}
            return {"first": verdict, "second": verdict, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        def run(label):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
            with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
                  patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
                  patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
                intake_gate.run(limit=10, workers=1)
            row = self.query("SELECT * FROM internal_notices WHERE category='intake_review'")[0]
            data = json.loads(row["data_json"])
            self.assertIn("输入 %d，输出 %d" % (data["tokens_in"], data["tokens_out"]), row["summary"])
            return data["tokens_in"], data["tokens_out"]

        self.assertEqual(run("first"), (50, 5))  # not 57: the row set aside again spent nothing today
        self.assertEqual(run("second"), (100, 10))  # the day's runs add up
        tomorrow = intake_gate._day_start() + 86400
        with patch.object(intake_gate, "_day_start", return_value=tomorrow):
            self.assertEqual(run("third"), (50, 5))

    def test_a_host_on_a_non_public_address_is_set_aside_without_the_model(self):
        for label in ("nullrouted", "public"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
        ids = {c["address"].split("//")[1].split(".")[0]: c["id"] for c in self.candidates()}

        def collect(cand):
            row = intake_gate._review_row(cand)
            init = {"http": 200} if row["name"] == "public" else {"err": "ConnectError"}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, False

        reviewed = []

        def full_review(cand, row, rec, payload):
            reviewed.append(row["name"])
            verdict = {"verdict": "undecidable", "confidence": "low"}
            return {"first": verdict, "second": verdict, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        def host_safety(host):
            return "private" if host.startswith("nullrouted.") else "public"

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate.crawlers, "_host_safety", host_safety),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual(reviewed, ["public"])
        self.assertEqual((result["unroutable"], result["unreachable"], result["tokens_in"]), (1, 2, 50))
        cands = {c["id"]: c for c in self.candidates()}
        parked = cands[ids["nullrouted"]]
        self.assertEqual((parked["state"], parked["verdict"], parked["reason"], parked["tokens_in"]),
                         ("unreachable", "unreachable", intake_gate.UNROUTABLE, 0))
        self.assertEqual(cands[ids["public"]]["reason"], intake_gate.UNSETTLED % "无")

    def test_what_a_run_writes_gets_its_first_health_probe(self):
        for label in ("ok", "also", "dead"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))

        def collect(cand):
            row = intake_gate._review_row(cand)
            answers = row["name"] != "dead"
            init = {"mcp_server": "x"} if answers else {"err": "ConnectError"}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, answers

        def full_review(cand, row, rec, payload):
            verdict = {"verdict": "unreachable", "confidence": "high"}
            return {"first": verdict, "second": verdict, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        listed = sorted(r["id"] for r in self.listings("mcp"))
        self.assertEqual(len(listed), 2)
        self.assertEqual(self.probed, [{"x402": [], "mcp": listed, "a2a": []}])
        self.assertEqual(result["probed"], 2)
        # Each kind goes to its own health pass, by id; a pass that breaks does not fail the review.
        with (patch.object(jobs, "cmd_health") as x402, patch.object(jobs, "cmd_health_a2a") as a2a,
              patch.object(jobs, "cmd_health_mcp", side_effect=RuntimeError("pass broke")) as mcp):
            self.assertEqual(_probe_written({"x402": [3, 1, 3], "mcp": [7], "a2a": []}), 2)
        x402.assert_called_once_with(ids=[1, 3])
        mcp.assert_called_once_with(ids=[7])
        a2a.assert_not_called()

    def test_what_the_probe_saw_decides_whether_nothing_answers(self):
        silent = intake_gate.silent
        self.assertEqual(silent("mcp", {"init": {"err": "ReadTimeout"}}), "initialize 没有连上（ReadTimeout）")
        self.assertEqual(silent("mcp", {"init": {"http": 410}}), "initialize 回 410")
        self.assertEqual(silent("mcp", {"init": {"http": 404}, "sse": {"err": "ConnectError", "dead": True}}),
                         "initialize 回 404，GET 没有连上（ConnectError）")
        for rec in ({"init": {"http": 405}, "sse": {"http": 404}}, {"init": {"http": 400}},
                    {"init": {"http": 402}}, {"init": {"http": 200, "mcp_server": "x"}}):
            self.assertIsNone(silent("mcp", rec), rec)
        gone = "endpoint https://a.example/x answers GET with 404 and an unpaid empty POST with 404"

        def x402(status, lines, **http):
            return {"verify": dict({"status": status, "evidence": lines}, **({"endpoint_http": http} if http else {}))}

        self.assertEqual(silent("x402", x402("uncertain", [gone], get=404, post=404)), "GET 回 404，空 POST 回 404")
        self.assertEqual(silent("x402", x402("rejected", ["no /.well-known/x402 and no 402 challenge from endpoint"],
                                             get=502)), "GET 回 502")
        self.assertEqual(silent("x402", x402("uncertain", ["no x402 evidence; network errors during probe"])), "没有连上")
        self.assertEqual(silent("x402", x402("uncertain", [
            "host did not resolve (transient DNS or dead host): 'a.example'"])), "域名不解析")
        for rec in (x402("rejected", ["no /.well-known/x402 and no 402 challenge from endpoint"], get=200),
                    x402("uncertain", [gone.replace("POST with 404", "POST with 405")], get=404, post=405),
                    x402("uncertain", [gone + ": it checks its input before asking for payment"], get=404, post=404),
                    x402("uncertain", ["endpoint https://a.example/x returns HTTP 402 (no valid payment requirements)"],
                         get=402),
                    x402("verified", ["endpoint https://a.example/x returns HTTP 402 with payment requirements"]),
                    x402("rejected", ["unsafe URL blocked: redirect target is not same-origin"]),
                    x402("uncertain", ["well-known x402 descriptor at https://a.example/.well-known/x402 (200, x402 markers)",
                                       gone], get=404, post=404)):
            self.assertIsNone(silent("x402", rec), rec)
        self.assertIsNone(silent("a2a", {"stored": {"probes": []}}))

    def test_what_stays_pending_is_tried_once_per_run(self):
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "flaky"))
        with (patch.object(intake_gate, "collect", side_effect=OSError("down")) as collect,
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual((collect.call_count, result["errors"], result["selected"]), (1, 1, 1))
        self.assertEqual(self.candidates()[0]["state"], "pending")

    def test_an_apify_actor_is_settled_by_its_own_definition_not_by_reviewers(self):
        declared = {"mcp_path": "/mcp", "standby": True, "public": True, "deprecated": False, "build": "b1"}
        actors = {"dev/serves-mcp": declared, "dev/plain-http": dict(declared, mcp_path=None),
                  "dev/switched-off": dict(declared, standby=False), "dev/unreadable": None,
                  "dev/moved": dict(declared, standby_url="https://dev--renamed.apify.actor")}
        for source_id in actors:
            label = source_id.split("/")[1]
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label, "https://dev--%s.apify.actor" % label,
                                         source="apify", source_id=source_id))
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "elsewhere", source_id="dev/serves-mcp"))  # not Apify's proposal

        def declaration(source_id):
            facts = actors[source_id]
            return facts and {"standby_url": "https://dev--%s.apify.actor" % source_id.split("/")[1], **facts}

        def collect(cand):
            row = intake_gate._review_row(cand)
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": {"http": 401}}, False

        reviewed = []

        def full_review(cand, row, rec, payload):
            reviewed.append(row["name"])
            return {"first": {"verdict": "undecidable"}, "second": {"verdict": "undecidable", "confidence": "low"},
                    "trace": [], "turns": 1, "problem": None, "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate.crawlers, "apify_mcp_declaration", declaration),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        self.assertEqual(sorted(reviewed), ["elsewhere", "moved", "switched-off", "unreadable"])
        self.assertEqual((result["apify"], result["write"], result["refuse"], result["unreachable"]), (2, 1, 1, 4))
        states = {c["address"].split("--")[-1].split(".")[0]: (c["state"], c["verdict"]) for c in self.candidates()}
        self.assertEqual(states["serves-mcp"], ("redirected", "mcp"))  # written at the declared path
        self.assertEqual(states["plain-http"], ("rejected", "not_mcp"))
        self.assertEqual([r["slug"] for r in self.listings("mcp")], ["serves-mcp"])
        (review,) = self.query("SELECT model, verdict, evidence_json FROM agent_reviews")
        self.assertEqual((review["model"], review["verdict"]), ("agent:intake", "mcp"))
        self.assertEqual(json.loads(review["evidence_json"])["APIFY"]["mcp_path"], "/mcp")
        # Refused like any other: the next crawl proposing the Actor is skipped.
        with self.assertRaises(db.IntakeHeld):
            self.propose("mcp", _row("mcp", "plain-http", "https://dev--plain-http.apify.actor",
                                     source="apify", source_id="dev/plain-http"))
        self.assertEqual({c["state"] for c in self.candidates() if "plain-http" in c["address"]}, {"rejected"})

    def test_an_apify_actor_is_written_where_its_build_says_the_mcp_interface_is(self):
        paths = {"at-mcp": "/mcp", "at-sse": "/sse", "at-root": "/", "odd-path": "/mcp?x=1"}

        def root(label):
            return "https://dev--%s.apify.actor" % label

        def crawl(label):  # the Store only ever names the standby root
            return self.propose("mcp", _row("mcp", label, root(label), source="apify", source_id="dev/" + label))

        def declaration(source_id):
            label = source_id.split("/")[1]
            return {"mcp_path": paths[label], "standby_url": root(label), "standby": True, "public": True,
                    "deprecated": False, "build": "b1"}

        def collect(cand):
            row = intake_gate._review_row(cand)
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": {"http": 401}}, False

        for label in paths:
            with self.assertRaises(db.IntakeHeld):
                crawl(label)
        with (patch.object(intake_gate, "collect", collect),
              patch.object(intake_gate.crawlers, "apify_mcp_declaration", declaration),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=2)
        self.assertEqual((result["apify"], result["write"]), (4, 4))
        def where():
            return {r["slug"]: r["endpoint_url"].rstrip("/") for r in self.listings("mcp")}

        self.assertEqual(where(), {"at-mcp": root("at-mcp") + "/mcp", "at-sse": root("at-sse") + "/sse",
                                   "at-root": root("at-root"), "odd-path": root("odd-path")})
        self.assertEqual({c["address"].rstrip("/"): c["state"] for c in self.candidates()},
                         {root("at-mcp"): "redirected", root("at-sse"): "redirected",
                          root("at-root"): "approved", root("odd-path"): "approved"})
        reasons = {c["address"].rstrip("/"): c["reason"] for c in self.candidates()}
        self.assertIn("加这个路径", reasons[root("at-sse")])
        self.assertIn("根地址", reasons[root("odd-path")])
        # Later crawls name the root again: no new candidate, no second listing, no move back.
        written = where()
        for label in paths:
            crawl(label)
        self.assertEqual(where(), written)
        self.assertEqual(len(self.candidates()), 4)

    def test_the_apify_definition_is_read_from_the_latest_build(self):
        builds = {"b1": {"actorDefinition": {"webServerMcpPath": " /mcp ", "usesStandbyMode": True}},
                  "b2": {"actorDefinition": {"usesStandbyMode": True}}, "b3": {}}
        actors = {"dev~mcp": "b1", "dev~http": "b2", "dev~old": "b3", "dev~untagged": None}
        asked = []

        def respond(request):
            asked.append(request.url.path)
            kind, _, key = request.url.path.removeprefix("/v2/").partition("/")
            if kind == "acts" and key in actors:
                tagged = {"latest": {"buildId": actors[key]}} if actors[key] else {"beta": {"buildId": "b1"}}
                return httpx.Response(200, json={"data": {
                    "taggedBuilds": tagged, "isPublic": True, "isDeprecated": False,
                    "actorStandby": {"isEnabled": True},
                    "standbyUrl": "https://%s.apify.actor" % key.replace("~", "--")}})
            if kind == "actor-builds" and key in builds:
                return httpx.Response(200, json={"data": builds[key]})
            return httpx.Response(404, json={"error": {"type": "record-not-found"}})

        real_client = httpx.Client
        with patch.object(intake_gate.crawlers.httpx, "Client",
                          side_effect=lambda **kw: real_client(transport=httpx.MockTransport(respond), **kw)):
            read = intake_gate.crawlers.apify_mcp_declaration
            self.assertEqual(read("dev/mcp"), {"mcp_path": "/mcp", "standby_url": "https://dev--mcp.apify.actor",
                                               "standby": True, "public": True, "deprecated": False, "build": "b1"})
            self.assertIsNone(read("dev/http")["mcp_path"])
            for unreadable in ("dev/old", "dev/untagged", "dev/gone", "dev", "dev/../acts", None):
                self.assertIsNone(read(unreadable), unreadable)
        self.assertNotIn("/v2/acts/dev~..", " ".join(asked))

    def test_a_refusal_needs_both_reviewers(self):
        decide = intake_gate.decide
        self.assertEqual(decide("mcp", {"verdict": "mcp"}, {"verdict": "not_mcp", "confidence": "high"}, None), "manual")
        self.assertEqual(decide("mcp", {"verdict": "not_mcp"}, {"verdict": "not_mcp", "confidence": "medium"}, None),
                         "refuse")
        self.assertEqual(decide("a2a", None, {"verdict": "a2a", "confidence": "high"}, None), "write")
        self.assertEqual(decide("x402", None, {"verdict": "unreachable", "confidence": "high"}, None), "unreachable")
        self.assertEqual(decide("x402", {"verdict": "x402"}, {"verdict": "x402", "confidence": "high"},
                                "address_not_confirmed"), "manual")
        self.assertEqual(decide("mcp", {"verdict": "not_mcp"}, {"verdict": "undecidable", "confidence": "high"}, None),
                         "unreachable")
        self.assertEqual(decide("a2a", {"verdict": "refused"}, {"verdict": "refused", "confidence": "high"}, None),
                         "manual")
        # The first reviewer could not tell, the second looked it up (2027-01-01): certain, it counts as both.
        unsure, no = {"verdict": "undecidable"}, {"verdict": "not_a2a", "confidence": "high"}
        self.assertEqual(decide("a2a", unsure, no, None), "refuse")
        self.assertEqual(decide("a2a", unsure, dict(no, confidence="medium"), None), "unreachable")
        self.assertEqual(decide("a2a", unsure, no, None, parked=True), "unreachable")
        self.assertEqual(decide("x402", unsure, {"verdict": "not_x402", "confidence": "high"}, None), "unreachable")
        self.assertEqual(decide("mcp", {"verdict": "mcp"}, dict(unsure, confidence="medium"), None), "manual")
        self.assertEqual(decide("mcp", unsure, None, None), "manual")  # the second reviewer gave no answer

    def test_nothing_answering_and_no_reviewer_finding_the_service_waits_as_unreachable(self):
        decide = intake_gate.decide
        quiet = "initialize 没有连上（ConnectError）"
        split = ({"verdict": "unreachable"}, {"verdict": "not_x402", "confidence": "medium"})  # 12-17: 17 site roots
        unsure = ({"verdict": "mcp"}, {"verdict": "undecidable", "confidence": "low"})
        found = ({"verdict": "not_mcp"}, {"verdict": "mcp", "confidence": "low"})
        self.assertEqual(decide("x402", *split, None, "没有连上"), "unreachable")
        self.assertEqual(decide("x402", *split, None, None), "unreachable")  # nor where something answers
        self.assertEqual(decide("mcp", *unsure, None, quiet), "unreachable")
        self.assertEqual(decide("mcp", *unsure, None, None), "manual")
        self.assertEqual(decide("mcp", *unsure, "claim_not_in_trace", quiet), "unreachable")
        self.assertEqual(decide("mcp", *found, None, quiet), "manual")  # a person may know the right address
        for label, source in (("split", "fixture"), ("answers", "fixture"), ("asked", "submission")):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label, source=source))
        ids = {c["address"].split("//")[1].split(".")[0]: c["id"] for c in self.candidates()}

        def collect(cand):
            row = intake_gate._review_row(cand)
            init = {"http": 200} if row["name"] == "answers" else {"err": "ConnectError"}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, False

        def full_review(cand, row, rec, payload):
            return {"first": {"verdict": "unreachable"}, "trace": [], "turns": 1, "problem": None,
                    "second": {"verdict": "not_mcp", "confidence": "medium", "reason": "its docs name another path"},
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual((result["unreachable"], result["manual"]), (2, 1))
        cands = {c["id"]: c for c in self.candidates()}
        parked = cands[ids["split"]]
        # kept as "unreachable", the verdict the weekly look without the model goes by; the reviewer's words stay
        self.assertEqual((parked["state"], parked["verdict"]), ("unreachable", "unreachable"))
        self.assertTrue(intake_gate._parked(parked))
        self.assertEqual(parked["reason"], intake_gate.NOTHING_THERE % (quiet, "its docs name another path"))
        self.assertEqual(json.loads(parked["review_json"])["second"]["verdict"], "not_mcp")
        answers = cands[ids["answers"]]
        self.assertEqual((answers["state"], answers["verdict"], answers["reason"]),
                         ("unreachable", "unreachable", intake_gate.UNSETTLED % "its docs name another path"))
        self.assertEqual(cands[ids["asked"]]["state"], "manual")  # submitted: a person looks before it is set aside

    def test_it_is_asked_once_more_before_it_is_set_aside_or_left_for_a_person(self):
        """2026-12-31: a host answering 503 or nothing at the first probe and initialize minutes later was left for a
        person, who asked it once more and listed it."""
        said = {"found": ({"verdict": "undecidable"}, {"verdict": "mcp", "confidence": "high"}),
                "unsure": ({"verdict": "undecidable"}, {"verdict": "undecidable", "confidence": "medium"})}
        for label in ("found-up", "found-silent", "unsure-up", "unsure-walled"):
            with self.assertRaises(db.IntakeHeld):
                self.propose("mcp", _row("mcp", label))
        asked = []

        def collect(cand):
            row = intake_gate._review_row(cand)
            asked.append(row["name"])
            up = row["name"].endswith("-up") and asked.count(row["name"]) == 2
            init = {"http": 200} if up else {"http": 403 if row["name"].startswith("unsure") else 503}
            return row, {"id": cand["id"], "endpoint_url": cand["address"], "init": init}, up

        def full_review(cand, row, rec, payload):
            first, second = said[row["name"].split("-")[0]]
            return {"first": first, "second": second, "trace": [], "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        with (patch.object(intake_gate, "collect", collect), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=1)
        self.assertEqual({name: asked.count(name) for name in asked}, dict.fromkeys(asked, 2))
        self.assertEqual((result["again"], result["write"], result["manual"], result["unreachable"]), (2, 2, 1, 1))
        rows = {c["address"].split("//")[1].split(".")[0]: c for c in self.candidates()}
        self.assertEqual({k: v["state"] for k, v in rows.items()}, {
            "found-up": "approved", "unsure-up": "approved", "found-silent": "manual", "unsure-walled": "unreachable"})
        self.assertEqual(rows["found-up"]["reason"], intake_gate.AGAIN_WRITE)
        kept = json.loads(rows["found-up"]["review_json"])
        self.assertEqual((kept["second"]["verdict"], kept["evidence"]["replies"]["S1"]["http_status"]), ("mcp", 200))

    def test_an_mcp_address_that_is_gone_is_not_written_on_the_model_s_word(self):
        decide = intake_gate.decide
        yes = {"verdict": "mcp", "confidence": "high"}
        self.assertEqual(decide("mcp", {"verdict": "undecidable"}, yes, None, "initialize 回 404，GET 回 404"), "manual")
        self.assertEqual(decide("mcp", {"verdict": "undecidable"}, yes, None, None), "write")
        # x402: the prompt lets a documented endpoint be failing for now
        self.assertEqual(decide("x402", None, {"verdict": "x402", "confidence": "medium"}, None, "没有连上"), "write")
        self.assertEqual(decide("mcp", {"verdict": "not_mcp"}, {"verdict": "not_mcp", "confidence": "high"}, None,
                                "initialize 回 404，GET 回 404"), "refuse")


class RecordedResourceTests(GateTestCase):
    """2026-12-19: sources that name single paid resources are kept one row per site, registered at the site
    root. The review asked the root only, so a site with a free root and no descriptor was refused."""
    NO = {"status": "rejected", "evidence": ["no /.well-known/x402 and no 402 challenge from endpoint"],
          "payment": None, "endpoint_http": {"get": 200}}
    DOWN = {"status": "uncertain", "evidence": ["no x402 evidence; network errors during probe"], "payment": None}
    PAY_TO = "0x" + "aB" * 20

    def paid(self, url, pay_to=PAY_TO):
        return {"status": "verified", "verified_url": url,
                "evidence": ["endpoint %s returns HTTP 402 with payment requirements" % url],
                "payment": {"pay_to": pay_to, "network": "base", "max_amount_usdc": 0.01}}

    def site(self, label, samples, root=None, source="cdp-bazaar", **extra):
        row = _row("x402", label, root or "https://%s.example/" % label, source=source,
                   resource_samples=[{"url": u, "kind": "http"} for u in samples], **extra)
        with self.assertRaises(db.IntakeHeld) as caught:
            self.propose("x402", row)
        return caught.exception.candidate_id, row

    def listed(self, label, url, pay_to=None):
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        _created, listing_id = self.propose("x402", _row("x402", label, url, payment={"pay_to": pay_to}))
        _gate_on()
        return listing_id

    def review(self, answers, said=None, workers=1, fronts=None, trace=()):
        asked, reviewed, self.words_asked = [], [], []

        def verify(url, well_known=None):
            asked.append(url)
            return answers.get(url, self.NO)

        def words(url):  # what the address says about itself in its 402; None: it asks for no payment now
            self.words_asked.append(url)
            return (said or {}).get(url)

        def front(url):  # what its site shows on the front page: one and the same page unless the test says
            return (fronts or {}).get(urlsplit(url).hostname, "200 title the same site")

        def full_review(cand, row, rec, payload):
            reviewed.append((cand["address"], rec.get("recorded"), "RECORDED" in payload))
            no = {"verdict": "not_x402", "confidence": "high"}
            return {"first": no, "second": no, "trace": list(trace), "turns": 1, "problem": None,
                    "usage": {"prompt_tokens": 50, "completion_tokens": 5}}

        with (patch.object(intake_gate.ar, "_verify", verify), patch.object(intake_gate, "full_review", full_review),
              patch.object(intake_gate, "_said", words), patch.object(intake_gate, "_front", front),
              patch.object(intake_gate, "address_facts", return_value={"host": "x"}),
              patch.object(intake_gate.ar, "config", return_value=("", "", "test-model"))):
            result = intake_gate.run(limit=10, workers=workers)
        return result, asked, reviewed

    def candidate(self, label):
        return next(c for c in self.candidates() if "//%s." % label in c["address"])

    def test_a_site_registered_at_its_free_root_is_written_at_the_paid_resource_its_source_recorded(self):
        first, paid = "https://shop.example/v1/first", "https://www.shop.example/v1/pay"
        cid, row = self.site("shop", [
            "https://shop.example", "https://shop.example/v1/score/{address}", "https://elsewhere.example/v1/pay",
            "http://10.0.0.2/v1/pay", first, first, paid, "https://shop.example/v1/never-reached"])
        result, asked, reviewed = self.review({paid: self.paid(paid)})
        # The root once; then the site's own recorded resources in the source's order, up to the one that pays.
        self.assertEqual(asked, ["https://shop.example/", first, paid])
        self.assertEqual(reviewed, [])
        self.assertEqual((result["confirmed"], result["recorded"], result["write"], result.get("tokens_in", 0)),
                         (1, 1, 1, 0))
        (listing,) = self.listings("x402")
        self.assertEqual(listing["url"], paid)
        (cand,) = self.candidates()
        self.assertEqual((cand["state"], cand["listing_id"], cand["verdict"]), ("redirected", listing["id"], "x402"))
        self.assertEqual(cand["reason"], intake_gate.RECORDED_WRITE % paid)
        kept = json.loads(cand["review_json"])["evidence"]
        self.assertEqual(kept["VERIFIER"]["status"], "rejected")  # what the registered address showed stays on record
        self.assertEqual([a["url"] for a in kept["RECORDED"]["asked"]], [first, paid])
        self.assertEqual(kept["RECORDED"]["address"], paid)
        self.assertEqual(kept["RECORDED"]["payment"], {"pay_to": self.PAY_TO, "network": "base", "max_amount_usdc": 0.01})
        self.assertEqual(self.probed, [{"x402": [listing["id"]], "mcp": [], "a2a": []}])
        # The source names the root again every night: no second candidate, no second listing, no move back.
        created, landed = self.propose("x402", dict(row))
        self.assertEqual((created, landed), (False, listing["id"]))
        self.assertEqual([r["url"] for r in self.listings("x402")], [paid])
        self.assertEqual(len(self.candidates()), 1)

    def test_when_no_recorded_resource_pays_the_reviewers_decide_as_before(self):
        urls = ["https://quiet.example/v1/%d" % n for n in range(5)]
        self.site("quiet", urls)
        self.site("gone", ["https://gone.example/v1/a", "https://gone.example/v1/b"])
        result, asked, reviewed = self.review({"https://gone.example/v1/a": self.DOWN})
        # At most three are asked; a resource whose host no longer answers ends the asking.
        self.assertEqual(sorted(asked), sorted(["https://quiet.example/", "https://gone.example/",
                                                "https://gone.example/v1/a"] + urls[:intake_gate.RECORDED_MAX]))
        self.assertEqual(sorted(r[0] for r in reviewed), ["https://gone.example/", "https://quiet.example/"])
        # The reviewers read what they read before: the resources asked are not added to their evidence.
        self.assertEqual({r[2] for r in reviewed}, {False})
        self.assertEqual({r[1]["address"] for r in reviewed}, {None})
        self.assertEqual((result.get("recorded", 0), result["refuse"]), (0, 2))
        self.assertEqual(self.listings("x402"), [])

    def test_a_site_is_written_at_the_paid_address_the_reviewer_came_across(self):
        """2027-01-01: 57 sites were refused although the second reviewer's own probe had read a valid 402 there."""
        def seen(url, **result):
            return {"id": "T1", "tool": "probe_x402", "url": url, "result": result}

        paid = "https://shop.example/v1/pay"
        trace = [seen("https://shop.example/", status="rejected"),
                 {"id": "T2", "tool": "fetch_page", "url": "https://shop.example/docs", "result": {"status": 200}},
                 seen("https://elsewhere.example/v1/pay", status="verified", verified_url="https://elsewhere.example/v1/pay"),
                 seen("https://shop.example/v1/free", status="uncertain", verified_url=None),
                 seen(paid, status="verified", verified_url=paid),
                 seen("https://gone.example/v1/pay", status="verified", verified_url="https://gone.example/v1/pay")]
        self.site("shop", [])
        self.site("gone", [])   # asked again by the verifier, its address does not confirm
        result, asked, _reviewed = self.review({paid: self.paid(paid)}, trace=trace)
        self.assertEqual(sorted(asked), ["https://gone.example/", "https://gone.example/v1/pay", "https://shop.example/", paid])
        self.assertEqual((result["found"], result["write"], result["unreachable"], result["tokens_in"]), (1, 1, 1, 100))
        (listing,) = self.listings("x402")
        cand = self.candidate("shop")
        self.assertEqual((listing["url"], cand["state"], cand["listing_id"], cand["reason"], cand["tokens_in"]),
                         (paid, "redirected", listing["id"], intake_gate.FOUND_WRITE % paid, 50))
        kept = json.loads(cand["review_json"])
        self.assertEqual((kept["second"]["verdict"], len(kept["trace"])), ("not_x402", 6))   # what was said stays on record
        self.assertEqual(kept["evidence"]["FOUND"]["address"], paid)
        self.assertEqual(self.candidate("gone")["state"], "unreachable")   # not turned down for good
        # nobody is asked about it again, and a second site address is not listed beside it
        self.assertEqual(self.propose("x402", _row("x402", "shop", "https://shop.example/", source="cdp-bazaar")),
                         (False, listing["id"]))

    def test_a_paid_address_that_checks_its_input_keeps_the_seller_s_example(self):
        """The verifier's empty request never reaches such a 402: the reviewer's input did, and the 402 names an
        example. It is kept with the listing, for the daily checks, when it gets a quote as well."""
        url, example, sent = "https://shop.example/v1/scan", {"files": ["a.py"]}, []
        terms = {"x402Version": 2, "resource": {"url": url}, "accepts": [
            {"scheme": "exact", "network": "eip155:8453", "amount": "20000", "payTo": self.PAY_TO,
             "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "maxTimeoutSeconds": 60}],
            "extensions": {"bazaar": {"info": {"input": {
                "type": "http", "method": "POST", "bodyType": "json", "body": example}}, "schema": {"type": "object"}}}}
        quotes = [True]

        def handle(request):
            body = json.loads(request.content)
            sent.append(body)
            ok = body.get("files") and (quotes[0] or body != example)
            return httpx.Response(402 if ok else 400, json=terms if ok else {"error": "files: required"}, request=request)

        trace = [{"id": "T1", "tool": "probe_x402", "url": url, "body": {"files": ["x"]}, "result": {"http": 402, "x402_valid": True}}]
        self.site("shop", [])
        with patch.object(intake_gate.public_http, "client",
                          side_effect=lambda **kw: httpx.Client(transport=httpx.MockTransport(handle), **kw)):
            quotes[0] = False   # its own example is refused: the daily checks could not read the price
            self.assertEqual(intake_gate._quoted_with_example(url, {"files": ["x"]})[0], None)
            quotes[0] = True
            del sent[:]
            result, _asked, _reviewed = self.review({}, trace=trace)
        self.assertEqual(sent, [{"files": ["x"]}, example])
        self.assertEqual((result["found"], result["write"]), (1, 1))
        (listing,) = self.query("SELECT url, declared, payment FROM services")
        self.assertEqual(listing["url"], url)
        self.assertEqual(json.loads(listing["declared"])[url]["decl"]["body"], example)
        self.assertEqual(json.loads(listing["payment"])["pay_to"], self.PAY_TO)

    def test_a_site_refused_a_month_ago_is_asked_without_the_reviewers(self):
        paid = "https://found.example/v1/pay"
        kept = {"second": {"verdict": "not_x402", "reason": "a free page"}, "trace": [
            {"id": "T1", "tool": "probe_x402", "url": paid, "result": {"status": "verified", "verified_url": paid}}]}
        for label in ("sells", "found", "free"):
            cid, _row_ = self.site(label, [])
            intake_gate.refuse_candidate(cid, "not_x402", "根地址是免费网页", kept if label == "found" else {}, {})
            with db.writer() as conn:   # what intake_hold does when a crawl names it again
                conn.execute("UPDATE intake_candidates SET state='pending' WHERE id=?", (cid,))
        own = "https://sells.example/"
        for attempt in (1, 2):
            result, _asked, reviewed = self.review({own: self.paid(own), paid: self.paid(paid, pay_to="0x" + "cD" * 20)})
            self.assertEqual((reviewed, result.get("tokens_in", 0), result["still_refused"]), ([], 0, 1))
            self.assertEqual({label: self.candidate(label)["state"] for label in ("sells", "found", "free")},
                             {"sells": "approved", "found": "redirected", "free": "rejected"})
            free = self.candidate("free")
            self.assertEqual((free["verdict"], free["reason"]), ("not_x402", intake_gate.STILL_REFUSED + "根地址是免费网页"))
            with db.writer() as conn:
                conn.execute("UPDATE intake_candidates SET state='pending' WHERE id=?", (free["id"],))
        self.assertEqual({r["url"] for r in self.listings("x402")}, {own, paid})
        self.assertEqual(json.loads(self.candidate("found")["review_json"])["second"]["reason"], "a free page")

    def test_what_is_not_asked_at_its_recorded_resources(self):
        paid = "https://%s.example/v1/pay"
        self.listed("has-one-listed", "https://has-one.example/v1/other")
        self.site("has-one", [paid % "has-one"])            # the site already has an x402 listing
        self.site("no-answer", [paid % "no-answer"])        # the first probe did not reach the host
        self.site("no-samples", [])
        result, asked, reviewed = self.review({
            "https://no-answer.example/": self.DOWN, **{paid % n: self.paid(paid % n) for n in ("has-one", "no-answer")}})
        self.assertEqual(sorted(asked), ["https://has-one.example/", "https://no-answer.example/",
                                         "https://no-samples.example/"])
        self.assertEqual({r[1] for r in reviewed}, {None})
        self.assertEqual(result.get("recorded", 0), 0)
        # A candidate that moves a listed entry to another address is the reviewers' to judge, and a
        # submission is listed by its own approval, which also writes to the submitter.
        cand = next(c for c in self.candidates() if "no-answer" in c["address"])
        row = intake_gate._review_row(cand)
        with patch.object(intake_gate.ar, "_verify", return_value=self.paid(paid % "no-answer")) as verify:
            self.assertIsNone(intake_gate.recorded_resource(dict(cand, listing_id=7), row, {"verify": self.NO}))
            self.assertIsNone(intake_gate.recorded_resource(dict(cand, source="submission"), row, {"verify": self.NO}))
            verify.assert_not_called()
            found = intake_gate.recorded_resource(cand, row, {"verify": self.NO})
        self.assertEqual(found["address"], paid % "no-answer")

    def test_the_same_business_on_another_host_is_listed_once_a_different_business_separately(self):
        paid = "https://%s.example/verify"
        first = self.listed("pkg-check", paid % "pkg-check", pay_to=self.PAY_TO.lower())
        self.site("token-check", [paid % "token-check"])  # the same seller sells something else at /verify
        self.site("pkg-mirror", [paid % "pkg-mirror"])    # and the same thing under another host name
        self.site("de-market", [paid % "de-market"])      # and one template for the data of each country
        self.site("ch-market", [paid % "ch-market"])
        # Three sites of one seller sell the same prepaid credits at the same path in the same words.
        credits = "https://%s.example/credits/buy"
        self.listed("lookup", credits % "lookup", pay_to=self.PAY_TO)
        self.site("extract", [credits % "extract"])
        # One hosting account: a clock at /now on host after host, each paid to an address of its own.
        clock = "https://%s.%s.workers.dev/now"
        farm = self.listed("clock-a", clock % ("clock-a", "acct"), pay_to="0x" + "11" * 20)
        self.site("clock-b", [clock % ("clock-b", "acct")], root="https://clock-b.acct.workers.dev/")
        self.site("ruler", [clock % ("ruler", "acct")], root="https://ruler.acct.workers.dev/")
        self.site("clock-c", [clock % ("clock-c", "other")], root="https://clock-c.other.workers.dev/")
        # A platform's domain is not one seller: two unrelated apps, the same path and the same template words.
        rail = "https://%s.up.railway.app/check"
        self.listed("rail-a", rail % "rail-a", pay_to="0x" + "44" * 20)
        self.site("rail-b", [rail % "rail-b"], root="https://rail-b.up.railway.app/")
        payees = {"clock-b": "22", "ruler": "33", "clock-c": "55", "rail-b": "66"}
        answers = {paid % n: self.paid(paid % n) for n in ("token-check", "pkg-mirror", "de-market", "ch-market")}
        answers[credits % "extract"] = self.paid(credits % "extract")
        for label, account in (("clock-b", "acct"), ("ruler", "acct"), ("clock-c", "other")):
            url = clock % (label, account)
            answers[url] = self.paid(url, pay_to="0x" + payees[label] * 20)
        answers[rail % "rail-b"] = self.paid(rail % "rail-b", pay_to="0x" + payees["rail-b"] * 20)
        result, asked, reviewed = self.review(answers, {
            paid % "pkg-check": "Checks a package name.", paid % "token-check": "Checks a token contract.",
            paid % "pkg-mirror": "Checks a  PACKAGE name. ",
            paid % "de-market": "One paid call on de-market.example: its own record.",
            paid % "ch-market": "One paid call on ch-market.example: its own record.",
            clock % ("clock-a", "acct"): "The time in any zone.", clock % ("clock-b", "acct"): "The time in any zone.",
            clock % ("ruler", "acct"): "Converts units.", clock % ("clock-c", "other"): "The time in any zone.",
            rail % "rail-a": "Paid API call", rail % "rail-b": "Paid API call",
            credits % "lookup": "Prepaid credits for every endpoint.", credits % "extract": "Prepaid credits for every endpoint."},
            fronts={"lookup.example": "200 title domain lookup", "extract.example": "200 title web extract"})
        # Decided by what each address says of itself in its 402 and what its site shows on the front page;
        # nobody is asked whether a site root is x402.
        self.assertEqual(reviewed, [])
        self.assertEqual((result["confirmed"], result["recorded"], result["write"], result["same_business"],
                          result["refuse"], result.get("tokens_in", 0)), (9, 7, 7, 2, 2, 0))
        self.assertEqual(sorted(r["url"] for r in self.listings("x402")), sorted([
            paid % "pkg-check", clock % ("clock-a", "acct"), rail % "rail-a", credits % "lookup", paid % "token-check",
            paid % "de-market", paid % "ch-market",  # what differs is the host each names: what it sells
            credits % "extract",                     # the same words at one address, another site
            clock % ("ruler", "acct"), clock % ("clock-c", "other"), rail % "rail-b"]))
        mirror, copy = self.candidate("pkg-mirror"), self.candidate("clock-b")
        self.assertEqual([(c["state"], c["verdict"], c["listing_id"]) for c in (mirror, copy)],
                         [("rejected", "same_business", None)] * 2)
        self.assertEqual(mirror["reason"], intake_gate.SAME_BUSINESS % (first, paid % "pkg-check", intake_gate.PAID_ALIKE))
        self.assertEqual(copy["reason"],
                         intake_gate.SAME_BUSINESS % (farm, clock % ("clock-a", "acct"), intake_gate.SAME_DOMAIN))
        kept = json.loads(mirror["review_json"])["evidence"]
        self.assertEqual(kept["BUSINESS"], {
            "same": first, "url": paid % "pkg-check", "how": intake_gate.PAID_ALIKE,
            "compared": [[first, "same words, same front page"]], "address": paid % "pkg-mirror",
            "payment": {"pay_to": self.PAY_TO, "network": "base", "max_amount_usdc": 0.01}})
        self.assertEqual(kept["RECORDED"]["address"], paid % "pkg-mirror")
        # What was compared stays with the ones that were listed, too.
        other = json.loads(self.candidate("extract")["review_json"])["evidence"]["BUSINESS"]
        self.assertEqual((other["same"], [seen for _id, seen in other["compared"]]), (None, ["same words, another front page"]))
        # Under the platform's domain nothing was compared: the two apps have nothing in common but the platform.
        self.assertFalse([u for u in self.words_asked if "railway" in u])
        # The source names the refused site again every night: it stays refused and is not asked again.
        self.site("pkg-mirror", [paid % "pkg-mirror"])
        again = self.review(answers)
        self.assertEqual((again[0]["selected"], again[1], self.candidate("pkg-mirror")["state"]), (0, [], "rejected"))

    def test_another_deployment_is_compared_with_the_resources_of_the_listing_too(self):
        """2027-01-01: one service on 21 more hosts, each registered at its front page; its listing stands at another
        of its paid addresses."""
        def at(host, path):
            return "https://%s.example%s" % (host, path)

        first = self.listed("kit", at("kit", "/v1/audit"), pay_to=self.PAY_TO)
        with db.writer() as conn:
            conn.execute("UPDATE services SET resource_samples=? WHERE id=?", (json.dumps(
                [{"url": at("kit", "/v1/audit")}, {"url": at("kit", "/v1/preflight")}]), first))
        answers, words = {}, {at("kit", "/v1/preflight"): "Checks a payment first."}
        for label in ("kit-2", "shop"):   # verified at the front page, through the descriptor of the site
            self.site(label, [])
            answers[at(label, "/")] = dict(self.paid(at(label, "/v1/preflight")), endpoint_http={"get": 200})
            words[at(label, "/v1/preflight")] = "Checks a payment first."
        result, _asked, _reviewed = self.review(answers, words, fronts={"shop.example": "200 title a shop"})
        self.assertEqual((result["write"], result["same_business"]), (1, 1))
        self.assertEqual({r["url"] for r in self.listings("x402")}, {at("kit", "/v1/audit"), at("shop", "/")})
        copy = self.candidate("kit-2")
        self.assertEqual((copy["state"], copy["reason"]), ("rejected", intake_gate.SAME_BUSINESS % (
            first, at("kit", "/v1/preflight"), intake_gate.PAID_ALIKE)))

    def test_where_it_cannot_be_seen_to_be_the_same_business_it_is_listed(self):
        run, go, be = "https://%s.example/v1/run", "https://%s.example/v1/go", "https://%s.example/v1/be"
        stopped = self.listed("stopped", run % "stopped", pay_to=self.PAY_TO)
        self.site("started", [run % "started"])
        wordless = self.listed("wordless", go % "wordless", pay_to=self.PAY_TO)
        self.site("worded", [go % "worded"])
        self.listed("stated", be % "stated", pay_to=self.PAY_TO)
        self.site("mute", [be % "mute"])
        hidden = self.listed("hidden", "https://hidden.example/v1/see", pay_to=self.PAY_TO)
        self.site("shown", ["https://shown.example/v1/see"])
        proposed = [run % "started", go % "worded", be % "mute", "https://shown.example/v1/see"]
        result, asked, reviewed = self.review(
            {url: self.paid(url) for url in proposed},
            {run % "started": "Runs a job.",                                # the listed one asks for no payment now
             go % "wordless": "", go % "worded": "Goes somewhere.",        # the listed one describes nothing
             be % "stated": "Is something.", be % "mute": "",              # the proposed one describes nothing
             "https://hidden.example/v1/see": "Sees.", "https://shown.example/v1/see": "Sees."},
            fronts={"hidden.example": None})                               # the same words; one front page unreadable
        self.assertEqual(reviewed, [])
        self.assertEqual((result["write"], result.get("manual", 0), result.get("same_business", 0)), (4, 0, 0))
        listed = [r["url"] for r in self.listings("x402")]
        self.assertEqual((len(listed), set(proposed) - set(listed)), (8, set()))
        compared = {label: json.loads(self.candidate(label)["review_json"])["evidence"]["BUSINESS"]["compared"]
                    for label in ("started", "worded", "mute", "shown")}
        self.assertEqual(compared, {
            "started": [[stopped, "asks for no payment now"]],
            "worded": [[wordless, "states no description in its 402"]],
            "mute": [[None, "this address states no description in its 402"]],
            "shown": [[hidden, "same words, a front page that cannot be read"]]})

    def test_words_that_name_nothing_and_another_offer_do_not_show_the_same_business(self):
        # 12-20: two search services of one seller at /batch, 0.01 and 0.003 USDC a call, both describe
        # themselves as "Protected resource"; one chat service on two hosts, one taking payment on Solana only.
        batch, chat, tool = "https://%s.example/batch", "https://%s.example/v1/chat", "https://%s.example/v1/tool"

        def listed(label, url, **terms):
            listing_id = self.listed(label, url, pay_to=self.PAY_TO)
            with db.writer() as conn:
                conn.execute("UPDATE services SET payment=? WHERE id=?",
                             (json.dumps(dict({"pay_to": self.PAY_TO}, **terms)), listing_id))
            return listing_id

        search = listed("search", batch % "search", network="base", max_amount_usdc=0.01)
        base = listed("on-base", chat % "on-base", network="eip155:8453", max_amount_usdc=0.02,
                      accepts=[{"network": "eip155:8453"}, {"network": "solana"}])
        cheap = listed("priced", tool % "priced", network="base", max_amount_usdc=0.001)
        same = listed("mirrored", "https://mirrored.example/v1/same", network="eip155:8453", max_amount_usdc=0.01)
        self.site("cheap-search", [batch % "cheap-search"])
        self.site("on-solana", [chat % "on-solana"])
        self.site("dearer", [tool % "dearer"])
        self.site("mirror", ["https://mirror.example/v1/same"])
        answers = {batch % "cheap-search": self.paid(batch % "cheap-search"),
                   chat % "on-solana": dict(self.paid(chat % "on-solana"), payment={
                       "pay_to": self.PAY_TO, "network": "solana", "max_amount_usdc": 0.02}),
                   tool % "dearer": dict(self.paid(tool % "dearer"), payment={
                       "pay_to": self.PAY_TO, "network": "base", "max_amount_usdc": 0.003}),
                   "https://mirror.example/v1/same": self.paid("https://mirror.example/v1/same")}
        words = {batch % "search": "Protected resource", batch % "cheap-search": "Protected resource",
                 chat % "on-base": "Chat completions.", chat % "on-solana": "Chat completions.",
                 tool % "priced": "Remaps a key.", tool % "dearer": "Remaps a key.",
                 "https://mirrored.example/v1/same": "The same thing.", "https://mirror.example/v1/same": "The same thing."}
        result, _asked, reviewed = self.review(answers, words)
        self.assertEqual((result["write"], result["same_business"], reviewed), (3, 1, []))
        compared = {label: json.loads(self.candidate(label)["review_json"])["evidence"]["BUSINESS"]["compared"]
                    for label in ("cheap-search", "on-solana", "dearer", "mirror")}
        self.assertEqual(compared, {
            "cheap-search": [[None, "this address's 402 says only that payment is asked"]],
            "on-solana": [[base, "another price or another payment network"]],
            "dearer": [[cheap, "another price or another payment network"]],
            "mirror": [[same, "same words, same front page"]]})
        # The twin of another offer is not asked for its words at all.
        self.assertNotIn(chat % "on-base", self.words_asked)
        self.assertNotIn(tool % "priced", self.words_asked)
        self.assertEqual(search, min(r["id"] for r in self.listings("x402")))
        for stock in ("You must pay", "Payment required", "Payment of 0.010000 USDC on Base to 0x" + "ab" * 20,
                      "Paid API call", "x402 payment required for this resource"):
            self.assertTrue(intake_gate._names_nothing(intake_gate._words(stock)), stock)
        for names in ("Receipted URL extract", "pro_wallet_report: $0.005 per call", "Sees.", "天气查询"):
            self.assertFalse(intake_gate._names_nothing(intake_gate._words(names)), names)
        # What either side leaves out is not compared: a listing whose stored terms name no network or amount.
        self.assertFalse(intake_gate._another_offer({"network": "base", "max_amount_usdc": 0.01}, '{"pay_to": "0x1"}'))
        self.assertFalse(intake_gate._another_offer({"network": "base", "max_amount_usdc": 0.01},
                                                    {"networks": ["eip155:8453"], "max_amount_usdc": 0.01}))
        self.assertTrue(intake_gate._another_offer({"network": "base"}, {"network": "solana"}))
        self.assertTrue(intake_gate._another_offer({"max_amount_usdc": 0.01}, {"max_amount_usdc": 0.003}))

    def test_a_proposal_registered_at_its_paid_address_is_compared_too_a_submission_and_a_move_are_not(self):
        paid = "https://%s.example/v1/pay"
        first = self.listed("first-host", paid % "first-host", pay_to=self.PAY_TO)
        self.site("at-its-address", [], root=paid % "at-its-address")
        result, asked, reviewed = self.review({paid % "at-its-address": self.paid(paid % "at-its-address")},
                                              {paid % "first-host": "Pays out.", paid % "at-its-address": "Pays out."})
        self.assertEqual((asked, reviewed), ([paid % "at-its-address"], []))
        self.assertEqual((result["confirmed"], result["same_business"], result.get("write", 0)), (1, 1, 0))
        cand = self.candidate("at-its-address")
        self.assertEqual((cand["state"], cand["verdict"]), ("rejected", "same_business"))
        self.assertTrue(cand["reason"].startswith("不重复收录：同一个业务已按 #%d 收录" % first))
        # A submission is listed by its own approval, which writes to the submitter, and a proposal that moves a
        # listed entry is that entry: neither is placed or compared here.
        row = intake_gate._review_row(cand)
        for exempt in (dict(cand, listing_id=7), dict(cand, source="submission")):
            rec = {"verify": self.paid(paid % "at-its-address")}
            self.assertTrue(intake_gate._place(exempt, row, rec, True))
            self.assertNotIn("place", rec)
        rec = {"verify": self.paid(paid % "at-its-address")}
        self.assertTrue(intake_gate._place(cand, row, rec, True))
        self.assertEqual((rec["place"]["paid"], rec["place"]["address"]), (paid % "at-its-address", None))

    def test_copies_proposed_in_one_run_are_compared_with_each_other(self):
        paid = "https://copy-%d.example/v1/pay"
        for n in range(4):
            self.site("copy-%d" % n, [paid % n])
        result, asked, reviewed = self.review({paid % n: self.paid(paid % n) for n in range(4)},
                                              {paid % n: "The same thing." for n in range(4)},
                                              workers=4)
        # None was listed when the run began. The first one written keeps the payee the verifier read (its
        # source names none), which is how the other three are found to be the same seller.
        self.assertEqual((result["write"], result["same_business"], reviewed), (1, 3, []))
        (listing,) = self.listings("x402")
        self.assertEqual(json.loads(listing["payment"])["pay_to"], self.PAY_TO)
        self.assertEqual(sorted(c["state"] for c in self.candidates()), ["redirected"] + ["rejected"] * 3)

    def test_the_payee_the_verifier_read_is_kept_with_the_listing_unless_the_source_names_one(self):
        own = "0x" + "99" * 20
        self.site("silent-source", ["https://silent-source.example/v1/a"])
        self.site("naming-source", ["https://naming-source.example/v1/b"], payment={"pay_to": own, "network": "base"})
        self.site("at-its-address", [], root="https://at-its-address.example/v1/c")
        self.review({url: self.paid(url) for url in (
            "https://silent-source.example/v1/a", "https://naming-source.example/v1/b",
            "https://at-its-address.example/v1/c")})
        stored = {r["slug"]: json.loads(r["payment"]) for r in self.listings("x402")}
        self.assertEqual({slug: payment["pay_to"] for slug, payment in stored.items()},
                         {"silent-source": self.PAY_TO, "naming-source": own, "at-its-address": self.PAY_TO})
        self.assertEqual(stored["silent-source"], self.paid("x")["payment"])  # the terms as the daily pass keeps them

    def test_a_site_verified_through_its_descriptor_is_written_where_it_is_paid_when_its_own_address_fails(self):
        cases = {"dead-root": {"get": 404, "post": 404}, "refusing-root": {"get": 406},
                 "page-root": {"get": 200}, "post-only-root": {"get": 405, "post": 400},
                 "login-root": {"get": 401}, "template-root": {"get": 404, "post": 404}}
        answers, payees = {}, {}
        for label, http in cases.items():  # six sellers: none is compared with another
            root, payees[label] = "https://%s.example/" % label, "0x" + "%02x" % (0xA0 + len(payees)) * 20
            self.site(label, [], root=root)
            paid = "https://%s.example/v1/score/{address}" if label == "template-root" else "https://%s.example/v1/pay"
            answers[root] = dict(self.paid(paid % label, pay_to=payees[label]), endpoint_http=http)
        result, asked, reviewed = self.review(answers)
        self.assertEqual((sorted(asked), reviewed, self.words_asked), (sorted(answers), [], []))
        # The health check asks the listing's own address: a listing at a root that answers 404 or 406 reads as
        # failing from its first probe. An address that wants input, a login or another method is in service,
        # and a listing cannot sit at a URL template.
        self.assertEqual({r["slug"]: r["url"] for r in self.listings("x402")}, {
            "dead-root": "https://dead-root.example/v1/pay", "refusing-root": "https://refusing-root.example/v1/pay",
            "page-root": "https://page-root.example/", "post-only-root": "https://post-only-root.example/",
            "login-root": "https://login-root.example/", "template-root": "https://template-root.example/"})
        self.assertEqual((result["confirmed"], result["descriptor"], result["write"], result.get("recorded", 0)),
                         (6, 2, 6, 0))
        dead, page = self.candidate("dead-root"), self.candidate("page-root")
        self.assertEqual((dead["state"], dead["reason"]),
                         ("redirected", intake_gate.DESCRIPTOR_WRITE % (404, "https://dead-root.example/v1/pay")))
        self.assertEqual(json.loads(dead["review_json"])["evidence"]["PLACED"], {
            "address": "https://dead-root.example/v1/pay", "registered_get": 404,
            "payment": {"pay_to": payees["dead-root"], "network": "base", "max_amount_usdc": 0.01}})
        self.assertEqual((page["state"], page["reason"]), ("approved", "目录自己的探测已确认"))
        self.assertNotIn("PLACED", json.loads(page["review_json"])["evidence"])

    def test_another_address_of_a_listed_site_is_recorded_on_its_listing_not_listed_twice(self):
        # 12-20: a source registers another address of a site whose seller is listed. It was written as a second
        # listing of the site; a person's submission and the daily pass's own find already joined the first.
        listed, other = "https://shop.example/v1/pay", "https://shop.example/v1/other"
        first = self.listed("shop-listed", listed, pay_to=self.PAY_TO)
        cid, row = self.site("shop-other", [], root=other, description="Other things the shop sells")
        result, asked, reviewed = self.review({other: self.paid(other)}, {listed: "Pays.", other: "Pays."})
        self.assertEqual((asked, reviewed, self.words_asked), ([other], [], []))  # not compared with other hosts
        self.assertEqual((result["confirmed"], result["same_site"], result["join"], result.get("write", 0)), (1, 1, 1, 0))
        (listing,) = self.listings("x402")
        self.assertEqual((listing["id"], listing["url"], listing["x402_ok"]), (first, listed, 1))
        # The address is one of the listing's resources now, and what the proposal says of it is in the
        # listing's search text.
        self.assertEqual(json.loads(listing["resource_samples"]),
                         [{"url": listed, "kind": "x402-resource"}, {"url": other, "kind": "x402-resource"}])
        self.assertEqual(listing["resource_count"], 2)
        self.assertEqual(listing["resources_text"], "v1 other | shop-other Other things the shop sells")
        day = self.query("SELECT * FROM internal_notices WHERE category='intake_review'")[0]
        self.assertIn("写库 0，并入同站已有条目 1，", day["summary"])
        self.assertEqual([json.loads(day["data_json"])[key] for key in ("written", "joined")], [0, 1])
        cand = next(c for c in self.candidates() if c["id"] == cid)
        self.assertEqual((cand["state"], cand["listing_id"], cand["verdict"]), ("redirected", first, "x402"))
        self.assertEqual(cand["reason"], intake_gate.SAME_SITE % (first, listed))
        self.assertEqual(json.loads(cand["review_json"])["evidence"]["SITE"], {
            "listing": first, "listed_at": listed, "address": other,
            "payment": {"pay_to": self.PAY_TO, "network": "base", "max_amount_usdc": 0.01}})
        self.assertEqual(self.probed, [])                                     # nothing was written to probe
        sources = {r["source"] for r in self.query("SELECT source FROM listing_sources WHERE kind='x402' AND listing_id=%d" % first)}
        self.assertIn("cdp-bazaar", sources)                                  # its source vouches for the listing
        # The source names the address again every night: it lands on the listing, nothing is queued or written.
        self.assertEqual(self.propose("x402", dict(row)), (False, first))
        self.assertEqual((len(self.listings("x402")), len(self.candidates())), (1, 1))

    def test_what_the_listing_of_the_site_does_not_say_of_itself_the_proposal_tells(self):
        """2027-01-01: aecagents.si came first from a source that knows hosts only, then from one with its name."""
        listed, other = "https://shop.example/v1/pay", "https://shop.example/v1/other"
        first = self.listed("shop-listed", listed, pay_to=self.PAY_TO)
        for name, description, want in (
                ("shop.example", "x402 provider shop.example (discovery lead: x402lint)", ("The Shop", "Sells things.")),
                ("Shop & Co", "Real words.", ("Shop & Co", "Real words."))):
            with self.subTest(name=name):
                with db.writer() as conn:
                    conn.execute("DELETE FROM intake_candidates")
                    conn.execute("UPDATE services SET name=?, description=? WHERE id=?", (name, description, first))
                self.site("shop-of-%s" % name, [], root=other, name="The Shop", description="Sells things.")
                result, _asked, _reviewed = self.review({other: self.paid(other)})
                self.assertEqual(result["join"], 1)
                (listing,) = self.listings("x402")
                self.assertEqual((listing["name"], listing["description"]), want)

    def test_a_listed_address_under_the_other_scheme_is_not_another_listing_nor_another_resource(self):
        listed, other = "https://shop.example/v1/pay", "http://shop.example/v1/pay"
        first = self.listed("shop-listed", listed, pay_to=self.PAY_TO)
        self.site("shop-plain", [], root=other)
        result, _asked, _reviewed = self.review({other: self.paid(other)})
        self.assertEqual((result["same_site"], result["join"], result.get("write", 0)), (1, 1, 0))
        (listing,) = self.listings("x402")
        self.assertEqual((listing["id"], listing["url"], listing["resource_samples"]), (first, listed, None))

    def test_a_listing_that_went_away_while_the_proposal_was_placed_leaves_it_for_the_next_run(self):
        listed, other = "https://shop.example/v1/pay", "https://shop.example/v1/other"
        self.listed("shop-listed", listed, pay_to=self.PAY_TO)
        cid, _row = self.site("shop-other", [], root=other)
        found = intake_gate.site_listing

        def taken_off_meanwhile(cand, place):
            site = found(cand, place)
            with db.writer() as conn:
                conn.execute("DELETE FROM services WHERE id=?", (site["id"],))
            return site

        with patch.object(intake_gate, "site_listing", taken_off_meanwhile):
            result, _asked, _reviewed = self.review({other: self.paid(other)})
        self.assertEqual((result["same_site"], result["errors"], result.get("join", 0), result.get("write", 0)), (1, 1, 0, 0))
        cand = next(c for c in self.candidates() if c["id"] == cid)
        self.assertEqual((cand["state"], cand["listing_id"], self.listings("x402")), ("pending", None, []))
        # The next run finds no listing on the site and writes the proposal as one.
        result, _asked, _reviewed = self.review({other: self.paid(other)})
        self.assertEqual((result["write"], [r["url"] for r in self.listings("x402")]), (1, [other]))

    def test_addresses_of_one_new_site_proposed_in_one_run_become_one_listing(self):
        urls = ["https://fresh.example/v1/%s" % name for name in ("a", "b", "c")]
        for n, url in enumerate(urls):
            self.site("fresh-%d" % n, [], root=url)
        result, _asked, reviewed = self.review({url: self.paid(url) for url in urls}, workers=3)
        self.assertEqual((result["write"], result["same_site"], reviewed), (1, 2, []))
        (listing,) = self.listings("x402")
        self.assertEqual({c["listing_id"] for c in self.candidates()}, {listing["id"]})
        self.assertEqual(sorted(c["state"] for c in self.candidates()), ["approved", "redirected", "redirected"])

    def test_what_is_still_listed_on_its_own_on_a_site_that_has_a_listing(self):
        other_payee, paid = "0x" + "77" * 20, "https://%s.example/v1/new"
        # Paid to another address than the site's listing; a site whose listing names no payee: the seller is
        # not shown to be the same.
        self.listed("split-listed", "https://split.example/v1/pay", pay_to=self.PAY_TO)
        self.site("split-new", [], root=paid % "split")
        self.listed("silent-listed", "https://silent.example/v1/pay")
        self.site("silent-new", [], root=paid % "silent")
        # An owner-verified listing takes only an address it declares among its resources.
        owned = self.listed("owned-listed", "https://owned.example/v1/pay", pay_to=self.PAY_TO)
        declared = self.listed("declaring-listed", "https://declaring.example/v1/pay", pay_to=self.PAY_TO)
        with db.writer() as conn:
            conn.execute("UPDATE services SET owner_verified=1, resources_text='the owner''s words' WHERE id IN (?,?)", (owned, declared))
            conn.execute("UPDATE services SET resource_samples=? WHERE id=?",
                         (json.dumps([{"url": paid % "declaring"}]), declared))
        self.site("owned-new", [], root=paid % "owned")
        self.site("declaring-new", [], root=paid % "declaring")
        # A host found to hold many paths and not reviewed yet may be several operators'.
        self.listed("tenants-listed", "https://tenants.example/v1/pay", pay_to=self.PAY_TO)
        with db.writer() as conn:
            conn.execute("INSERT INTO shared_hosts(host,path_count,listing_count,verdict,updated_at) "
                         "VALUES('tenants.example',9,9,'unreviewed',1)")
        self.site("tenants-new", [], root=paid % "tenants")
        # A listing whose own address stopped answering: a working address is not put behind it.
        gone = self.listed("gone-listed", "https://gone.example/v1/pay", pay_to=self.PAY_TO)
        slow = self.listed("slow-listed", "https://slow.example/v1/pay", pay_to=self.PAY_TO)
        with db.writer() as conn:
            conn.execute("UPDATE services SET health='down' WHERE id=?", (gone,))
            conn.execute("UPDATE services SET health='degraded' WHERE id=?", (slow,))
        self.site("gone-new", [], root=paid % "gone")
        self.site("slow-new", [], root=paid % "slow")
        answers = {paid % n: self.paid(paid % n) for n in ("silent", "owned", "declaring", "tenants", "gone", "slow")}
        answers[paid % "split"] = self.paid(paid % "split", pay_to=other_payee)
        result, _asked, reviewed = self.review(answers)
        self.assertEqual((result["write"], result["same_site"], reviewed), (5, 2, []))
        urls = sorted(r["url"] for r in self.listings("x402"))
        self.assertEqual([u for u in urls if u.endswith("/v1/new")],
                         [paid % n for n in ("gone", "owned", "silent", "split", "tenants")])
        self.assertEqual(next(c for c in self.candidates() if c["address"] == paid % "slow")["listing_id"], slow)
        joined = next(c for c in self.candidates() if c["address"] == paid % "declaring")
        self.assertEqual((joined["state"], joined["listing_id"]), ("redirected", declared))
        # What the owner states for its listing is not added to.
        kept = next(r for r in self.listings("x402") if r["id"] == declared)
        self.assertEqual((kept["resources_text"], json.loads(kept["resource_samples"])),
                         ("the owner's words", [{"url": paid % "declaring"}]))

    def test_a_resource_list_read_from_the_site_s_descriptor_is_not_added_to(self):
        listed, other = "https://described.example/v1/pay", "https://described.example/v1/other"
        first = self.listed("described-listed", listed, pay_to=self.PAY_TO)
        stated = [{"url": listed, "description": "from the descriptor"}]
        with db.writer() as conn:
            conn.execute("UPDATE services SET resource_samples=?, resource_count=1, resources_text='from the descriptor' "
                         "WHERE id=?", (json.dumps(stated), first))
            db.mark_official(conn, "services", first, ("resource_count", "resource_samples", "resources_text"))
        self.site("described-other", [], root=other)
        result, _asked, _reviewed = self.review({other: self.paid(other)})
        self.assertEqual((result["same_site"], result.get("write", 0)), (1, 0))
        (listing,) = self.listings("x402")
        self.assertEqual((json.loads(listing["resource_samples"]), listing["resource_count"], listing["resources_text"]),
                         (stated, 1, "from the descriptor"))
        self.assertEqual(self.candidate("described")["listing_id"], first)

    def test_a_resource_list_that_is_full_is_not_made_longer(self):
        listed, other = "https://many.example/v1/pay", "https://many.example/v1/other"
        first = self.listed("many-listed", listed, pay_to=self.PAY_TO)
        full = [{"url": "https://many.example/v1/r%d" % n, "kind": "x402-resource"} for n in range(intake_gate.SAMPLES_MAX)]
        with db.writer() as conn:
            conn.execute("UPDATE services SET resource_samples=?, resource_count=120 WHERE id=?", (json.dumps(full), first))
        self.site("many-other", [], root=other, description="One more thing")
        result, _asked, _reviewed = self.review({other: self.paid(other)})
        self.assertEqual((result["same_site"], result["join"]), (1, 1))
        (listing,) = self.listings("x402")
        self.assertEqual((json.loads(listing["resource_samples"]), listing["resource_count"]), (full, 120))
        self.assertIn("v1 other | many-other One more thing", listing["resources_text"])   # still found by search
        self.assertEqual(self.candidate("many")["listing_id"], first)

    def test_on_a_gateway_a_copy_of_a_server_keeps_its_own_listing_a_source_s_row_joins_the_seller_s(self):
        host = "https://gateway.example"
        with db.writer() as conn:
            db.set_meta(conn, "intake_gate", "off")
        for n in range(3):  # three MCP servers on one origin: a gateway (db.is_gateway_origin)
            self.propose("mcp", _row("mcp", "server-%d" % n, "%s/mcp/%d" % (host, n)))
        _gate_on()
        seller = self.listed("gateway-listed", host + "/v1/pay", pay_to=self.PAY_TO)
        copy, crawled = host + "/mcp/0/paid", host + "/v1/more"
        self.site("server-copy", [], root=copy, source="mcp")       # the daily pass's copy of an MCP server
        self.site("crawled-row", [], root=crawled)                  # another address a source brought
        result, _asked, reviewed = self.review({copy: self.paid(copy), crawled: self.paid(crawled)})
        self.assertEqual((result["write"], result["same_site"], reviewed), (1, 1, []))
        self.assertEqual(sorted(r["url"] for r in self.listings("x402")), [copy, host + "/v1/pay"])
        joined = next(c for c in self.candidates() if c["address"] == crawled)
        self.assertEqual((joined["state"], joined["listing_id"]), ("redirected", seller))

    def test_what_an_address_says_of_itself_and_what_its_site_shows(self):
        url = "https://shop.example/v1/pay"
        challenge = {"x402Version": 2, "resource": {"url": url, "description": " Pays out. "}, "accepts": [{
            "scheme": "exact", "network": "eip155:8453", "amount": "10000",
            "asset": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "payTo": self.PAY_TO}]}
        sent, replies, pages = [], {}, {}

        class Client:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        def request(_client, method, target, _origin, json_body=None):
            sent.append((method, target, json_body))
            return replies[method]

        with (patch.object(intake_gate.public_http, "client", return_value=Client()),
              patch.object(intake_gate.crawlers, "_request_same_origin", request),
              patch.object(intake_gate.crawlers, "_bounded_stream_request", lambda _client, _method, target: pages[target])):
            replies["GET"] = httpx.Response(402, json=challenge)
            self.assertEqual(intake_gate._said(url), "Pays out.")
            # Asked the way the verifier asks: an empty POST when GET says the address takes another method.
            replies.update(GET=httpx.Response(405), POST=httpx.Response(402, json=dict(challenge, resource={"url": url})))
            self.assertEqual((intake_gate._said(url), sent[-1]), ("", ("POST", url, {})))
            for no_payment in (httpx.Response(200, json={"ok": True}), httpx.Response(402, json={"error": "pay"})):
                replies["GET"] = no_payment
                self.assertIsNone(intake_gate._said(url))
            pages.update({
                "https://a.example/": httpx.Response(200, html="<html><head><TITLE> Money  Reactor </TITLE></head>12:01 on a.example"),
                "https://b.example/": httpx.Response(200, html="<html><head><title>Money Reactor</title></head>12:02 on b.example"),
                "https://c.example/": httpx.Response(200, json={"name": "NetIntel", "uptime": 5}),
                "https://d.example/": httpx.Response(200, json={"endpoints": {"/mint": "POST https://d.example/mint"}}),
                "https://www.e.example/": httpx.Response(200, json={"endpoints": {"/mint": "POST https://www.e.example/mint"}}),
                "https://f.example/": httpx.Response(302, headers={"location": "https://brand.example/"}),
                "https://g.example/": httpx.Response(404, html="<html><head><title>404: This page could not be found.</title></head>"),
                "https://h.example/": httpx.Response(402, json=challenge),
                "https://i.example/": httpx.Response(302, headers={"location": "/login"}),
                "https://i.example/login": httpx.Response(200, html="<html><head><title>Sign in to Reactor</title></head>"),
                "https://j.example/": httpx.Response(301, headers={"location": "https://www.j.example/"}),
                "https://www.j.example/": httpx.Response(200, json={"name": "J Data"}),
                "https://k.example/": httpx.Response(307, headers={"location": "/app"}),
                "https://k.example/app": httpx.Response(404, json={"error": "not found"}),
                "https://l.example/": httpx.Response(302, headers={"location": "https://l.example/"})})
            # The title, the name, where it leads, else the page itself: not the parts that change by the minute,
            # and not the host's own name.
            self.assertEqual(intake_gate._front("https://a.example/v1/pay"), "200 title money reactor")
            self.assertEqual(intake_gate._front("https://b.example/x"), intake_gate._front("https://a.example/y"))
            self.assertEqual(intake_gate._front("https://c.example/x"), "200 name netintel")
            self.assertEqual(intake_gate._front("https://d.example/x"), intake_gate._front("https://www.e.example/x"))
            self.assertIn("{host}/mint", intake_gate._front("https://d.example/x"))
            self.assertEqual(intake_gate._front("https://f.example/x"), "302 to https://brand.example/")
            self.assertIsNone(intake_gate._front("https://unread.example/x"))
            # An error page shows no site: every host that serves only an API answers its root alike.
            self.assertIsNone(intake_gate._front("https://g.example/x"))
            self.assertIsNone(intake_gate._front("https://h.example/x"))
            # Nor does "to /login" or "to the www host", which any site may answer: the page it leads to is read.
            self.assertEqual(intake_gate._front("https://i.example/x"), "200 title sign in to reactor")
            self.assertEqual(intake_gate._front("https://j.example/x"), "200 name j data")
            self.assertIsNone(intake_gate._front("https://k.example/x"))
            self.assertEqual(intake_gate._front("https://l.example/x"), "302 to https://{host}/")  # to itself: not asked again

    def test_a_site_that_was_taken_down_is_not_written_again(self):
        paid = "https://back.example/v1/pay"
        self.site("back", [paid])
        gone = db.RetiredListingError({"kind": "x402", "slug": "back"})
        with patch.object(db, "assert_listing_not_retired", side_effect=gone) as retired:
            result, asked, reviewed = self.review({paid: self.paid(paid)})
        retired.assert_called_once()
        self.assertEqual((retired.call_args.args[1], retired.call_args.args[2]["url"]), ("x402", paid))
        self.assertEqual((result.get("recorded", 0), [r[0] for r in reviewed]), (0, ["https://back.example/"]))
        self.assertEqual(self.listings("x402"), [])


class PromptTests(TemporaryDatabaseTestCase):
    def test_the_reviewers_judge_only_the_protocol(self):
        for kind, (first, second, tools) in intake_gate.PROMPTS.items():
            with self.subTest(kind=kind):
                for text in (first, second):
                    self.assertIn("Judge one thing only", text)
                    self.assertIn('"not_%s"' % kind, text)
                    self.assertIn('"unreachable"', text)
                    for gone in ('"refused"', "other_address", "Listing rules", "tunnel"):
                        self.assertNotIn(gone, text)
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
              patch.object(jobs, "cmd_health"),
              patch.object(jobs.mailer, "send_admin_notification"),
              patch.object(jobs.mailer, "send_approval_email") as approval):
            first = jobs.review_submission(sub_id, "auto-review (test)")
            self.assertEqual(first["status"], "queued_for_review")
            request = db.intake_review_request_path()
            self.assertEqual((os.path.dirname(request), os.path.exists(request)),
                             (os.path.dirname(self.path), True))
            self.assertEqual(self.query("SELECT status FROM submissions WHERE id=?", (sub_id,))[0]["status"], "queued")
            self.assertEqual(self.listings("x402"), [])
            approval.assert_not_called()
            (cand,) = self.candidates()
            self.assertIsNone(intake_gate.write_candidate(cand["id"], verdict="x402"))
        self.assertEqual(self.query("SELECT status FROM submissions WHERE id=?", (sub_id,))[0]["status"], "approved")
        self.assertEqual([r["url"] for r in self.listings("x402")], ["https://paid.example/api"])
        approval.assert_called_once()

    def test_a_submission_of_an_address_another_source_had_proposed_is_finished_with_it(self):
        """2026-12-29: the address was listed by way of the seller's MCP server; the submission stayed "queued"."""
        for label, decide, status, mails in (
                ("listed", lambda cid: intake_gate.write_candidate(cid, verdict="x402"), "approved", 1),
                ("moved", lambda cid: intake_gate.write_candidate(cid, address="https://moved.example/v1/pay",
                                                                  verdict="x402"), "approved", 1),
                ("refused", lambda cid: intake_gate.refuse_candidate(cid, "not_x402", "没有付款要求"), "rejected", 0)):
            with self.subTest(label=label):
                url = "https://%s.example/api" % label
                with self.assertRaises(db.IntakeHeld) as held:
                    self.propose("x402", _row("x402", label, url))
                cid = held.exception.candidate_id
                with db.writer() as conn:
                    sub_id = db.create_submission(conn, {"name": "Paid", "url": url, "contact": "x@%s.example" % label,
                                                         "_source": "rest-submit"})
                verdict = {"status": "verified", "evidence": ["402"], "verified_url": url,
                           "payment": {"max_amount_usdc": 0.01, "pay_to": "0xabc"}}
                with (patch.object(jobs.crawlers, "verify_x402", return_value=verdict),
                      patch.object(jobs.crawlers, "fetch_wellknown_resources", return_value={}),
                      patch.object(jobs, "cmd_health"),
                      patch.object(jobs.mailer, "send_admin_notification"),
                      patch.object(jobs.mailer, "send_approval_email") as approval):
                    self.assertEqual(jobs.review_submission(sub_id, "auto-review (test)")["status"], "queued_for_review")
                    decide(cid)
                row = self.query("SELECT status, note FROM submissions WHERE id=?", (sub_id,))[0]
                self.assertEqual((row["status"], approval.call_count), (status, mails), row["note"])
        self.assertEqual({r["url"] for r in self.listings("x402")},
                         {"https://listed.example/api", "https://moved.example/v1/pay"})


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
    assert (tmp_path / "intake-review.kick").exists()
    with closing(real_connect(str(database), read_only=True)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM mcp_servers").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM a2a_agents").fetchone()[0] == 0
        kinds = sorted(r[0] for r in conn.execute("SELECT kind FROM intake_candidates"))
    assert kinds == ["a2a", "mcp"]


def test_the_review_runs_after_each_crawl_job_and_on_request_not_hourly():
    units = Path(__file__).resolve().parents[1] / "deploy/live/etc/systemd/system"
    request = "/opt/mcpserver/data/intake-review.kick"
    assert os.path.basename(request) == os.path.basename(db.intake_review_request_path())
    assert "PathExists=%s\n" % request in (units / "agent-tools-intake-review.path").read_text()
    assert "ExecStartPre=/bin/rm -f %s\n" % request in (units / "agent-tools-intake-review.service").read_text()
    assert not (units / "agent-tools-intake-review.timer").exists()
    for job in ("crawl", "crawl-code", "m8ven-leads", "reverify"):
        drop_in = units / ("agent-tools-%s.service.d" % job) / "intake-review.conf"
        assert "ExecStopPost=/bin/touch %s\n" % request in drop_in.read_text()
