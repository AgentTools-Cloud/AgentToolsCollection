"""On-chain demand data sources: Etherscan V2 per-address, throttled bulk log sweep."""

import os
import unittest
from unittest.mock import patch

import httpx

from contextlib import closing

from directory import crawlers, db, jobs
from test_ingestion_pipeline import TemporaryDatabaseTestCase

PAYTO = "0xb8491F953e6860D3b5840b73c60883Ff099ceAfA"
PAYER = "0x1111111111111111111111111111111111111111"


def _fake_clock():
    """time.sleep that advances a fake time.monotonic, so pacing is exact in tests."""
    from unittest import mock
    now = [1000.0]

    def sleep(s):
        now[0] += s
    return mock.MagicMock(side_effect=sleep), (lambda: now[0])


def _authorizing(handler):
    """Answer AuthorizationUsed queries as if every queried sender signed an
    EIP-3009 authorization in the same transaction as its transfer (fixture
    logs carry no transactionHash, so the empty hash matches)."""
    import json as _json

    def wrapped(request):
        if request.method == "POST":
            try:
                body = _json.loads(request.content)
            except ValueError:
                body = None
            if isinstance(body, dict) and body.get("method") == "eth_getLogs":
                topics = body["params"][0].get("topics") or []
                if topics and topics[0] == crawlers._AUTH_USED_TOPIC:
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": [
                        {"topics": [crawlers._AUTH_USED_TOPIC, t, "0x" + "0" * 64]}
                        for t in topics[1]]})
        return handler(request)
    return wrapped


def _client_with(handler, authorize=True):
    real = httpx.Client
    h = _authorizing(handler) if authorize else handler
    return lambda **kw: real(transport=httpx.MockTransport(h), **kw)


class _OwnWindows:
    """For sweeps that are about the chain's own block window: no wider calls for few addresses."""

    def setUp(self):
        super().setUp()
        narrow = patch.dict(crawlers.BULK_LOG_WIDE, clear=True)
        narrow.start()
        self.addCleanup(narrow.stop)


class EtherscanPerAddressTests(unittest.TestCase):
    def setUp(self):
        crawlers._etherscan_last_call = 0.0
        patcher = patch.dict(os.environ, {"ETHERSCAN_API_KEY": "test-key"})
        patcher.start()
        self.addCleanup(patcher.stop)
        sleeper = patch.object(crawlers.time, "sleep")
        sleeper.start()
        self.addCleanup(sleeper.stop)

    def run_fetch(self, handler, chain="polygon"):
        with patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            return crawlers.fetch_payto_activity(PAYTO, chain=chain)

    def test_counts_incoming_transfers_via_v2_with_chainid_and_key(self):
        seen = {}

        def handler(request):
            seen.update(dict(request.url.params))
            now = int(crawlers.time.time())
            return httpx.Response(200, json={"status": "1", "message": "OK", "result": [
                {"timeStamp": str(now - 60), "to": PAYTO.lower(), "from": PAYER, "methodId": "0xe3ee160e"},
                {"timeStamp": str(now - 120), "to": PAYTO.lower(), "from": PAYER, "methodId": "0xcf092995"},
                # A plain transfer() and a Permit2 settle() are not EIP-3009 payments.
                {"timeStamp": str(now - 130), "to": PAYTO.lower(), "from": "0x" + "9" * 40,
                 "methodId": "0xa9059cbb"},
                {"timeStamp": str(now - 140), "to": PAYTO.lower(), "from": "0x" + "8" * 40,
                 "methodId": "0x13cd3b53"},
                {"timeStamp": str(now - 180), "to": PAYER, "from": PAYTO.lower(), "methodId": "0xe3ee160e"},
            ]})

        result = self.run_fetch(handler)
        self.assertEqual((result["ok"], result["tx"], result["payers"], result["raw_tx"]), (True, 2, 1, 4))
        self.assertEqual(seen["chainid"], "137")
        self.assertEqual(seen["apikey"], "test-key")
        self.assertEqual(seen["action"], "tokentx")

    def test_rows_without_a_method_id_are_not_guessed(self):
        now = int(crawlers.time.time())
        result = self.run_fetch(lambda r: httpx.Response(200, json={"status": "1", "message": "OK", "result": [
            {"timeStamp": str(now - 60), "to": PAYTO.lower(), "from": PAYER}]}))
        self.assertFalse(result["ok"])

    def test_no_transactions_found_is_a_real_zero(self):
        result = self.run_fetch(lambda r: httpx.Response(200, json={
            "status": "0", "message": "No transactions found", "result": []}))
        self.assertEqual((result["ok"], result["tx"]), (True, 0))

    def test_free_tier_or_error_messages_are_not_a_zero(self):
        result = self.run_fetch(lambda r: httpx.Response(200, json={
            "status": "0", "message": "NOTOK",
            "result": "Free API access is not supported for this chain."}))
        self.assertFalse(result["ok"])

    def test_rate_limit_message_is_retried(self):
        calls = []

        def handler(request):
            calls.append(1)
            if len(calls) == 1:
                return httpx.Response(200, json={"status": "0", "message": "NOTOK",
                                                 "result": "Max rate limit reached"})
            return httpx.Response(200, json={"status": "0", "message": "No transactions found",
                                             "result": []})

        result = self.run_fetch(handler)
        self.assertEqual((result["ok"], len(calls)), (True, 2))

    def test_base_never_goes_to_etherscan_free_tier(self):
        self.assertNotIn("base", crawlers.ETHERSCAN_FREE_CHAINS)
        self.assertIn("base", crawlers.BULK_LOG_CHAINS)


class SolanaUnmeasuredTests(unittest.TestCase):
    SOL = "985iFjbnGQ3dJcwXnfRCMSrH4Jnc3kW1N6msR64B5KX1"

    def test_solana_is_unmeasured_and_not_queried(self):
        def handler(request):
            raise AssertionError("Solana must not be queried")

        with patch.dict(os.environ, {"HELIUS_API_KEY": "test-helius"}), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            result = crawlers.fetch_payto_activity(self.SOL, chain="solana")
        self.assertTrue(result["ok"])
        self.assertTrue(result["unmeasured"])


class ChainMappingTests(unittest.TestCase):
    def test_new_networks_map_to_supported_chains(self):
        for net, chain in [("eip155:480", "worldchain"), ("eip155:143", "monad"), ("eip155:1329", "sei"),
                           ("eip155:130", "unichain"), ("eip155:146", "sonic"), ("eip155:999", "hyperevm"),
                           ("eip155:42220", "celo"), ("eip155:5042", "arc"),
                           ("solana", "solana"),
                           ("solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "solana")]:
            self.assertEqual(crawlers.network_to_chain(net), chain, net)

    def test_testnets_stay_unsupported(self):
        # BSC and Robinhood Chain are deliberately not counted (sweep cost far exceeds coverage).
        for net in ("eip155:84532", "base-sepolia", "solana:etwtrabzayq6imfeykouru166vu2xqa1",
                    "eip155:56", "eip155:4663"):
            self.assertIsNone(crawlers.network_to_chain(net), net)

    def test_solana_payto_keeps_case_and_rejects_garbage(self):
        from directory import jobs
        sol = "985iFjbnGQ3dJcwXnfRCMSrH4Jnc3kW1N6msR64B5KX1"
        payment = {"accepts": [{"network": "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "pay_to": sol},
                               {"network": "solana", "pay_to": "not a base58 address!"},
                               {"network": "eip155:8453", "pay_to": "0xABCDEF0000000000000000000000000000000001"}]}
        keys = jobs._paytos_for_row(payment)
        self.assertIn(("solana", sol), keys)
        self.assertIn(("base", "0xabcdef0000000000000000000000000000000001"), keys)
        self.assertEqual(len(keys), 2)


class BulkSweepThrottleTests(unittest.TestCase):
    def test_429_is_retried_on_the_same_window_not_fatal(self):
        state = {"logs": 0}

        def handler(request):
            body = request.read().decode()
            if "eth_blockNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(5000)})
            if "eth_getBlockByNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"timestamp": hex(0)}})
            state["logs"] += 1
            if state["logs"] == 1:
                return httpx.Response(429, json={})
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": [
                {"topics": [crawlers._TRANSFER_TOPIC, "0x" + "0" * 24 + PAYER[2:].lower(),
                            crawlers._topic_addr(PAYTO)]}] if state["logs"] == 2 else []})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                        2.0, 1000, 2000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.object(crawlers.time, "sleep"), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": 1}), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=1)
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], 1)


class SpareNodeTests(_OwnWindows, unittest.TestCase):
    """Base has a second node: a refused call goes there, and a window both refused is read again."""

    FIRST = 9999 - 4320  # start of the first window of the sweep below

    def run_bulk(self, refuse, head=9999, days=0.1, clock=None, busy_at_start=()):
        import json
        calls = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                if request.url.host in busy_at_start:
                    return httpx.Response(429, json={})
                return httpx.Response(200, json={"result": hex(head)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            lo = int(body["params"][0]["fromBlock"], 16)
            calls.append((request.url.host, lo))
            if refuse(request.url.host, lo, sum(1 for _h, seen in calls if seen == lo)):
                return httpx.Response(429, json={})
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr("0x%040x" % lo),
                            crawlers._topic_addr(PAYTO)]}]})

        sleep, monotonic = clock or (None, crawlers.time.monotonic)
        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 2.0, 1000, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.dict(crawlers.BULK_LOG_SPARE_RPCS, {"base": ("https://spare.invalid",)}), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": 1}), \
                patch.object(crawlers.time, "sleep", sleep or (lambda _s: None)), \
                patch.object(crawlers.time, "monotonic", monotonic), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=days)
        return results, ok, calls

    def test_a_throttled_node_is_covered_by_the_other(self):
        results, ok, calls = self.run_bulk(lambda host, lo, n: host == "rpc.invalid")
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], 5)
        self.assertEqual({lo for host, lo in calls if host == "spare.invalid"}, {lo for _h, lo in calls})

    def test_a_node_that_keeps_refusing_is_left_to_cool_down(self):
        results, ok, calls = self.run_bulk(lambda host, lo, n: host == "rpc.invalid",
                                           head=99999, days=50000 * 2.0 / 86400, clock=_fake_clock())
        self.assertTrue(ok)
        windows = results[PAYTO.lower()]["tx"]
        self.assertGreaterEqual(windows, 50)
        # asked now and then, not for every other window
        self.assertLess(sum(1 for host, _lo in calls if host == "rpc.invalid"), windows // 5)

    def test_a_node_throttled_only_at_the_start_still_takes_part(self):
        results, ok, calls = self.run_bulk(lambda host, lo, n: False, head=99999, days=50000 * 2.0 / 86400,
                                           clock=_fake_clock(), busy_at_start=("rpc.invalid",))
        self.assertTrue(ok)
        self.assertIn("rpc.invalid", {host for host, _lo in calls})

    def test_a_window_refused_everywhere_is_read_again_after_the_batch(self):
        tries = crawlers.BULK_LOG_THROTTLE_TRIES
        results, ok, calls = self.run_bulk(lambda host, lo, n: lo == self.FIRST and n <= tries)
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], 5)
        self.assertEqual(calls[-1][1], self.FIRST)
        self.assertEqual(sum(1 for _h, lo in calls if lo == self.FIRST), tries + 1)


class RefusingIndexerTests(unittest.TestCase):
    def measure(self, answer):
        work = [("polygon", "0x%040x" % i) for i in range(120)]
        with patch.object(jobs.crawlers, "BULK_LOG_CHAINS", {}), \
                patch.object(jobs.crawlers, "fetch_payto_activity", side_effect=answer) as asked, \
                patch.object(jobs.time, "sleep"):
            results = jobs.onchain_measure(work)
        return asked.call_count, results

    def test_a_chain_that_refuses_everything_is_not_asked_about_every_address(self):
        calls, results = self.measure(lambda pt, chain: {"tx": 0, "payers": 0, "ok": False, "capped": False})
        self.assertEqual(calls, jobs.ONCHAIN_REFUSAL_LIMIT)
        self.assertEqual(len(results), 120)
        self.assertFalse(any(r["ok"] for r in results.values()))
        # an answer now and then keeps every address asked
        calls, _results = self.measure(lambda pt, chain: {"tx": 0, "payers": 0, "ok": pt.endswith("0"), "capped": False})
        self.assertEqual(calls, 120)


class IncrementalWriteTests(TemporaryDatabaseTestCase):
    def setUp(self):
        super().setUp()
        import json as _json
        self.ids = {}
        with db.writer() as conn:
            for slug, net, pt in [("on-polygon", "eip155:137", "0x" + "1" * 40),
                                  ("on-base", "eip155:8453", "0x" + "2" * 40)]:
                _, sid = db.upsert_service(conn, dict(slug=slug, name=slug, url="https://%s.example/x" % slug,
                                                      source="fixture", source_id=slug, health="ok"))
                conn.execute("UPDATE services SET payment=? WHERE id=?",
                             (_json.dumps({"accepts": [{"network": net, "pay_to": pt}]}), sid))
                self.ids[slug] = sid

    def checked(self, slug):
        with closing(db.connect(read_only=True)) as conn:
            return conn.execute("SELECT payto_checked, payto_tx_30d FROM services WHERE id=?",
                                (self.ids[slug],)).fetchone()

    def test_per_address_chain_is_written_before_slow_bulk_sweep_runs(self):
        seen_during_sweep = {}

        def bulk(addrs, chain="base", **kw):
            seen_during_sweep["polygon"] = tuple(self.checked("on-polygon"))
            seen_during_sweep["base"] = tuple(self.checked("on-base"))
            return {a.lower(): {"tx": 3, "payers": 2, "payer_ids": ["a", "b"]} for a in addrs}, True

        with patch.object(jobs.crawlers, "BULK_LOG_CHAINS", {"base": None}), \
                patch.object(jobs.crawlers, "fetch_chain_activity_bulk", side_effect=bulk), \
                patch.object(jobs.crawlers, "fetch_payto_activity",
                             return_value={"tx": 5, "payers": 1, "ok": True, "capped": False, "payer_ids": ["x"]}), \
                patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain()
        self.assertIsNotNone(seen_during_sweep["polygon"][0])
        self.assertEqual(seen_during_sweep["polygon"][1], 5)
        self.assertIsNone(seen_during_sweep["base"][0])
        self.assertEqual(self.checked("on-base")[1], 3)



    def test_failed_hyperevm_rpc_preserves_previous_statistics_without_etherscan(self):
        import json
        now = int(crawlers.time.time())
        service_id = self.ids["on-base"]
        with db.writer() as conn:
            conn.execute("UPDATE services SET payto_checked=? WHERE id=?",
                         (now, self.ids["on-polygon"]))
            conn.execute(
                "UPDATE services SET payment=?,payto_checked=1,"
                "payto_tx_30d=17,payto_payers_30d=3,tx_30d=17 WHERE id=?",
                (json.dumps({"accepts": [{"network": "eip155:999",
                                         "pay_to": "0x" + "2" * 40}]}), service_id))
        def statistics():
            with closing(db.connect(read_only=True)) as conn:
                return tuple(conn.execute(
                    "SELECT payto_checked,payto_tx_30d,payto_payers_30d,tx_30d "
                    "FROM services WHERE id=?", (service_id,)).fetchone())
        before = statistics()
        with patch.dict(os.environ, {"ETHERSCAN_API_KEY": "test-key"}), \
                patch.object(crawlers, "fetch_chain_activity_bulk", return_value=({}, False)), \
                patch.object(crawlers, "_etherscan_payto_activity") as etherscan, \
                patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain()
        etherscan.assert_not_called()
        self.assertEqual(statistics(), before)

    def test_a_failed_read_keeps_the_listing_as_it_was_even_beside_solana(self):
        import json
        sid = self.ids["on-base"]
        with db.writer() as conn:
            conn.execute(
                "UPDATE services SET payment=?, payto_checked=1, payto_tx_30d=17, payto_payers_30d=3, tx_30d=17 "
                "WHERE id=?",
                (json.dumps({"accepts": [{"network": "eip155:8453", "pay_to": "0x" + "2" * 40},
                                         {"network": "solana:mainnet",
                                          "pay_to": "So11111111111111111111111111111111111111112"}]}), sid))

        def answer(pt, chain="base"):
            if chain == "solana":
                return {"tx": 0, "payers": 0, "ok": True, "capped": False, "unmeasured": True}
            return {"tx": 0, "payers": 0, "ok": False, "capped": False}

        with patch.object(jobs.crawlers, "BULK_LOG_CHAINS", {}), \
                patch.object(jobs.crawlers, "fetch_payto_activity", side_effect=answer), \
                patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain()
        self.assertEqual(self._demand(sid), (1, 17, 3, 17))     # still due, figures kept

    def _stale_without_readable_payto(self, payment):
        import json
        sid = self.ids["on-base"]
        with db.writer() as conn:
            conn.execute("UPDATE services SET payto_checked=? WHERE id=?",
                         (int(crawlers.time.time()), self.ids["on-polygon"]))
            conn.execute(
                "UPDATE services SET payment=?, payto_checked=1, payto_tx_30d=40, "
                "payto_payers_30d=8, tx_30d=40 WHERE id=?",
                (json.dumps(payment) if payment is not None else None, sid))
        return sid

    def _demand(self, sid):
        with closing(db.connect(read_only=True)) as conn:
            return tuple(conn.execute(
                "SELECT payto_checked, payto_tx_30d, payto_payers_30d, tx_30d "
                "FROM services WHERE id=?", (sid,)).fetchone())

    def test_demand_cleared_when_no_readable_payto_is_left(self):
        for payment in ({"accepts": [{"network": "eip155:84532", "pay_to": "0x" + "2" * 40}]},
                        None):
            sid = self._stale_without_readable_payto(payment)
            with patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
                jobs.cmd_onchain()
            self.assertEqual(self._demand(sid), (None, None, None, None), payment)

    def test_recent_wallet_history_keeps_being_measured(self):
        sid = self._stale_without_readable_payto(
            {"accepts": [{"network": "eip155:84532", "pay_to": "0x" + "2" * 40}]})
        with db.writer() as conn:
            db.record_service_paytos(conn, {sid: [("base", "0x" + "3" * 40)]},
                                     int(crawlers.time.time()) - 5 * 86400)
        with patch.object(jobs.crawlers, "BULK_LOG_CHAINS", {"base": None}), \
                patch.object(jobs.crawlers, "fetch_chain_activity_bulk",
                             return_value=({"0x" + "3" * 40: {"tx": 2, "payers": 1,
                                                              "payer_ids": ["p"]}}, True)), \
                patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain()
        self.assertEqual(self._demand(sid)[1:], (2, 1, 2))


class HyperEvmBulkTests(unittest.TestCase):
    def test_response_too_big_splits_without_retry_backoff(self):
        import json
        queries = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            query = body["params"][0]
            queries.append(query)
            lower = int(query["fromBlock"], 16)
            upper = int(query["toBlock"], 16)
            if upper - lower + 1 == 1000:
                return httpx.Response(200, json={
                    "error": {"code": -32008, "message": "Response is too big"}})
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER),
                            crawlers._topic_addr(PAYTO)]}
            ] if lower == 500 else []})

        sleeper, clock = _fake_clock()
        with patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)), \
                patch.object(crawlers.time, "sleep", sleeper), \
                patch.object(crawlers.time, "monotonic", clock):
            results, ok = crawlers.fetch_chain_activity_bulk(
                [PAYTO], chain="hyperevm", days=1000 / 86400)
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], 1)
        self.assertEqual(len(queries), 3)
        # Three transfer queries plus one AuthorizationUsed query, one pace apart.
        self.assertEqual([call.args[0] for call in sleeper.call_args_list], [1.0, 1.0, 1.0])

    def test_hyperevm_uses_keyless_rpc_and_never_falls_back_to_etherscan(self):
        self.assertNotIn("hyperevm", crawlers.ETHERSCAN_FREE_CHAINS)
        url, contract, _seconds, window, _batch = crawlers.BULK_LOG_CHAINS["hyperevm"]
        self.assertEqual(url, "https://rpc.hypurrscan.io")
        self.assertEqual(contract, "0xb88339cb7199b77e23db6e890353e22632ba630f")
        self.assertEqual(window, 1000)
        self.assertGreaterEqual(crawlers.BULK_LOG_MIN_INTERVAL["hyperevm"], 1.0)
        with patch.dict(os.environ, {"ETHERSCAN_API_KEY": "test-key"}), \
                patch.object(crawlers, "_etherscan_payto_activity") as etherscan:
            self.assertFalse(crawlers.fetch_payto_activity(PAYTO, chain="hyperevm")["ok"])
        etherscan.assert_not_called()

    def test_bulk_queries_only_usdc_transfers_to_requested_addresses(self):
        import json
        seen = []

        def handler(request):
            body = json.loads(request.content)
            self.assertEqual(request.url.host, "rpc.hypurrscan.io")
            self.assertNotIn("apikey", request.url.params)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(9999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            self.assertEqual(body["method"], "eth_getLogs")
            seen.append(body["params"][0])
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER),
                            crawlers._topic_addr(PAYTO)]},
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYTO),
                            crawlers._topic_addr(PAYER)]},
            ] if len(seen) == 1 else []})

        with patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)), \
                patch.object(crawlers.time, "sleep"):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="hyperevm", days=0.1)
        self.assertTrue(ok)
        self.assertEqual((results[PAYTO.lower()]["tx"], results[PAYTO.lower()]["payers"]), (1, 1))
        self.assertEqual(len(seen), 9)
        for query in seen:
            self.assertLessEqual(int(query["toBlock"], 16) - int(query["fromBlock"], 16) + 1, 1000)
            self.assertEqual(query["address"], crawlers.EVM_USDC_INDEXERS["hyperevm"][1].lower())
            self.assertEqual(query["topics"], [crawlers._TRANSFER_TOPIC, None,
                                             [crawlers._topic_addr(PAYTO)]])


class BulkSweepMemoryTests(_OwnWindows, unittest.TestCase):
    def test_parallel_sweep_keeps_few_windows_queued(self):
        """Every window used to be submitted up front, so finished futures kept
        all log lists alive and the 2026-11-13 Base run was OOM-killed."""
        submitted = []
        real_executor = crawlers.ThreadPoolExecutor

        class Tracking(real_executor):
            def submit(self, fn, *args, **kwargs):
                fut = super().submit(fn, *args, **kwargs)
                submitted.append(fut)
                live = sum(1 for f in submitted if not f.done())
                self.peak = max(getattr(self, "peak", 0), live)
                Tracking.last = self
                return fut

        def handler(request):
            body = request.read().decode()
            if "eth_blockNumber" in body:
                return httpx.Response(200, json={"result": hex(99999)})
            if "eth_getBlockByNumber" in body:
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER),
                            crawlers._topic_addr(PAYTO)]}]})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                        2.0, 1000, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.object(crawlers, "ThreadPoolExecutor", Tracking), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=2)
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], len(submitted))
        self.assertGreater(len(submitted), 50)
        self.assertLessEqual(Tracking.last.peak, crawlers.BULK_LOG_WORKERS["base"] * 2)


class ArcBulkConfigTests(unittest.TestCase):
    def test_arc_uses_official_node_with_wide_windows_and_pacing(self):
        url, contract, _secs, window, _batch = crawlers.BULK_LOG_CHAINS["arc"]
        self.assertEqual(url, "https://rpc.mainnet.arc.io")
        self.assertEqual(contract, "0x3600000000000000000000000000000000000000")
        self.assertGreaterEqual(window, 10000)
        self.assertGreaterEqual(crawlers.BULK_LOG_MIN_INTERVAL["arc"], 2.0)

    def test_pacing_applies_between_log_calls(self):
        def handler(request):
            body = request.read().decode()
            if "eth_blockNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(25000)})
            if "eth_getBlockByNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"timestamp": hex(0)}})
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})

        cfg = {"arc": ("https://rpc.invalid", "0x3600000000000000000000000000000000000000",
                       0.5, 10000, 400)}
        slept, clock = _fake_clock()
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.object(crawlers.time, "sleep", slept), \
                patch.object(crawlers.time, "monotonic", clock), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="arc", days=0.1)
        self.assertTrue(ok)
        self.assertEqual(results[PAYTO.lower()]["tx"], 0)
        self.assertTrue(slept.call_args_list)
        self.assertTrue(all(c.args[0] >= 2.0 for c in slept.call_args_list))

    def test_jsonrpc_result_cap_splits_without_backoff(self):
        state = {"calls": 0}

        def handler(request):
            body = request.read().decode()
            if "eth_blockNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(9999)})
            if "eth_getBlockByNumber" in body:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"timestamp": hex(0)}})
            state["calls"] += 1
            if state["calls"] == 1:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {
                    "code": -32602, "message": "query exceeds max results 20000"}})
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                        2.0, 10000, 400)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            _results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=0.1)
        self.assertTrue(ok)
        # one refused call, then the two halves -- no six-attempt retry first
        self.assertEqual(state["calls"], 3)


class ConcurrentBulkTests(_OwnWindows, unittest.TestCase):
    """Base windows run in parallel; every window counts once, failures stay fatal."""

    def run_bulk(self, handler, workers=4):
        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                        1.0, 100, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": workers}), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            return crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=5000 / 86400)

    @staticmethod
    def rpc(handler_logs):
        import json, threading
        lock = threading.Lock()
        seen = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(9999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            q = body["params"][0]
            lo, hi = int(q["fromBlock"], 16), int(q["toBlock"], 16)
            with lock:
                seen.append((lo, hi))
            return handler_logs(lo, hi)
        return handler, seen

    def test_each_window_counted_once(self):
        def logs(lo, hi):
            # one transfer per window, from a different payer each time
            payer = "0x" + ("%040x" % (lo + 1))
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(payer),
                            crawlers._topic_addr(PAYTO)]}]})
        handler, seen = self.rpc(logs)
        results, ok = self.run_bulk(handler)
        self.assertTrue(ok)
        self.assertEqual(len(seen), 51)                  # blocks 4999..9999 in 100s
        self.assertEqual(len(set(seen)), 51)
        self.assertEqual(results[PAYTO.lower()]["tx"], 51)
        self.assertEqual(results[PAYTO.lower()]["payers"], 51)

    def test_split_and_failure_with_workers(self):
        def logs(lo, hi):
            if hi - lo + 1 == 100 and lo == 5099:
                return httpx.Response(200, json={"error": {"message": "Response is too big"}})
            return httpx.Response(200, json={"result": []})
        handler, seen = self.rpc(logs)
        _results, ok = self.run_bulk(handler)
        self.assertTrue(ok)                              # the busy window was halved
        self.assertIn((5099, 5148), seen)

        def broken(lo, hi):
            if lo == 7099:
                return httpx.Response(200, json={"error": {"message": "Response is too big"}})
            return httpx.Response(200, json={"result": []})
        handler, _seen = self.rpc(broken)
        _results, ok = self.run_bulk(handler)
        self.assertFalse(ok)                             # a single-block failure is fatal


if __name__ == "__main__":
    unittest.main()


class ThrottleNoSplitTests(unittest.TestCase):
    """11-15: a 429 slows the shared pacer and retries the same range; it never splits it."""

    def test_persistent_429_does_not_split_the_range(self):
        import json
        ranges = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            q = body["params"][0]
            ranges.append((int(q["fromBlock"], 16), int(q["toBlock"], 16)))
            return httpx.Response(429, json={})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                        1.0, 1000, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": 1}), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            _results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=500 / 86400)
        self.assertFalse(ok)
        # its tries during the sweep, and as many again when it is read once more
        self.assertEqual(len(ranges), 2 * crawlers.BULK_LOG_THROTTLE_TRIES)
        self.assertEqual(len(set(ranges)), 1)          # same window every time

    def test_pacer_is_shared_and_backs_off(self):
        p = crawlers._Pacer(0.5)
        with patch.object(crawlers.time, "sleep"):
            p.wait()
            p.throttled()
            self.assertEqual(p.interval, 1.0)
            p.ok()
            self.assertAlmostEqual(p.interval, 0.9)
            for _ in range(50):
                p.ok()
            self.assertEqual(p.interval, 0.5)


class Eip3009BulkTests(unittest.TestCase):
    def test_only_transfers_with_an_authorization_in_the_same_tx_count(self):
        import json
        other = "0x" + "7" * 40
        auth_queries = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            q = body["params"][0]
            if q["topics"][0] == crawlers._AUTH_USED_TOPIC:
                auth_queries.append(q)
                return httpx.Response(200, json={"result": [
                    # PAYER authorized tx 0xa1 only; `other` authorized something
                    # in another tx, not its transfer to us.
                    {"topics": [crawlers._AUTH_USED_TOPIC, crawlers._topic_addr(PAYER), "0x" + "1" * 64],
                     "transactionHash": "0xA1"},
                    {"topics": [crawlers._AUTH_USED_TOPIC, crawlers._topic_addr(other), "0x" + "2" * 64],
                     "transactionHash": "0xb9"},
                ]})
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER), crawlers._topic_addr(PAYTO)],
                 "transactionHash": "0xa1"},
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER), crawlers._topic_addr(PAYTO)],
                 "transactionHash": "0xa2"},
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(other), crawlers._topic_addr(PAYTO)],
                 "transactionHash": "0xb1"},
            ]})

        with patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler, authorize=False)), \
                patch.object(crawlers.time, "sleep"):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="hyperevm", days=1000 / 86400)
        self.assertTrue(ok)
        got = results[PAYTO.lower()]
        self.assertEqual((got["tx"], got["payers"], got["raw_tx"]), (1, 1, 3))
        self.assertEqual(len(auth_queries), 1)
        self.assertEqual(sorted(auth_queries[0]["topics"][1]),
                         sorted([crawlers._topic_addr(PAYER), crawlers._topic_addr(other)]))
        self.assertEqual((auth_queries[0]["fromBlock"], auth_queries[0]["toBlock"]), ("0x0", "0x3e7"))

    def test_windows_without_transfers_cost_no_authorization_query(self):
        import json
        methods = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            methods.append(body["params"][0]["topics"][0])
            return httpx.Response(200, json={"result": []})

        with patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler, authorize=False)), \
                patch.object(crawlers.time, "sleep"):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="hyperevm", days=1000 / 86400)
        self.assertTrue(ok)
        self.assertEqual(methods, [crawlers._TRANSFER_TOPIC])
        self.assertEqual(results[PAYTO.lower()]["tx"], 0)


class WeekOnItsOwnTests(unittest.TestCase):
    """The sweep keeps the USDC of each UTC day and the payers of each ISO week, so a week can be counted alone."""

    HEAD, DAY = 1_000_000, 43_200  # blocks; a day at 2 s a block

    def sweep(self):
        import calendar
        import json
        other = "0x2222222222222222222222222222222222222222"
        t_head = calendar.timegm((2026, 12, 28, 8, 0, 0))  # Monday; a day back is Sunday of W52, eight back of W51
        logs = [(self.HEAD - self.DAY, PAYER, 2_000_000), (self.HEAD - self.DAY, other, 500_000),
                (self.HEAD - 8 * self.DAY, PAYER, 1_000_000)]

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                return httpx.Response(200, json={"result": hex(self.HEAD)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": hex(t_head)}})
            lo, hi = (int(body["params"][0][k], 16) for k in ("fromBlock", "toBlock"))
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(payer), crawlers._topic_addr(PAYTO)],
                 "blockNumber": hex(blk), "data": hex(amount)}
                for blk, payer, amount in logs if lo <= blk <= hi]})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 2.0, 1000, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": 1}), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk([PAYTO], chain="base", days=9)
        self.assertTrue(ok)
        return results[PAYTO.lower()], crawlers._topic_addr(PAYER).lower(), crawlers._topic_addr(other).lower()

    def test_sweep_keeps_the_amount_of_each_day_and_the_payers_of_each_week(self):
        import json
        got, payer, other = self.sweep()
        self.assertEqual(got["daily"], {"2026-12-27": 2, "2026-12-20": 1})
        self.assertEqual(got["daily_usd"], {"2026-12-27": 2.5, "2026-12-20": 1.0})
        self.assertEqual(got["week_payers"], {"2026-W52": sorted([payer, other]), "2026-W51": [payer]})
        self.assertEqual(got["amount_sum_usd"], 3.5)
        stored = crawlers.pattern_fields(got)
        self.assertEqual(json.loads(stored["daily_usd_json"]), {"2026-12-20": 1.0, "2026-12-27": 2.5})
        self.assertEqual(json.loads(stored["weekly_payers_json"]), {"2026-W51": 1, "2026-W52": 2})

    def test_slices_of_one_address_add_their_days_and_join_their_payers(self):
        merged = crawlers.merge_pattern([
            {"daily": {"2026-12-27": 1}, "daily_usd": {"2026-12-27": 1.5}, "week_payers": {"2026-W52": ["p1"]}},
            {"daily": {"2026-12-27": 2, "2026-12-20": 1}, "daily_usd": {"2026-12-27": 0.5, "2026-12-20": 4.0},
             "week_payers": {"2026-W52": ["p2", "p1"], "2026-W51": ["p3"]}}])
        self.assertEqual(merged["daily_usd"], {"2026-12-27": 2.0, "2026-12-20": 4.0})
        self.assertEqual(merged["week_payers"], {"2026-W52": ["p1", "p2"], "2026-W51": ["p3"]})
        # slices measured before these were kept merge as they did
        self.assertNotIn("daily_usd", crawlers.merge_pattern([{"daily": {"2026-12-27": 1}}]))

    def test_iso_week_follows_the_calendar_over_the_new_year(self):
        self.assertEqual([crawlers.iso_week(d) for d in ("2026-12-27", "2026-12-28", "2027-01-03", "2027-01-04")],
                         ["2026-W52", "2026-W53", "2026-W53", "2027-W01"])


class WideCallTests(unittest.TestCase):
    """Few addresses are read in calls that cover more blocks; what is counted does not change."""

    BLOCKS = (20_100, 20_200, 21_700)  # the first two share a 1,000-block window

    def sweep(self, addresses, **kw):
        import json
        calls = []

        def handler(request):
            body = json.loads(request.content)
            if body["method"] == "eth_blockNumber":
                self.assertNotIn("block_range", kw)  # a slice is given its blocks
                return httpx.Response(200, json={"result": hex(49_999)})
            if body["method"] == "eth_getBlockByNumber":
                return httpx.Response(200, json={"result": {"timestamp": "0x0"}})
            lo, hi = (int(body["params"][0][k], 16) for k in ("fromBlock", "toBlock"))
            calls.append((lo, hi))
            return httpx.Response(200, json={"result": [
                {"topics": [crawlers._TRANSFER_TOPIC, crawlers._topic_addr(PAYER), crawlers._topic_addr(PAYTO)],
                 "blockNumber": hex(blk), "data": hex(1_000_000)} for blk in self.BLOCKS if lo <= blk <= hi]})

        cfg = {"base": ("https://rpc.invalid", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 1.0, 1000, 4000)}
        with patch.object(crawlers, "BULK_LOG_CHAINS", cfg), \
                patch.dict(crawlers.BULK_LOG_WIDE, {"base": (10000, 2)}), \
                patch.dict(crawlers.BULK_LOG_WORKERS, {"base": 1}), \
                patch.object(crawlers.time, "sleep"), \
                patch.object(crawlers.httpx, "Client", side_effect=_client_with(handler)):
            results, ok = crawlers.fetch_chain_activity_bulk(addresses, chain="base", days=49_999 / 86400, **kw)
        self.assertTrue(ok)
        return results[PAYTO.lower()], calls

    def test_few_addresses_take_a_tenth_of_the_calls_and_count_the_same(self):
        few, few_calls = self.sweep([PAYTO, "0x" + "5" * 40])
        many, many_calls = self.sweep([PAYTO, "0x" + "5" * 40, "0x" + "6" * 40])
        self.assertEqual([hi - lo + 1 for lo, hi in few_calls], [10000] * 5)
        self.assertEqual([hi - lo + 1 for lo, hi in many_calls], [1000] * 50)
        for key in ("tx", "payers", "raw_tx", "daily", "daily_usd", "amount_sum_usd", "week_payers", "max_window_tx"):
            self.assertEqual(few[key], many[key], key)
        self.assertEqual((few["tx"], few["max_window_tx"]), (3, 2))

    def test_a_slice_of_the_window_is_swept_on_its_own(self):
        got, calls = self.sweep([PAYTO], block_range=(20_150, 21_999))
        self.assertEqual(calls, [(20_150, 21_999)])
        self.assertEqual(got["tx"], 2)


class WeeklySweepTests(TemporaryDatabaseTestCase):
    """--weekly: the week's first run reads every address and writes the whole weeks; after it only
    listings never read are read, and not for an address that sweep has read."""

    BASE, OFFLINE, POLYGON, CELO = "0x" + "2" * 40, "0x" + "3" * 40, "0x" + "1" * 40, "0x" + "4" * 40
    READING = {
        "tx": 9, "payers": 4, "payer_ids": ["p1", "p2", "p3", "p9"], "max_window_tx": 1, "amount_sum_usd": 13.5,
        "amounts": {}, "daily": {"2026-12-22": 2, "2026-12-15": 1, "2026-12-28": 1, "2026-11-29": 5},
        "daily_usd": {"2026-12-22": 3.0, "2026-12-15": 1.0, "2026-12-28": 0.5, "2026-11-29": 9.0},
        "week_payers": {"2026-W52": ["p1", "p2"], "2026-W51": ["p1"], "2026-W53": ["p3"], "2026-W48": ["p9"]},
    }

    def setUp(self):
        super().setUp()
        import calendar
        self.monday = calendar.timegm((2026, 12, 28, 8, 0, 0))
        self.ids = {}
        for slug, net, pt, health in [("on-polygon", "eip155:137", self.POLYGON, "ok"),
                                      ("on-base", "eip155:8453", self.BASE, "ok"),
                                      ("off-base", "eip155:8453", self.OFFLINE, "down")]:
            self.add_listing(slug, net, pt, health)
        with db.writer() as conn:
            # read five days ago: not due before the next sweep of every address
            conn.execute("UPDATE services SET payto_checked=?, payto_tx_30d=9 WHERE id=?",
                         (self.monday - 5 * 86400, self.ids["on-polygon"]))

    def add_listing(self, slug, net, pt, health="ok"):
        import json
        with db.writer() as conn:
            _, sid = db.upsert_service(conn, dict(slug=slug, name=slug, url="https://%s.example/x" % slug,
                                                  source="fixture", source_id=slug, health=health))
            conn.execute("UPDATE services SET payment=? WHERE id=?",
                         (json.dumps({"accepts": [{"network": net, "pay_to": pt}]}), sid))
            self.ids[slug] = sid

    def stored(self, address, tx, when):
        """A reading of the address the table holds from an earlier run."""
        with db.writer() as conn:
            db.record_payto_activity(conn, {("base", address): dict(self.READING, tx=tx, payers=3, ok=True)}, when)

    def listing(self, slug):
        with closing(db.connect(read_only=True)) as conn:
            return tuple(conn.execute("SELECT payto_tx_30d, payto_payers_30d, payto_checked FROM services WHERE id=?",
                                      (self.ids[slug],)).fetchone())

    def run_weekly(self, swept=False, failing=(), **kw):
        """swept: a sweep of every address wrote its weeks an hour ago. failing: chains whose nodes answer nothing."""
        asked = {"bulk": [], "one": []}

        def bulk(addrs, chain="base", **kw):
            if chain in failing:
                return {}, False
            asked["bulk"].extend(addrs)
            return {a.lower(): dict(self.READING) for a in addrs}, True

        def one(pt, chain="base", **kw):
            if chain in failing:
                return {"tx": 0, "payers": 0, "ok": False, "capped": False}
            asked["one"].append(pt)
            return {"tx": 5, "payers": 1, "ok": True, "capped": False, "payer_ids": ["x"]}

        if swept:
            with db.writer() as conn:
                db.record_onchain_weeks(conn, [("2026-W40", "online", 1, 1.0, 1, 1, 1)], self.monday - 3600)
        with patch.object(jobs.time, "time", return_value=float(self.monday)), \
                patch.object(jobs, "_week_start", return_value=self.monday - 3 * 3600), \
                patch.object(jobs.crawlers, "BULK_LOG_CHAINS", {"base": None, "celo": None}), \
                patch.object(jobs.crawlers, "fetch_chain_activity_bulk", side_effect=bulk), \
                patch.object(jobs.crawlers, "fetch_payto_activity", side_effect=one), \
                patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain(weekly=True, **kw)
            swept_after = jobs._swept_this_week()
        with closing(db.connect(read_only=True)) as conn:
            weeks = {(r[0], r[1]): tuple(r[2:]) for r in conn.execute(
                "SELECT week, scope, payments, amount_usd, payers, paid_addresses, addresses FROM onchain_weeks "
                "WHERE week != '2026-W40'")}
            kept = {r[0]: tuple(r[1:]) for r in conn.execute(
                "SELECT address, daily_usd_json, weekly_payers_json, checked_at, tx_30d FROM payto_activity")}
        return asked, weeks, kept, swept_after

    def test_the_weeks_first_run_reads_every_address_and_writes_the_whole_weeks(self):
        import json
        asked, weeks, kept, swept_after = self.run_weekly()
        self.assertEqual(asked["one"], [self.POLYGON])
        self.assertEqual(sorted(asked["bulk"]), [self.BASE, self.OFFLINE])
        # W49 to W52 lie whole inside the 30 days; W53 has only begun and W48 began before them
        self.assertEqual(sorted(weeks), [(week, scope) for week in ("2026-W49", "2026-W50", "2026-W51", "2026-W52")
                                         for scope in ("all", "online")])
        # (payments, USDC, distinct payers, paid addresses, addresses swept); the address of the offline API is in "all" only,
        # the Polygon address is read without days and in neither
        self.assertEqual(weeks[("2026-W52", "online")], (2, 3.0, 2, 1, 1))
        self.assertEqual(weeks[("2026-W52", "all")], (4, 6.0, 2, 2, 2))
        self.assertEqual(weeks[("2026-W51", "online")], (1, 1.0, 1, 1, 1))
        self.assertEqual(weeks[("2026-W50", "all")], (0, 0.0, 0, 0, 2))  # a week without a payment is a row of zeros
        self.assertEqual(json.loads(kept[self.BASE][0])["2026-12-22"], 3.0)
        self.assertEqual(json.loads(kept[self.BASE][1]), {"2026-W48": 1, "2026-W51": 1, "2026-W52": 2, "2026-W53": 1})
        self.assertTrue(swept_after)

    def test_after_the_weeks_sweep_only_listings_never_read_are_read(self):
        asked, weeks, _kept, _after = self.run_weekly(swept=True)
        self.assertEqual(asked["one"], [])  # the Polygon listing was read five days ago: it waits for the next sweep
        self.assertEqual(sorted(asked["bulk"]), [self.BASE, self.OFFLINE])
        self.assertEqual(weeks, {})  # a part of the addresses says nothing about a week

    def test_every_address_can_still_be_asked_for_after_the_weeks_sweep(self):
        asked, _weeks, _kept, _after = self.run_weekly(swept=True, refresh_all=True)
        self.assertEqual(asked["one"], [self.POLYGON])

    def test_an_address_the_weeks_sweep_read_is_not_read_again_for_a_new_listing(self):
        self.stored(self.BASE, tx=7, when=self.monday - 3600)
        asked, _weeks, kept, _after = self.run_weekly(swept=True)
        self.assertEqual(asked["bulk"], [self.OFFLINE])
        self.assertEqual(self.listing("on-base"), (7, 3, self.monday))
        self.assertEqual(self.listing("off-base"), (9, 4, self.monday))
        # the stored reading is left as the sweep wrote it
        self.assertEqual(kept[self.BASE][2:], (self.monday - 3600, 7))
        self.assertIn("2026-12-22", kept[self.BASE][0])

    def test_no_chain_is_asked_when_every_new_listing_advertises_an_address_already_read(self):
        self.stored(self.BASE, tx=7, when=self.monday - 3600)
        self.stored(self.OFFLINE, tx=0, when=self.monday - 3600)
        asked, _weeks, _kept, _after = self.run_weekly(swept=True)
        self.assertEqual(asked, {"bulk": [], "one": []})
        self.assertEqual(self.listing("on-base"), (7, 3, self.monday))
        self.assertEqual(self.listing("off-base")[0], 0)

    def test_a_reading_from_before_this_week_is_not_taken_over(self):
        self.stored(self.BASE, tx=7, when=self.monday - 5 * 86400)
        asked, _weeks, _kept, _after = self.run_weekly(swept=True)
        self.assertEqual(sorted(asked["bulk"]), [self.BASE, self.OFFLINE])
        self.assertEqual(self.listing("on-base")[0], 9)

    def test_weeks_are_not_written_when_an_address_with_payments_comes_back_without_its_days(self):
        self.stored(self.BASE, tx=5, when=self.monday - 7 * 86400)
        asked, weeks, _kept, swept_after = self.run_weekly(failing={"base"})
        self.assertEqual(weeks, {})
        self.assertFalse(swept_after)  # so the next run reads every address again
        self.assertEqual(asked["one"], [self.POLYGON])
        self.assertEqual(self.listing("on-polygon")[0], 5)  # what was read is still written
        self.assertEqual(self.listing("on-base")[0], None)  # and what was not keeps what it had

    def test_a_chain_that_had_no_payments_does_not_hold_the_weeks_back(self):
        self.add_listing("on-celo", "eip155:42220", self.CELO)
        _asked, weeks, _kept, swept_after = self.run_weekly(failing={"celo"})
        self.assertEqual(weeks[("2026-W52", "online")], (2, 3.0, 2, 1, 1))
        self.assertTrue(swept_after)

    def test_the_week_begins_on_monday_by_the_hosts_clock(self):
        import time
        monday = int(time.mktime((2026, 12, 28, 0, 0, 0, 0, 0, -1)))
        self.assertEqual(jobs._week_start(time.mktime((2026, 12, 30, 15, 0, 0, 0, 0, -1))), monday)
        self.assertEqual(jobs._week_start(monday), monday)
        self.assertEqual(jobs._week_start(monday - 1), monday - 7 * 86400)
        with db.writer() as conn:
            db.record_onchain_weeks(conn, [("2026-W51", "online", 1, 1.0, 1, 1, 1)], monday - 1)
        self.assertFalse(jobs._swept_this_week(monday + 3600))
        with db.writer() as conn:
            db.record_onchain_weeks(conn, [("2026-W52", "online", 1, 1.0, 1, 1, 1)], monday)
        self.assertTrue(jobs._swept_this_week(monday + 3600))


class SolanaOnlyListingTests(TemporaryDatabaseTestCase):
    def test_solana_only_listing_gets_null_demand_not_zero(self):
        import json as _json
        sol = "985iFjbnGQ3dJcwXnfRCMSrH4Jnc3kW1N6msR64B5KX1"
        with db.writer() as conn:
            _, sid = db.upsert_service(conn, dict(slug="on-sol", name="on-sol", url="https://sol.example/x",
                                                  source="fixture", source_id="on-sol", health="ok"))
            conn.execute("UPDATE services SET payment=?, payto_tx_30d=99, payto_payers_30d=9, tx_30d=99 "
                         "WHERE id=?",
                         (_json.dumps({"accepts": [{"network": "solana", "pay_to": sol}]}), sid))
        with patch.object(jobs.time, "sleep"), patch.object(jobs, "cmd_rescore"):
            jobs.cmd_onchain()
        with closing(db.connect(read_only=True)) as conn:
            row = conn.execute("SELECT payto_checked, payto_tx_30d, payto_payers_30d, tx_30d "
                               "FROM services WHERE id=?", (sid,)).fetchone()
        self.assertIsNotNone(row[0])
        self.assertEqual(tuple(row[1:]), (None, None, None))
