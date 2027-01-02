import unittest

from directory import cards, crawlers, db

USDC_BASE = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"


def _accept(amount):
    return {"scheme": "exact", "network": "eip155:8453", "asset": USDC_BASE,
            "amount": str(amount), "payTo": "0x" + "1" * 40}


def _row(**extra):
    row = {
        "slug": "tiers", "name": "Tiers", "url": "https://example.test/a",
        "price_min": 1.0, "price_max": 1.0, "owner_verified": 0,
        "resource_samples": [
            {"url": "https://example.test/a", "accepts": [_accept(1_000_000)]},
            {"url": "https://example.test/b", "accepts": [_accept(2_000_000)]},
            {"url": "https://example.test/c", "accepts": [_accept(3_000_000)]},
            {"url": "https://example.test/d", "accepts": [_accept(5_000_000)]},
        ],
    }
    row.update(extra)
    return row


class ResourcePriceTests(unittest.TestCase):
    def test_each_resource_gets_its_own_price(self):
        row = _row()
        db._apply_resource_prices(row)
        self.assertEqual([s["price_usd"] for s in row["resource_samples"]],
                         [1.0, 2.0, 3.0, 5.0])

    def test_headline_span_covers_every_resource(self):
        row = _row()
        db._apply_resource_prices(row)
        self.assertEqual((row["price_min"], row["price_max"]), (1.0, 5.0))

    def test_span_is_only_widened(self):
        # The stored sample list is capped; a dearer tier beyond it must survive.
        row = _row(price_min=0.5, price_max=9.0)
        db._apply_resource_prices(row)
        self.assertEqual((row["price_min"], row["price_max"]), (0.5, 9.0))

    def test_a_price_the_owner_declared_is_kept_and_a_claim_alone_keeps_none(self):
        address = "https://example.test/a"
        declared = {"owner_declaration": {"version": 1, "primary_url": address, "fields": {}},
                    "call_info": {"primary_url": address, "owner_declaration_revision": "0" * 32}}
        for extra, dearest in ((declared, 1.0), ({}, 5.0)):
            row = _row(owner_verified=1, **extra)
            db._apply_resource_prices(row)
            self.assertEqual((row["price_min"], row["price_max"]), (1.0, dearest))
            self.assertEqual(row["resource_samples"][3]["price_usd"], 5.0)

    def test_unpriced_samples_leave_row_alone(self):
        row = _row(resource_samples=[{"url": "https://example.test/a"}])
        db._apply_resource_prices(row)
        self.assertEqual((row["price_min"], row["price_max"]), (1.0, 1.0))
        self.assertNotIn("price_usd", row["resource_samples"][0])

    def test_unknown_asset_is_not_priced(self):
        acc = _accept(5_000_000)
        acc["asset"] = "0x" + "9" * 40
        row = _row(resource_samples=[{"url": "https://example.test/a",
                                      "accepts": [acc]}])
        db._apply_resource_prices(row)
        self.assertNotIn("price_usd", row["resource_samples"][0])
        self.assertEqual(row["price_max"], 1.0)

    def test_estimated_usd_of_non_stablecoin_is_ignored(self):
        # Older crawls divided any token by 10**6; SOL must not become "USD".
        acc = {"network": "solana", "asset": "So11111111111111111111111111111111111111112",
               "max_amount_required": "50000000", "estimated_usd": 50.0}
        row = _row(resource_samples=[{"url": "https://example.test/a", "accepts": [acc]}])
        db._apply_resource_prices(row)
        self.assertNotIn("price_usd", row["resource_samples"][0])
        self.assertEqual(row["price_max"], 1.0)

    def test_lookalike_usdc_contract_is_ignored(self):
        acc = _accept(9_000_000)
        acc["asset"] = "0x833589fCD6eDb6E08f4c7C32D4f71b54bB3dDd6d"
        row = _row(resource_samples=[{"url": "https://example.test/a", "accepts": [acc]}])
        db._apply_resource_prices(row)
        self.assertEqual(row["price_max"], 1.0)

    def test_crawler_summary_shape_and_solana_usdc_are_priced(self):
        summary = {"network": "base", "asset": USDC_BASE, "max_amount_required": "2500000"}
        sol = {"network": "solana", "asset": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
               "max_amount_required": "4000000"}
        row = _row(resource_samples=[{"url": "https://example.test/a", "accepts": [summary]},
                                     {"url": "https://example.test/b", "accepts": [sol]}])
        db._apply_resource_prices(row)
        self.assertEqual([s["price_usd"] for s in row["resource_samples"]], [2.5, 4.0])
        self.assertEqual((row["price_min"], row["price_max"]), (1.0, 4.0))

    def test_service_card_exposes_span_and_per_resource_price(self):
        row = _row()
        db._apply_resource_prices(row)
        card = cards.build_service_card(row)
        self.assertEqual(card["payment"]["price_min_usd"], 1.0)
        self.assertEqual(card["payment"]["price_max_usd"], 5.0)
        self.assertEqual([s["price_usd"] for s in card["call"]["resource_samples"]],
                         [1.0, 2.0, 3.0, 5.0])

    def test_an_amount_asked_under_upto_is_a_ceiling(self):
        upto = dict(_accept(2500), scheme="upto")
        both = [{"url": "https://example.test/a", "accepts": [upto]},
                {"url": "https://example.test/b", "accepts": [_accept(3000)]}]
        for samples, schemes, listing in ((both, ["upto", None], "some"),
                                          (both[:1], ["upto"], "all"),
                                          (both[1:], [None], None),
                                          # a route payable either way has a fixed price
                                          ([{"url": "https://example.test/a", "accepts": [upto, _accept(2500)]}], [None], None)):
            with self.subTest(samples=samples):
                row = _row(price_min=0.0025, price_max=0.003, resource_samples=[dict(s) for s in samples])
                db._apply_resource_prices(row)
                self.assertEqual([s.get("price_scheme") for s in row["resource_samples"]], schemes)
                self.assertEqual(row.get("price_upto"), listing)
        # No resource is priced: the listing's own payment terms say what its price is.
        for payment, listing in (({"scheme": "upto", "accepts": [upto]}, "all"), ({"scheme": "exact"}, None), (None, None)):
            row = _row(resource_samples=[{"url": "https://example.test/a"}], payment=payment)
            db._apply_resource_prices(row)
            self.assertEqual(row.get("price_upto"), listing)
        row = _row(price_min=0.0025, price_max=0.003, resource_samples=both)
        db._apply_resource_prices(row)
        self.assertEqual(cards.build_service_card(row)["payment"]["price_upto"], "some")

    def test_accept_summary_reads_v2_amount(self):
        summary = crawlers._accept_summary(_accept(3_000_000), "https://example.test/c")
        self.assertEqual(summary["estimated_usd"], 3.0)

    def test_only_a_known_dollar_token_gives_a_v1_amount_a_price(self):
        """12-30: any token's amount was divided by a million; 0.001 ETH was shown as a billion dollars."""
        for network, asset, amount, usd in (
                ("base", "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", 10_000, 0.01),
                ("base", "eip155:8453/erc20:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", 10_000, 0.01),
                ("base", "0xd9aAEc86B65D86f6A7B5B1b0c42FFA531710b6CA", 100_000, 0.1),
                ("solana", "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB", 20_000, 0.02),
                ("base", "0x0000000000000000000000000000000000000000", 10 ** 15, None),
                ("solana", "So11111111111111111111111111111111111111112", 1_000_000, None),
                ("base", "0x60a3E35Cc302bFA44Cb288Bc5a4F316Fdb1adb42", 100_000, None)):  # euros
            with self.subTest(network=network, asset=asset):
                accept = {"scheme": "exact", "network": network, "asset": asset, "maxAmountRequired": str(amount)}
                self.assertEqual(crawlers._accept_summary(accept, "https://example.test/c")["estimated_usd"], usd)


if __name__ == "__main__":
    unittest.main()
