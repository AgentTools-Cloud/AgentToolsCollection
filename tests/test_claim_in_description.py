"""A claim token in the description of an agent card that a marketplace writes (offline, 2027-01-02)."""

import json
import unittest
from unittest.mock import patch

from directory import a2a, ownership


def card(description, skill="Demand check."):
    return {"name": "CountHatch", "description": description, "version": "1", "url": "https://counthatch.market.example/a2a",
            "skills": [{"id": "s", "name": "S", "description": skill}]}


class ClaimInDescriptionTests(unittest.TestCase):
    """A marketplace writes the card; its operator can only write the description."""

    TOKEN = ownership.new_token()

    def check(self, documents, token=None):
        def read(host, path, accept):
            body = documents.get(path)
            return ownership._FetchResponse(200 if body else 404, json.dumps(body or {}).encode(), {})
        with patch.object(ownership, "_fetch", side_effect=read):
            return ownership.probe("descriptor", "counthatch.market.example", token or self.TOKEN)[0]

    def test_the_token_in_the_description_of_the_card_proves_control(self):
        text = "Demand checks. atc-verify=" + self.TOKEN
        documents = {"/.well-known/agent-card.json": card(text), "/.well-known/x402": {"recipients": []}}
        self.assertTrue(self.check(documents))
        self.assertTrue(self.check(documents, ownership.HashedToken(ownership.token_hash(self.TOKEN))))
        self.assertFalse(self.check(documents, ownership.new_token()))

    def test_nowhere_else_and_in_no_other_form(self):
        for where, document in {
            "/.well-known/x402": {"description": "atc-verify=" + self.TOKEN},
            "/.well-known/agent-card.json": card("Ask me about " + self.TOKEN),
            "/.well-known/agent.json": card("Demand checks.", "atc-verify=" + self.TOKEN),
        }.items():
            with self.subTest(where):
                self.assertFalse(self.check({where: document}))

    def test_the_listing_does_not_show_it(self):
        text = "Demand checks.\n\natc-verify=%s\nPaid per call." % self.TOKEN
        row = a2a.card_to_row(card(text, text), "https://counthatch.market.example/.well-known/agent-card.json")
        self.assertEqual(row["description"], "Demand checks.\nPaid per call.")
        self.assertEqual(row["skills"][0]["description"], "Demand checks.\nPaid per call.")


if __name__ == "__main__":
    unittest.main()
