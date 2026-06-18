import unittest

from arbdash.polymarket import PolymarketBook, PolymarketMarket


class PolymarketParsingTests(unittest.TestCase):
    def test_market_parses_gamma_string_arrays(self) -> None:
        market = PolymarketMarket.from_gamma(
            {
                "id": "123",
                "question": "Will Team A beat Team B?",
                "slug": "team-a-team-b",
                "conditionId": "0xcondition",
                "outcomes": '["Yes","No"]',
                "clobTokenIds": '["111","222"]',
                "outcomePrices": '["0.64","0.36"]',
                "active": True,
                "closed": False,
                "acceptingOrders": True,
                "enableOrderBook": True,
                "endDateIso": "2026-06-18T20:00:00Z",
                "category": "Sports",
                "volumeNum": 1234.5,
                "liquidityNum": "678.9",
            }
        )

        self.assertTrue(market.is_tradeable)
        self.assertEqual(market.token_id_for("yes"), "111")
        self.assertEqual(market.tokens[0].outcome, "Yes")
        self.assertEqual(market.tokens[0].gamma_price, 0.64)
        self.assertEqual(market.volume, 1234.5)
        self.assertEqual(market.liquidity, 678.9)

    def test_book_quote_uses_best_bid_and_lowest_ask(self) -> None:
        book = PolymarketBook.from_clob(
            {
                "market": "0xcondition",
                "asset_id": "111",
                "timestamp": "123",
                "bids": [
                    {"price": "0.40", "size": "50"},
                    {"price": "0.42", "size": "20"},
                ],
                "asks": [
                    {"price": "0.45", "size": "15.5"},
                    {"price": "0.44", "size": "10.5"},
                    {"price": "0.44", "size": "9.5"},
                ],
                "min_order_size": "1",
                "tick_size": "0.01",
                "neg_risk": False,
                "last_trade_price": "0.43",
            }
        )

        quote = book.quote()

        self.assertEqual(quote.bid_prob, 0.42)
        self.assertEqual(quote.ask_prob, 0.44)
        self.assertEqual(quote.ask_size, 20)
        self.assertAlmostEqual(quote.spread or 0.0, 0.02)


if __name__ == "__main__":
    unittest.main()
