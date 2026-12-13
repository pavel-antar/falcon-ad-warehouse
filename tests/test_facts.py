from datetime import date
import unittest
from pyspark.sql import SparkSession, functions as F
from features import device_features, history, usd
from facts import choose_order_values, first_event, outcomes, rank_renders


class FactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName("fact-tests").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_order_fallback_requires_unique_available_match(self):
        requests = self.spark.createDataFrame(
            [
                ("at_request", 1, 10, None, None),
                ("later", 1, 11, None, None),
                ("ambiguous", 2, 9, None, None),
                ("same_amount", 1, 9, 20, None),
                ("different_amount", 1, 9, 25, None),
                ("payload_wins", 1, 9, 20, "EUR"),
            ],
            "request_id string, matches int, created_at int, payload_amount int, payload_currency string",
        )
        matched = requests.selectExpr("*", "10 as request_at", "20 as amount", "'usd' as currency")
        resolved = choose_order_values(matched).collect()
        self.assertEqual(
            {row.request_id: (row.amount, row.currency) for row in resolved},
            {
                "at_request": (20, "USD"),
                "later": (None, None),
                "ambiguous": (None, None),
                "same_amount": (20, "USD"),
                "different_amount": (25, None),
                "payload_wins": (20, "EUR"),
            },
        )

    def test_render_order_and_decode(self):
        df = (
            self.spark.createDataFrame(
                [("UjQyOjE", "b", 2), ("UjQyOjE", "a", 1), ("UjQyOjE", "a", 1), ("!", "c", 1)],
                "fid string, impression_id string, created_at int",
            )
            .withColumn("placement_id", F.lit("p"))
            .withColumn("banner_id", F.lit("b"))
        )
        rows = rank_renders(df).collect()
        self.assertCountEqual(
            [row.reason for row in rows], [None, "invalid_key", "duplicate_event", "rerender"]
        )
        first = next(r for r in rows if r.reason is None)
        self.assertEqual((first.request_id, first.position, first.impression_id), ("R42", 1, "a"))

    def test_history_boundaries_and_delayed_conversion(self):
        day = date.fromisoformat
        rows = [
            ("a", day("2026-08-24"), day("2026-08-27")),
            ("a", day("2026-08-18"), day("2026-08-19")),
            ("a", day("2026-07-28"), None),
            ("a", day("2026-07-27"), None),
        ]
        frame = self.spark.createDataFrame(
            rows, "publisher_id string, shown_day date, converted_day date"
        )
        tuesday = history(frame, day("2026-08-25")).first()
        self.assertEqual(tuesday.publisher_cvr_7d, 0.5)
        self.assertAlmostEqual(tuesday.publisher_cvr_28d, 1 / 3)
        self.assertEqual(history(frame, day("2026-08-28")).first().publisher_cvr_7d, 1)
        self.assertIsNone(history(frame, day("2026-07-27")).first().publisher_cvr_7d)

    def test_user_agent_and_fx(self):
        agents = self.spark.createDataFrame([("iPhone Mobile Safari/605",), ("",)], ["user_agent"])
        rows = device_features(agents).withColumn("usd", usd(F.lit(100), F.lit(0.8))).collect()
        self.assertEqual((rows[0].os, rows[0].device_type, rows[0].browser), ("iOS", "mobile", "Safari"))
        self.assertEqual(rows[1].browser, "unknown")
        self.assertEqual(rows[0].usd, 125)

    def test_postback_changes_only_its_slot_once(self):
        events = self.spark.sql(
            """
            SELECT 'p' AS postback_id, 'slot' AS fid, DATE '2026-08-27' AS arrival,
                   TIMESTAMP '2026-08-27 08:00:00' AS created_at, 7.78 AS revenue
        """
        )
        posts = first_event(events.unionByName(events), "postback_id")
        labels = outcomes(events.limit(0), posts).first()
        self.assertEqual((labels.is_conversion, labels.is_click, str(labels.revenue)), (1, 0, "7.78"))

    def test_multiple_clicks_do_not_multiply_revenue(self):
        clicks = self.spark.createDataFrame([("a",), ("a",), ("b",)], ["fid"])
        postbacks = self.spark.sql(
            """
            SELECT fid, revenue, DATE '2026-08-28' AS arrival, TIMESTAMP '2026-08-25' AS created_at
            FROM VALUES ('a', 5), ('a', 10) AS events(fid, revenue)
        """
        )
        rows = outcomes(clicks, postbacks).orderBy("fid").collect()
        self.assertEqual(len(rows), 2)
        self.assertEqual(
            (rows[0].is_click, rows[0].revenue, rows[0].converted_day), (1, 15, date(2026, 8, 28))
        )
        self.assertEqual((rows[1].is_click, rows[1].is_conversion), (1, 0))

    def test_previous_quote_and_public_holiday(self):
        from features import add_context
        import holidays

        ctx = self.spark.sql(
            """
            SELECT 'EUR' AS currency, 'US' AS country, 100.0 AS amount,
                   TIMESTAMP '2026-07-04 10:00:00' AS request_at
        """
        )
        rates = {"2026-07-03": {"EUR": 0.8}, "2026-07-04": {"EUR": 1.0}}
        result = add_context(ctx, date(2026, 7, 4), rates, {"US": holidays.US(years=2026)}).first()
        self.assertEqual(
            (result.is_holiday, result.amount_usd, result.fx_date), (True, 125, "2026-07-03")
        )
