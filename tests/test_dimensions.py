import unittest
from datetime import date, datetime

from pyspark.sql import SparkSession

from dimensions import enrich_at_request, enrichment_history


class RequestTimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("dimension-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_boundaries_ties_missing_keys_and_snapshot_date(self):
        day = date(2026, 8, 24)
        morning = datetime.fromisoformat("2026-08-24T08:00:00+00:00")
        evening = datetime.fromisoformat("2026-08-24T18:00:00+00:00")
        fields = self.spark.createDataFrame(
            [
                ("b", "s", morning),
                ("a", "s", morning),
                ("z", "s", evening),
                ("n", None, morning),
                ("t", "s", None),
            ],
            "id string, site_id string, created_at timestamp",
        )
        stats = {}
        history = enrichment_history(fields, "site", day, stats)
        self.assertEqual(stats["missing_key_rows"], 2)
        self.assertEqual(stats["extra_rows_for_key"], 1)
        requests = self.spark.createDataFrame(
            [
                (1, "s", morning, day),
                (2, "s", evening, day),
                (3, "missing", morning, day),
                (4, "s", evening, date(2026, 8, 25)),
                (5, "s", datetime.fromisoformat("2026-08-24T07:59:59+00:00"), day),
                (6, "s", datetime.fromisoformat("2026-08-24T17:59:59+00:00"), day),
            ],
            "request_id int, site_id string, request_at timestamp, snapshot_date date",
        )
        rows = enrich_at_request(requests, history, "site").orderBy("request_id").collect()
        self.assertEqual(
            [r.site_enrichment.id if r.site_enrichment else None for r in rows],
            ["a", "z", None, None, None, "a"],
        )
