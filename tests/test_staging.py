import gzip
import json
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from staging import read_source, stage_day
from staging_schemas import CSV_FIELDS


class StagingReaderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("staging-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_request_preserves_case_and_malformed_input(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "requests").mkdir()
            keys = {"orderid": "01", "orderId": "02", "orderID": "03"}
            good = json.dumps(
                {"request_id": "r", "data": {"orderData": keys}, "unexpected_field": [1, 2]}
            )
            with gzip.open(root / "requests/part.jsonl.gz", "wt") as stream:
                stream.write(good + "\n{broken\n")
            rows = {r._raw_json: r for r in read_source(self.spark, "requests", root).collect()}
            self.assertEqual(rows[good].data.orderData, keys)
            self.assertEqual(rows[good]._parse_errors, "")
            self.assertEqual(rows["{broken"]._parse_errors, "json")

    def test_csv_retains_invalid_boolean_and_multiline_title(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "dims").mkdir()
            (root / "dims/banner.csv").write_text(
                CSV_FIELDS["banner"].replace(" ", ",") + "\n"
                '1,test,"line one\nline two",1.00,2,t,image,,\n'
                "2,test,,1.00,2,unknown,image,,\n"
            )
            good, bad = read_source(self.spark, "banner", root).orderBy("id").collect()
            self.assertEqual(good.title, "line one\nline two")
            self.assertTrue(good.is_active)
            self.assertEqual(good._raw_fields.weight, "1.00")
            self.assertIsNone(bad.is_active)
            self.assertEqual(bad._raw_fields.is_active, "unknown")
            self.assertEqual(bad._parse_errors, "is_active")

    def test_reloading_orders_replaces_the_day(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp) / "dt=2026-08-24"
            folder.mkdir()
            source = folder / "orders.csv"
            header = CSV_FIELDS["orders"].replace(" ", ",") + "\n"
            source.write_text(header + "a,s,,,,1.00,USD,\n")
            stage = Path(tmp) / "staging" / folder.name
            with patch.dict("staging.TABLE_FILES", {"orders": "orders.csv"}, clear=True):
                first = stage_day(self.spark, folder, {"orders": 1}, stage)
                second = stage_day(self.spark, folder, {"orders": 1}, stage)
                self.assertEqual(first, second)
                source.write_text(header)
                with self.assertRaisesRegex(ValueError, "expected 1, read 0"):
                    stage_day(self.spark, folder, {"orders": 1}, stage)
            saved = self.spark.read.parquet(str(stage / "orders"))
            self.assertEqual([row.order_id for row in saved.collect()], ["a"])
