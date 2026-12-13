"""Check the full run and optionally rebuild one day to prove idempotency."""

import argparse
import csv
import json
import shutil
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from pipeline import read_config, run
from reporting import summarize


def totals(frame):
    expressions = [F.count("*").alias("rows"), F.countDistinct("fid").alias("unique_fid")]
    for field in ("is_click", "is_conversion", "revenue", "amount_usd"):
        if field in frame.columns:
            expressions.append(F.sum(field).cast("string").alias(field))
    return frame.agg(*expressions).first().asDict()


def compare(spark, before, after):
    result = {}
    for name in ("impressions", "training"):
        old, new = [spark.read.parquet(str(path / name)) for path in (before, after)]
        checks = {
            "before": totals(old),
            "after": totals(new),
            "removed": old.exceptAll(new).count(),
            "added": new.exceptAll(old).count(),
        }
        if checks["before"] != checks["after"] or checks["removed"] or checks["added"]:
            raise ValueError(f"{name}: repeat changed the snapshot")
        result[name] = checks
    return result


def repeat_day(spark, config, day):
    current = config["warehouse_root"] / "current"
    audit = config["reports_root"] / f"{day}.json"
    original = json.loads(audit.read_text())
    with TemporaryDirectory(dir=config["warehouse_root"]) as tmp:
        before = Path(tmp) / "before"
        shutil.copytree(current, before)
        run(spark, config, day, day)
        comparison = compare(spark, before, current)
    if json.loads(audit.read_text()) != original:
        raise ValueError(f"{day}: daily audit changed")
    result = {"date": str(day), **comparison}
    (config["reports_root"] / "repeat.json").write_text(json.dumps(result, indent=2) + "\n")


def write_amount_checks(writer, mart):
    for label, condition in [
        ("amount_above_1m_usd", F.col("amount_usd") > 1000000),
        ("missing_amount_usd", F.col("amount_usd").isNull()),
    ]:
        flagged = (
            mart.where(condition)
            .groupBy("shown_day")
            .agg(F.count("*").alias("n"), F.min(F.sha2("fid", 256)).alias("example"))
        )
        for group in flagged.orderBy("shown_day").collect():
            writer.writerow(
                [
                    group.shown_day,
                    "training",
                    label,
                    group.n,
                    group.example,
                    "preserve calculated amount or null; no imputation or clipping",
                ]
            )


def write_arrival_groups(writer, events, table, key, rule, action):
    by_delivery = events.groupBy("delivery").agg(
        F.count("*").alias("rows"), F.min(F.sha2(key, 256)).alias("example")
    )
    for group in by_delivery.orderBy("delivery").collect():
        writer.writerow([group.delivery, table, rule, group.rows, group.example, action])


def write_arrival_checks(writer, spark, warehouse, sizes):
    for table, key in [
        ("requests", "request_id"),
        ("orders", "order_id"),
        ("impressions", "impression_id"),
        ("clicks", "click_id"),
        ("postbacks", "postback_id"),
    ]:
        raw = spark.read.parquet(str(warehouse / "staging" / "dt=*" / table)).select(
            key,
            "created_at",
            F.regexp_extract(F.input_file_name(), r"/dt=(\d{4}-\d{2}-\d{2})/", 1).alias("delivery"),
        )
        late = raw.where(F.to_date("created_at") < F.to_date("delivery"))
        write_arrival_groups(
            writer, late, table, key, "late_arrival", "retain event time and enforce delivery cutoff"
        )
        if table == "postbacks":
            first = raw.groupBy(key).agg(F.min("delivery").alias("first_seen"))
            repeated = raw.join(first, key, "inner").where("delivery > first_seen")
            write_arrival_groups(
                writer,
                repeated,
                table,
                key,
                "repeated_from_prior_day",
                "keep first delivery per postback_id",
            )
            if first.count() != sizes["daily.postbacks"]:
                raise ValueError("Postback deduplication failed")


def check_feature_dates(mart, requests, fact):
    if mart.where(
        "site_enrichment.valid_from > request_at OR campaign_enrichment.valid_from > request_at"
    ).take(1):
        raise ValueError("future enrichment")
    if requests.where("currency <> 'USD' AND to_date(fx_date) >= to_date(request_at)").take(1):
        raise ValueError("future FX rate")
    if requests.where("to_date(request_at) < snapshot_date").take(1):
        raise ValueError("future dimension snapshot")
    if fact.where("shown_day <> to_date(shown_at)").take(1):
        raise ValueError("event date mismatch")


def verify(spark, config):
    warehouse = config["warehouse_root"]
    reports = config["reports_root"]
    manifest = json.loads((config["input_root"] / "manifest.json").read_text())
    for folder in manifest["rows"]:
        if not (warehouse / "daily" / folder / "_SUCCESS").exists():
            raise ValueError(f"Incomplete run: {folder}")
    summarize(reports, manifest)

    sizes = {}
    first_day = min(manifest["rows"])
    for layer in ("staging", "dimensions", "daily"):
        for table in sorted((warehouse / layer / first_day).iterdir()):
            if table.is_dir():
                paths = warehouse / layer / "dt=*" / table.name
                sizes[f"{layer}.{table.name}"] = spark.read.parquet(str(paths)).count()

    requests = spark.read.parquet(str(warehouse / "daily/dt=*/requests"))
    if requests.select("request_id").distinct().count() != sizes["daily.requests"]:
        raise ValueError("Duplicate request_id")
    fact = spark.read.parquet(str(warehouse / "current/impressions"))
    mart = spark.read.parquet(str(warehouse / "current/training"))
    for name, frame in [("impressions", fact), ("training", mart)]:
        summary = totals(frame)
        if summary["rows"] != summary["unique_fid"] or summary["rows"] != sizes["daily.slots"]:
            raise ValueError(f"Wrong grain: {name}")
        sizes[name] = summary["rows"]

    keys = ["fid", "shown_day", "is_conversion", "is_click"]
    if fact.select(*keys).exceptAll(mart.select(*keys)).take(1):
        raise ValueError("Slot keys or labels differ")
    check_feature_dates(mart, requests, fact)
    with (reports / "data-quality.csv").open("a", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        write_amount_checks(writer, mart)
        write_arrival_checks(writer, spark, warehouse, sizes)
    (reports / "table-counts.json").write_text(json.dumps(sizes, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--repeat", type=date.fromisoformat, help="Reprocess an already loaded day")
    args = parser.parse_args()
    config = read_config(args.config)
    spark = SparkSession.builder.config(
        "spark.sql.session.timeZone", config["session_timezone"]
    ).getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        if args.repeat:
            repeat_day(spark, config, args.repeat)
        verify(spark, config)
    finally:
        spark.stop()
