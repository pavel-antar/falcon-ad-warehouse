"""Process immutable deliveries in order, then refresh both output tables."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from dimensions import build_day
from facts import make_day, outcomes, read_partitions
from features import references
from staging import stage_day


def read_config(path):
    config = json.loads(path.read_text())
    for key in ("input_root", "warehouse_root", "reports_root", "reference_data_root"):
        config[key] = (path.parent / config[key]).resolve()
    return config


def process_delivery(spark, config, delivery_date, expected_counts, reference_data):
    warehouse = config["warehouse_root"]
    folder = f"dt={delivery_date}"
    stage = warehouse / "staging" / folder
    dimensions = warehouse / "dimensions" / folder
    daily = warehouse / "daily" / folder

    # A retry cannot use its own rows or later deliveries as history.
    previous = sorted(p for p in daily.parent.glob("dt=*") if p.name < folder)
    complete = daily / "_SUCCESS"
    complete.unlink(missing_ok=True)
    tables = stage_day(spark, config["input_root"] / folder, expected_counts, stage)
    lookups = build_day(spark, stage, dimensions, delivery_date)
    facts = make_day(spark, warehouse, delivery_date, previous, daily, reference_data)

    report = {"staging": tables, "dimensions": lookups, "facts": facts}
    path = config["reports_root"] / f"{delivery_date}.json"
    path.write_text(json.dumps(report, indent=2))
    complete.touch()
    print(delivery_date, facts["requests"]["rows"], facts["slots"]["rows"], flush=True)


def training_rows(slots):
    mart = slots.drop(
        "delivery_date",
        "impression_id",
        "shown_at",
        "revenue",
        "converted_day",
        "placement_found",
        "banner_found",
        "snapshot_date",
        "fx_date",
        "units_per_usd",
        "order_id",
    )
    # Future fetch boundaries and later revisions must stay out of training.
    for entity in ("site_enrichment", "campaign_enrichment"):
        mart = mart.withColumn(entity, F.col(entity).dropFields("valid_until", "updated_at"))
    return mart


def refresh_outputs(spark, warehouse):
    days = sorted((warehouse / "daily").glob("dt=*"))
    if not days:
        return
    if any(not (day / "_SUCCESS").exists() for day in days):
        raise ValueError("Retry incomplete deliveries before rebuilding outputs")

    slots = read_partitions(spark, days, "slots")
    clicks = read_partitions(spark, days, "clicks")
    postbacks = read_partitions(spark, days, "postbacks")
    labels = outcomes(clicks, postbacks)
    labelled = (
        slots.join(labels, "fid", "left")
        .fillna({"is_click": 0, "is_conversion": 0, "revenue": 0})
        .withColumn("shown_day", F.to_date("shown_at"))
    )
    fact = labelled.select(
        "delivery_date",
        "fid",
        "impression_id",
        "request_id",
        "position",
        "shown_at",
        "shown_day",
        "placement_id",
        "banner_id",
        "is_click",
        "is_conversion",
        "revenue",
        "converted_day",
    )
    for table, frame in [("impressions", fact), ("training", training_rows(labelled))]:
        frame.repartition("shown_day").write.mode("overwrite").partitionBy("shown_day").parquet(
            str(warehouse / "current" / table)
        )


def run(spark, config, start, end):
    root = config["input_root"]
    manifest = json.loads((root / "manifest.json").read_text())
    counts = manifest["rows"]
    first = date.fromisoformat(min(counts)[3:])
    last = date.fromisoformat(max(counts)[3:])
    if not first <= start <= end <= last:
        raise ValueError("Date range outside manifest")
    if {p.name for p in root.glob("dt=*")} != set(counts):
        raise ValueError("Delivery folders differ from manifest")

    for folder in sorted(counts):
        if (
            folder < f"dt={start}"
            and not (config["warehouse_root"] / "daily" / folder / "_SUCCESS").exists()
        ):
            raise ValueError(f"Process {folder} first")

    config["reports_root"].mkdir(parents=True, exist_ok=True)
    reference_data = references(config["reference_data_root"], first, last)
    day = start
    while day <= end:
        folder = f"dt={day}"
        if folder in counts:
            process_delivery(spark, config, day, counts[folder], reference_data)
        else:
            print(day, "missing_delivery", flush=True)
        day += timedelta(days=1)
    refresh_outputs(spark, config["warehouse_root"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--through", type=date.fromisoformat)
    args = parser.parse_args()
    config = read_config(args.config)
    spark = (
        SparkSession.builder.appName("Falcon")
        .config("spark.sql.session.timeZone", config["session_timezone"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run(spark, config, args.date, args.through or args.date)
    finally:
        spark.stop()
