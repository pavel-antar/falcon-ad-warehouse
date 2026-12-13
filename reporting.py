"""Turn the daily metrics into the run log and a CSV of quality checks."""

import csv
import json
from datetime import date, timedelta


def staging_checks(staging):
    action = "retain in staging"
    for record in staging:
        table = record["table"]
        for metric in ("expected", "read", "stored"):
            yield table, metric, record[metric], "", action
        for item in record["checks"]:
            yield table, item["check"], item["rows"], item["example_sha256"], action


def dimension_checks(dimensions):
    for table, stats in dimensions["source_checks"].items():
        yield (
            table,
            "excluded_missing_key",
            stats["missing_key_rows"],
            stats["missing_example_sha256"],
            "retain source only",
        )
        yield (
            table,
            "duplicate_lookup",
            stats["extra_rows_for_key"],
            stats["extra_example_sha256"],
            "select deterministic representative",
        )
    for table, stats in dimensions["outputs"].items():
        for name, value in stats.items():
            if name.endswith("_sha256"):
                continue
            sample = name.removesuffix("_reference").removesuffix("_unmatched") + "_example_sha256"
            yield "dim_" + table, name, value, stats.get(
                sample
            ), "preserve base key with nullable attributes"


def fact_checks(facts):
    retain = "keep record with nullable attributes"
    match_later = "retain unique event for subsequent matching"
    actions = {
        "requests": retain,
        "renders": "keep in render ledger; exclude additional or invalid rows from slots",
        "slots": retain,
        "conflicts": "select earliest render",
        "clicks": match_later,
        "postbacks": match_later,
    }
    for table, action in actions.items():
        metrics = facts[table]
        for name, value in metrics.items():
            if not name.endswith("_sample"):
                yield "daily_" + table, name, value, metrics.get(name + "_sample"), action


def summarize(reports, manifest):
    expected = manifest["rows"]
    day = date.fromisoformat(min(expected)[3:])
    last = date.fromisoformat(max(expected)[3:])
    log = []
    with (reports / "data-quality.csv").open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["date", "table", "check", "count", "example", "action"])
        while day <= last:
            if f"dt={day}" not in expected:
                log.append(f"{day} missing_delivery")
                writer.writerow(
                    [day, "delivery", "missing_folder", 1, day, "skip day and mark incomplete history"]
                )
            else:
                report = json.loads((reports / f"{day}.json").read_text())
                facts = report["facts"]
                for check in staging_checks(report["staging"]):
                    writer.writerow([day, *check])
                for check in dimension_checks(report["dimensions"]):
                    writer.writerow([day, *check])
                for check in fact_checks(facts):
                    writer.writerow([day, *check])

                renders = facts["renders"]
                slots = facts["slots"]["rows"]
                rejected = sum(renders[k] for k in ("invalid_key", "duplicate_event", "rerender"))
                difference = expected[f"dt={day}"]["impressions"] - slots - rejected
                if difference:
                    raise ValueError(f"{day}: unexplained renders: {difference}")
                log.append(
                    f"{day} ok tables={len(report['staging'])} requests={facts['requests']['rows']} "
                    f"renders={renders['rows']} slots={slots} rejected={rejected} difference={difference}"
                )
            day += timedelta(days=1)
    (reports / "full-run.log").write_text("\n".join(log) + "\n")
