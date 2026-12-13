"""Load a complete daily delivery into local Parquet staging."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from staging_schemas import (
    TABLE_FILES,
    CSV_FIELDS,
    CSV_TYPES,
    ENRICHMENT_SCHEMA,
    PARQUET_SCHEMAS,
    REQUEST_SCHEMA,
    SOURCE_KEYS,
)


def read_source(spark: SparkSession, table: str, folder: Path) -> DataFrame:
    paths = [str(p) for p in sorted(folder.glob(TABLE_FILES[table]))]

    if not paths:
        raise FileNotFoundError(f"{folder.name}/{table}")

    if table in PARQUET_SCHEMAS:
        return spark.read.schema(PARQUET_SCHEMAS[table]).parquet(*paths)

    if table in CSV_FIELDS:
        return read_csv(spark, table, paths)
    return read_json_lines(spark, table, paths)


def read_csv(spark, table, paths):
    # Parse from strings so failed casts retain the exact source value.
    fields = CSV_FIELDS[table].split()
    schema = ", ".join(f"{name} string" for name in fields) + ", _corrupt_record string"
    raw = (
        spark.read.schema(schema)
        .options(header=True, enforceSchema=False, multiLine=True, escape='"', mode="PERMISSIVE")
        .csv(paths)
    )

    typed = raw.withColumn("_raw_fields", F.struct(*fields))
    failures = [F.when(F.col("_corrupt_record").isNotNull(), F.lit("csv"))]

    for name in fields:
        if name in CSV_TYPES:
            typed = typed.withColumn(name, F.col(name).try_cast(CSV_TYPES[name]))
            invalid = F.col(f"_raw_fields.{name}").isNotNull() & F.col(name).isNull()
            failures.append(F.when(invalid, F.lit(name)))
    return typed.withColumn("_parse_errors", F.concat_ws(",", *failures))


def read_json_lines(spark, table, paths):
    schema = (
        REQUEST_SCHEMA
        if table == "requests"
        else ENRICHMENT_SCHEMA.format(entity=table.removesuffix("_enrichment"))
    )
    lines = spark.read.text(paths).withColumnRenamed("value", "_raw_json")
    parsed = lines.withColumn("record", F.from_json("_raw_json", schema))
    invalid = F.col("record").isNull() | F.col("record._corrupt_record").isNotNull()

    return parsed.withColumn("_parse_errors", F.when(invalid, "json").otherwise("")).select(
        "record.*", "_raw_json", "_parse_errors"
    )


def quality_checks(frame: DataFrame, table: str) -> dict:
    keys = SOURCE_KEYS.get(table, ["id"])
    missing = F.lit(False)

    for name in keys:
        missing = missing | F.col(name).isNull() | (F.trim(F.col(name)) == "")

    invalid = F.col("_parse_errors") != "" if "_parse_errors" in frame.columns else F.lit(False)
    row_hash = F.sha2(F.to_json(F.struct("*")), 256)

    stats = (
        frame.agg(
            F.count("*").alias("stored"),
            F.count_if(invalid).alias("parse_errors"),
            F.min(F.when(invalid, row_hash)).alias("parse_example"),
            F.count_if(missing).alias("missing_keys"),
            F.min(F.when(missing, row_hash)).alias("missing_example"),
        )
        .first()
        .asDict()
    )

    repeated = (
        frame.where(~missing)
        .groupBy(*keys)
        .count()
        .where("count > 1")
        .agg(
            F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra"),
            F.min(F.sha2(F.to_json(F.struct(*keys)), 256)).alias("example"),
        )
        .first()
    )

    return {
        "stored": stats["stored"],
        "checks": [
            {
                "check": "parse_errors",
                "rows": stats["parse_errors"],
                "example_sha256": stats["parse_example"],
            },
            {
                "check": "missing_key",
                "rows": stats["missing_keys"],
                "example_sha256": stats["missing_example"],
            },
            {"check": "extra_rows_for_key", "rows": repeated.extra, "example_sha256": repeated.example},
        ],
        "action": "retain all source records",
    }


def stage_day(spark, folder, expected_counts, destination):
    """Replace this delivery only. Keep malformed rows and report parsing failures."""
    tables = []
    for table in TABLE_FILES:
        source = read_source(spark, table, folder)
        expected = expected_counts[table]
        actual = source.count()
        if actual != expected:
            raise ValueError(f"{folder.name}/{table}: expected {expected}, read {actual}")

        path = str(destination / table)
        source.write.mode("overwrite").parquet(path)
        saved = spark.read.parquet(path)
        metrics = quality_checks(saved, table)
        if metrics["stored"] != actual:
            raise ValueError(f"{folder.name}/{table}: lost rows while writing")
        tables.append({"table": table, "expected": expected, "read": actual, **metrics})
    return tables
