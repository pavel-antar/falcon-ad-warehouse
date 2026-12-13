"""Daily lookup dimensions and request-time enrichment from staging."""

from pyspark.sql import Window, functions as F


def business_fields(frame):
    return frame.select(*[name for name in frame.columns if not name.startswith("_")])


def unique_rows(frame, keys, ordering, report):
    """Keep one deterministic row per complete key, retaining all originals in staging."""
    key_groups = Window.partitionBy(*keys)
    ranked = frame.withColumn("_rank", F.row_number().over(key_groups.orderBy(*ordering)))
    missing = F.lit(False)
    for key in keys:
        missing = missing | F.col(key).isNull()
        if dict(frame.dtypes)[key] == "string":
            missing = missing | (F.trim(F.col(key)) == "")
    extra = ~missing & (F.col("_rank") > 1)
    example = F.sha2(F.to_json(F.struct(*frame.columns)), 256)
    stats = ranked.agg(
        F.count("*").alias("input_rows"),
        F.count_if(missing).alias("missing_key_rows"),
        F.min(F.when(missing, example)).alias("missing_example_sha256"),
        F.count_if(extra).alias("extra_rows_for_key"),
        F.min(F.when(extra, example)).alias("extra_example_sha256"),
    ).first()
    report.update(stats.asDict())
    return ranked.where(~missing & (F.col("_rank") == 1)).drop("_rank")


def enrichment_history(frame, entity, snapshot_date, report):
    fields = business_fields(frame)
    entity_key = f"{entity}_id"
    ordering = [F.col("id").asc_nulls_last(), F.to_json(F.struct(*fields.columns))]
    fetches = unique_rows(fields, [entity_key, "created_at"], ordering, report)
    window = Window.partitionBy(entity_key).orderBy("created_at")
    return (
        fetches.withColumn("valid_until", F.lead("created_at").over(window))
        .withColumnRenamed("created_at", "valid_from")
        .withColumn("snapshot_date", F.lit(snapshot_date))
    )


def enrich_at_request(requests, history, entity):
    key = f"{entity}_id"
    left, right = requests.alias("r"), history.alias("h")
    same_entity = left[key] == right[key]
    same_snapshot = left.snapshot_date == right.snapshot_date
    already_available = right.valid_from <= left.request_at
    still_current = right.valid_until.isNull() | (left.request_at < right.valid_until)
    match = same_entity & same_snapshot & already_available & still_current
    attributes = [right[c].alias(c) for c in history.columns if c not in (key, "snapshot_date")]
    value = F.when(right.valid_from.isNotNull(), F.struct(*attributes))
    return left.join(right, match, "left").select("r.*", value.alias(f"{entity}_enrichment"))


def join_dimension(base, tables, edges):
    frame = tables[base]
    for foreign_key, parent in edges:
        frame = frame.join(tables[parent], frame[foreign_key] == tables[parent][f"{parent}_id"], "left")
    return frame


PLACEMENT_EDGES = [
    ("placement_site_id", "site"),
    ("site_publisher_id", "publisher"),
    ("publisher_platform_id", "platform"),
    ("site_category_id", "category"),
]
BANNER_EDGES = [
    ("banner_campaign_id", "campaign"),
    ("campaign_advertiser_id", "advertiser"),
    ("campaign_category_id", "category"),
]


def read_dimension_sources(spark, source, snapshot_date, report):
    tables = {}
    for name in (
        "placement",
        "site",
        "publisher",
        "platform",
        "category",
        "banner",
        "campaign",
        "advertiser",
    ):
        fields = business_fields(spark.read.parquet(str(source / name)))
        stats = {}
        rows = unique_rows(fields, ["id"], [F.to_json(F.struct(*fields.columns))], stats)
        report["source_checks"][name] = stats
        tables[name] = rows.select(*[F.col(c).alias(f"{name}_{c}") for c in rows.columns])
        if name == "publisher":
            stats["updated_after_snapshot_date"] = rows.where(
                F.to_date("updated_at") > F.lit(snapshot_date)
            ).count()

    return tables


def dimension_metrics(saved, base, edges):
    key = F.col(f"{base}_id")
    metrics = [F.count("*").alias("rows"), F.countDistinct(key).alias("distinct_keys")]
    for foreign_key, parent in edges:
        orphan = F.col(foreign_key).isNotNull() & F.col(f"{parent}_id").isNull()
        child = foreign_key.split("_", 1)[0]
        missing = F.col(f"{child}_id").isNotNull() & F.col(foreign_key).isNull()
        metrics.extend(
            [
                F.count_if(missing).alias(f"{parent}_missing_reference"),
                F.min(F.when(missing, F.sha2(key, 256))).alias(f"{parent}_missing_example_sha256"),
                F.count_if(orphan).alias(f"{parent}_unmatched"),
                F.min(F.when(orphan, F.sha2(key, 256))).alias(f"{parent}_example_sha256"),
            ]
        )
    return saved.agg(*metrics).first().asDict()


def write_dimension(spark, tables, base, edges, snapshot_date, destination, report):
    output = join_dimension(base, tables, edges).withColumn("snapshot_date", F.lit(snapshot_date))
    path = str(destination / base)
    output.write.mode("overwrite").parquet(path)
    metrics = dimension_metrics(spark.read.parquet(path), base, edges)
    source = report["source_checks"][base]
    expected = source["input_rows"] - source["missing_key_rows"] - source["extra_rows_for_key"]
    if metrics["rows"] != expected or metrics["distinct_keys"] != expected:
        raise ValueError(f"{snapshot_date}/{base}: unexpected dimension grain")
    report["outputs"][base] = metrics


def write_enrichment(spark, source, destination, entity, snapshot_date, report):
    name = f"{entity}_enrichment"
    frame = spark.read.parquet(str(source / name))
    stats = {}
    history = enrichment_history(frame, entity, snapshot_date, stats)
    report["source_checks"][name] = stats
    path = str(destination / name)
    history.write.mode("overwrite").parquet(path)
    saved = spark.read.parquet(path)
    counts = (
        saved.agg(F.count("*").alias("rows"), F.countDistinct(f"{entity}_id").alias("entities"))
        .first()
        .asDict()
    )
    report["outputs"][name] = counts
    if counts["rows"] != stats["input_rows"] - stats["missing_key_rows"] - stats["extra_rows_for_key"]:
        raise ValueError(f"{snapshot_date}/{name}: unexpected interval count")


def build_day(spark, source, destination, snapshot_date):
    report = {"source_checks": {}, "outputs": {}}
    tables = read_dimension_sources(spark, source, snapshot_date, report)
    write_dimension(spark, tables, "placement", PLACEMENT_EDGES, snapshot_date, destination, report)
    write_dimension(spark, tables, "banner", BANNER_EDGES, snapshot_date, destination, report)
    for entity in ("site", "campaign"):
        write_enrichment(spark, source, destination, entity, snapshot_date, report)
    return report
