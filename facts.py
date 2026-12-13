"""Transform one delivery. Each read of history is bounded by the delivery date."""

from pyspark.sql import Window, functions as F

from dimensions import enrich_at_request
from features import add_context, device_features, history


def decode_fid(frame):
    encoded = F.translate("fid", "-_", "+/")
    decoded = F.try_to_binary(encoded, F.lit("base64")).cast("string")
    valid = F.col("fid").rlike(r"^[A-Za-z0-9_-]+={0,2}$") & decoded.rlike(r"^[^:\s]+:[0-9]+$")
    return frame.withColumn("request_id", F.when(valid, F.split(decoded, ":")[0])).withColumn(
        "position", F.when(valid, F.split(decoded, ":")[1].try_cast("int"))
    )


def rank_renders(frame):
    order = [F.col("created_at").asc_nulls_last(), "impression_id", "fid", "banner_id", "placement_id"]
    event = Window.partitionBy("impression_id").orderBy(*order)
    ranked = decode_fid(frame).withColumn("event_rank", F.row_number().over(event))
    invalid = F.col("position").isNull() | F.col("impression_id").isNull()
    ranked = ranked.withColumn(
        "reason", F.when(invalid, "invalid_key").when(F.col("event_rank") > 1, "duplicate_event")
    )
    # Invalid or duplicate events cannot displace a valid render of the same slot.
    slot = Window.partitionBy("fid").orderBy(F.col("reason").isNotNull(), *order)
    return ranked.withColumn(
        "reason", F.coalesce("reason", F.when(F.row_number().over(slot) > 1, "rerender"))
    )


def first_event(frame, key):
    order = Window.partitionBy(key).orderBy("created_at", F.to_json(F.struct(*frame.columns)))
    return (
        frame.where(F.col(key).isNotNull())
        .withColumn("_rank", F.row_number().over(order))
        .where("_rank = 1")
        .drop("_rank")
    )


def quality(frame, checks, key):
    metrics = [F.count("*").alias("rows")]
    for name, condition in checks.items():
        metrics.extend(
            [
                F.count_if(condition).alias(name),
                F.min(F.when(condition, F.sha2(F.col(key), 256))).alias(name + "_sample"),
            ]
        )
    return frame.agg(*metrics).first().asDict()


def request_payload(source):
    order = F.col("data.orderData")
    order_id = F.coalesce(order["orderid"], order["orderId"], order["orderID"])
    amount = F.coalesce(order["amount"], order["order_value"]).try_cast("double")
    return first_event(source, "request_id").select(
        "request_id",
        "placement_id",
        F.col("created_at").alias("request_at"),
        "country",
        "city",
        "state",
        "has_preview",
        "user_agent",
        order_id.alias("order_id"),
        amount.alias("payload_amount"),
        F.upper(order["currency"]).alias("payload_currency"),
    )


def order_candidates(orders):
    # Keep one representative for diagnostics. Only unique matches can supply features.
    by_order = Window.partitionBy("site_id", "order_id")
    earliest = by_order.orderBy("created_at", "amount", "currency")
    return (
        orders.select("site_id", "order_id", "created_at", "amount", "currency")
        .withColumn("matches", F.count("*").over(by_order))
        .withColumn("rn", F.row_number().over(earliest))
        .where(F.col("rn") == 1)
    )


def choose_order_values(requests):
    unique_match = F.col("matches") == 1
    known_at_request = F.col("created_at") <= F.col("request_at")
    available = unique_match & known_at_request
    use_order = F.col("payload_amount").isNull() & available
    same_amount = F.col("amount") == F.col("payload_amount")
    order_currency = F.upper("currency")

    # A missing payload currency can be filled only for the same amount.
    fallback_currency = F.when(available & same_amount, order_currency)
    currency = F.when(use_order, order_currency).otherwise(
        F.coalesce("payload_currency", fallback_currency)
    )
    amount = F.when(use_order, F.col("amount")).otherwise(F.col("payload_amount"))
    return requests.withColumn("currency", currency).withColumn("amount", amount)


def request_fact(source, orders, placement, request_date, reference_data, snapshot_date=None):
    placements = placement.select(
        "placement_id",
        "site_id",
        "publisher_id",
        "placement_type",
        "placement_is_test_mode",
        "site_category_id",
        "publisher_platform_id",
        F.lit(True).alias("placement_found"),
    )
    requests = request_payload(source).join(placements, "placement_id", "left")
    matched = requests.join(order_candidates(orders), ["site_id", "order_id"], "left")

    context = (
        choose_order_values(matched)
        .withColumn("snapshot_date", F.lit(snapshot_date).cast("date"))
        .drop("payload_amount", "payload_currency")
    )
    return add_context(device_features(context), request_date, *reference_data)


def event_rows(frame, table, delivery_date):
    key = "click_id" if table == "clicks" else "postback_id"
    revenue = F.lit(None) if table == "clicks" else F.col("revenue")
    return first_event(frame, key).select(
        key,
        "fid",
        "created_at",
        revenue.cast("decimal(20,2)").alias("revenue"),
        F.lit(delivery_date).alias("arrival"),
    )


def conversion_known_date():
    # Attribution can only use a postback after both reporting and delivery.
    return F.greatest("arrival", F.to_date("created_at"))


def outcomes(clicks, postbacks):
    # Aggregate before joining so several clicks cannot multiply revenue.
    clicked = clicks.select("fid").distinct().withColumn("is_click", F.lit(1))
    converted = (
        postbacks.groupBy("fid")
        .agg(
            F.sum("revenue").alias("revenue"),
            F.min(conversion_known_date()).alias("converted_day"),
        )
        .withColumn("is_conversion", F.lit(1))
    )
    return clicked.join(converted, "fid", "full").fillna({"is_click": 0, "is_conversion": 0})


def read_partitions(spark, directories, table):
    paths = [str(directory / table) for directory in directories]
    return spark.read.parquet(*paths)


def write_and_read_back(frame, directory, table):
    # All checks and downstream joins use the actual serialized data.
    path = str(directory / table)
    frame.write.mode("overwrite").parquet(path)
    return frame.sparkSession.read.parquet(path)


def read_prior_history(spark, previous):
    if not previous:
        return None, None
    slots = read_partitions(spark, previous, "slots").select(
        "fid",
        F.to_date("shown_at").alias("shown_day"),
        "publisher_id",
        "delivery_date",
    )
    conversions = (
        read_partitions(spark, previous, "postbacks")
        .groupBy("fid")
        .agg(F.min(conversion_known_date()).alias("converted_day"))
    )
    return slots, conversions


def add_publisher_history(requests, prior_slots, conversions, request_date):
    if prior_slots is None:
        for days in (7, 28):
            requests = requests.withColumn(f"publisher_cvr_{days}d", F.lit(None).cast("double"))
        return requests
    delivered = prior_slots.where(F.col("delivery_date") < F.lit(request_date))
    rates = history(delivered.join(conversions, "fid", "left"), request_date)
    return requests.join(rates, "publisher_id", "left")


def read_placement_snapshot(spark, dimension_root, delivery_date, request_date):
    cutoff = min(delivery_date, request_date)
    available = [p for p in dimension_root.glob("dt=*") if p.name <= f"dt={cutoff}"]
    if available:
        snapshot = max(available)
        return snapshot.name.removeprefix("dt="), spark.read.parquet(str(snapshot / "placement"))
    # Use today's schema only, without any future attributes.
    schema_source = (dimension_root / f"dt={delivery_date}") / "placement"
    return None, spark.read.parquet(str(schema_source)).limit(0)


def build_requests(
    spark, stage, dimension_root, delivery_date, previous, reference_data, prior_slots, conversions
):
    source = spark.read.parquet(str(stage / "requests"))
    event_date = F.to_date("created_at")
    date_rows = source.select(event_date.alias("request_date")).distinct().collect()
    request_dates = {row.request_date or delivery_date for row in date_rows} or {delivery_date}
    orders = spark.read.parquet(str(stage / "orders"))
    batches = []
    for request_date in sorted(request_dates):
        rows = source.where(F.coalesce(event_date, F.lit(delivery_date)) == F.lit(request_date))
        snapshot_date, placements = read_placement_snapshot(
            spark, dimension_root, delivery_date, request_date
        )
        # Today's order export was unavailable to a late request from an earlier date.
        available_orders = orders.limit(0) if request_date < delivery_date else orders
        batch = request_fact(
            rows, available_orders, placements, request_date, reference_data, snapshot_date
        )
        batches.append(add_publisher_history(batch, prior_slots, conversions, request_date))

    requests = batches[0]
    for batch in batches[1:]:
        requests = requests.unionByName(batch)
    if previous:
        delivered = read_partitions(spark, previous, "requests").select("request_id")
        requests = requests.join(delivered, "request_id", "left_anti")
    return requests


def classify_renders(source, previous):
    ranked = rank_renders(source)
    if previous:
        seen = read_partitions(source.sparkSession, previous, "renders")
        # Preserve the first rejection reason so every input row is counted once.
        for key, reason in [("impression_id", "duplicate_event"), ("fid", "rerender")]:
            marker = seen.select(key).distinct().withColumn("seen", F.lit(True))
            prior_reason = F.when(F.col("seen"), reason)
            ranked = (
                ranked.join(marker, key, "left")
                .withColumn("reason", F.coalesce("reason", prior_reason))
                .drop("seen")
            )
    return ranked


def build_slots(renders, requests, delivery_date, previous, dimension_snapshots):
    spark = renders.sparkSession
    slots = renders.where("reason is null").select(
        "fid",
        "impression_id",
        "request_id",
        "position",
        "banner_id",
        F.col("created_at").alias("shown_at"),
        F.lit(delivery_date).alias("delivery_date"),
    )
    if previous:
        requests = requests.unionByName(read_partitions(spark, previous, "requests"))
    context = requests.drop("user_agent", "created_at", "matches")
    slots = slots.join(context, "request_id", "left")
    banners = read_partitions(spark, dimension_snapshots, "banner").select(
        "snapshot_date",
        "banner_id",
        "campaign_id",
        F.col("banner_banner_type").alias("banner_type"),
        "banner_weight",
        "campaign_cpa",
        "campaign_category_id",
        "advertiser_id",
        F.lit(True).alias("banner_found"),
    )
    slots = slots.join(banners, ["snapshot_date", "banner_id"], "left")
    for entity in ("site", "campaign"):
        intervals = read_partitions(spark, dimension_snapshots, entity + "_enrichment")
        slots = enrich_at_request(slots, intervals, entity)
    return slots


def write_events(spark, stage, target, previous, delivery_date, slot_ids, table, key):
    events = event_rows(spark.read.parquet(str(stage / table)), table, delivery_date)
    if previous:
        delivered = read_partitions(spark, previous, table).select(key)
        events = events.join(delivered, key, "left_anti")
    saved = write_and_read_back(events, target, table)
    matched = saved.join(slot_ids.withColumn("slot_exists", F.lit(True)), "fid", "left")
    return quality(matched, {"unmatched": F.col("slot_exists").isNull()}, key)


def reconcile_day(delivery_date, requests, renders, slots):
    report = {"date": str(delivery_date), "status": "ok"}
    report["requests"] = quality(
        requests,
        {
            "unknown_placement": F.col("placement_found").isNull(),
            "no_order": F.col("matches").isNull(),
            "ambiguous_order": F.col("matches") > 1,
            "later_order": F.col("created_at") > F.col("request_at"),
            "missing_amount": F.col("amount").isNull(),
            "missing_currency": F.col("currency").isNull(),
            "no_rate": F.col("currency").isNotNull() & F.col("units_per_usd").isNull(),
            "unknown_calendar": F.col("is_holiday").isNull(),
        },
        "request_id",
    )
    report["renders"] = quality(
        renders,
        {name: F.col("reason") == name for name in ("invalid_key", "duplicate_event", "rerender")},
        "impression_id",
    )
    conflicts = renders.groupBy("fid").agg(
        F.countDistinct(F.struct("banner_id", "placement_id")).alias("variants")
    )
    report["conflicts"] = quality(conflicts, {"conflicting_slot": F.col("variants") > 1}, "fid")
    report["slots"] = quality(
        slots,
        {
            "unknown_banner": F.col("banner_found").isNull(),
            "unknown_request": F.col("request_at").isNull(),
            "no_site_enrichment": F.col("site_enrichment").isNull(),
            "no_campaign_enrichment": F.col("campaign_enrichment").isNull(),
        },
        "fid",
    )
    counts = report["renders"]
    rejected = sum(counts[k] for k in ("invalid_key", "duplicate_event", "rerender"))
    if counts["rows"] != report["slots"]["rows"] + rejected:
        raise ValueError(f"{delivery_date}: impression reconciliation failed")
    return report


def make_day(spark, warehouse, delivery_date, previous, target, reference_data):
    """Write the five daily tables using only earlier deliveries for history."""
    stage = warehouse / "staging" / f"dt={delivery_date}"
    dimension_root = warehouse / "dimensions"
    snapshots = [dimension_root / path.name for path in previous]
    snapshots.append((dimension_root / f"dt={delivery_date}"))

    prior_slots, conversions = read_prior_history(spark, previous)
    requests = build_requests(
        spark, stage, dimension_root, delivery_date, previous, reference_data, prior_slots, conversions
    )
    saved_requests = write_and_read_back(requests, target, "requests")

    renders = classify_renders(spark.read.parquet(str(stage / "impressions")), previous)
    saved_renders = write_and_read_back(renders, target, "renders")
    slots = build_slots(saved_renders, saved_requests, delivery_date, previous, snapshots)
    saved_slots = write_and_read_back(slots, target, "slots")
    report = reconcile_day(delivery_date, saved_requests, saved_renders, saved_slots)

    slot_ids = saved_slots.select("fid")
    if prior_slots is not None:
        slot_ids = slot_ids.unionByName(prior_slots.select("fid"))
    for table, key in [("clicks", "click_id"), ("postbacks", "postback_id")]:
        report[table] = write_events(spark, stage, target, previous, delivery_date, slot_ids, table, key)
    return report
