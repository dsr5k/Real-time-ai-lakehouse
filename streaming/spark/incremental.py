from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

FIELDS = "ride_id string, city string, event_time string, status string, fare_cents long, duration_min int, version int, schema_version int"
KEYS = ["city", "hour_utc"]


def classify(frame: DataFrame) -> DataFrame:
    raw = F.col("raw")
    parsed = frame.withColumn("r", F.from_json(raw, FIELDS)).withColumn(
        "event_time", F.try_to_timestamp("r.event_time")
    )
    names = F.json_object_keys(raw)
    allowed = F.array(*[F.lit(field.split()[0]) for field in FIELDS.split(", ")])
    reasons = (
        F.when(names.isNull(), "invalid JSON")
        .when(F.size(names) != F.size(F.array_distinct(names)), "duplicate property")
        .when(
            F.expr(
                "schema_of_variant(variant_get(try_parse_json(raw), '$.ride_id', 'variant')) <> 'STRING'"
            ),
            "ride_id: type",
        )
        .when(F.size(F.array_except(names, allowed)) > 0, "additionalProperties")
        .when(
            F.expr(
                "exists(array('ride_id','city','event_time','status','fare_cents','duration_min'), x -> NOT array_contains(json_object_keys(raw),x))"
            ),
            "required",
        )
        .when(
            ~F.coalesce(
                F.col("r.ride_id").rlike(r"^[a-zA-Z0-9_-]{1,64}\z"), F.lit(False)
            ),
            "ride_id: pattern",
        )
        .when(
            ~F.col("r.event_time").rlike(
                r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,9})?Z\z"
            ),
            "event_time: pattern",
        )
        .when(F.col("event_time").isNull(), "event_time: format")
        .when(F.expr("event_time < timestamp '2020-01-01'"), "event_time: before 2020")
        .when(F.col("timestamp").isNull(), "event_time: missing Kafka timestamp")
        .when(
            F.expr("event_time > timestamp + interval 5 minutes"),
            "event_time: ahead of Kafka timestamp",
        )
        .when(
            F.expr("r.city is null or r.city not in ('Delhi','Mumbai','Pune')"),
            "city: enum",
        )
        .when(F.expr("r.fare_cents < 0"), "fare_cents: minimum")
        .when(
            F.expr(
                "r.fare_cents is null or r.fare_cents > 1000000 or r.duration_min is null or r.duration_min not between 0 and 1440"
            ),
            "amount or duration",
        )
        .when(
            F.expr(
                "r.status is null or r.status not in ('requested','accepted','completed','cancelled') or (r.status='completed' and r.duration_min=0) or (r.status!='completed' and (r.duration_min!=0 or r.fare_cents!=0))"
            ),
            "invalid outcome",
        )
        .when(
            F.expr(
                "coalesce(r.schema_version,1) not in (1,2) or (array_contains(json_object_keys(raw),'schema_version') and r.schema_version is null) or (array_contains(json_object_keys(raw),'version') and (r.version is null or r.version<1))"
            ),
            "invalid version",
        )
        .when(
            F.expr(
                "coalesce(r.schema_version,1)=1 and (r.status in ('requested','accepted') or r.version is not null)"
            ),
            "requires schema v2",
        )
    )
    return parsed.withColumn("reason", reasons)


def candidates(checked: DataFrame) -> DataFrame:
    return checked.where("reason is null").select(
        "r.ride_id",
        "r.city",
        "event_time",
        "r.status",
        "r.fare_cents",
        "r.duration_min",
        F.coalesce("r.version", F.lit(1)).alias("version"),
        "timestamp",
        "partition",
        "offset",
        F.date_trunc("hour", "event_time").alias("hour_utc"),
    )


def winners(rows: DataFrame) -> DataFrame:
    order = Window.partitionBy("ride_id").orderBy(
        F.desc("version"), "timestamp", "partition", "offset"
    )
    return rows.withColumn("rn", F.row_number().over(order)).where("rn=1").drop("rn")


def totals(rows: DataFrame) -> DataFrame:
    return (
        rows.where("status in ('completed','cancelled')")
        .groupBy(*KEYS)
        .agg(
            F.count("*").alias("demand"),
            F.sum("fare_cents").alias("revenue_cents"),
            F.count_if(F.col("status") == "cancelled").alias("cancellations"),
            F.sum("duration_min").alias("trip_minutes"),
        )
    )


def process(batch: DataFrame, number: int, root: Path) -> None:
    import json

    print(
        json.dumps({"run_id": root.name, "batch_id": number, "stage": "merge"}),
        flush=True,
    )
    checked = classify(batch).persist()
    try:
        (
            checked.where("reason is not null")
            .drop("r", "event_time")
            .write.format("delta")
            .option("txnAppId", "quarantine-v2")
            .option("txnVersion", number)
            .mode("append")
            .save(str(root / "quarantine"))
        )
        updates = winners(candidates(checked)).persist()
        try:
            merge(updates, root, number)
        finally:
            updates.unpersist()
    finally:
        checked.unpersist()


def merge(updates: DataFrame, root: Path, number: int) -> None:
    spark = updates.sparkSession
    silver = str(root / "silver")
    gold = str(root / "gold")
    if not DeltaTable.isDeltaTable(spark, silver):
        updates.limit(0).write.format("delta").save(silver)
        spark.sql(
            f"ALTER TABLE delta.`{silver}` ADD CONSTRAINT valid_version CHECK (version >= 1 AND fare_cents >= 0)"
        )
    if "version" not in spark.read.format("delta").load(silver).columns:
        spark.sql(
            f"ALTER TABLE delta.`{silver}` ADD COLUMNS (version INT, hour_utc TIMESTAMP)"
        )
    table = DeltaTable.forPath(spark, silver)
    marker = root / f"before-{number}"
    if not marker.exists():
        marker.write_text(str(table.history(1).collect()[0].version))
    before = (
        spark.read.format("delta")
        .option("versionAsOf", int(marker.read_text()))
        .load(silver)
    )
    touched = (
        before.join(updates.select("ride_id"), "ride_id")
        .select(*KEYS)
        .union(updates.select(*KEYS))
        .distinct()
    )
    (
        table.alias("t")
        .merge(updates.alias("s"), "t.ride_id=s.ride_id")
        .whenMatchedUpdateAll(
            condition="t.version is null or s.version>t.version or (s.version=t.version and struct(s.timestamp,s.partition,s.offset)<struct(t.timestamp,t.partition,t.offset))"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    aggregate = totals(table.toDF().join(touched, KEYS))
    if not DeltaTable.isDeltaTable(spark, gold):
        aggregate.write.format("delta").partitionBy("city").save(gold)
        return
    changes = touched.join(aggregate, KEYS, "left")
    (
        DeltaTable.forPath(spark, gold)
        .alias("t")
        .merge(changes.alias("s"), "t.city=s.city AND t.hour_utc=s.hour_utc")
        .whenMatchedDelete(condition="s.demand is null")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll(condition="s.demand is not null")
        .execute()
    )


def drain(spark: SparkSession, root: Path) -> None:
    source = spark.readStream.format("delta").load(str(root / "bronze"))
    (
        source.writeStream.foreachBatch(lambda frame, n: process(frame, n, root))
        .option("checkpointLocation", str(root / "merge-checkpoint"))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


def lifecycle(spark: SparkSession, root: Path) -> None:
    """Finalized event counts. Silver accepts even events evicted by this watermark."""
    source = spark.readStream.format("delta").load(str(root / "bronze"))
    states = (
        candidates(classify(source))
        .withWatermark("event_time", "2 hours")
        .groupBy(F.window("event_time", "1 hour"), "status")
        .count()
    )
    (
        states.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(root / "lifecycle-checkpoint"))
        .trigger(availableNow=True)
        .start(str(root / "lifecycle"))
        .awaitTermination()
    )
