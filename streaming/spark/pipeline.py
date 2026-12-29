import json
import os
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from pyspark.sql import SparkSession, functions as F, Window
from ingestion.producers.rides import BROKER, TOPIC

ROOT = Path(os.getenv("LAKE", "data")).resolve()
contract = Draft202012Validator(
    json.loads(Path("config/ride.json").read_text()), format_checker=FormatChecker()
)


def validate(raw):
    try:
        row = json.loads(raw)
        contract.validate(row)
        if any(type(row[k]) != int for k in ("fare_cents", "duration_min")):
            return "integer encoding"
    except (ValueError, TypeError, RecursionError):
        return "invalid JSON"
    except ValidationError as exc:
        field = ".".join(map(str, exc.absolute_path))
        return f"{field}: {exc.validator}" if field else str(exc.validator)


def session():
    return (
        SparkSession.builder.master("local[2]")
        .appName("rides")
        .config(
            "spark.jars",
            ",".join(str(p.resolve()) for p in Path(".jars").glob("*.jar")),
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def ingest(spark, live=False):
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr(
            "topic", "partition", "offset", "timestamp", "CAST(value AS STRING) raw"
        )
    )
    trigger = {"processingTime": "10 seconds"} if live else {"availableNow": True}
    return (
        source.writeStream.format("delta")
        .option("checkpointLocation", str(ROOT / "checkpoint"))
        .trigger(**trigger)
        .start(str(ROOT / "bronze"))
    )


def refresh(spark):
    query = ingest(spark)
    query.awaitTermination()
    print(
        json.dumps(
            dict(topic=TOPIC, batches=[p["numInputRows"] for p in query.recentProgress])
        ),
        flush=True,
    )

    rebuild(spark)


def rebuild(spark):
    def read(name):
        return spark.read.format("delta").load(str(ROOT / name))

    def save(frame, name):
        frame.write.format("delta").mode("overwrite").save(str(ROOT / name))

    schema = "ride_id string, city string, event_time string, status string, fare_cents long, duration_min int"
    checked = (
        read("bronze")
        .withColumn("reason", F.udf(validate, "string")("raw"))
        .withColumn("ride", F.from_json("raw", schema))
        .withColumn("event_time", F.try_to_timestamp("ride.event_time"))
        .withColumn(
            "reason",
            F.when(F.col("reason").isNotNull(), F.col("reason"))
            .when(F.col("event_time").isNull(), "event_time: unparseable")
            .when(
                F.col("event_time") < F.lit("2020-01-01T00:00:00Z").cast("timestamp"),
                "event_time: before 2020",
            )
            .when(F.col("timestamp").isNull(), "event_time: missing Kafka timestamp")
            .when(
                F.expr("event_time > timestamp + INTERVAL 5 MINUTES"),
                "event_time: ahead of Kafka timestamp",
            ),
        )
        .cache()
    )
    try:
        save(
            checked.where("reason is not null").drop("ride", "event_time"), "quarantine"
        )
        order = Window.partitionBy("ride_id").orderBy(
            "timestamp", "partition", "offset"
        )
        clean = (
            checked.where("reason is null")
            .select(
                "ride.ride_id",
                "ride.city",
                "event_time",
                "ride.status",
                "ride.fare_cents",
                "ride.duration_min",
                "timestamp",
                "partition",
                "offset",
            )
            .withColumn("rn", F.row_number().over(order))
            .where("rn=1")
            .drop("rn")
        )
        save(clean, "silver")
    finally:
        checked.unpersist()
    gold = (
        read("silver")
        .groupBy("city", F.date_trunc("hour", "event_time").alias("hour_utc"))
        .agg(
            F.count("*").alias("demand"),
            F.sum("fare_cents").alias("revenue_cents"),
            F.count_if(F.col("status") == "cancelled").alias("cancellations"),
            F.sum("duration_min").alias("trip_minutes"),
        )
    )
    save(gold, "gold")
    read("gold").write.mode("overwrite").parquet(str(ROOT / "export"))
    counts = {name: read(name).count() for name in ("bronze", "quarantine", "gold")}
    silver_stats = (
        read("silver")
        .agg(
            F.count("*").alias("count"),
            F.max(F.unix_micros("event_time")).alias("latest_us"),
        )
        .first()
    )
    counts["silver"] = silver_stats["count"]
    counts["latest_event_us"] = silver_stats["latest_us"]
    counts["checkpointed"] = (ROOT / "checkpoint" / "commits").exists()
    (ROOT / "operations.json").write_text(json.dumps(counts))


if __name__ == "__main__":
    spark = session()
    try:
        refresh(spark)
    finally:
        spark.stop()
