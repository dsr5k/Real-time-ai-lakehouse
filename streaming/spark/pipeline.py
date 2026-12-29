import json
import os
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from pyspark.sql import SparkSession, functions as F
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
        .option("maxOffsetsPerTrigger", os.getenv("MAX_OFFSETS", "100000"))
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
    from streaming.spark.incremental import drain

    drain(spark, ROOT)
    from streaming.spark.incremental import lifecycle

    lifecycle(spark, ROOT)

    def read(name):
        return spark.read.format("delta").load(str(ROOT / name))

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
