# Ride lifecycle

Kafka records retain raw JSON, partition, offset and timestamp in Delta Bronze. Native Spark expressions route invalid data to append-only quarantine with a reason. For a verified correction run `.venv/bin/python -m scripts.replay PARTITION OFFSET corrected.json` on the original topic and lake, then refresh. Replayed records undergo validation again.

Legacy outcomes default to version one. For requests, acceptance and corrections, supply schema_version 2 and increase version for each ride change. The highest version wins, then earliest Kafka timestamp, partition and offset. Silver stores the current ride state. Only completed and cancelled rides count toward Gold. Fares use integer paise. Completed rides form the trip duration denominator.

A two-hour watermark bounds hourly status counts of incoming valid events, including duplicates. Records past that watermark still enter the Silver merge. A saved before-version provides old bucket keys for corrections and retries. Keep Delta history available while a batch might retry.
