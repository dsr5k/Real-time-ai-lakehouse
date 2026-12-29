# One million ride outcomes per run

The benchmark ran on Linux x86-64 with Intel Xeon Platinum 8573C, a two-core CPU quota, 8 GiB cgroup RAM and a 2 GiB Spark driver. Kafka used a Docker volume. Spark local files and Delta used /dev/shm (4.9 GiB tmpfs). Each run uses a new two-partition topic and an isolated lake. Both used 1,000,000 unique completed rides with a fixed fare of 1,000 minor units and LZ4 producer compression.

From a Linux checkout with Docker, uv, GNU Make and Java 21, run these commands in sequence. Allow space for both retained topics and lakes.

```bash
make start
bash bench/run.sh before 100000
bash bench/run.sh after 500000
```

| Offset cap | Kafka batches | Seconds | Rows/s | p50 s | p95 s | Bronze / Silver / Gold files |
|---:|---:|---:|---:|---:|---:|---|
| 100000 | 11 | 669.29 | 1494.13 | 662.85 | 668.70 | 23 / 3 / 3 |
| 500000 | 3 | 709.28 | 1409.88 | 702.08 | 708.22 | 6 / 3 / 3 |

[Before](before.json) and [after](after.json) include topic names and input batch sizes. Each observation covers one cold Spark start after producer flush. The harness times each producer enqueue through the return of make refresh after one common dbt publication. It checks Bronze count, published demand and the 1,000,000,000 minor-unit fare total. Throughput includes production and all downstream work. File counts include physical Parquet files on disk.

A larger trigger limit reduces Kafka micro-batches. Full-history validation, lifecycle windows, reconciliation and export still run. These two single-run measurements characterize backlog drains on tmpfs. Sustained arrivals, durable object storage and concurrent workloads require separate measurements.

The larger cap reduced Bronze files from 23 to 6 but throughput fell 5.6%. Keep the 100,000 default. A single pair cannot isolate scheduler noise from the cap's effect.
