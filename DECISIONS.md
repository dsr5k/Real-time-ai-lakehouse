# Decisions

## P0 correctness
- Require complete ASCII ride IDs and uppercase UTC event times. Use Spark's ANSI-safe parser before Silver and preserve the reason in quarantine.
- Accept events from 2020 onward and at most five minutes ahead of their Kafka record timestamp. This keeps range decisions stable on replay. Kafka CreateTime assumes a trusted producer clock.
- Base health on the newest accepted event, with a 15-minute freshness window and five minutes of future skew. Old snapshots without event-time metadata return 503 until rebuilt. The read API can still serve the last published snapshot.
- Interview question. Why can a successful rebuild leave health at 503? Republishing a snapshot changes publication time without advancing accepted event time.

## P1
- Keep a pre-merge Delta version per batch so retries can find both affected keys. Retain history until recovery completes.
- Partition Gold by bounded city, keep small Silver unpartitioned. Version wins, then earliest Kafka position by record time.
- Two-hour event windows count lifecycle traffic. Late arrivals still enter authoritative Silver through Bronze.
- Use a local versioned schema registry with limited compatibility checks. Why can a watermark discard operational state while financial history remains recoverable?

## P2
- Check every published build against Bronze IDs, versions and complete Gold aggregates. This adds full scans.
- Live ingestion runs independently of the retry loop. Why cap exponential backoff at one minute?
- Combined recovery exercises a driver kill, broker restart and dbt target failure. Separate per-fault reconciliation remains a gap.

## P3
- One Compose overlay uses an internal Kafka listener and shared lake. The dashboard stays readable during consumer restarts.
- Check heartbeats independently of business freshness. A healthy process can still fall behind. Which metric separates broker lag from stale source events?
- Pin base images, action commits and Python runtime hashes. OS packages still follow Debian repositories.

## P4
- Raise the offset cap in an isolated trial to reduce file count. Measured 6 versus 23 Bronze files but lower throughput. Keep the baseline default.
- Why do enqueue-to-publication percentiles cluster around the batch duration? The entire backlog shares a publication barrier.

## P6
- Name the project for the evaluated ride pipeline. The optional model adapter has no external quality evaluation.
- Link measurements to raw run summaries. Why is a cold backlog drain a different latency experiment from continuous traffic?
