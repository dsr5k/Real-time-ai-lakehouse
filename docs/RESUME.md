# Résumé bullets

Use a bullet after completing its reproduction check. The evidence below comes from automated runs. Replace figures with your own measurements if they differ.

- **Reproduce first — stack.** Built a Kafka and Spark Structured Streaming pipeline that merges versioned ride outcomes into Delta Lake and serves tested dbt and DuckDB metrics through an API. Verify that a second batch adds 30 bookings and ₹420. [Run](RUN.md) · [CI](https://github.com/dsr5k/Real-time-ai-lakehouse/actions/runs/52492660553)
- **Reproduce first — recovery.** Tested recovery from Spark driver termination, Kafka restart and duplicate replay, reconciling 60 raw events to 30 unique rides and ₹420 in fares. Run `make faults` and check the final assertions. [Test](../scripts/faults.sh) · [Expected output](RUN.md)
- **Reproduce first — benchmark.** Benchmarked two one-million-event Kafka backlogs on a two-core Linux host, measuring 1,494 rows/s at the default cap and 1,410 rows/s with a larger cap that cut Bronze files from 23 to 6. Repeat both trials and retain the hardware, tmpfs and shared-publication context. [Method and measurements](../bench/RESULTS.md)
