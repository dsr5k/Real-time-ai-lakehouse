# Ten interview questions

1. **What business question does this answer?** Could duplicates explain a cancellation spike? In the synthetic replay, Mumbai still recorded 120 cancellations in 200 bookings after cleaning. Its baseline predicted 40. [Scenario checks](../scripts/case_report.py)
2. **What counts as demand?** Gold counts completed and cancelled bookings. Requested and accepted rides can change state before they enter these totals. [Aggregation](../streaming/spark/incremental.py)
3. **How do you handle malformed timestamps?** Native validation checks UTC syntax and parses safely. Quarantine retains the raw record and reason. [Hostile batch](../tests/integration/p0.py)
4. **Why keep Kafka offsets and ride IDs?** Offsets identify positions within a partition. A retry can place the same ride at a new offset, so Silver also needs business identity. [Replay check](../scripts/kafka_verify.py)
5. **How does a correction move a booking?** The highest version wins. The merge reads old and new city-hour keys, recomputes both and removes empty groups. [Correction test](../tests/integration/p1.py)
6. **What happens after the watermark?** The two-hour watermark bounds streaming state for hourly traffic counts. The separate Silver merge can still apply late corrections from Bronze. [Lifecycle logic](../streaming/spark/incremental.py)
7. **What if Spark dies after Silver commits?** A retry reads the saved pre-merge Delta version to recover old keys. Recovery depends on retaining that history. [Fault test](../scripts/faults.sh)
8. **Why calculate duration from totals?** Dividing total minutes by completed rides weights each ride equally. An all-cancelled group has undefined average duration. [City model](../transformation/dbt/models/city_metrics.sql)
9. **How do you detect stale results?** Prometheus watches consumer heartbeats. API health checks the newest accepted event, so republishing old data cannot reset freshness. [Rules](../observability/alerts.yml) · [API](../serving/api/server.py)
10. **What did the larger Kafka trigger change?** Bronze files fell from 23 to 6, while throughput fell 5.6% in two single trials. I kept the original cap. Repeated runs would help measure variability. [Results](../bench/RESULTS.md)
