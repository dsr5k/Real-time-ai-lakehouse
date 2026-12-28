# A ride from checkout to a metric

The producer emits one final outcome per booking, keyed by ride ID. A completed Delhi ride with fare_cents 1500 and duration_min 20 contributes ₹15, one request and twenty minutes. A cancellation contributes one request and one cancellation. The synthetic contract uses cents as the field suffix for hundredths of INR (paise).

Kafka orders records within a partition. The Spark consumer keeps topic, partition, offset, broker record timestamp and the UTF-8 payload in Bronze. This preserves invalid JSON for inspection. The checkpoint tracks committed source progress across AvailableNow runs.

Silver uses a JSON Schema validator and UTC timestamps. A malformed date, unknown field, invalid city, negative fare or nonzero cancellation charge sends the original record and rule name to quarantine. Valid duplicates remain in Bronze. The earliest Kafka timestamp per ride wins, with partition and offset breaking ties. This policy assumes immutable outcomes and trusted producer clocks. A correction needs a new contract with an explicit version.

Gold groups Silver by UTC event hour and city. Late events change historical buckets on rebuild. dbt sums additive measures before dividing. With the two bookings above, demand is two, cancellation rate is 50% and average completed duration is twenty minutes. A city with only cancellations has a null duration.

After dbt tests pass the publisher checks total demand and atomically replaces a JSON snapshot on the same filesystem. The API reads the snapshot per request. The dashboard polls every ten seconds. That interval describes display refresh only.
