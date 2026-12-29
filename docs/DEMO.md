# 75-second demo

Record the [runbook](RUN.md) steps in advance. Capture the browser and terminal from the same run. Cut the waiting periods and label each cut “Elapsed time skipped”. Use the figures below for a fresh stack and a successful isolated fault test.

| Time | Shot | Voiceover |
|---|---|---|
| 0–10 s | Select Mumbai. Expand the evidence. | “Mumbai cancellations jumped from 20 to 60 percent. Before blaming driver supply, I wanted to check whether duplicate events could explain the spike.” |
| 10–22 s | Highlight 3,640 inputs, 30 duplicates and 10 rejects. Switch to Delhi. | “This synthetic replay contains 3,600 unique bookings after validation. Mumbai still has 80 more cancellations than expected. Delhi stays at baseline. We know where to investigate.” |
| 22–35 s | Scroll to operations. Show the producer command and cut from 30 to 60 requests. | “Here’s the running stack. Kafka receives 30 new rides. Spark updates Delta, dbt checks the warehouse, and the API publishes another 420 rupees in fares.” |
| 35–48 s | Show consumer stop and the firing Prometheus alert. | “I stopped the consumer. The dashboard can still show the previous snapshot. Prometheus detects the missing heartbeat, so an operator can see that ingestion stopped.” |
| 48–58 s | Show the restart, cleared alert and next count. | “After restart the heartbeat returns. I also check that the dashboard count advances, because a running process alone doesn’t prove publication.” |
| 58–69 s | Cut to the separate fault test. Show SIGKILL, final confirmation and metrics.json. | “In a separate test I killed Spark after Silver committed and replayed the batch. Sixty raw records produced thirty unique rides and 420 rupees.” |
| 69–75 s | Hold on the benchmark table. | “Full-history reconciliation gets expensive. That limits how quickly new results reach users.” |
