# Pipeline run results

Recorded runs of the pipeline, newest first. Each entry keeps the full run summary as printed at the end of the run.

| Date | Source | Records | Work per record | Lag poll interval | Duration | Processed per second | Pauses | Lag checks | Dead-lettered |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-17 | Postgres, checkpointing off | 500,000 | 5 ms | 200 ms | 8m 38.7s | 964 | 124 | 3,946 | 0 |

## 2026-12-17: 500,000 Postgres rows, 5 ms per record

**Setup.** Local Docker Compose Kafka (single broker, `records` with 12 partitions) and the `postgres-db` container holding 500,000 rows in `archival.archive_records`. Six consumers, 5 ms of simulated work per record, with a simulated failure rate of 1 in 1,000 attempts. Lag poll interval while paused: 200 ms.

```bash
SOURCE=postgres PG_PASSWORD=password mvn exec:java -Dexec.args="localhost:9092 0 5"
```

```
==============================================================================
  PIPELINE RUN SUMMARY
==============================================================================
  Status          : OK - every published record was processed or dead-lettered
  Source          : Postgres archival.archive_records (checkpointing off)
  Kafka           : localhost:9092, topic records (12 partitions), group records-processors
  Duration        : 8m 38.7s total = 8m 32.0s producing + 6.7s draining

  Published       : 500,000  (976/s while producing)
  Processed       : 500,000  (964/s overall)
  Dead-lettered   : 0  (failed 1 attempt + 3 retries)
  Retries         : 486 retry attempts; 484 records succeeded on a retry
  Consumers       : 6 x 5 ms/record
    per consumer  : c0=83,390, c1=83,079, c2=82,903, c3=83,473, c4=83,215, c5=83,940

  Pauses          : 124  (14.5 per minute of producing)
  Time paused     : 8m 24.0s = 98% of producing time
  Pause length    : average 4.1s, longest 4.4s
  Max unprocessed : 5,000  (pause above 5,000, resume below 1,000)
  Lag checks      : 3,946 calls, 0 failed, avg 4.3ms, min 0.8ms, max 19.8ms
==============================================================================
```

**What it shows**

- **The limit held for the whole run.** Unprocessed peaked at exactly 5,000 across 124 pause cycles and never went above it.
- **Pauses match the drain rate.** Each pause drains about 4,000 records (from 5,000 down to below 1,000). 500,000 ÷ 4,000 ≈ 125 pauses, and 4,000 records at 964/s ≈ 4.1 s per pause, matching the measured average.
- **Consumers set the pace.** The producer was paused 98% of the time: each refill to 5,000 takes a fraction of a second.
- **Throughput was 80% of the theoretical maximum.** Six consumers at 5 ms per record could handle 1,200 records/s; the run achieved 964/s. The gap is likely per-poll overhead (commits, polling) and sleep timing, but this was not measured.
- **Work was evenly spread.** Per-consumer counts differ by at most 1,037 records (1.2%) and add up to exactly 500,000.
- **Retries behaved as expected.** At a 1-in-1,000 failure rate, about 500 retries are expected; there were 486. The 2 attempts beyond one per recovered record went to records that needed more than one retry, and none failed all 4 attempts.
- **Lag checks were cheap.** 3,946 checks (about 7.6 per second) averaged 4.3 ms, with none failing.
