# Kafka backpressure pipeline: architecture review

Dec 17, 2026 · @Amit Kumar

> Exported from the shared doc: https://claude.ai/artifact/5LY7WS86veQYgrnPZWNs6C. Edits made there are not reflected here.

The pipeline meets all eight requirements and is ready for a single-producer pilot, not yet for production. In tests and in runs of up to 500,000 Postgres rows, unprocessed records peaked at exactly 5,000, and the producer resumed only below 1,000.

## Architecture

![One producer feeds six consumers, held back by measured lag](architecture-diagram.png)

One producer reads 500-row batches from Postgres (`archival.archive_records`, in id order) and is the only writer to the 12-partition topic `records`. Six consumers in one group process the records and commit manually; a record that fails 4 attempts goes to `records.DLT`. Built on Java 17 and kafka-clients 3.9, with single-broker Kafka in Docker Compose.

## How backpressure works

- **Measure:** unprocessed = latest offset minus committed offset, summed over all 12 partitions. Each check takes about 4 ms.
- **Pause:** before each batch, the producer sends only if unprocessed + 500 ≤ 5,000; otherwise it pauses.
- **Resume:** while paused, it re-checks every 2 s and resumes once unprocessed is below 1,000. The 2 s interval suits consumers doing about 100 records/s, where 1,000 records last about 10 s.
- **Why the limit holds:** every batch is acknowledged (`acks=all`, then flush) before the next check, and consumers can only lower the count. This is true only while one producer is the topic's sole writer.

## Delivery and failure handling

- **At-least-once:** offsets are committed with `commitSync` after each poll, so rebalances and restarts replay some records.
- **Rebalances:** a commit refused mid-rebalance is retried after the next poll, revoked partitions are committed before hand-over, and lost partitions are left to the new owner.
- **Retries:** 1 attempt plus 3 retries, 100 ms apart, on the consumer thread; then the record goes to `records.DLT` with origin and error headers, and its offset is committed.
- **Startup check:** the app stops with a clear message if Kafka is unreachable or the topics are missing or wrongly sized.

## Evidence

| Run | Records | Result |
| --- | --- | --- |
| Postgres run, 5 ms per record | 500,000 | All processed, 0 dead-lettered, peak 5,000, 124 pauses, 964 records/s over 8m 39s |
| End-to-end test, 6 slow consumers | 20,000 | 19,979 processed, 21 dead-lettered, peak 5,000, 4 pauses |
| Test suite (`mvn verify`) | 30 tests | All pass: 22 unit, 8 against real Kafka and Postgres |

The 500,000-row run re-checked the lag every 200 ms (since changed to 2 s); its 3,946 checks averaged 4.3 ms. Not yet tested: failures mid-run, two producers, and inserts into Postgres during a run. Full run summaries are in [run-results.md](run-results.md).

## Risks

| Severity | Risk |
| --- | --- |
| High | A crashed consumer thread goes unnoticed; if all six stop, the run waits forever. |
| High | A second producer, or any other writer to `records`, can push unprocessed past 5,000. |
| High | Reading Postgres by id can skip rows on a table that still receives inserts. |
| Medium | Delivery is at-least-once: downstream writes must tolerate duplicates. |
| Medium | One failed lag read (10 s timeout) ends the run. |
| Medium | Retries block the poll loop; slow processing can exceed `max.poll.interval.ms` and cause repeated rebalances. |
| Medium | A failed dead-letter write stops that consumer until restart. |
| Low | Logs only, no metrics or alerts; laptop defaults (plaintext Kafka, a default database password, hard-coded settings). |
