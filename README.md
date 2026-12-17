# Kafka producer/consumers with backpressure

See [docs/architecture-review.md](docs/architecture-review.md) for the architecture review: design, test evidence, and ranked risks.
Recorded runs and their summaries are in [docs/run-results.md](docs/run-results.md).

Java 17 / Maven. A producer reads 500-record batches from a `RecordSource` and publishes them to a
12-partition topic. Six consumers in one group process the records and commit manually.

**Backpressure.** Unprocessed = sum over all partitions of (latest offset - committed offset), read by
`KafkaLagMonitor`. `BackpressureGate` pauses the producer before any batch that would push unprocessed
above 5000. Once paused, it resumes only after unprocessed drops below 1000.

**Failures.** Each record gets 1 attempt plus 3 retries. If all 4 fail, it goes to `records.DLT`, with
headers for the original topic, partition, offset, error and attempt count. Its offset is still
committed. If the DLT write itself fails, the offset is not committed.

## Run

```bash
docker compose up -d --wait   # Kafka on localhost:9092 (topics records x12 + records.DLT)
                              # and Postgres on localhost:5432 (mydb, user admin, password "password")
mvn exec:java -Dexec.args="localhost:9092 0 5"   # bootstrap, record count (0 = whole table), ms of work per record
docker compose down           # stop; add -v to also delete Kafka data and the Postgres volume
```

`SOURCE=memory` uses the in-memory generator instead of Postgres; then the record count sets how many
records it generates.

## Postgres source

On its first start (empty `pgdata` volume), the Compose `postgres` service runs `db/schema.sql` and then
seeds 500,000 dummy rows into `archival.archive_records`, which takes a few seconds. `--wait`
returns once seeding is done. For a different size, start from an empty volume with `SEED_ROWS`:

```bash
docker compose down -v
SEED_ROWS=50000 docker compose up -d --wait
```

`db/seed.sh 100000` adds more rows to the running container; keys continue from the last id.

`PostgresRecordSource` reads the table in id order, 500 rows at a time. The Kafka key is `record_key`
and the value is the row as JSON. By default every run starts from the first row and nothing is written
to `archival.source_checkpoint`, so runs can be repeated for demos. With `CHECKPOINT=true`, the last
published id is saved after each batch Kafka acknowledges, and the next run resumes from there. To
publish everything again: `DELETE FROM archival.source_checkpoint;`

`PG_URL` (default `jdbc:postgresql://localhost:5432/mydb`), `PG_USER` (default `admin`) and
`PG_PASSWORD` (default `password`) can be overridden.

## Test

```bash
mvn test      # unit tests: gate, producer pause/resume, retry/DLT, consumer commit during rebalance
mvn verify    # also EndToEndIT (real Kafka, slow consumers) and PostgresRecordSourceIT; needs Docker
```

## Key classes

| Class | Role |
|---|---|
| `RecordSource` / `InMemoryRecordSource` | Upstream source interface + fake |
| `PostgresRecordSource` | Reads `archival.archive_records` 500 at a time, with a checkpoint |
| `BackpressureGate` | Pause/resume logic (5000 / 1000), no Kafka in it |
| `BackpressureProducer` | Gets a batch, waits for the gate, publishes and flushes |
| `KafkaLagMonitor` | Latest minus committed offset, summed over all partitions (AdminClient) |
| `ConsumerWorker` | One consumer per thread; commits after each poll; safe during rebalances |
| `RetryingProcessor` | 3 retries, then the DLT |
| `Pipeline` / `App` | Wires everything up / demo entry point |
