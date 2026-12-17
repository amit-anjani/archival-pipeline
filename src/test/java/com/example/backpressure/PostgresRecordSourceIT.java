package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresRecordSourceIT {

    @Container
    static final PostgreSQLContainer PG = new PostgreSQLContainer("postgres:latest");

    private static Connection connect() throws Exception {
        return DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
    }

    @BeforeEach
    void resetData() throws Exception {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute(Files.readString(Path.of("db/schema.sql")));
            s.execute("TRUNCATE archival.archive_records RESTART IDENTITY; TRUNCATE archival.source_checkpoint;");
            s.execute("""
                    INSERT INTO archival.archive_records (record_key, entity_type, payload)
                    SELECT 'order-' || g, 'order', jsonb_build_object('amount', g)
                    FROM generate_series(1, 1234) g""");
        }
    }

    @Test
    void readsAllRowsInIdOrderInBatches() throws Exception {
        try (PostgresRecordSource source = new PostgresRecordSource(connect(), "test")) {
            List<SourceRecord> b1 = source.nextBatch(500);
            List<SourceRecord> b2 = source.nextBatch(500);
            List<SourceRecord> b3 = source.nextBatch(500);
            assertEquals(500, b1.size());
            assertEquals(500, b2.size());
            assertEquals(234, b3.size());
            assertTrue(source.nextBatch(500).isEmpty());

            assertEquals("order-1", b1.get(0).key());
            assertEquals("order-501", b2.get(0).key());
            assertEquals("order-1234", b3.get(233).key());
            String json = b1.get(0).value();
            assertTrue(json.contains("\"id\" : 1") && json.contains("\"entity_type\" : \"order\"")
                    && json.contains("\"amount\": 1"), json);
        }
    }

    @Test
    void resumesFromLastPublishedBatchOnly() throws Exception {
        try (PostgresRecordSource source = new PostgresRecordSource(connect(), "test")) {
            List<SourceRecord> b1 = source.nextBatch(500);
            source.markPublished(b1);
            source.nextBatch(500); // read but never acknowledged, e.g. crash mid-publish
            assertEquals(500, source.checkpoint());
        }
        try (PostgresRecordSource restarted = new PostgresRecordSource(connect(), "test")) {
            assertEquals("order-501", restarted.nextBatch(500).get(0).key());
        }
        try (PostgresRecordSource other = new PostgresRecordSource(connect(), "another-source")) {
            assertEquals("order-1", other.nextBatch(500).get(0).key(), "checkpoints are per source name");
        }
    }

    @Test
    void producerSavesCheckpointAfterEachBatch() throws Exception {
        List<Integer> sizes = new java.util.ArrayList<>();
        try (PostgresRecordSource source = new PostgresRecordSource(connect(), "test")) {
            RecordPublisher publisher = batch -> sizes.add(batch.size());
            LagMonitor noLag = () -> 0;
            new BackpressureProducer(source, publisher, noLag, new BackpressureGate(5_000, 1_000),
                    500, java.time.Duration.ofMillis(1)).run();
            assertEquals(List.of(500, 500, 234), sizes);
            assertEquals(1234, source.checkpoint());
        }
    }

    @Test
    void withCheckpointingOffEveryRunReadsEverythingAndSavesNothing() throws Exception {
        // A leftover checkpoint from an earlier run must be ignored, not resumed from.
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("INSERT INTO archival.source_checkpoint (source_name, last_id) VALUES ('demo', 1000)");
        }
        for (int run = 1; run <= 2; run++) {
            List<Integer> sizes = new java.util.ArrayList<>();
            try (PostgresRecordSource source = new PostgresRecordSource(connect(), "demo", false)) {
                assertFalse(source.checkpointing());
                new BackpressureProducer(source, batch -> sizes.add(batch.size()), () -> 0,
                        new BackpressureGate(5_000, 1_000), 500, java.time.Duration.ofMillis(1)).run();
            }
            assertEquals(List.of(500, 500, 234), sizes, "run " + run + " publishes every row");
        }
        try (Connection c = connect(); Statement s = c.createStatement();
             java.sql.ResultSet rs = s.executeQuery("SELECT source_name, last_id FROM archival.source_checkpoint")) {
            assertTrue(rs.next());
            assertEquals("demo", rs.getString(1));
            assertEquals(1000, rs.getLong(2), "checkpoint row left untouched");
            assertFalse(rs.next(), "no rows added");
        }
    }
}
