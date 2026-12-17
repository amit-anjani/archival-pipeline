package com.example.backpressure;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads {@code archival.archive_records} in id order using keyset pagination ({@code WHERE id > ?}),
 * so each batch is a cheap index range scan however deep into the table it is.
 *
 * <p>With checkpointing on, the position is saved in {@code archival.source_checkpoint} only after a
 * batch is acknowledged by Kafka ({@link #markPublished}). After a crash the producer resumes from the
 * last acknowledged batch, so at most one batch is published twice.
 *
 * <p>With checkpointing off (the default for {@link #fromEnv}), every run starts from the first row and
 * the checkpoint table is neither read nor written. Useful for repeatable demos.
 *
 * <p>Kafka key = {@code record_key}; value = the row as JSON.
 */
public final class PostgresRecordSource implements RecordSource {

    private static final Logger log = LoggerFactory.getLogger(PostgresRecordSource.class);

    private static final String SELECT_BATCH = """
            SELECT id, record_key,
                   json_build_object('id', id, 'record_key', record_key, 'entity_type', entity_type,
                                     'payload', payload, 'created_at', created_at)::text AS value
            FROM archival.archive_records
            WHERE id > ?
            ORDER BY id
            LIMIT ?""";

    private static final String SELECT_CHECKPOINT =
            "SELECT last_id FROM archival.source_checkpoint WHERE source_name = ?";

    private static final String UPSERT_CHECKPOINT = """
            INSERT INTO archival.source_checkpoint (source_name, last_id, updated_at)
            VALUES (?, ?, now())
            ON CONFLICT (source_name) DO UPDATE SET last_id = EXCLUDED.last_id, updated_at = now()""";

    private final Connection connection;
    private final String sourceName;
    private final boolean checkpointing;
    private long readPosition;
    private long lastIdOfLastBatch = -1;

    /** Checkpointing on: resumes from, and saves to, {@code archival.source_checkpoint}. */
    public PostgresRecordSource(Connection connection, String sourceName) {
        this(connection, sourceName, true);
    }

    public PostgresRecordSource(Connection connection, String sourceName, boolean checkpointing) {
        this.connection = connection;
        this.sourceName = sourceName;
        this.checkpointing = checkpointing;
        this.readPosition = checkpointing ? loadCheckpoint() : 0L;
        if (checkpointing) {
            log.info("Postgres source '{}' starting after id {} (checkpointing on)", sourceName, readPosition);
        } else {
            log.info("Postgres source '{}' starting from the first row (checkpointing off, nothing saved)",
                    sourceName);
        }
    }

    /**
     * Connects using PG_URL, PG_USER, PG_PASSWORD (defaults: localhost:5432/mydb, user admin).
     * Checkpointing is off unless {@code CHECKPOINT=true}.
     */
    public static PostgresRecordSource fromEnv(String sourceName) throws SQLException {
        String url = System.getenv().getOrDefault("PG_URL", "jdbc:postgresql://localhost:5432/mydb");
        String user = System.getenv().getOrDefault("PG_USER", "admin");
        String password = System.getenv().getOrDefault("PG_PASSWORD", "password");
        if (password == null) {
            throw new IllegalStateException("Set PG_PASSWORD to the database password");
        }
        boolean checkpointing = Boolean.parseBoolean(System.getenv().getOrDefault("CHECKPOINT", "false"));
        return new PostgresRecordSource(DriverManager.getConnection(url, user, password), sourceName, checkpointing);
    }

    @Override
    public List<SourceRecord> nextBatch(int maxRecords) {
        List<SourceRecord> batch = new ArrayList<>(maxRecords);
        long lastId = readPosition;
        try (PreparedStatement ps = connection.prepareStatement(SELECT_BATCH)) {
            ps.setLong(1, readPosition);
            ps.setInt(2, maxRecords);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    lastId = rs.getLong("id");
                    batch.add(new SourceRecord(rs.getString("record_key"), rs.getString("value")));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read batch after id " + readPosition, e);
        }
        readPosition = lastId;
        lastIdOfLastBatch = batch.isEmpty() ? -1 : lastId;
        return batch;
    }

    @Override
    public void markPublished(List<SourceRecord> batch) {
        if (!checkpointing || lastIdOfLastBatch < 0) {
            return;
        }
        try (PreparedStatement ps = connection.prepareStatement(UPSERT_CHECKPOINT)) {
            ps.setString(1, sourceName);
            ps.setLong(2, lastIdOfLastBatch);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to save checkpoint " + lastIdOfLastBatch, e);
        }
    }

    /** Id after which the next run will start: the saved checkpoint, or 0 when checkpointing is off. */
    public long checkpoint() {
        return checkpointing ? loadCheckpoint() : 0L;
    }

    public boolean checkpointing() {
        return checkpointing;
    }

    private long loadCheckpoint() {
        try (PreparedStatement ps = connection.prepareStatement(SELECT_CHECKPOINT)) {
            ps.setString(1, sourceName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read checkpoint for " + sourceName, e);
        }
    }

    @Override
    public void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            log.warn("Error closing connection: {}", e.toString());
        }
    }
}
