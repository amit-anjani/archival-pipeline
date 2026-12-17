package com.example.backpressure;

import java.util.List;

/** Upstream source of records. Implementations must be safe to call from a single producer thread. */
public interface RecordSource extends AutoCloseable {

    /**
     * Returns up to {@code maxRecords} records. An empty list means the source is exhausted.
     */
    List<SourceRecord> nextBatch(int maxRecords);

    /**
     * Called after the batch last returned by {@link #nextBatch} has been acknowledged by Kafka.
     * Sources that can resume (e.g. a database) save their position here.
     */
    default void markPublished(List<SourceRecord> batch) {}

    @Override
    default void close() {}
}
