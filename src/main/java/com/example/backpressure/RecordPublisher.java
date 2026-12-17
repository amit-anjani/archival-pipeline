package com.example.backpressure;

import java.util.List;

/** Publishes a batch to the main topic. Returns only once every record is acknowledged. */
public interface RecordPublisher extends AutoCloseable {

    void publishAndFlush(List<SourceRecord> batch);

    @Override
    default void close() {}
}
