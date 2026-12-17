package com.example.backpressure;

/** Reports the number of unprocessed records: latest offset minus committed offset, summed over all partitions. */
public interface LagMonitor extends AutoCloseable {

    long unprocessed();

    @Override
    default void close() {}
}
