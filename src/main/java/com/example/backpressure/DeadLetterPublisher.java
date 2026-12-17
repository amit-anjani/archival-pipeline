package com.example.backpressure;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Sends a record that exhausted its retries to the dead-letter topic. Must block until acknowledged. */
public interface DeadLetterPublisher extends AutoCloseable {

    void publish(ConsumerRecord<String, String> record, Exception lastError, int attempts);

    @Override
    default void close() {}
}
