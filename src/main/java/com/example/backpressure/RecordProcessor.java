package com.example.backpressure;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Business logic for a single record. Throwing marks the attempt as failed. */
@FunctionalInterface
public interface RecordProcessor {
    void process(ConsumerRecord<String, String> record) throws Exception;
}
