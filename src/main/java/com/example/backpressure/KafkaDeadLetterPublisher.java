package com.example.backpressure;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Publishes failed records to the DLT, with headers describing where they came from and why they failed. */
public final class KafkaDeadLetterPublisher implements DeadLetterPublisher {

    public static final String H_TOPIC = "dlt.original.topic";
    public static final String H_PARTITION = "dlt.original.partition";
    public static final String H_OFFSET = "dlt.original.offset";
    public static final String H_ERROR_CLASS = "dlt.error.class";
    public static final String H_ERROR_MESSAGE = "dlt.error.message";
    public static final String H_ATTEMPTS = "dlt.attempts";

    private final Producer<String, String> producer;
    private final String dltTopic;

    public KafkaDeadLetterPublisher(Producer<String, String> producer, String dltTopic) {
        this.producer = producer;
        this.dltTopic = dltTopic;
    }

    @Override
    public void publish(ConsumerRecord<String, String> record, Exception lastError, int attempts) {
        ProducerRecord<String, String> out = new ProducerRecord<>(dltTopic, record.key(), record.value());
        header(out, H_TOPIC, record.topic());
        header(out, H_PARTITION, String.valueOf(record.partition()));
        header(out, H_OFFSET, String.valueOf(record.offset()));
        header(out, H_ERROR_CLASS, lastError.getClass().getName());
        header(out, H_ERROR_MESSAGE, String.valueOf(lastError.getMessage()));
        header(out, H_ATTEMPTS, String.valueOf(attempts));
        try {
            producer.send(out).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while writing to DLT", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Failed to write to DLT", e.getCause());
        }
    }

    private static void header(ProducerRecord<String, String> r, String k, String v) {
        r.headers().add(k, v.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        producer.close();
    }
}
