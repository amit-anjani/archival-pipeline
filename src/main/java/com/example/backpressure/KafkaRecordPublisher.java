package com.example.backpressure;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/** Sends a batch, flushes and waits for every ack so the batch is visible in end offsets. */
public final class KafkaRecordPublisher implements RecordPublisher {

    private final Producer<String, String> producer;
    private final String topic;

    public KafkaRecordPublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void publishAndFlush(List<SourceRecord> batch) {
        List<Future<RecordMetadata>> futures = new ArrayList<>(batch.size());
        for (SourceRecord r : batch) {
            futures.add(producer.send(new ProducerRecord<>(topic, r.key(), r.value())));
        }
        producer.flush();
        try {
            for (Future<RecordMetadata> f : futures) {
                f.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Failed to publish batch", e.getCause());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
