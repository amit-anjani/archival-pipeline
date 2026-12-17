package com.example.backpressure;

import java.time.Duration;

/** All tunables in one place. Defaults match the requirements. */
public record PipelineConfig(
        String bootstrapServers,
        String topic,
        String deadLetterTopic,
        int partitions,
        String groupId,
        int consumerCount,
        int batchSize,
        long highWatermark,
        long lowWatermark,
        int maxRetries,
        Duration retryBackoff,
        Duration lagPollInterval,
        int maxPollRecords) {

    public static PipelineConfig defaults(String bootstrapServers) {
        return new PipelineConfig(
                bootstrapServers,
                "records",
                "records.DLT",
                12,
                "records-processors",
                6,
                500,
                5_000,
                1_000,
                3,
                Duration.ofMillis(100),
                // Lag re-check interval while paused. Keep it under about half of
                // (low watermark / consumer drain rate), or consumers run dry before a refill:
                // tuned for ~100 records/s (about 55 ms of work per record): 1,000 records
                // last ~10 s, so 2 s is safe. At ~960 records/s (5 ms per record) they last
                // only ~1 s, and 2 s leaves consumers briefly idle before each refill.
                Duration.ofSeconds(2),
                100);
    }

    public PipelineConfig withTopics(String topic, String dlt) {
        return new PipelineConfig(bootstrapServers, topic, dlt, partitions, groupId, consumerCount, batchSize,
                highWatermark, lowWatermark, maxRetries, retryBackoff, lagPollInterval, maxPollRecords);
    }

    public PipelineConfig withGroupId(String g) {
        return new PipelineConfig(bootstrapServers, topic, deadLetterTopic, partitions, g, consumerCount, batchSize,
                highWatermark, lowWatermark, maxRetries, retryBackoff, lagPollInterval, maxPollRecords);
    }

    public PipelineConfig withRetryBackoff(Duration b) {
        return new PipelineConfig(bootstrapServers, topic, deadLetterTopic, partitions, groupId, consumerCount, batchSize,
                highWatermark, lowWatermark, maxRetries, b, lagPollInterval, maxPollRecords);
    }
}
