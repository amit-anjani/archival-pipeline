package com.example.backpressure;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

/**
 * Checks, before anything starts, that the broker is reachable and both topics exist with the
 * expected partition count. Fails with a message that says what to do, instead of the pipeline
 * starting and then failing on its first lag read.
 */
public final class KafkaPreflight {

    /** Thrown when Kafka is not ready; the message is meant to be shown to the user as-is. */
    public static final class PreflightException extends Exception {
        public PreflightException(String message, Throwable cause) { super(message, cause); }
    }

    private KafkaPreflight() {}

    public static void check(Admin admin, PipelineConfig config, Duration timeout) throws PreflightException {
        long ms = timeout.toMillis();
        try {
            admin.describeCluster().clusterId().get(ms, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException e) {
            throw new PreflightException("Kafka is not reachable at " + config.bootstrapServers()
                    + " (no answer within " + timeout.toSeconds() + "s). Start it with: docker compose up -d", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PreflightException("Interrupted while checking Kafka", e);
        }

        Map<String, TopicDescription> topics;
        try {
            topics = admin.describeTopics(List.of(config.topic(), config.deadLetterTopic()))
                    .allTopicNames().get(ms, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                throw new PreflightException("Kafka is up but topic '" + config.topic() + "' or '"
                        + config.deadLetterTopic() + "' does not exist. Create them with: "
                        + "docker compose up -d && docker compose wait init-topics", e);
            }
            throw new PreflightException("Could not read topics from Kafka: " + e.getCause(), e);
        } catch (TimeoutException e) {
            throw new PreflightException("Kafka did not describe topics within " + timeout.toSeconds() + "s", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PreflightException("Interrupted while checking Kafka", e);
        }

        int partitions = topics.get(config.topic()).partitions().size();
        if (partitions != config.partitions()) {
            throw new PreflightException("Topic '" + config.topic() + "' has " + partitions + " partitions but "
                    + config.partitions() + " are expected. Recreate it with: docker compose down -v && docker compose up -d",
                    null);
        }
    }
}
