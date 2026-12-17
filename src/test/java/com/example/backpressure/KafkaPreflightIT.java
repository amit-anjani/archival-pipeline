package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
class KafkaPreflightIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private PipelineConfig config(String topic) {
        return PipelineConfig.defaults(KAFKA.getBootstrapServers()).withTopics(topic, topic + ".DLT");
    }

    @Test
    void failsWhenTopicsAreMissing() {
        PipelineConfig c = config("missing");
        try (Admin admin = KafkaClients.admin(c)) {
            KafkaPreflight.PreflightException e = assertThrows(KafkaPreflight.PreflightException.class,
                    () -> KafkaPreflight.check(admin, c, TIMEOUT));
            assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        }
    }

    @Test
    void failsWhenPartitionCountIsWrong() throws Exception {
        PipelineConfig c = config("wrong-partitions");
        try (Admin admin = KafkaClients.admin(c)) {
            admin.createTopics(List.of(new NewTopic(c.topic(), 3, (short) 1),
                    new NewTopic(c.deadLetterTopic(), 1, (short) 1))).all().get();
            awaitTopicsVisible(admin, c);
            KafkaPreflight.PreflightException e = assertThrows(KafkaPreflight.PreflightException.class,
                    () -> KafkaPreflight.check(admin, c, TIMEOUT));
            assertTrue(e.getMessage().contains("has 3 partitions but 12 are expected"), e.getMessage());
        }
    }

    @Test
    void passesWhenKafkaAndTopicsAreReady() throws Exception {
        PipelineConfig c = config("ready");
        try (Admin admin = KafkaClients.admin(c)) {
            admin.createTopics(List.of(new NewTopic(c.topic(), 12, (short) 1),
                    new NewTopic(c.deadLetterTopic(), 1, (short) 1))).all().get();
            awaitTopicsVisible(admin, c);
            assertDoesNotThrow(() -> KafkaPreflight.check(admin, c, TIMEOUT));
        }
    }

    /** createTopics returns before every broker's metadata has the topic; wait until describe sees it. */
    private static void awaitTopicsVisible(Admin admin, PipelineConfig c) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try {
                admin.describeTopics(List.of(c.topic(), c.deadLetterTopic())).allTopicNames().get();
                return;
            } catch (java.util.concurrent.ExecutionException e) {
                if (System.currentTimeMillis() > deadline) throw e;
                Thread.sleep(100);
            }
        }
    }
}
