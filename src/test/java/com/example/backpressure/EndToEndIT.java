package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Full run against a real broker: a fast producer, 6 deliberately slow consumers, some records that
 * fail transiently and some that always fail. Verifies backpressure bounds, completeness and the DLT.
 */
@Testcontainers
class EndToEndIT {

    private static final int RECORDS = 20_000;
    private static final long WORK_MILLIS = 2;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    private static boolean isPoison(int i) { return i % 997 == 0; }
    private static boolean isFlaky(int i) { return i % 101 == 0 && !isPoison(i); }

    @Test
    void slowConsumersHoldProducerBetweenWatermarksAndEverythingIsHandled() throws Exception {
        PipelineConfig config = PipelineConfig.defaults(KAFKA.getBootstrapServers())
                .withTopics("records", "records.DLT")
                .withRetryBackoff(Duration.ofMillis(5));

        try (Admin admin = KafkaClients.admin(config)) {
            admin.createTopics(List.of(
                    new NewTopic(config.topic(), 12, (short) 1),
                    new NewTopic(config.deadLetterTopic(), 3, (short) 1))).all().get();
        }

        Set<String> processedKeys = ConcurrentHashMap.newKeySet();
        Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        RecordProcessor slowAndSometimesFailing = record -> {
            int i = Integer.parseInt(record.key().substring("key-".length()));
            int attempt = attempts.computeIfAbsent(record.key(), k -> new AtomicInteger()).incrementAndGet();
            Thread.sleep(WORK_MILLIS);
            if (isPoison(i)) throw new IllegalStateException("poison " + record.key());
            if (isFlaky(i) && attempt <= 2) throw new RuntimeException("transient " + record.key());
            processedKeys.add(record.key());
        };

        AtomicLong maxSampledLag = new AtomicLong();
        AtomicLong samples = new AtomicLong();

        try (Pipeline pipeline = new Pipeline(config, InMemoryRecordSource.ofSize(RECORDS), slowAndSometimesFailing);
             Admin samplerAdmin = KafkaClients.admin(config)) {

            KafkaLagMonitor sampler = new KafkaLagMonitor(samplerAdmin, config.topic(), config.partitions(), config.groupId());
            Thread samplerThread = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        maxSampledLag.accumulateAndGet(sampler.unprocessed(), Math::max);
                        samples.incrementAndGet();
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        return;
                    } catch (RuntimeException e) {
                        if (Thread.currentThread().isInterrupted()) return;
                    }
                }
            }, "lag-sampler");
            samplerThread.start();

            pipeline.start();
            pipeline.awaitProducer(Duration.ofMinutes(3));

            long deadline = System.currentTimeMillis() + Duration.ofMinutes(2).toMillis();
            while (pipeline.lagMonitor().unprocessed() > 0) {
                assertTrue(System.currentTimeMillis() < deadline, "consumers did not drain the topic");
                Thread.sleep(100);
            }
            samplerThread.interrupt();
            samplerThread.join();

            BackpressureGate gate = pipeline.producer().gate();
            System.out.printf("published=%d processed=%d dlt=%d pauses=%d resumes=%d maxSampledLag=%d samples=%d "
                            + "maxProjectedLag=%d perWorker=%s%n",
                    pipeline.producer().publishedCount(), pipeline.processedCount(), pipeline.deadLetteredCount(),
                    gate.pauseCount(), gate.resumeCount(), maxSampledLag.get(), samples.get(),
                    pipeline.producer().maxProjectedLag(),
                    pipeline.workers().stream().map(w -> w.name() + "=" + w.processedCount()).toList());

            KafkaLagMonitor.Stats lagStats = pipeline.lagMonitor().stats();
            System.out.println("lag monitor: " + lagStats);
            assertTrue(lagStats.calls() > 0, "lag monitor was never called");
            assertEquals(0, lagStats.failures());
            assertTrue(lagStats.avgMillis() > 0 && lagStats.maxMillis() >= lagStats.avgMillis(), lagStats.toString());

            // Backpressure
            assertEquals(RECORDS, pipeline.producer().publishedCount());
            assertTrue(maxSampledLag.get() <= 5_000, "unprocessed reached " + maxSampledLag.get());
            assertTrue(pipeline.producer().maxProjectedLag() <= 5_000);
            assertTrue(maxSampledLag.get() > 1_000, "consumers were not slow enough to build up lag");
            assertTrue(gate.pauseCount() >= 1, "producer never paused");
            assertTrue(gate.resumeCount() >= 1, "producer never resumed");

            // All 6 consumers shared the work
            assertEquals(6, pipeline.workers().size());
            pipeline.workers().forEach(w ->
                    assertTrue(w.processedCount() > 0, w.name() + " processed nothing"));

            // Completeness: every record is either processed or dead-lettered
            Set<String> poison = new HashSet<>();
            for (int i = 0; i < RECORDS; i++) if (isPoison(i)) poison.add("key-" + i);
            assertEquals(RECORDS - poison.size(), processedKeys.size());
            poison.forEach(k -> assertFalse(processedKeys.contains(k)));

            // Flaky records succeeded on their 3rd attempt
            for (int i = 0; i < RECORDS; i++) {
                if (isFlaky(i)) assertTrue(processedKeys.contains("key-" + i), "flaky key-" + i + " lost");
            }

            // DLT has each poison record, after 4 attempts (1 + 3 retries)
            Map<String, ConsumerRecord<String, String>> dlt = readAll(config.deadLetterTopic(), poison.size());
            assertEquals(poison, dlt.keySet());
            for (ConsumerRecord<String, String> r : dlt.values()) {
                assertEquals("4", header(r, KafkaDeadLetterPublisher.H_ATTEMPTS));
                assertEquals("records", header(r, KafkaDeadLetterPublisher.H_TOPIC));
                assertEquals(IllegalStateException.class.getName(), header(r, KafkaDeadLetterPublisher.H_ERROR_CLASS));
            }
            poison.forEach(k -> assertTrue(attempts.get(k).get() >= 4));
        }
    }

    private static String header(ConsumerRecord<String, String> r, String key) {
        return new String(r.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private static Map<String, ConsumerRecord<String, String>> readAll(String topic, int expected) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-verifier");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Map<String, ConsumerRecord<String, String>> out = new HashMap<>();
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            c.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                c.poll(Duration.ofMillis(500)).forEach(r -> out.put(r.key(), r));
                if (out.size() >= expected) {
                    // one more poll to catch unexpected extras
                    c.poll(Duration.ofSeconds(1)).forEach(r -> out.put(r.key(), r));
                    break;
                }
            }
        }
        return out;
    }
}
