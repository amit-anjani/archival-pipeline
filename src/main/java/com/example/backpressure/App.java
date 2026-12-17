package com.example.backpressure;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demo entry point for the Docker Compose broker. Usage:
 * {@code mvn exec:java -Dexec.args="[bootstrap] [recordCount] [processingMillis]"}
 *
 * <p>With {@code SOURCE=postgres} (plus PG_PASSWORD, optionally PG_URL / PG_USER) records come from
 * {@code archival.archive_records} instead of the in-memory fake, and recordCount is ignored.
 * Every run reads all rows from the start; set {@code CHECKPOINT=true} to save and resume the position.
 */
public final class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        String bootstrap = args.length > 0 ? args[0] : "localhost:9092";
        int count = args.length > 1 ? Integer.parseInt(args[1]) : 50_000;
        // Per-record processing time. Higher = slower consumers = more frequent and longer producer pauses.
        long workMillis = args.length > 2 ? Long.parseLong(args[2]) : 5;

        PipelineConfig config = PipelineConfig.defaults(bootstrap);

        Admin preflightAdmin = KafkaClients.admin(config);
        try {
            KafkaPreflight.check(preflightAdmin, config, Duration.ofSeconds(10));
        } catch (KafkaPreflight.PreflightException e) {
            log.error(e.getMessage());
            System.exit(1);
        } finally {
            // Don't wait for requests still pending against an unreachable broker.
            preflightAdmin.close(Duration.ofSeconds(1));
        }
        RecordSource source = "postgres".equalsIgnoreCase(System.getenv().getOrDefault("SOURCE","postgres"))
                ? PostgresRecordSource.fromEnv("archive_records")
                : InMemoryRecordSource.ofSize(count);
        RecordProcessor slowWork = record -> {
            Thread.sleep(workMillis);
            if (ThreadLocalRandom.current().nextInt(1000) == 0) {
                throw new IllegalStateException("simulated failure for " + record.key());
            }
        };

        long runStart = System.currentTimeMillis();
        try (Pipeline pipeline = new Pipeline(config, source, slowWork)) {
            pipeline.start();
            Thread reporter = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        log.info("unprocessed={} gate={} published={} processed={} dlt={} pauses={}",
                                pipeline.lagMonitor().unprocessed(), pipeline.producer().gate().state(),
                                pipeline.producer().publishedCount(), pipeline.processedCount(),
                                pipeline.deadLetteredCount(), pipeline.producer().gate().pauseCount());
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        return;
                    } catch (RuntimeException e) {
                        log.warn("lag read failed: {}", rootCause(e));
                    }
                }
            }, "reporter");
            reporter.setDaemon(true);
            reporter.start();

            log.info("Consumers take {} ms per record (~{} records/s across {} consumers)",
                    workMillis, workMillis == 0 ? "unlimited" : config.consumerCount() * 1000 / workMillis,
                    config.consumerCount());
            String failure = null;
            try {
                pipeline.awaitProducer(Duration.ofHours(1));
                while (pipeline.lagMonitor().unprocessed() > 0) {
                    Thread.sleep(500);
                }
            } catch (Exception e) {
                failure = rootCause(e instanceof java.util.concurrent.ExecutionException && e.getCause() != null
                        ? e.getCause() : e);
                throw e;
            } finally {
                reporter.interrupt();
                source.close();
                RunSummary summary = summarize(pipeline, source, workMillis, System.currentTimeMillis() - runStart,
                        failure);
                if (summary.succeeded()) {
                    log.info(summary.format());
                } else {
                    log.warn(summary.format());
                }
            }
        }
    }

    private static RunSummary summarize(Pipeline pipeline, RecordSource source, long workMillis, long totalMillis,
                                        String failure) {
        PipelineConfig c = pipeline.config();
        BackpressureProducer producer = pipeline.producer();
        Map<String, Long> perConsumer = new LinkedHashMap<>();
        pipeline.workers().forEach(w -> perConsumer.put(w.name(), w.processedCount() + w.deadLetteredCount()));
        String sourceText = source instanceof PostgresRecordSource pg
                ? "Postgres archival.archive_records (checkpointing " + (pg.checkpointing() ? "on" : "off") + ")"
                : "in-memory generator";
        return new RunSummary(sourceText, c.bootstrapServers(), c.topic(), c.partitions(), c.groupId(),
                c.consumerCount(), workMillis, totalMillis, producer.elapsedMillis(),
                producer.publishedCount(), pipeline.processedCount(), pipeline.deadLetteredCount(),
                pipeline.retryingProcessor().retryCount(), pipeline.retryingProcessor().recoveredCount(),
                producer.gate().pauseCount(), producer.pausedMillis(), producer.longestPauseMillis(),
                producer.maxProjectedLag(), c.highWatermark(), c.lowWatermark(),
                pipeline.lagMonitor().stats(), perConsumer, failure);
    }

    private static String rootCause(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) t = t.getCause();
        return e.getMessage() + (t == e ? "" : " (cause: " + t + ")");
    }
}
