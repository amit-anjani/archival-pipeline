package com.example.backpressure;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;

/** Wires the producer, lag monitor and consumer group together and manages their threads. */
public final class Pipeline implements AutoCloseable {

    private final PipelineConfig config;
    private final Admin admin;
    private final KafkaLagMonitor lagMonitor;
    private final BackpressureProducer producer;
    private final RecordPublisher publisher;
    private final DeadLetterPublisher deadLetters;
    private final RetryingProcessor retrying;
    private final List<ConsumerWorker> workers = new ArrayList<>();
    private final ExecutorService consumerPool;
    private final ExecutorService producerPool = Executors.newSingleThreadExecutor(r -> new Thread(r, "producer"));
    private final List<Future<?>> consumerFutures = new ArrayList<>();
    private Future<?> producerFuture;

    public Pipeline(PipelineConfig config, RecordSource source, RecordProcessor businessLogic) {
        this.config = config;
        this.admin = KafkaClients.admin(config);
        this.lagMonitor = new KafkaLagMonitor(admin, config.topic(), config.partitions(), config.groupId());
        this.publisher = new KafkaRecordPublisher(KafkaClients.producer(config, "main-producer"), config.topic());
        this.deadLetters = new KafkaDeadLetterPublisher(KafkaClients.producer(config, "dlt-producer"), config.deadLetterTopic());
        this.producer = new BackpressureProducer(source, publisher, lagMonitor,
                new BackpressureGate(config.highWatermark(), config.lowWatermark()),
                config.batchSize(), config.lagPollInterval());

        this.retrying = new RetryingProcessor(businessLogic, deadLetters, config.maxRetries(), config.retryBackoff());
        for (int i = 0; i < config.consumerCount(); i++) {
            String name = "consumer-" + i;
            workers.add(new ConsumerWorker(name, KafkaClients.consumer(config, name), config.topic(), retrying,
                    Duration.ofMillis(200)));
        }
        this.consumerPool = Executors.newFixedThreadPool(config.consumerCount(), new java.util.concurrent.ThreadFactory() {
            private int n;
            @Override public synchronized Thread newThread(Runnable r) { return new Thread(r, "consumer-" + n++); }
        });
    }

    public void start() {
        for (ConsumerWorker w : workers) {
            consumerFutures.add(consumerPool.submit(w));
        }
        producerFuture = producerPool.submit(producer);
    }

    /** Waits for the producer to drain the source. */
    public void awaitProducer(Duration timeout) throws Exception {
        producerFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void stop() throws InterruptedException {
        producer.stop();
        workers.forEach(ConsumerWorker::stop);
        producerPool.shutdown();
        consumerPool.shutdown();
        producerPool.awaitTermination(30, TimeUnit.SECONDS);
        consumerPool.awaitTermination(30, TimeUnit.SECONDS);
    }

    public KafkaLagMonitor lagMonitor() { return lagMonitor; }
    public BackpressureProducer producer() { return producer; }
    public List<ConsumerWorker> workers() { return workers; }
    public List<Future<?>> consumerFutures() { return consumerFutures; }
    public PipelineConfig config() { return config; }
    public RetryingProcessor retryingProcessor() { return retrying; }

    public long processedCount() { return workers.stream().mapToLong(ConsumerWorker::processedCount).sum(); }
    public long deadLetteredCount() { return workers.stream().mapToLong(ConsumerWorker::deadLetteredCount).sum(); }

    @Override
    public void close() throws Exception {
        stop();
        publisher.close();
        deadLetters.close();
        admin.close();
    }
}
