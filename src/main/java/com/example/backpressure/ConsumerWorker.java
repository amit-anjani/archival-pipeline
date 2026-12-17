package com.example.backpressure;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One consumer in the group, run on its own thread. Auto-commit is off: offsets are committed
 * synchronously only after every record of a poll has been processed or dead-lettered.
 */
public final class ConsumerWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWorker.class);

    private final String name;
    private final Consumer<String, String> consumer;
    private final String topic;
    private final RetryingProcessor processor;
    private final Duration pollTimeout;
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** Offsets handled but not yet committed; touched only by the worker thread. */
    private final Map<TopicPartition, OffsetAndMetadata> pending = new HashMap<>();

    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();

    public ConsumerWorker(String name, Consumer<String, String> consumer, String topic,
                          RetryingProcessor processor, Duration pollTimeout) {
        this.name = name;
        this.consumer = consumer;
        this.topic = topic;
        this.processor = processor;
        this.pollTimeout = pollTimeout;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    // Still the owner here, so commit what we finished before handing the partitions over.
                    commitPartitions(partitions);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    // Someone else may already own these; committing would fail or clobber their progress.
                    // The new owner reprocesses from the last commit (at-least-once).
                    partitions.forEach(pending::remove);
                    log.warn("{} lost {}", name, partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    log.debug("{} assigned {}", name, partitions);
                }
            });
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
                for (ConsumerRecord<String, String> record : records) {
                    if (processor.handle(record) == RetryingProcessor.Outcome.PROCESSED) {
                        processed.incrementAndGet();
                    } else {
                        deadLettered.incrementAndGet();
                    }
                    pending.put(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                }
                tryCommitPending();
            }
        } catch (WakeupException e) {
            if (running.get()) throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.error("{} failed", name, e);
            throw e;
        } finally {
            try {
                commitPending();
            } catch (RuntimeException e) {
                log.warn("{} final commit failed: {}", name, e.toString());
            }
            consumer.close();
        }
    }

    private void commitPending() {
        if (!pending.isEmpty()) {
            consumer.commitSync(pending);
            pending.clear();
        }
    }

    /**
     * Commits after a poll. A rebalance in progress (normal with the cooperative assignor) is not fatal:
     * offsets stay pending and are committed on the next poll, or in onPartitionsRevoked.
     */
    private void tryCommitPending() {
        try {
            commitPending();
        } catch (RebalanceInProgressException e) {
            log.debug("{} commit deferred, rebalance in progress", name);
        } catch (CommitFailedException e) {
            // Group generation moved on and we no longer own these partitions: the new owner reprocesses.
            log.warn("{} commit failed, dropping {} pending offsets: {}", name, pending.size(), e.getMessage());
            pending.clear();
        }
    }

    private void commitPartitions(Collection<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata o = pending.remove(tp);
            if (o != null) toCommit.put(tp, o);
        }
        if (!toCommit.isEmpty()) {
            consumer.commitSync(toCommit);
        }
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }

    public String name() { return name; }
    public long processedCount() { return processed.get(); }
    public long deadLetteredCount() { return deadLettered.get(); }
}
