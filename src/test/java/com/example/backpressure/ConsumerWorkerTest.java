package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.junit.jupiter.api.Test;

class ConsumerWorkerTest {

    private static final String TOPIC = "records";
    private final TopicPartition p0 = new TopicPartition(TOPIC, 0);
    private final TopicPartition p1 = new TopicPartition(TOPIC, 1);

    /** MockConsumer whose first N commits fail with RebalanceInProgressException; records successful commits. */
    static final class FlakyCommitConsumer extends MockConsumer<String, String> {
        int failuresLeft;
        final List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();

        FlakyCommitConsumer(int failures) {
            super(OffsetResetStrategy.EARLIEST);
            this.failuresLeft = failures;
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            if (failuresLeft > 0) {
                failuresLeft--;
                throw new RebalanceInProgressException("rebalancing");
            }
            commits.add(new HashMap<>(offsets));
            super.commitSync(offsets);
        }

        synchronized long lastCommitted(TopicPartition tp) {
            for (int i = commits.size() - 1; i >= 0; i--) {
                OffsetAndMetadata o = commits.get(i).get(tp);
                if (o != null) return o.offset();
            }
            return -1;
        }
    }

    private RetryingProcessor processor(List<Long> seen) {
        return new RetryingProcessor(r -> seen.add(r.offset()), (r, e, a) -> fail("no DLT expected"), 3, Duration.ZERO);
    }

    private void addRecords(MockConsumer<String, String> c, TopicPartition tp, long from, long to) {
        for (long o = from; o < to; o++) {
            c.addRecord(new ConsumerRecord<>(TOPIC, tp.partition(), o, "k" + o, "v" + o));
        }
    }

    @Test
    void rebalanceDuringCommitDefersCommitInsteadOfKillingWorker() throws Exception {
        FlakyCommitConsumer consumer = new FlakyCommitConsumer(1);
        List<Long> seen = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);

        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(p0));
            consumer.updateBeginningOffsets(Map.of(p0, 0L));
            addRecords(consumer, p0, 0, 3);
        });
        consumer.schedulePollTask(() -> addRecords(consumer, p0, 3, 5));
        consumer.schedulePollTask(done::countDown);

        ConsumerWorker worker = new ConsumerWorker("w", consumer, TOPIC, processor(seen), Duration.ofMillis(10));
        Thread t = new Thread(worker);
        t.start();
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertTrue(t.isAlive(), "worker must survive a RebalanceInProgressException on commit");
        worker.stop();
        t.join(5_000);

        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), seen, "no record processed twice or skipped");
        assertEquals(5, consumer.lastCommitted(p0), "deferred offsets committed on a later attempt");
    }

    @Test
    void revokedPartitionsAreCommittedBeforeHandOver() throws Exception {
        FlakyCommitConsumer consumer = new FlakyCommitConsumer(1);
        List<Long> seen = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);

        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(p0, p1));
            consumer.updateBeginningOffsets(Map.of(p0, 0L, p1, 0L));
            addRecords(consumer, p0, 0, 3);
            addRecords(consumer, p1, 0, 2);
        });
        // The post-poll commit above fails; now p0 moves to another consumer.
        consumer.schedulePollTask(() -> consumer.rebalance(List.of(p1)));
        consumer.schedulePollTask(done::countDown);

        ConsumerWorker worker = new ConsumerWorker("w", consumer, TOPIC, processor(seen), Duration.ofMillis(10));
        Thread t = new Thread(worker);
        t.start();
        assertTrue(done.await(5, TimeUnit.SECONDS));
        worker.stop();
        t.join(5_000);

        Map<TopicPartition, OffsetAndMetadata> firstCommit = consumer.commits.get(0);
        assertEquals(Map.of(p0, new OffsetAndMetadata(3)), firstCommit, "revoke commits only the revoked partition");
        assertEquals(2, consumer.lastCommitted(p1));
        assertEquals(5, seen.size());
    }
}
