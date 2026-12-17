package com.example.backpressure;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Computes unprocessed = sum over partitions of (latest offset - committed offset) for one consumer group.
 * A partition with no committed offset counts from its earliest available offset.
 *
 * <p>Every call to {@link #unprocessed()} is counted and timed. Each call is logged at DEBUG; a summary
 * of the calls since the previous summary is logged at INFO every {@code summaryInterval}
 * (10 seconds by default). {@link #stats()} returns the totals.
 */
public final class KafkaLagMonitor implements LagMonitor {

    private static final Logger log = LoggerFactory.getLogger(KafkaLagMonitor.class);

    /** Totals over the monitor's lifetime. Times are in milliseconds. */
    public record Stats(long calls, long failures, double avgMillis, double minMillis, double maxMillis) {
        @Override
        public String toString() {
            return String.format("calls=%d failures=%d avg=%.1fms min=%.1fms max=%.1fms",
                    calls, failures, avgMillis, minMillis, maxMillis);
        }
    }

    private final Admin admin;
    private final String groupId;
    private final List<TopicPartition> partitions;
    private final Duration timeout;
    private final long summaryIntervalNanos;

    // Lifetime totals.
    private final AtomicLong calls = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong totalNanos = new AtomicLong();
    private final AtomicLong minNanos = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong maxNanos = new AtomicLong();

    // Since the last INFO summary.
    private final AtomicLong windowCalls = new AtomicLong();
    private final AtomicLong windowNanos = new AtomicLong();
    private final AtomicLong windowMaxNanos = new AtomicLong();
    private final AtomicLong windowStart = new AtomicLong(System.nanoTime());

    public KafkaLagMonitor(Admin admin, String topic, int partitionCount, String groupId) {
        this(admin, topic, partitionCount, groupId, Duration.ofSeconds(10), Duration.ofSeconds(10));
    }

    public KafkaLagMonitor(Admin admin, String topic, int partitionCount, String groupId, Duration timeout) {
        this(admin, topic, partitionCount, groupId, timeout, Duration.ofSeconds(10));
    }

    public KafkaLagMonitor(Admin admin, String topic, int partitionCount, String groupId, Duration timeout,
                           Duration summaryInterval) {
        this.admin = admin;
        this.groupId = groupId;
        this.timeout = timeout;
        this.summaryIntervalNanos = summaryInterval.toNanos();
        this.partitions = IntStream.range(0, partitionCount)
                .mapToObj(p -> new TopicPartition(topic, p))
                .collect(Collectors.toUnmodifiableList());
    }

    @Override
    public long unprocessed() {
        long n = calls.incrementAndGet();
        long start = System.nanoTime();
        try {
            long result = computeUnprocessed();
            long took = record(start);
            if (log.isDebugEnabled()) {
                log.debug("unprocessed() call #{} from {} took {} -> {}", n, Thread.currentThread().getName(),
                        millis(took), result);
            }
            return result;
        } catch (RuntimeException e) {
            failures.incrementAndGet();
            long took = record(start);
            log.debug("unprocessed() call #{} from {} failed after {}: {}", n, Thread.currentThread().getName(),
                    millis(took), e.getMessage());
            throw e;
        } finally {
            maybeLogSummary();
        }
    }

    /** Lifetime call count and response times. */
    public Stats stats() {
        long c = calls.get();
        long min = minNanos.get();
        return new Stats(c, failures.get(),
                c == 0 ? 0 : totalNanos.get() / 1e6 / c,
                min == Long.MAX_VALUE ? 0 : min / 1e6,
                maxNanos.get() / 1e6);
    }

    private long record(long start) {
        long took = System.nanoTime() - start;
        totalNanos.addAndGet(took);
        minNanos.accumulateAndGet(took, Math::min);
        maxNanos.accumulateAndGet(took, Math::max);
        windowCalls.incrementAndGet();
        windowNanos.addAndGet(took);
        windowMaxNanos.accumulateAndGet(took, Math::max);
        return took;
    }

    /** Logs one INFO line per interval; the CAS makes sure only one thread does it. */
    private void maybeLogSummary() {
        long now = System.nanoTime();
        long started = windowStart.get();
        if (now - started < summaryIntervalNanos || !windowStart.compareAndSet(started, now)) {
            return;
        }
        long wCalls = windowCalls.getAndSet(0);
        long wNanos = windowNanos.getAndSet(0);
        long wMax = windowMaxNanos.getAndSet(0);
        double seconds = (now - started) / 1e9;
        log.info(String.format("unprocessed() last %.0fs: %d calls (%.1f/s), avg %.1fms, max %.1fms | total: %s",
                seconds, wCalls, wCalls / seconds, wCalls == 0 ? 0 : wNanos / 1e6 / wCalls, wMax / 1e6, stats()));
    }

    private static String millis(long nanos) {
        return String.format("%.1fms", nanos / 1e6);
    }

    private long computeUnprocessed() {
        try {
            Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);

            Map<TopicPartition, Long> latest = offsets(OffsetSpec.latest());

            Map<TopicPartition, Long> earliest = null;
            long total = 0;
            for (TopicPartition tp : partitions) {
                long end = latest.getOrDefault(tp, 0L);
                OffsetAndMetadata c = committed.get(tp);
                long start;
                if (c != null) {
                    start = c.offset();
                } else {
                    if (earliest == null) {
                        earliest = offsets(OffsetSpec.earliest());
                    }
                    start = earliest.getOrDefault(tp, 0L);
                }
                total += Math.max(0, end - start);
            }
            return total;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading lag", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Failed to read lag for group " + groupId, e);
        }
    }

    private Map<TopicPartition, Long> offsets(OffsetSpec spec)
            throws InterruptedException, ExecutionException, TimeoutException {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(tp -> request.put(tp, spec));
        Map<TopicPartition, ListOffsetsResultInfo> result =
                admin.listOffsets(request).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, Long> out = new HashMap<>();
        result.forEach((tp, info) -> out.put(tp, info.offset()));
        return out;
    }
}
