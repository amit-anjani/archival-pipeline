package com.example.backpressure;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads batches from a {@link RecordSource} and publishes them, holding back whenever the
 * {@link BackpressureGate} says the consumers are too far behind.
 */
public final class BackpressureProducer implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(BackpressureProducer.class);

    public interface Sleeper { void sleep(Duration d) throws InterruptedException; }

    private final RecordSource source;
    private final RecordPublisher publisher;
    private final LagMonitor lagMonitor;
    private final BackpressureGate gate;
    private final int batchSize;
    private final Duration pollInterval;
    private final Sleeper sleeper;
    private final AtomicBoolean running = new AtomicBoolean(true);

    private final AtomicLong published = new AtomicLong();
    private final AtomicLong maxLagBeforeSend = new AtomicLong();

    // Pause timing, for reporting how often and how long the producer is held back.
    private volatile long startNanos = -1;
    private volatile long endNanos = -1;
    private volatile long pauseStartNanos = -1;
    private volatile long lastResumeNanos = -1;
    private final AtomicLong totalPausedNanos = new AtomicLong();
    private final AtomicLong longestPauseNanos = new AtomicLong();

    public BackpressureProducer(RecordSource source, RecordPublisher publisher, LagMonitor lagMonitor,
                                BackpressureGate gate, int batchSize, Duration pollInterval) {
        this(source, publisher, lagMonitor, gate, batchSize, pollInterval, d -> Thread.sleep(d.toMillis()));
    }

    public BackpressureProducer(RecordSource source, RecordPublisher publisher, LagMonitor lagMonitor,
                                BackpressureGate gate, int batchSize, Duration pollInterval, Sleeper sleeper) {
        this.source = source;
        this.publisher = publisher;
        this.lagMonitor = lagMonitor;
        this.gate = gate;
        this.batchSize = batchSize;
        this.pollInterval = pollInterval;
        this.sleeper = sleeper;
    }

    @Override
    public void run() {
        startNanos = System.nanoTime();
        lastResumeNanos = startNanos;
        try {
            while (running.get()) {
                List<SourceRecord> batch = source.nextBatch(batchSize);
                if (batch.isEmpty()) {
                    log.info("Source exhausted after {} records", published.get());
                    return;
                }
                if (!awaitPermission(batch.size())) {
                    return;
                }
                publisher.publishAndFlush(batch);
                source.markPublished(batch);
                published.addAndGet(batch.size());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            endNanos = System.nanoTime();
            if (pauseStartNanos >= 0) {
                totalPausedNanos.addAndGet(endNanos - pauseStartNanos);
                longestPauseNanos.accumulateAndGet(endNanos - pauseStartNanos, Math::max);
                pauseStartNanos = -1;
            }
        }
    }

    /** Blocks until the gate allows a batch of {@code size}. Returns false if stopped. */
    private boolean awaitPermission(int size) throws InterruptedException {
        while (running.get()) {
            long lag = lagMonitor.unprocessed();
            BackpressureGate.State before = gate.state();
            boolean allowed = gate.trySend(lag, size);
            if (gate.state() != before) {
                long now = System.nanoTime();
                if (gate.state() == BackpressureGate.State.PAUSED) {
                    pauseStartNanos = now;
                    log.info("Producer PAUSED  at unprocessed={} (pause #{}, after running {})",
                            lag, gate.pauseCount(), seconds(now - lastResumeNanos));
                } else {
                    long paused = now - pauseStartNanos;
                    totalPausedNanos.addAndGet(paused);
                    longestPauseNanos.accumulateAndGet(paused, Math::max);
                    pauseStartNanos = -1;
                    lastResumeNanos = now;
                    log.info("Producer RESUMED at unprocessed={} (was paused {})", lag, seconds(paused));
                }
            }
            if (allowed) {
                maxLagBeforeSend.accumulateAndGet(lag + size, Math::max);
                return true;
            }
            sleeper.sleep(pollInterval);
        }
        return false;
    }

    public void stop() { running.set(false); }

    public long publishedCount() { return published.get(); }

    /** Highest value of (measured lag + batch size) at the moment a batch was released. */
    public long maxProjectedLag() { return maxLagBeforeSend.get(); }

    public BackpressureGate gate() { return gate; }

    /** Total time spent paused so far, including a pause still in progress. */
    public long pausedMillis() {
        long total = totalPausedNanos.get();
        long ps = pauseStartNanos;
        if (ps >= 0) total += System.nanoTime() - ps;
        return total / 1_000_000;
    }

    /** Longest single pause so far, including one still in progress. */
    public long longestPauseMillis() {
        long longest = longestPauseNanos.get();
        long ps = pauseStartNanos;
        if (ps >= 0) longest = Math.max(longest, System.nanoTime() - ps);
        return longest / 1_000_000;
    }

    /** Time since the producer started, or its total run time once finished. */
    public long elapsedMillis() {
        if (startNanos < 0) return 0;
        long end = endNanos >= 0 ? endNanos : System.nanoTime();
        return (end - startNanos) / 1_000_000;
    }

    private static String seconds(long nanos) {
        return String.format("%.1fs", nanos / 1e9);
    }
}
