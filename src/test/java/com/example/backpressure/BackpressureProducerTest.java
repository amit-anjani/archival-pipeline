package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Drives the producer against a simulated broker: publishing adds to the lag, and each
 * poll interval the simulated consumers drain a fixed amount.
 */
class BackpressureProducerTest {

    /** Simulated topic: lag goes up on publish, down when consumers "run" during a sleep. */
    static class SimulatedBroker implements RecordPublisher, LagMonitor {
        final long drainPerTick;
        long lag;
        long maxLag;
        long published;
        final List<Long> lagTrace = new ArrayList<>();

        SimulatedBroker(long drainPerTick) { this.drainPerTick = drainPerTick; }

        @Override public void publishAndFlush(List<SourceRecord> batch) {
            lag += batch.size();
            published += batch.size();
            maxLag = Math.max(maxLag, lag);
        }

        @Override public long unprocessed() {
            lagTrace.add(lag);
            return lag;
        }

        void tick() { lag = Math.max(0, lag - drainPerTick); }

        @Override public void close() {}
    }

    private BackpressureProducer producer(int records, SimulatedBroker broker, BackpressureGate gate) {
        return new BackpressureProducer(InMemoryRecordSource.ofSize(records), broker, broker, gate,
                500, Duration.ofMillis(1), d -> broker.tick());
    }

    @Test
    void neverExceedsHighWatermarkAndPublishesEverything() {
        SimulatedBroker broker = new SimulatedBroker(250);
        BackpressureGate gate = new BackpressureGate(5_000, 1_000);
        BackpressureProducer p = producer(50_000, broker, gate);

        p.run();

        assertEquals(50_000, broker.published);
        assertEquals(50_000, p.publishedCount());
        assertTrue(broker.maxLag <= 5_000, "max lag was " + broker.maxLag);
        assertEquals(5_000, broker.maxLag, "should fill right up to the limit");
        assertTrue(gate.pauseCount() > 1, "expected repeated pauses, got " + gate.pauseCount());
    }

    @Test
    void resumesOnlyOnceLagDropsBelowLowWatermark() {
        SimulatedBroker broker = new SimulatedBroker(100);
        BackpressureGate gate = new BackpressureGate(5_000, 1_000);
        BackpressureProducer p = producer(20_000, broker, gate);

        // Record the lag at each moment a batch is released after a pause.
        List<Long> lagAtResume = new ArrayList<>();
        RecordPublisher tracking = new RecordPublisher() {
            long lastResumeCount;
            @Override public void publishAndFlush(List<SourceRecord> batch) {
                if (gate.resumeCount() > lastResumeCount) {
                    lastResumeCount = gate.resumeCount();
                    lagAtResume.add(broker.lag);
                }
                broker.publishAndFlush(batch);
            }
        };
        new BackpressureProducer(InMemoryRecordSource.ofSize(20_000), tracking, broker, gate,
                500, Duration.ofMillis(1), d -> broker.tick()).run();

        assertFalse(lagAtResume.isEmpty(), "producer never resumed");
        assertEquals(gate.resumeCount(), lagAtResume.size());
        lagAtResume.forEach(l -> assertTrue(l < 1_000, "resumed at lag " + l));
        assertTrue(broker.maxLag <= 5_000);
    }

    @Test
    void neverPausesWhenConsumersKeepUp() {
        SimulatedBroker broker = new SimulatedBroker(Long.MAX_VALUE) {
            @Override public void publishAndFlush(List<SourceRecord> batch) {
                super.publishAndFlush(batch);
                tick(); // consumers drain instantly
            }
        };
        BackpressureGate gate = new BackpressureGate(5_000, 1_000);
        producer(10_000, broker, gate).run();

        assertEquals(10_000, broker.published);
        assertEquals(0, gate.pauseCount());
    }

    @Test
    void stopsWhilePausedWithoutPublishingMore() throws Exception {
        SimulatedBroker broker = new SimulatedBroker(0); // consumers stuck
        BackpressureGate gate = new BackpressureGate(5_000, 1_000);
        BackpressureProducer p = new BackpressureProducer(InMemoryRecordSource.ofSize(50_000), broker, broker, gate,
                500, Duration.ofMillis(5));
        Thread t = new Thread(p);
        t.start();
        long deadline = System.currentTimeMillis() + 5_000;
        while (gate.state() != BackpressureGate.State.PAUSED && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(BackpressureGate.State.PAUSED, gate.state());
        Thread.sleep(50);
        assertTrue(p.pausedMillis() >= 40, "ongoing pause counts toward paused time: " + p.pausedMillis());
        assertTrue(p.longestPauseMillis() >= 40, "ongoing pause counts as longest: " + p.longestPauseMillis());
        p.stop();
        t.join(2_000);
        assertFalse(t.isAlive());
        assertEquals(5_000, broker.published);
    }
}
