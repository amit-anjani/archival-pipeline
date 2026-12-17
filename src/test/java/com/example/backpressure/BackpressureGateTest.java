package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import com.example.backpressure.BackpressureGate.State;
import org.junit.jupiter.api.Test;

class BackpressureGateTest {

    private final BackpressureGate gate = new BackpressureGate(5_000, 1_000);

    @Test
    void sendsWhileBatchFitsUnderHighWatermark() {
        assertTrue(gate.trySend(0, 500));
        assertTrue(gate.trySend(4_500, 500), "4500 + 500 == 5000 is allowed");
        assertEquals(State.RUNNING, gate.state());
        assertEquals(0, gate.pauseCount());
    }

    @Test
    void pausesWhenBatchWouldExceedHighWatermark() {
        assertFalse(gate.trySend(4_501, 500));
        assertEquals(State.PAUSED, gate.state());
        assertEquals(1, gate.pauseCount());
    }

    @Test
    void staysPausedBetweenLowAndHighWatermarks() {
        gate.trySend(4_800, 500);
        for (long lag : new long[] {4_800, 3_000, 2_000, 1_500, 1_001, 1_000}) {
            assertFalse(gate.trySend(lag, 500), "must stay paused at lag " + lag);
            assertEquals(State.PAUSED, gate.state());
        }
        assertEquals(1, gate.pauseCount(), "staying paused is not a new pause");
        assertEquals(0, gate.resumeCount());
    }

    @Test
    void resumesOnlyBelowLowWatermark() {
        gate.trySend(5_000, 500);
        assertFalse(gate.trySend(1_000, 500));
        assertTrue(gate.trySend(999, 500));
        assertEquals(State.RUNNING, gate.state());
        assertEquals(1, gate.resumeCount());
    }

    @Test
    void afterResumeRunsUntilHighWatermarkAgain() {
        gate.trySend(5_000, 500);
        assertTrue(gate.trySend(0, 500));
        assertTrue(gate.trySend(2_500, 500), "running between watermarks keeps sending");
        assertFalse(gate.trySend(4_600, 500));
        assertEquals(2, gate.pauseCount());
    }

    @Test
    void smallerFinalBatchUsesItsActualSize() {
        assertTrue(gate.trySend(4_900, 100));
        assertFalse(gate.trySend(4_900, 101));
    }

    @Test
    void rejectsInvalidConfig() {
        assertThrows(IllegalArgumentException.class, () -> new BackpressureGate(1_000, 1_000));
        assertThrows(IllegalArgumentException.class, () -> new BackpressureGate(1_000, 0));
        assertThrows(IllegalArgumentException.class, () -> gate.trySend(0, 5_001));
    }
}
