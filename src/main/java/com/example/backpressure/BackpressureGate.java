package com.example.backpressure;

/**
 * Hysteresis gate for the producer.
 *
 * <ul>
 *   <li>RUNNING: a batch may be sent only if {@code lag + batchSize <= highWatermark}; otherwise the gate pauses.
 *       Checking before sending is what guarantees unprocessed never exceeds the high watermark.</li>
 *   <li>PAUSED: stays paused until {@code lag < lowWatermark}, then resumes.</li>
 * </ul>
 *
 * Not thread-safe; owned by the producer thread.
 */
public final class BackpressureGate {

    public enum State { RUNNING, PAUSED }

    private final long highWatermark;
    private final long lowWatermark;
    private volatile State state = State.RUNNING;
    private volatile long pauseCount;
    private volatile long resumeCount;

    public BackpressureGate(long highWatermark, long lowWatermark) {
        if (lowWatermark <= 0 || lowWatermark >= highWatermark) {
            throw new IllegalArgumentException("Require 0 < low < high, got low=" + lowWatermark + " high=" + highWatermark);
        }
        this.highWatermark = highWatermark;
        this.lowWatermark = lowWatermark;
    }

    /**
     * Decides whether a batch of {@code batchSize} records may be sent given the current {@code lag},
     * updating the state.
     */
    public boolean trySend(long lag, int batchSize) {
        if (batchSize > highWatermark) {
            throw new IllegalArgumentException("Batch size " + batchSize + " exceeds high watermark " + highWatermark);
        }
        if (state == State.PAUSED) {
            if (lag < lowWatermark) {
                state = State.RUNNING;
                resumeCount++;
            } else {
                return false;
            }
        }
        if (lag + batchSize > highWatermark) {
            state = State.PAUSED;
            pauseCount++;
            return false;
        }
        return true;
    }

    public State state() { return state; }
    public long pauseCount() { return pauseCount; }
    public long resumeCount() { return resumeCount; }
    public long highWatermark() { return highWatermark; }
    public long lowWatermark() { return lowWatermark; }
}
