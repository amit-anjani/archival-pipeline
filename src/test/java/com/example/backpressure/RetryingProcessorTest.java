package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class RetryingProcessorTest {

    private final ConsumerRecord<String, String> record = new ConsumerRecord<>("records", 3, 42L, "k", "v");
    private final List<Integer> dltAttempts = new ArrayList<>();
    private final List<Exception> dltErrors = new ArrayList<>();
    private final DeadLetterPublisher dlt = (r, e, attempts) -> {
        dltAttempts.add(attempts);
        dltErrors.add(e);
    };

    @Test
    void succeedsFirstTime() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        RetryingProcessor p = new RetryingProcessor(r -> calls.incrementAndGet(), dlt, 3, Duration.ZERO);
        assertEquals(RetryingProcessor.Outcome.PROCESSED, p.handle(record));
        assertEquals(1, calls.get());
        assertTrue(dltAttempts.isEmpty());
    }

    @Test
    void succeedsOnLastRetry() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        RetryingProcessor p = new RetryingProcessor(r -> {
            if (calls.incrementAndGet() < 4) throw new RuntimeException("boom");
        }, dlt, 3, Duration.ZERO);
        assertEquals(RetryingProcessor.Outcome.PROCESSED, p.handle(record));
        assertEquals(4, calls.get());
        assertTrue(dltAttempts.isEmpty());
        assertEquals(3, p.retryCount());
        assertEquals(1, p.recoveredCount());
    }

    @Test
    void sendsToDeadLetterAfterThreeRetries() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        RetryingProcessor p = new RetryingProcessor(r -> {
            calls.incrementAndGet();
            throw new IllegalStateException("always fails #" + calls.get());
        }, dlt, 3, Duration.ZERO);
        assertEquals(RetryingProcessor.Outcome.DEAD_LETTERED, p.handle(record));
        assertEquals(4, calls.get(), "1 attempt + 3 retries");
        assertEquals(3, p.retryCount());
        assertEquals(0, p.recoveredCount());
        assertEquals(List.of(4), dltAttempts);
        assertEquals("always fails #4", dltErrors.get(0).getMessage());
    }

    @Test
    void propagatesDeadLetterFailureSoOffsetIsNotCommitted() {
        DeadLetterPublisher broken = (r, e, a) -> { throw new IllegalStateException("DLT down"); };
        RetryingProcessor p = new RetryingProcessor(r -> { throw new RuntimeException("x"); }, broken, 3, Duration.ZERO);
        assertThrows(IllegalStateException.class, () -> p.handle(record));
    }
}
