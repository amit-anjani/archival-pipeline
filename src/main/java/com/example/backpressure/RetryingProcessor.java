package com.example.backpressure;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs a {@link RecordProcessor} with up to {@code maxRetries} retries (so {@code maxRetries + 1} attempts),
 * then hands the record to the {@link DeadLetterPublisher}. Returns normally in both cases so the
 * offset can be committed; it throws only if the DLT write itself fails.
 */
public final class RetryingProcessor {

    public enum Outcome { PROCESSED, DEAD_LETTERED }

    private static final Logger log = LoggerFactory.getLogger(RetryingProcessor.class);

    private final RecordProcessor delegate;
    private final DeadLetterPublisher deadLetters;
    private final int maxRetries;
    private final Duration backoff;
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong recovered = new AtomicLong();

    public RetryingProcessor(RecordProcessor delegate, DeadLetterPublisher deadLetters, int maxRetries, Duration backoff) {
        if (maxRetries < 0) throw new IllegalArgumentException("maxRetries must be >= 0");
        this.delegate = delegate;
        this.deadLetters = deadLetters;
        this.maxRetries = maxRetries;
        this.backoff = backoff;
    }

    public Outcome handle(ConsumerRecord<String, String> record) throws InterruptedException {
        Exception last = null;
        int attempts = 0;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            attempts++;
            if (attempt > 0) {
                retries.incrementAndGet();
            }
            try {
                delegate.process(record);
                if (attempt > 0) {
                    recovered.incrementAndGet();
                }
                return Outcome.PROCESSED;
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                last = e;
                if (attempt < maxRetries && !backoff.isZero()) {
                    Thread.sleep(backoff.toMillis());
                }
            }
        }
        log.warn("Sending {}-{}@{} to DLT after {} attempts: {}",
                record.topic(), record.partition(), record.offset(), attempts, last.toString());
        deadLetters.publish(record, last, attempts);
        return Outcome.DEAD_LETTERED;
    }

    /** Attempts after the first one, over all records. */
    public long retryCount() { return retries.get(); }

    /** Records that failed at least once and then succeeded. */
    public long recoveredCount() { return recovered.get(); }
}
