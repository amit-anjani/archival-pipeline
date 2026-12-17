package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RunSummaryTest {

    private static RunSummary summary(long published, long processed, long dlt, String failure) {
        Map<String, Long> perConsumer = new LinkedHashMap<>();
        for (int i = 0; i < 6; i++) perConsumer.put("consumer-" + i, processed / 6);
        return new RunSummary("Postgres archival.archive_records (checkpointing off)", "localhost:9092", "records",
                12, "records-processors", 6, 5, 432_100, 420_000, published, processed, dlt, 1_520, 380,
                110, 357_000, 3_900, 5_000, 5_000, 1_000,
                new KafkaLagMonitor.Stats(2_300, 0, 4.2, 1.1, 160.3), perConsumer, failure);
    }

    @Test
    void formatsAllSections() {
        String text = summary(500_000, 499_880, 120, null).format();
        System.out.println(text);
        assertTrue(text.contains("PIPELINE RUN SUMMARY"));
        assertTrue(text.contains("Status          : OK"));
        assertTrue(text.contains("Duration        : 7m 12.1s total = 7m 00.0s producing + 12.1s draining"), text);
        assertTrue(text.contains("Published       : 500,000"));
        assertTrue(text.contains("Dead-lettered   : 120"));
        assertTrue(text.contains("Retries         : 1,520 retry attempts; 380 records succeeded on a retry"));
        assertTrue(text.contains("Pauses          : 110  (15.7 per minute of producing)"), text);
        assertTrue(text.contains("Time paused     : 5m 57.0s = 85% of producing time"), text);
        assertTrue(text.contains("Pause length    : average 3.2s, longest 3.9s"), text);
        assertTrue(text.contains("Max unprocessed : 5,000  (pause above 5,000, resume below 1,000)"));
        assertTrue(text.contains("Lag checks      : 2,300 calls, 0 failed, avg 4.2ms"));
        assertTrue(text.contains("c0=83,313"), text);
    }

    @Test
    void statusReflectsOutcome() {
        assertTrue(summary(500_000, 499_880, 120, null).succeeded());

        RunSummary incomplete = summary(500_000, 400_000, 0, null);
        assertFalse(incomplete.succeeded());
        assertEquals("INCOMPLETE - 100,000 published records not handled", incomplete.status());

        RunSummary failed = summary(10_000, 0, 0, "Failed to read lag for group records-processors");
        assertFalse(failed.succeeded());
        assertTrue(failed.status().startsWith("FAILED - Failed to read lag"));
    }

    @Test
    void formatsDurations() {
        assertEquals("0.0s", RunSummary.duration(0));
        assertEquals("59.9s", RunSummary.duration(59_900));
        assertEquals("1m 00.0s", RunSummary.duration(60_000));
        assertEquals("12m 05.5s", RunSummary.duration(725_500));
    }
}
