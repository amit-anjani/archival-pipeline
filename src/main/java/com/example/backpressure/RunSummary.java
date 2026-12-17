package com.example.backpressure;

import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/** Everything worth knowing about one pipeline run, formatted as a block for the log. */
public record RunSummary(
        String source,
        String bootstrap,
        String topic,
        int partitions,
        String groupId,
        int consumers,
        long workMillisPerRecord,
        long totalMillis,
        long producingMillis,
        long published,
        long processed,
        long deadLettered,
        long retries,
        long recovered,
        long pauses,
        long pausedMillis,
        long longestPauseMillis,
        long maxUnprocessed,
        long highWatermark,
        long lowWatermark,
        KafkaLagMonitor.Stats lagChecks,
        Map<String, Long> perConsumer,
        String failure) {

    public boolean succeeded() {
        return failure == null && processed + deadLettered >= published;
    }

    public String status() {
        if (failure != null) return "FAILED - " + failure;
        if (processed + deadLettered >= published) return "OK - every published record was processed or dead-lettered";
        return "INCOMPLETE - " + fmt(published - processed - deadLettered) + " published records not handled";
    }

    public String format() {
        long drainMillis = Math.max(0, totalMillis - producingMillis);
        double totalSec = Math.max(0.001, totalMillis / 1000.0);
        double producingSec = Math.max(0.001, producingMillis / 1000.0);
        String perConsumerText = perConsumer.entrySet().stream()
                .map(e -> e.getKey().replace("consumer-", "c") + "=" + fmt(e.getValue()))
                .collect(Collectors.joining(", "));

        StringBuilder b = new StringBuilder();
        String line = "=".repeat(78);
        b.append('\n').append(line).append('\n');
        b.append("  PIPELINE RUN SUMMARY\n");
        b.append(line).append('\n');
        row(b, "Status", status());
        row(b, "Source", source);
        row(b, "Kafka", bootstrap + ", topic " + topic + " (" + partitions + " partitions), group " + groupId);
        row(b, "Duration", duration(totalMillis) + " total = " + duration(producingMillis) + " producing + "
                + duration(drainMillis) + " draining");
        b.append('\n');
        row(b, "Published", fmt(published) + "  (" + rate(published / producingSec) + "/s while producing)");
        row(b, "Processed", fmt(processed) + "  (" + rate(processed / totalSec) + "/s overall)");
        row(b, "Dead-lettered", fmt(deadLettered) + "  (failed 1 attempt + 3 retries)");
        row(b, "Retries", fmt(retries) + " retry attempts; " + fmt(recovered) + " records succeeded on a retry");
        row(b, "Consumers", consumers + " x " + workMillisPerRecord + " ms/record");
        row(b, "  per consumer", perConsumerText);
        b.append('\n');
        row(b, "Pauses", fmt(pauses) + String.format(Locale.ROOT, "  (%.1f per minute of producing)",
                pauses * 60_000.0 / Math.max(1, producingMillis)));
        row(b, "Time paused", duration(pausedMillis) + String.format(Locale.ROOT, " = %.0f%% of producing time",
                100.0 * pausedMillis / Math.max(1, producingMillis)));
        row(b, "Pause length", "average " + duration(pauses == 0 ? 0 : pausedMillis / pauses)
                + ", longest " + duration(longestPauseMillis));
        row(b, "Max unprocessed", fmt(maxUnprocessed) + "  (pause above " + fmt(highWatermark)
                + ", resume below " + fmt(lowWatermark) + ")");
        row(b, "Lag checks", fmt(lagChecks.calls()) + " calls, " + lagChecks.failures() + " failed, "
                + String.format(Locale.ROOT, "avg %.1fms, min %.1fms, max %.1fms",
                lagChecks.avgMillis(), lagChecks.minMillis(), lagChecks.maxMillis()));
        b.append(line);
        return b.toString();
    }

    private static void row(StringBuilder b, String label, String value) {
        b.append(String.format(Locale.ROOT, "  %-16s: %s%n", label, value));
    }

    static String fmt(long n) {
        return String.format(Locale.ROOT, "%,d", n);
    }

    private static String rate(double perSecond) {
        return fmt(Math.round(perSecond));
    }

    static String duration(long millis) {
        if (millis < 60_000) return String.format(Locale.ROOT, "%.1fs", millis / 1000.0);
        long minutes = millis / 60_000;
        return String.format(Locale.ROOT, "%dm %04.1fs", minutes, (millis - minutes * 60_000) / 1000.0);
    }
}
