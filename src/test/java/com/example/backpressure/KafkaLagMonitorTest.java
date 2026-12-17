package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.net.ServerSocket;
import java.time.Duration;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;

/** No Docker needed: a broker that never answers makes every call fail after the timeout. */
class KafkaLagMonitorTest {

    @Test
    void countsAndTimesFailedCalls() throws Exception {
        int freePort;
        try (ServerSocket s = new ServerSocket(0)) {
            freePort = s.getLocalPort();
        }
        Admin admin = KafkaClients.admin(PipelineConfig.defaults("localhost:" + freePort));
        try {
            KafkaLagMonitor monitor = new KafkaLagMonitor(admin, "records", 12, "g", Duration.ofMillis(300));
            assertEquals(0, monitor.stats().calls());

            assertThrows(IllegalStateException.class, monitor::unprocessed);
            assertThrows(IllegalStateException.class, monitor::unprocessed);

            KafkaLagMonitor.Stats stats = monitor.stats();
            assertEquals(2, stats.calls());
            assertEquals(2, stats.failures());
            assertTrue(stats.minMillis() >= 250, "each call waits for the 300ms timeout: " + stats);
            assertTrue(stats.maxMillis() >= stats.avgMillis() && stats.avgMillis() >= stats.minMillis(), stats.toString());
        } finally {
            admin.close(Duration.ofSeconds(1));
        }
    }
}
