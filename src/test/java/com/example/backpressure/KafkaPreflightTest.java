package com.example.backpressure;

import static org.junit.jupiter.api.Assertions.*;

import java.net.ServerSocket;
import java.time.Duration;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;

/** No Docker needed: points at a port where nothing is listening. */
class KafkaPreflightTest {

    @Test
    void failsFastWithActionableMessageWhenBrokerIsDown() throws Exception {
        int freePort;
        try (ServerSocket s = new ServerSocket(0)) {
            freePort = s.getLocalPort();
        }
        PipelineConfig config = PipelineConfig.defaults("localhost:" + freePort);
        Admin admin = KafkaClients.admin(config);
        long start = System.nanoTime();
        try {
            KafkaPreflight.PreflightException e = assertThrows(KafkaPreflight.PreflightException.class,
                    () -> KafkaPreflight.check(admin, config, Duration.ofSeconds(2)));
            assertTrue(e.getMessage().contains("not reachable at localhost:" + freePort), e.getMessage());
            assertTrue(e.getMessage().contains("docker compose up -d"), e.getMessage());
        } finally {
            admin.close(Duration.ofSeconds(1));
        }
        long seconds = Duration.ofNanos(System.nanoTime() - start).toSeconds();
        assertTrue(seconds < 6, "took " + seconds + "s");
    }
}
