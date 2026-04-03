package org.example.publisher;

import org.example.common.Protocol;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicStream;

import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * Publisher.java — Publishes smart-city events over QUIC (via Kwik library).
 *
 * Each publish call opens a new unidirectional QUIC stream, writes the
 * message, then closes the stream. This maps naturally to QUIC's stream
 * model and avoids head-of-line blocking between events.
 */
public class Publisher implements Runnable {

    private static final String[][] PAYLOADS = {
            { "Accident on Sheikh Zayed Road", "Heavy congestion on E11",
                    "Road closure near Marina Mall", "Multi-car collision on E311" },
            { "Sandstorm warning: visibility below 200m", "Heat advisory: 47C expected",
                    "Strong winds: gusts up to 80 km/h", "Dust haze over Abu Dhabi" },
            { "Water outage in Downtown district", "Electricity surge in Khalidiyah",
                    "Planned maintenance: sector 7B", "Pressure drop in Al Reem Island" }
    };

    private static final AtomicLong GLOBAL_SEQUENCE = new AtomicLong(0);

    private final String publisherId;
    private final String brokerHost;
    private final int    brokerPort;
    private final int    eventsPerSecond;
    private final int    simulatedDelayMs;

    private volatile boolean       running    = false;
    private QuicClientConnection   connection = null;

    private long publishedCount = 0;
    private long startTimeMs    = 0;

    private final Random random = new Random();

    public Publisher(String publisherId, String brokerHost, int brokerPort,
                     int eventsPerSecond, int simulatedDelayMs) {
        this.publisherId      = publisherId;
        this.brokerHost       = brokerHost;
        this.brokerPort       = brokerPort;
        this.eventsPerSecond  = eventsPerSecond;
        this.simulatedDelayMs = simulatedDelayMs;
    }

    @Override
    public void run() {
        running     = true;
        startTimeMs = System.currentTimeMillis();

        try {
            connect();
            System.out.println("[" + publisherId + "] QUIC connected to "
                    + brokerHost + ":" + brokerPort);

            long intervalMs = 1000L / eventsPerSecond;

            while (running) {
                String topic   = randomTopic();
                String payload = randomPayload(topic);
                long   ts      = System.currentTimeMillis();
                long   seq     = GLOBAL_SEQUENCE.incrementAndGet();

                String message = Protocol.buildPublish(topic, payload, ts, seq);
                sendMessage(message);
                publishedCount++;

                if (simulatedDelayMs > 0) {
                    Thread.sleep(simulatedDelayMs);
                }

                long elapsed = System.currentTimeMillis() - ts;
                long sleep   = intervalMs - elapsed - simulatedDelayMs;
                if (sleep > 0) Thread.sleep(sleep);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("[" + publisherId + "] Error: " + e.getMessage());
        } finally {
            disconnect();
        }
    }

    public void stop() { running = false; }

    public long   getPublishedCount() { return publishedCount; }
    public long   getStartTimeMs()    { return startTimeMs; }
    public String getPublisherId()    { return publisherId; }

    // ── QUIC transport ───────────────────────────────────────────────────────

    private void connect() throws Exception {
        connection = QuicClientConnection.newBuilder()
                .uri(new URI("quic://" + brokerHost + ":" + brokerPort))
                .applicationProtocol("smartflow")
                .noServerCertificateCheck()
                .build();
        connection.connect();
    }

    /**
     * Each message is sent on its own QUIC stream.
     * This is the key QUIC advantage over TCP: multiple messages in flight
     * simultaneously with no head-of-line blocking between them.
     */
    private void sendMessage(String message) throws Exception {
        // Open a new unidirectional stream for each publish event
        QuicStream stream = connection.createStream(false); // false = unidirectional
        try (OutputStream out = stream.getOutputStream()) {
            out.write((message + "\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    private void disconnect() {
        try {
            if (connection != null) connection.close();
        } catch (Exception ignored) {}
        System.out.println("[" + publisherId + "] Disconnected. Published: "
                + publishedCount + " events.");
    }

    // ── Event generation ─────────────────────────────────────────────────────

    private String randomTopic() {
        return Protocol.ALL_TOPICS[random.nextInt(Protocol.ALL_TOPICS.length)];
    }

    private String randomPayload(String topic) {
        String prefix = Protocol.topicPrefix(topic);
        String[] pool;
        switch (prefix) {
            case "TRAFFIC": pool = PAYLOADS[0]; break;
            case "WEATHER": pool = PAYLOADS[1]; break;
            default:        pool = PAYLOADS[2]; break;
        }
        return pool[random.nextInt(pool.length)];
    }
}