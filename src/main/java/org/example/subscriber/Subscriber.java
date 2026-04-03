package org.example.subscriber;

import org.example.common.Event;
import org.example.common.Protocol;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicStream;

import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * Subscriber.java — Part 1 subscriber using QUIC transport (Kwik library).
 *
 * Flow:
 *  1. Opens a QUIC connection to the broker
 *  2. Sends a SUBSCRIBE command on a bidirectional stream
 *  3. Keeps that stream open and reads pushed EVENT messages from it
 *  4. Records receivedTimestampMs on each event for latency measurement
 */
public class Subscriber implements Runnable {

    private final String subscriberId;
    private final String topic;
    private final String brokerHost;
    private final int    brokerPort;

    private volatile boolean     running = false;
    private QuicClientConnection connection;

    private final List<Event> receivedEvents =
            Collections.synchronizedList(new ArrayList<>());

    public Subscriber(String subscriberId, String topic,
                      String brokerHost, int brokerPort) {
        this.subscriberId = subscriberId;
        this.topic        = topic;
        this.brokerHost   = brokerHost;
        this.brokerPort   = brokerPort;
    }

    @Override
    public void run() {
        running = true;

        try {
            connect();
            System.out.println("[" + subscriberId + "] QUIC connected to "
                    + brokerHost + ":" + brokerPort);

            // Open one bidirectional stream for subscribe + receive
            QuicStream stream = connection.createStream(true);

            // Send the SUBSCRIBE command
            try (OutputStream out = stream.getOutputStream()) {
                String cmd = Protocol.buildSubscribe(topic) + "\n";
                out.write(cmd.getBytes(StandardCharsets.UTF_8));
            }

            System.out.println("[" + subscriberId + "] Subscribed to '" + topic + "'");

            // Read pushed events from the broker on the same stream's input side
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(stream.getInputStream(), StandardCharsets.UTF_8));

            String line;
            while (running && (line = reader.readLine()) != null) {
                long receivedAt = System.currentTimeMillis();
                processIncoming(line, receivedAt);
            }

        } catch (Exception e) {
            if (running) {
                System.err.println("[" + subscriberId + "] Error: " + e.getMessage());
            }
        } finally {
            disconnect();
        }
    }

    public void stop() {
        running = false;
        disconnect();
    }

    public List<Event> getReceivedEvents() {
        return new ArrayList<>(receivedEvents);
    }

    public String getSubscriberId() { return subscriberId; }
    public String getTopic()        { return topic; }
    public int    getReceivedCount(){ return receivedEvents.size(); }

    // ── Private helpers ──────────────────────────────────────────────────────

    private void connect() throws Exception {
        connection = QuicClientConnection.newBuilder()
                .uri(new URI("quic://" + brokerHost + ":" + brokerPort))
                .applicationProtocol("smartflow")
                .noServerCertificateCheck()
                .build();
        connection.connect();
    }

    private void processIncoming(String rawMessage, long receivedAt) {
        try {
            String[] parts = Protocol.parse(rawMessage);
            if (Protocol.CMD_EVENT.equals(parts[0]) && parts.length >= 5) {
                Event event = Event.fromWire(rawMessage);
                event.setReceivedTimestampMs(receivedAt);
                receivedEvents.add(event);

                System.out.println("[" + subscriberId + "] '"
                        + event.getTopic() + "' | latency: "
                        + event.latencyMs() + "ms | " + event.getPayload());
            }
        } catch (Exception e) {
            System.err.println("[" + subscriberId + "] Parse error: " + e.getMessage());
        }
    }

    private void disconnect() {
        try {
            if (connection != null) connection.close();
        } catch (Exception ignored) {}
    }
}