package org.example.common;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * Event.java — Immutable value object representing a single smart-city event.
 * Created by the publisher, carried through the broker, received by the subscriber.
 * The receivedTimestampMs field is filled in by the subscriber on arrival —
 * this is what enables end-to-end latency measurement.
 */
public class Event {

    private final String topic;
    private final String payload;
    private final long   senderTimestampMs;   // set by publisher when sending
    private final long   sequenceId;          // per-publisher sequence number
    private long   receivedTimestampMs; // set by subscriber on receipt

    public Event(String topic, String payload,
                 long senderTimestampMs, long sequenceId) {
        this.topic             = topic;
        this.payload           = payload;
        this.senderTimestampMs = senderTimestampMs;
        this.sequenceId        = sequenceId;
    }

    /**
     * Parses an EVENT wire message into an Event object.
     * Wire format: EVENT|topic|payload|senderTimestampMs|sequenceId
     */
    public static Event fromWire(String rawMessage) {
        String[] parts = Protocol.parse(rawMessage);
        // parts[0] = "EVENT", parts[1]=topic, parts[2]=payload,
        // parts[3]=timestamp, parts[4]=sequenceId
        if (parts.length < 5) {
            throw new IllegalArgumentException("Malformed EVENT message: " + rawMessage);
        }
        return new Event(
                parts[1],
                parts[2],
                Long.parseLong(parts[3]),
                Long.parseLong(parts[4])
        );
    }

    /** Latency in milliseconds. Call this after setting receivedTimestampMs. */
    public long latencyMs() {
        return receivedTimestampMs - senderTimestampMs;
    }

    public void setReceivedTimestampMs(long ts) { this.receivedTimestampMs = ts; }

    public String getTopic()             { return topic; }
    public String getPayload()           { return payload; }
    public long   getSenderTimestampMs() { return senderTimestampMs; }
    public long   getSequenceId()        { return sequenceId; }
    public long   getReceivedTimestampMs() { return receivedTimestampMs; }

    @Override
    public String toString() {
        return "[Event topic=" + topic
                + " seq=" + sequenceId
                + " latency=" + (receivedTimestampMs > 0 ? latencyMs() + "ms" : "?")
                + " payload=" + payload + "]";
    }
}