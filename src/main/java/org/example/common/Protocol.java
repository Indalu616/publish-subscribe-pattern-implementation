package org.example.common;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * Protocol.java — Shared wire format constants and message builder/parser.
 * All three team members depend on this file. Do not change it without
 * notifying the whole group.
 *
 * Wire format for PUBLISH:
 *   PUBLISH|topic|payload|senderTimestampMs|sequenceId
 *   Example: PUBLISH|TRAFFIC.accident|Accident on Sheikh Zayed Road|1712000000000|42
 *
 * Wire format for SUBSCRIBE:
 *   SUBSCRIBE|topic
 *   Example: SUBSCRIBE|WEATHER.storms
 *
 * Wire format for broker reply to subscriber (Person 1 sends this):
 *   EVENT|topic|payload|senderTimestampMs|sequenceId
 *   Example: EVENT|TRAFFIC.accident|Accident on Sheikh Zayed Road|1712000000000|42
 *
 * Wire format for routing service reply (Person 3 sends this):
 *   BROKER|host|port
 *   Example: BROKER|localhost|5001
 */
public class Protocol {

    public static final String CMD_PUBLISH   = "PUBLISH";
    public static final String CMD_SUBSCRIBE = "SUBSCRIBE";
    public static final String CMD_EVENT     = "EVENT";
    public static final String CMD_BROKER    = "BROKER";
    public static final String DELIMITER     = "|";
    public static final String DELIMITER_REGEX = "\\|";

    // ── Topics ───────────────────────────────────────────────────────────────
    // Traffic broker handles these
    public static final String TOPIC_TRAFFIC_ACCIDENT   = "TRAFFIC.accident";
    public static final String TOPIC_TRAFFIC_CONGESTION = "TRAFFIC.congestion";
    public static final String TOPIC_TRAFFIC_ROAD       = "TRAFFIC.roadwork";

    // Weather broker handles these
    public static final String TOPIC_WEATHER_STORM      = "WEATHER.storm";
    public static final String TOPIC_WEATHER_SANDSTORM  = "WEATHER.sandstorm";
    public static final String TOPIC_WEATHER_HEAT       = "WEATHER.heatwave";

    // Utilities broker handles these
    public static final String TOPIC_WATER_OUTAGE       = "WATER.outage";
    public static final String TOPIC_ELECTRICITY_OUTAGE = "ELECTRICITY.outage";
    public static final String TOPIC_ELECTRICITY_SURGE  = "ELECTRICITY.surge";

    public static final String[] ALL_TOPICS = {
            TOPIC_TRAFFIC_ACCIDENT, TOPIC_TRAFFIC_CONGESTION, TOPIC_TRAFFIC_ROAD,
            TOPIC_WEATHER_STORM,    TOPIC_WEATHER_SANDSTORM,  TOPIC_WEATHER_HEAT,
            TOPIC_WATER_OUTAGE,     TOPIC_ELECTRICITY_OUTAGE, TOPIC_ELECTRICITY_SURGE
    };

    // ── Message builders ─────────────────────────────────────────────────────

    /**
     * Builds a PUBLISH message string ready to send over the wire.
     */
    public static String buildPublish(String topic, String payload,
                                      long timestampMs, long sequenceId) {
        return CMD_PUBLISH + DELIMITER
                + topic       + DELIMITER
                + payload     + DELIMITER
                + timestampMs + DELIMITER
                + sequenceId;
    }

    /**
     * Builds a SUBSCRIBE message string ready to send over the wire.
     */
    public static String buildSubscribe(String topic) {
        return CMD_SUBSCRIBE + DELIMITER + topic;
    }

    // ── Message parsers ──────────────────────────────────────────────────────

    /**
     * Parses any incoming message and returns its parts as a String array.
     * Index 0 is always the command (PUBLISH / SUBSCRIBE / EVENT / BROKER).
     */
    public static String[] parse(String rawMessage) {
        if (rawMessage == null || rawMessage.isBlank()) {
            throw new IllegalArgumentException("Empty message");
        }
        return rawMessage.split(DELIMITER_REGEX, -1);
    }

    /**
     * Extracts the topic prefix (e.g. "TRAFFIC" from "TRAFFIC.accident").
     * Used by the load balancer to route to the correct broker.
     */
    public static String topicPrefix(String topic) {
        int dot = topic.indexOf('.');
        return dot >= 0 ? topic.substring(0, dot) : topic;
    }
}