package org.example.simulation;

import org.example.common.Protocol;
import org.example.publisher.Publisher;
import org.example.subscriber.Subscriber;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * SimulationRunner.java — Orchestrates a configurable load test.
 *
 * Spawns N publishers and M subscribers simultaneously, runs them for a
 * configured duration, then stops everything and passes all received events
 * to BenchmarkRunner for analysis.
 *
 * The assignment requires simulations with:
 *  - Multiple concurrent publishers and subscribers
 *  - Simulated processing delays
 *  - Large numbers of randomly generated events
 * This class satisfies all three requirements.
 */
public class SimulationRunner {

    public static class Config {
        public String brokerHost      = "localhost";
        public int    brokerPort      = 4000;
        public int    publisherCount  = 5;
        public int    subscriberCount = 5;
        public int    eventsPerSecond = 10;    // per publisher
        public int    simulatedDelayMs= 50;    // per event, mimics real-world load
        public int    durationSeconds = 20;    // how long to run
        public String[] topics = Protocol.ALL_TOPICS; // which topics to subscribe to

        @Override
        public String toString() {
            return "Config{"
                    + "publishers=" + publisherCount
                    + ", subscribers=" + subscriberCount
                    + ", rate=" + eventsPerSecond + "/s"
                    + ", delay=" + simulatedDelayMs + "ms"
                    + ", duration=" + durationSeconds + "s"
                    + "}";
        }
    }

    private final Config config;

    // Kept after run so BenchmarkRunner can read them
    private final List<Publisher>  publishers  = new ArrayList<>();
    private final List<Subscriber> subscribers = new ArrayList<>();

    public SimulationRunner(Config config) {
        this.config = config;
    }

    /**
     * Runs the full simulation. Blocks until the duration has elapsed.
     * After this returns, call getSubscribers() and pass them to BenchmarkRunner.
     */
    public void run() throws InterruptedException {
        System.out.println("\n=== SmartFlow Simulation Starting ===");
        System.out.println(config);
        System.out.println("=====================================\n");

        // Create subscribers first so they are ready before publishers fire
        for (int i = 0; i < config.subscriberCount; i++) {
            String topic = config.topics[i % config.topics.length];
            Subscriber s = new Subscriber(
                    "sub-" + (i + 1), topic,
                    config.brokerHost, config.brokerPort);
            subscribers.add(s);
        }

        // Create publishers
        for (int i = 0; i < config.publisherCount; i++) {
            Publisher p = new Publisher(
                    "pub-" + (i + 1),
                    config.brokerHost, config.brokerPort,
                    config.eventsPerSecond,
                    config.simulatedDelayMs);
            publishers.add(p);
        }

        // Thread pool for all clients
        int totalThreads = config.publisherCount + config.subscriberCount;
        ExecutorService pool = Executors.newFixedThreadPool(totalThreads);

        // Start subscribers first
        System.out.println("[Simulation] Starting " + config.subscriberCount + " subscribers...");
        for (Subscriber s : subscribers) {
            pool.submit(s);
        }

        // Small pause so subscribers are connected before publishers start
        Thread.sleep(500);

        // Start publishers
        System.out.println("[Simulation] Starting " + config.publisherCount + " publishers...");
        for (Publisher p : publishers) {
            pool.submit(p);
        }

        // Run for the configured duration
        System.out.println("[Simulation] Running for " + config.durationSeconds + " seconds...\n");
        Thread.sleep(config.durationSeconds * 1000L);

        // Stop everything
        System.out.println("\n[Simulation] Stopping all clients...");
        publishers.forEach(Publisher::stop);
        subscribers.forEach(Subscriber::stop);

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        long totalPublished = publishers.stream()
                .mapToLong(Publisher::getPublishedCount).sum();
        long totalReceived = subscribers.stream()
                .mapToLong(Subscriber::getReceivedCount).sum();

        System.out.println("\n=== Simulation Complete ===");
        System.out.println("Total published : " + totalPublished);
        System.out.println("Total received  : " + totalReceived);
        System.out.println("==========================\n");
    }

    public List<Publisher>  getPublishers()  { return publishers; }
    public List<Subscriber> getSubscribers() { return subscribers; }

    // ── Convenience factory methods for different test scenarios ─────────────

    /** Light load — good for basic Part 1 demo. */
    public static Config lightLoad(String host, int port) {
        Config c = new Config();
        c.brokerHost       = host;
        c.brokerPort       = port;
        c.publisherCount   = 2;
        c.subscriberCount  = 3;
        c.eventsPerSecond  = 5;
        c.simulatedDelayMs = 20;
        c.durationSeconds  = 15;
        return c;
    }

    /** Medium load — typical simulation for the report. */
    public static Config mediumLoad(String host, int port) {
        Config c = new Config();
        c.brokerHost       = host;
        c.brokerPort       = port;
        c.publisherCount   = 5;
        c.subscriberCount  = 8;
        c.eventsPerSecond  = 10;
        c.simulatedDelayMs = 50;
        c.durationSeconds  = 30;
        return c;
    }

    /** Heavy load — stress test for the assignment analysis. */
    public static Config heavyLoad(String host, int port) {
        Config c = new Config();
        c.brokerHost       = host;
        c.brokerPort       = port;
        c.publisherCount   = 10;
        c.subscriberCount  = 20;
        c.eventsPerSecond  = 20;
        c.simulatedDelayMs = 100;
        c.durationSeconds  = 60;
        return c;
    }
}