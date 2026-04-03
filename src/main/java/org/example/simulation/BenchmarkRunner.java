package org.example.simulation;

import org.example.common.Event;
import org.example.subscriber.Subscriber;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.*;
import java.util.stream.Collectors;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * BenchmarkRunner.java — Collects and analyzes all received events after
 * a simulation run.
 *
 * Computes per-topic statistics required by the assignment:
 *  - Event delivery latency (min, max, mean)
 *  - p95 and p99 latency percentiles
 *  - Per-broker throughput (events received per second)
 *  - Total event count per topic
 *
 * Exports results as a CSV file for use in report graphs.
 */
public class BenchmarkRunner {

    public static class TopicStats {
        public final String topic;
        public final int    count;
        public final double minMs;
        public final double maxMs;
        public final double meanMs;
        public final double p95Ms;
        public final double p99Ms;

        TopicStats(String topic, List<Long> latencies) {
            this.topic = topic;
            this.count = latencies.size();
            Collections.sort(latencies);
            this.minMs  = latencies.isEmpty() ? 0 : latencies.get(0);
            this.maxMs  = latencies.isEmpty() ? 0 : latencies.get(latencies.size() - 1);
            this.meanMs = latencies.isEmpty() ? 0 :
                    latencies.stream().mapToLong(Long::longValue).average().orElse(0);
            this.p95Ms  = percentile(latencies, 95);
            this.p99Ms  = percentile(latencies, 99);
        }

        private double percentile(List<Long> sorted, int p) {
            if (sorted.isEmpty()) return 0;
            int idx = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
            return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
        }

        @Override
        public String toString() {
            return String.format(
                    "  %-28s | count=%-5d | min=%5.0fms | mean=%6.1fms"
                            + " | p95=%6.0fms | p99=%6.0fms | max=%6.0fms",
                    topic, count, minMs, meanMs, p95Ms, p99Ms, maxMs);
        }
    }

    /**
     * Runs the analysis on all events collected by all subscribers.
     * Prints a formatted report to stdout and writes a CSV file.
     *
     * @param subscribers  list of subscribers from SimulationRunner
     * @param csvFilePath  path to write the CSV output (e.g. "results.csv")
     * @param durationSecs simulation duration — used to compute throughput
     */
    public static void analyze(List<Subscriber> subscribers,
                               String csvFilePath,
                               int durationSecs) {

        // Collect all events from all subscribers
        List<Event> allEvents = new ArrayList<>();
        for (Subscriber s : subscribers) {
            allEvents.addAll(s.getReceivedEvents());
        }

        if (allEvents.isEmpty()) {
            System.out.println("[Benchmark] No events received — nothing to analyze.");
            return;
        }

        // Group latencies by topic
        Map<String, List<Long>> byTopic = new TreeMap<>();
        for (Event e : allEvents) {
            byTopic.computeIfAbsent(e.getTopic(), k -> new ArrayList<>())
                    .add(e.latencyMs());
        }

        // Compute stats per topic
        List<TopicStats> stats = byTopic.entrySet().stream()
                .map(entry -> new TopicStats(entry.getKey(), entry.getValue()))
                .collect(Collectors.toList());

        // ── Print report ─────────────────────────────────────────────────────
        System.out.println("\n╔══════════════════════════════════════════════════════════════╗");
        System.out.println("║          SmartFlow Benchmark Results                         ║");
        System.out.println("╠══════════════════════════════════════════════════════════════╣");
        System.out.printf( "║  Total events received : %-36d ║%n", allEvents.size());
        System.out.printf( "║  Simulation duration   : %-33d sec ║%n", durationSecs);
        System.out.printf( "║  Overall throughput    : %-30.1f ev/s ║%n",
                (double) allEvents.size() / durationSecs);
        System.out.println("╠══════════════════════════════════════════════════════════════╣");
        System.out.println("║  Per-topic latency breakdown:                                ║");
        stats.forEach(s -> System.out.println("║" + s + " ║"));
        System.out.println("╚══════════════════════════════════════════════════════════════╝\n");

        // ── Write CSV ────────────────────────────────────────────────────────
        writeCsv(stats, allEvents, csvFilePath, durationSecs);
    }

    private static void writeCsv(List<TopicStats> stats,
                                 List<Event> allEvents,
                                 String csvFilePath,
                                 int durationSecs) {
        try (PrintWriter pw = new PrintWriter(new FileWriter(csvFilePath))) {

            // Summary sheet
            pw.println("=== Summary ===");
            pw.println("topic,count,min_ms,mean_ms,p95_ms,p99_ms,max_ms,throughput_per_sec");
            for (TopicStats s : stats) {
                pw.printf("%s,%d,%.1f,%.1f,%.1f,%.1f,%.1f,%.2f%n",
                        s.topic, s.count, s.minMs, s.meanMs,
                        s.p95Ms, s.p99Ms, s.maxMs,
                        (double) s.count / durationSecs);
            }

            // Raw events sheet (for scatter plot in report)
            pw.println();
            pw.println("=== Raw Events ===");
            pw.println("topic,sequence_id,sender_ts_ms,received_ts_ms,latency_ms");
            for (Event e : allEvents) {
                pw.printf("%s,%d,%d,%d,%d%n",
                        e.getTopic(), e.getSequenceId(),
                        e.getSenderTimestampMs(), e.getReceivedTimestampMs(),
                        e.latencyMs());
            }

            System.out.println("[Benchmark] CSV written to: " + csvFilePath);

        } catch (IOException e) {
            System.err.println("[Benchmark] Failed to write CSV: " + e.getMessage());
        }
    }
}