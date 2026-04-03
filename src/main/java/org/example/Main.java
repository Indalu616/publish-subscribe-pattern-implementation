package org.example;

import org.example.simulation.BenchmarkRunner;
import org.example.simulation.SimulationRunner;

/**
 * CSC408 - Spring 2026
 * Section: 104
 * Group: 6
 * Members: Indalu-1093915, Yohannis-1093892, Biniam-1093887
 *
 * Main.java — Demo entry point for Part 1.
 *
 * Runs three scenarios back to back so the assignment requirements
 * (varying load, analysis across conditions) are all covered in one run.
 * Results are written to CSV files ready for the report graphs.
 */
public class Main {

    private static final String BROKER_HOST = "localhost";
    private static final int    BROKER_PORT = 4000;   // match Person 1's broker port

    public static void main(String[] args) throws Exception {

        System.out.println("╔══════════════════════════════════════╗");
        System.out.println("║  SmartFlow Part 1 — Demo             ║");
        System.out.println("║  CSC408 Spring 2026                  ║");
        System.out.println("╚══════════════════════════════════════╝\n");

        // ── Scenario 1: Light load ────────────────────────────────────────
        System.out.println(">>> Scenario 1: Light load (2 publishers, 3 subscribers)\n");
        SimulationRunner sim1 = new SimulationRunner(
                SimulationRunner.lightLoad(BROKER_HOST, BROKER_PORT));
        sim1.run();
        BenchmarkRunner.analyze(sim1.getSubscribers(),
                "results_light.csv", 15);

        Thread.sleep(2000); // cooldown between scenarios

        // ── Scenario 2: Medium load ───────────────────────────────────────
        System.out.println(">>> Scenario 2: Medium load (5 publishers, 8 subscribers)\n");
        SimulationRunner sim2 = new SimulationRunner(
                SimulationRunner.mediumLoad(BROKER_HOST, BROKER_PORT));
        sim2.run();
        BenchmarkRunner.analyze(sim2.getSubscribers(),
                "results_medium.csv", 30);

        Thread.sleep(2000);

        // ── Scenario 3: Heavy load ────────────────────────────────────────
        System.out.println(">>> Scenario 3: Heavy load (10 publishers, 20 subscribers)\n");
        SimulationRunner sim3 = new SimulationRunner(
                SimulationRunner.heavyLoad(BROKER_HOST, BROKER_PORT));
        sim3.run();
        BenchmarkRunner.analyze(sim3.getSubscribers(),
                "results_heavy.csv", 60);

        System.out.println("\n>>> All scenarios complete. Check results_*.csv for report graphs.");
    }
}