package raftkv.bench;

import raftkv.harness.SimCluster;
import raftkv.raft.RaftConfig;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Benchmarks on the real gRPC transport, one JVM process per replica on this
 * machine. Writes CSV files to bench/results/ (plotted by bench/plot.py).
 *
 * <pre>
 * ./gradlew bench -Pexperiments=cluster,fsync,batching,reads,load,failover,sim-failover,profile
 * </pre>
 */
public final class BenchMain {

    static Path out = Path.of("bench", "results");
    static Path data = Path.of("build", "bench-data");
    static Duration warmup = Duration.ofSeconds(2);
    static Duration measure = Duration.ofSeconds(5);
    static int basePort = 7300;

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        List<String> exps = args.length > 0 ? Arrays.asList(args[0].split(","))
                : List.of("cluster", "fsync", "batching", "reads", "load", "failover", "sim-failover");
        if (args.length > 1) {
            measure = Duration.ofSeconds(Long.parseLong(args[1]));
        }
        Files.createDirectories(out);
        for (String e : exps) {
            System.out.println("=== " + e);
            switch (e) {
                case "cluster" -> cluster();
                case "fsync" -> fsync();
                case "batching" -> batching();
                case "reads" -> reads();
                case "load" -> load();
                case "batchcap" -> batchCap();
                case "failover" -> failover();
                case "sim-failover" -> simFailover();
                case "profile" -> profile();
                default -> throw new IllegalArgumentException(e);
            }
        }
    }

    // ---- experiments ------------------------------------------------------

    static void cluster() throws Exception {
        try (PrintWriter w = csv("cluster")) {
            for (int n : new int[]{3, 5}) {
                for (int clients : new int[]{1, 32}) {
                    LoadGen.Result r = measure(n, List.of(), clients, LoadGen.Workload.WRITE, false);
                    row(w, n + " nodes", r);
                }
            }
        }
    }

    static void fsync() throws Exception {
        try (PrintWriter w = csv("fsync")) {
            for (int clients : new int[]{1, 32}) {
                row(w, "fsync on", measure(3, List.of(), clients, LoadGen.Workload.WRITE, false));
                row(w, "fsync off", measure(3, List.of("--no-fsync"), clients, LoadGen.Workload.WRITE, false));
            }
        }
    }

    static void batching() throws Exception {
        try (PrintWriter w = csv("batching")) {
            for (int clients : new int[]{16, 64}) {
                row(w, "batch 1", measure(3, List.of("--batch", "1"), clients, LoadGen.Workload.WRITE, false));
                row(w, "batch 64", measure(3, List.of("--batch", "64"), clients, LoadGen.Workload.WRITE, false));
            }
        }
    }

    static void reads() throws Exception {
        try (PrintWriter w = csv("reads")) {
            for (int clients : new int[]{1, 32}) {
                row(w, "reads via log", measure(3, List.of(), clients, LoadGen.Workload.READ, false));
                row(w, "ReadIndex", measure(3, List.of(), clients, LoadGen.Workload.READ, true));
            }
        }
    }

    static void load() throws Exception {
        try (PrintWriter w = csv("load")) {
            for (int clients : new int[]{1, 2, 4, 8, 16, 32, 64, 128, 256}) {
                row(w, "3 nodes", measure(3, List.of(), clients, LoadGen.Workload.WRITE, false));
            }
        }
    }

    /** At peak load the profile shows ~43 entries per fsync against a cap of 64: lift the cap. */
    static void batchCap() throws Exception {
        try (PrintWriter w = csv("batchcap")) {
            for (int clients : new int[]{128, 256}) {
                for (int b : new int[]{64, 256}) {
                    row(w, "batch " + b, measure(3, List.of("--batch", String.valueOf(b)), clients, LoadGen.Workload.WRITE, false));
                }
            }
        }
    }

    /** Kill -9 the leader under load; measure how long clients see no successful write. */
    static void failover() throws Exception {
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("failover.csv")))) {
            w.println("nodes,trial,unavailable_ms,first_success_after_kill_ms");
            for (int n : new int[]{3, 5}) {
                List<Double> gaps = new ArrayList<>();
                try (LocalCluster c = new LocalCluster(n, basePort, data, List.of(), List.of())) {
                    for (int trial = 0; trial < 10; trial++) {
                        int leader = c.awaitReady(Duration.ofSeconds(20));
                        long[] killAt = new long[1];
                        Thread killer = Thread.ofPlatform().start(() -> {
                            sleep(warmup.toMillis() + 2000);
                            killAt[0] = System.nanoTime();
                            c.kill(leader);
                        });
                        LoadGen.Result r = LoadGen.run(c.members(), 16, LoadGen.Workload.WRITE, false, 100, 1000,
                                warmup, Duration.ofSeconds(5), true);
                        killer.join();
                        long[] t = r.completionNanos();
                        long lastBefore = 0, firstAfter = Long.MAX_VALUE;
                        for (long x : t) {
                            if (x <= killAt[0]) lastBefore = Math.max(lastBefore, x);
                            else firstAfter = Math.min(firstAfter, x);
                        }
                        double unavailable = (firstAfter - lastBefore) / 1e6;
                        double sinceKill = (firstAfter - killAt[0]) / 1e6;
                        gaps.add(unavailable);
                        w.printf("%d,%d,%.1f,%.1f%n", n, trial, unavailable, sinceKill);
                        w.flush();
                        System.out.printf("n=%d trial %d: killed leader %d, no successful write for %.0f ms (%.0f ms after kill)%n",
                                n, trial, leader, unavailable, sinceKill);
                        c.start(leader); // bring it back for the next trial
                        sleep(1500);
                    }
                }
                gaps.sort(Double::compare);
                System.out.printf("n=%d unavailability: median %.0f ms, max %.0f ms%n", n, gaps.get(gaps.size() / 2),
                        gaps.get(gaps.size() - 1));
            }
        }
    }

    /** Time from leader crash to a new stable leader, in the simulator (virtual time), over many seeds. */
    static void simFailover() throws IOException {
        List<Long> times = new ArrayList<>();
        for (long seed = 1; seed <= 2000; seed++) {
            SimCluster c = new SimCluster(5, seed, SimCluster.defaultConfig(5), false);
            c.startAll();
            int l = c.awaitLeader(2000);
            c.runFor(500 + seed % 97);
            long t0 = c.now();
            c.crash(l);
            int nl = c.awaitLeader(5000);
            if (nl < 0) throw new IllegalStateException("seed " + seed + " no new leader");
            times.add(c.now() - t0);
        }
        times.sort(Long::compare);
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("sim-failover.csv")))) {
            w.println("percentile,ms");
            for (double p : new double[]{50, 90, 99, 100}) {
                long v = times.get((int) Math.min(times.size() - 1, Math.ceil(p / 100 * times.size()) - 1));
                w.printf("%s,%d%n", p, v);
                System.out.printf("sim leader re-election p%s = %d ms (election timeout 150-300 ms)%n", p, v);
            }
        }
    }

    /** 256 clients with JFR on every node; prints the leader's hottest methods. */
    static void profile() throws Exception {
        Path dir = out.resolve("profile");
        Files.createDirectories(dir);
        try (LocalCluster c = new LocalCluster(3, basePort, data, List.of(),
                List.of("-XX:StartFlightRecording=settings=profile,jdk.FileForce#threshold=0ms,dumponexit=true,filename="
                        + dir.toAbsolutePath() + "/node-%p.jfr"))) {
            int leader = c.awaitReady(Duration.ofSeconds(20));
            LoadGen.Result r = LoadGen.run(c.members(), 256, LoadGen.Workload.WRITE, false, 100, 1000, warmup, measure, false);
            System.out.println("profiled run: " + r + " leader=" + leader + " leader pid=" + c.pid(leader));
            Files.writeString(dir.resolve("leader-pid.txt"), c.pid(leader) + "\n");
            for (int i = 0; i < 3; i++) {
                ProcessHandle.of(c.pid(i)).ifPresent(ProcessHandle::destroy); // SIGTERM so JFR dumps
            }
            sleep(3000);
        }
        System.out.println("JFR recordings in " + dir + "; inspect with: jfr view hot-methods <file>");
    }

    // ---- helpers ----------------------------------------------------------

    static LoadGen.Result measure(int n, List<String> serverArgs, int clients, LoadGen.Workload wl, boolean readIndex)
            throws Exception {
        try (LocalCluster c = new LocalCluster(n, basePort, data, serverArgs, List.of())) {
            c.awaitReady(Duration.ofSeconds(20));
            LoadGen.Result r = LoadGen.run(c.members(), clients, wl, readIndex, 100, 1000, warmup, measure, false);
            System.out.printf("  n=%d %s %s readIndex=%s: %s%n", n, serverArgs, wl, readIndex, r);
            return r;
        }
    }

    static PrintWriter csv(String name) throws IOException {
        PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve(name + ".csv")));
        w.println("variant,clients,throughput,p50_ms,p99_ms,p999_ms,max_ms,errors");
        return w;
    }

    static void row(PrintWriter w, String variant, LoadGen.Result r) {
        w.printf("%s,%d,%.0f,%.3f,%.3f,%.3f,%.1f,%d%n", variant, r.clients(), r.throughput(), r.p(50), r.p(99),
                r.p(99.9), r.maxMs(), r.errors());
        w.flush();
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
