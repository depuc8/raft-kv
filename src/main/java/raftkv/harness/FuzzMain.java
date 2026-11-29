package raftkv.harness;

import raftkv.raft.Bugs;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Runs many seeds of {@link FuzzRun} in parallel and checks every history with
 * Porcupine. Failing seeds keep their history, trace and visualization in the
 * output directory; passing histories are deleted.
 *
 * <pre>
 * ./gradlew fuzz -Pseeds=1000 [-Pstart=1] [-Pbug=staleLocalReads] [-PstopOnFirst]
 * </pre>
 */
public final class FuzzMain {

    public record Summary(int seeds, int linearizabilityViolations, int invariantViolations, int inconclusive,
                          List<Long> failingSeeds, long totalOps, long unknownOps, long millis,
                          long crashes, long partitions, long terms) {
        public boolean clean() {
            return failingSeeds.isEmpty() && inconclusive == 0;
        }
    }

    public static void main(String[] args) throws Exception {
        long start = 1;
        int seeds = 100;
        String bug = null;
        boolean stopOnFirst = false;
        Path out = Path.of("build", "fuzz");
        int threads = Runtime.getRuntime().availableProcessors();
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--seeds" -> seeds = Integer.parseInt(args[++i]);
                case "--start" -> start = Long.parseLong(args[++i]);
                case "--bug" -> bug = args[++i];
                case "--out" -> out = Path.of(args[++i]);
                case "--threads" -> threads = Integer.parseInt(args[++i]);
                case "--stop-on-first" -> stopOnFirst = true;
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        FuzzRun.Options opt = new FuzzRun.Options();
        opt.bugs = parseBug(bug);
        if (opt.bugs.staleLocalReads) {
            opt.readIndex = true;
        }
        LinearizabilityChecker checker = LinearizabilityChecker.locate(Path.of("."));
        if (checker == null) {
            System.err.println("linearizability checker unavailable: install Go or build checker/porcupine-checker");
            System.exit(2);
        }
        Summary s = run(start, seeds, opt, checker, out, threads, stopOnFirst, true);
        System.out.printf("%nRESULT seeds=%d linearizability_violations=%d invariant_violations=%d inconclusive=%d "
                        + "ops=%d unknown=%d crashes=%d partitions=%d terms=%d time=%.1fs bugs=%s%n",
                s.seeds, s.linearizabilityViolations, s.invariantViolations, s.inconclusive,
                s.totalOps, s.unknownOps, s.crashes, s.partitions, s.terms, s.millis / 1000.0, opt.bugs);
        if (!s.failingSeeds.isEmpty()) {
            System.out.println("failing seeds: " + s.failingSeeds + " (artifacts in " + out + ")");
        }
        System.exit(s.clean() ? 0 : 1);
    }

    public static Bugs parseBug(String bug) {
        Bugs b = Bugs.none();
        if (bug == null || bug.isEmpty() || bug.equals("none")) {
            return b;
        }
        for (String one : bug.split(",")) {
            switch (one) {
                case "commitOldTermByCount" -> b.commitOldTermByCount = true;
                case "staleLocalReads" -> b.staleLocalReads = true;
                case "voteWithoutLogCheck" -> b.voteWithoutLogCheck = true;
                case "noDedupe" -> b.noDedupe = true;
                case "skipFsync" -> b.skipFsync = true;
                default -> throw new IllegalArgumentException("unknown bug " + one);
            }
        }
        return b;
    }

    /** Run seeds [start, start+count) in batches; check each batch with Porcupine. */
    public static Summary run(long start, int count, FuzzRun.Options opt, LinearizabilityChecker checker,
                              Path out, int threads, boolean stopOnFirst, boolean verbose) {
        long t0 = System.currentTimeMillis();
        Path histDir = out.resolve("histories");
        try {
            Files.createDirectories(histDir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Long> failing = Collections.synchronizedList(new ArrayList<>());
        int lin = 0, inv = 0, inconclusive = 0, done = 0;
        long totalOps = 0, unknown = 0, crashes = 0, partitions = 0, terms = 0;
        int batch = Math.max(threads * 4, 16);
        try {
            for (long s = start; s < start + count; s += batch) {
                List<Future<FuzzRun.Result>> fs = new ArrayList<>();
                for (long seed = s; seed < Math.min(s + batch, start + count); seed++) {
                    long sd = seed;
                    fs.add(pool.submit(() -> new FuzzRun(sd, opt).run()));
                }
                List<Path> files = new ArrayList<>();
                List<FuzzRun.Result> results = new ArrayList<>();
                for (Future<FuzzRun.Result> f : fs) {
                    FuzzRun.Result r = f.get();
                    results.add(r);
                    Path file = histDir.resolve("seed-" + r.seed() + ".json");
                    r.history().write(file, r.seed(), opt.bugs.toString());
                    files.add(file);
                    totalOps += r.history().ops().size();
                    unknown += r.history().countUnknown();
                    crashes += r.crashes();
                    partitions += r.partitions();
                    terms += r.terms();
                    if (!r.safe()) {
                        inv++;
                        failing.add(r.seed());
                        Files.writeString(out.resolve("seed-" + r.seed() + ".violations.txt"),
                                String.join("\n", r.violations()) + "\n\n" + r.stats() + "\n\n" + r.trace());
                        if (verbose) System.out.println("INVARIANT seed=" + r.seed() + " " + r.violations().get(0));
                    }
                }
                LinearizabilityChecker.Report rep = checker.check(files, out.resolve("viz"));
                for (long seed : rep.illegalSeeds()) {
                    lin++;
                    if (!failing.contains(seed)) failing.add(seed);
                    FuzzRun.Result r = results.stream().filter(x -> x.seed() == seed).findFirst().orElseThrow();
                    Files.writeString(out.resolve("seed-" + seed + ".trace.txt"), r.stats() + "\n\n" + r.trace());
                    if (verbose) System.out.println("NOT LINEARIZABLE seed=" + seed);
                }
                inconclusive += rep.inconclusiveSeeds().size();
                if (rep.exitCode() == 2) {
                    throw new IllegalStateException("checker error:\n" + rep.output());
                }
                for (FuzzRun.Result r : results) {
                    if (!failing.contains(r.seed()) && !rep.inconclusiveSeeds().contains(r.seed())) {
                        Files.deleteIfExists(histDir.resolve("seed-" + r.seed() + ".json"));
                    }
                }
                done += results.size();
                if (verbose) {
                    System.out.printf("%d/%d seeds, %d failing, %.1fs%n", done, count, failing.size(),
                            (System.currentTimeMillis() - t0) / 1000.0);
                }
                if (stopOnFirst && !failing.isEmpty()) {
                    break;
                }
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            pool.shutdownNow();
        }
        return new Summary(done, lin, inv, inconclusive, new ArrayList<>(failing), totalOps, unknown,
                System.currentTimeMillis() - t0, crashes, partitions, terms);
    }
}
