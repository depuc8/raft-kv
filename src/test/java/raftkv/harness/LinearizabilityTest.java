package raftkv.harness;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import raftkv.raft.Bugs;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Randomized fault runs checked for linearizability with Porcupine, plus
 * the in-simulation invariants. Needs Go (to build checker/) or a prebuilt
 * checker binary; skipped otherwise.
 */
class LinearizabilityTest {

    static LinearizabilityChecker checker;

    @BeforeAll
    static void locate() {
        checker = LinearizabilityChecker.locate(Path.of("."));
    }

    static FuzzMain.Summary run(long start, int seeds, FuzzRun.Options opt, String name, boolean stopOnFirst) {
        assumeTrue(checker != null, "Go toolchain / checker binary not available");
        int threads = Runtime.getRuntime().availableProcessors();
        return FuzzMain.run(start, seeds, opt, checker, Path.of("build", "fuzz-test", name), threads, stopOnFirst, false);
    }

    @Test
    void randomizedFaultRunsAreLinearizable() {
        int seeds = Integer.getInteger("raftkv.seeds", 40);
        FuzzMain.Summary s = run(1, seeds, new FuzzRun.Options(), "smoke", false);
        System.out.println("linearizability: " + s);
        assertTrue(s.clean(), "failing seeds " + s.failingSeeds() + " (see build/fuzz-test/smoke)");
        assertTrue(s.totalOps() > seeds * 500L, "runs did real work");
    }

    @Test
    @Tag("fuzz")
    void thousandSeedsAreLinearizable() {
        int seeds = Integer.getInteger("raftkv.fuzzSeeds", 1000);
        FuzzMain.Summary s = run(10_000, seeds, new FuzzRun.Options(), "fuzz", false);
        System.out.println("linearizability: " + s);
        assertTrue(s.clean(), "failing seeds " + s.failingSeeds() + " (see build/fuzz-test/fuzz)");
    }

    @Test
    void checkerCatchesStaleLeaderReads() {
        assertCaught("staleLocalReads");
    }

    @Test
    void checkerCatchesMissingSessionDedupe() {
        assertCaught("noDedupe");
    }

    @Test
    void harnessCatchesVotesWithoutLogCheck() {
        assertCaught("voteWithoutLogCheck");
    }

    @Test
    void harnessCatchesSkippedFsync() {
        assertCaught("skipFsync");
    }

    private static void assertCaught(String bug) {
        FuzzRun.Options opt = new FuzzRun.Options();
        opt.bugs = FuzzMain.parseBug(bug);
        Bugs b = opt.bugs;
        if (b.staleLocalReads) opt.readIndex = true;
        FuzzMain.Summary s = run(1, 200, opt, "bug-" + bug, true);
        System.out.printf("bug %s: caught after %d seeds (failing %s)%n", bug, s.seeds(), s.failingSeeds());
        assertFalse(s.failingSeeds().isEmpty(), "bug " + bug + " went undetected in " + s.seeds() + " seeds");
    }
}
