package raftkv.raft;

import org.junit.jupiter.api.Test;
import raftkv.harness.SimCluster;

import static org.junit.jupiter.api.Assertions.*;

class ElectionTest {

    static final int SEEDS = Integer.getInteger("raftkv.electionSeeds", 500);

    @Test
    void oneLeaderEmergesWithinOneSecond() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            SimCluster c = new SimCluster(5, seed, SimCluster.defaultConfig(5), false);
            c.startAll();
            int leader = c.awaitLeader(1000);
            assertTrue(leader >= 0, "seed " + seed + ": no leader within 1s");
            c.runFor(2000);
            assertTrue(c.violations().isEmpty(), "seed " + seed + ": " + c.violations());
        }
    }

    @Test
    void newLeaderAfterLeaderIsPartitionedOff() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            SimCluster c = new SimCluster(5, seed, SimCluster.defaultConfig(5), false);
            c.startAll();
            int old = c.awaitLeader(1000);
            assertTrue(old >= 0, "seed " + seed);
            long oldTerm = c.node(old).raft().status().term();
            int[] rest = new int[4];
            for (int i = 0, k = 0; i < 5; i++) {
                if (i != old) rest[k++] = i;
            }
            c.net.partition(new int[]{old}, rest);
            long start = c.now();
            int fresh = c.awaitLeader(2000);
            assertTrue(fresh >= 0 && fresh != old, "seed " + seed + ": no new leader");
            assertTrue(c.node(fresh).raft().status().term() > oldTerm);
            assertTrue(c.now() - start < 1000, "seed " + seed + ": took " + (c.now() - start) + "ms");
            // the isolated old leader steps down (check-quorum)
            c.runFor(1000);
            assertNotEquals(RaftNode.Role.LEADER, c.node(old).raft().status().role(), "seed " + seed);
            // heal: the old leader rejoins as follower without disrupting the new term (pre-vote)
            long termBeforeHeal = c.node(fresh).raft().status().term();
            c.net.heal();
            c.runFor(2000);
            assertEquals(fresh, c.stableLeader(), "seed " + seed);
            assertEquals(termBeforeHeal, c.node(fresh).raft().status().term(), "seed " + seed + ": rejoin disrupted the leader");
            assertTrue(c.violations().isEmpty(), "seed " + seed + ": " + c.violations());
        }
    }

    @Test
    void neverTwoLeadersInOneTermUnderChaos() {
        long totalTerms = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            RaftConfig cfg = SimCluster.defaultConfig(5);
            cfg.preVote = seed % 2 == 0; // exercise both election paths
            cfg.checkQuorum = seed % 2 == 0;
            SimCluster c = new SimCluster(5, seed, cfg, false);
            c.net.dropRate(0.2).delay(1, 30).longDelays(0.05, 300);
            c.startAll();
            java.util.Random r = new java.util.Random(seed);
            for (int step = 0; step < 20; step++) {
                switch (r.nextInt(4)) {
                    case 0 -> c.net.heal();
                    case 1 -> {
                        int a = r.nextInt(5);
                        c.net.partition(new int[]{a, (a + 1) % 5}, new int[]{(a + 2) % 5, (a + 3) % 5, (a + 4) % 5});
                    }
                    case 2 -> c.crash(r.nextInt(5));
                    default -> c.restart(r.nextInt(5));
                }
                c.runFor(200 + r.nextInt(400));
            }
            totalTerms += c.maxTerm();
            assertTrue(c.violations().isEmpty(), "seed " + seed + ": " + c.violations());
        }
        assertTrue(totalTerms > SEEDS * 3L, "chaos should force many elections");
    }

    @Test
    void singleNodeClusterElectsItself() {
        SimCluster c = new SimCluster(1, 1, SimCluster.defaultConfig(1), false);
        c.startAll();
        assertEquals(0, c.awaitLeader(1000));
    }

    @Test
    void sameSeedSameElectionHistory() {
        for (long seed = 1; seed <= 10; seed++) {
            assertEquals(history(seed), history(seed));
        }
    }

    private static String history(long seed) {
        SimCluster c = new SimCluster(5, seed, SimCluster.defaultConfig(5), false);
        c.net.dropRate(0.1);
        StringBuilder sb = new StringBuilder();
        c.onEvent(e -> sb.append(e).append('\n'));
        c.startAll();
        c.runFor(1000);
        c.crash(c.leader() < 0 ? 0 : c.leader());
        c.runFor(3000);
        return sb + "#" + c.net.traceHash();
    }
}
