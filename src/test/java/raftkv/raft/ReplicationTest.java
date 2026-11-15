package raftkv.raft;

import org.junit.jupiter.api.Test;
import raftkv.harness.SimClient;
import raftkv.harness.SimCluster;
import raftkv.kv.Commands;
import raftkv.proto.Command;
import raftkv.proto.LogEntry;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationTest {

    private static SimCluster cluster(long seed, int n) {
        SimCluster c = new SimCluster(n, seed, SimCluster.defaultConfig(n), false);
        c.startAll();
        assertTrue(c.awaitLeader(1000) >= 0);
        return c;
    }

    private static void assertConverged(SimCluster c, Map<String, String> expected) {
        c.runFor(2000);
        for (int i = 0; i < c.size(); i++) {
            if (c.alive(i)) {
                TreeMap<String, String> state = c.node(i).stateMachine().dump();
                assertEquals(new TreeMap<>(expected), state, "node " + i + " state");
            }
        }
        c.checkLogMatching();
        assertTrue(c.violations().isEmpty(), c.violations().toString());
    }

    @Test
    void writesReplicateToEveryNode() {
        SimCluster c = cluster(1, 5);
        SimClient cl = new SimClient(c, 100, 1, 1);
        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < 200; i++) {
            assertTrue(cl.call(Commands.put("k" + i, "v" + i)).known());
            expected.put("k" + i, "v" + i);
        }
        assertEquals("v7", cl.call(Commands.get("k7")).result().getValue());
        assertConverged(c, expected);
    }

    @Test
    void writesSurviveFollowerCrashes() {
        for (long seed = 1; seed <= 50; seed++) {
            SimCluster c = cluster(seed, 5);
            SimClient cl = new SimClient(c, 100, 1, seed);
            Map<String, String> expected = new HashMap<>();
            int leader = c.leader();
            int f1 = (leader + 1) % 5, f2 = (leader + 2) % 5;
            for (int i = 0; i < 60; i++) {
                if (i == 10) c.crash(f1);
                if (i == 20) c.crash(f2);
                if (i == 40) c.restart(f1);
                if (i == 50) c.restart(f2);
                assertTrue(cl.call(Commands.put("k" + (i % 17), "v" + i)).known(), "seed " + seed + " op " + i);
                expected.put("k" + (i % 17), "v" + i);
            }
            assertConverged(c, expected);
        }
    }

    @Test
    void acknowledgedWritesSurviveLeaderChanges() {
        for (long seed = 1; seed <= 50; seed++) {
            SimCluster c = cluster(seed, 5);
            SimClient cl = new SimClient(c, 100, 1, seed);
            Map<String, String> expected = new HashMap<>();
            for (int round = 0; round < 4; round++) {
                for (int i = 0; i < 15; i++) {
                    String k = "k" + (i % 7);
                    String v = "r" + round + "i" + i;
                    if (cl.call(Commands.put(k, v)).known()) {
                        expected.put(k, v);
                    } else {
                        fail("seed " + seed + ": write timed out with a majority alive");
                    }
                }
                int l = c.leader();
                c.crash(l);
                c.runFor(50);
                c.restart(l);
            }
            assertConverged(c, expected);
        }
    }

    @Test
    void minorityCannotCommit() {
        SimCluster c = cluster(7, 5);
        int l = c.leader();
        int[] minority = {l, (l + 1) % 5};
        int[] majority = {(l + 2) % 5, (l + 3) % 5, (l + 4) % 5};
        SimClient cl = new SimClient(c, 100, 1, 1).timeouts(300, 1500);
        c.net.partition(new int[]{l, (l + 1) % 5, 100}, majority);
        long commitBefore = c.node(l).raft().status().commitIndex();
        SimClient.Outcome o = cl.call(Commands.put("x", "minority"));
        assertFalse(o.known(), "a minority-side write must not be acknowledged");
        assertEquals(commitBefore, c.node(minority[0]).raft().status().commitIndex());
        c.net.heal();
        SimClient cl2 = new SimClient(c, 101, 2, 2);
        assertTrue(cl2.call(Commands.put("y", "1")).known());
        assertConverged(c, c.node(c.leader()).stateMachine().dump());
    }

    /**
     * The reply to a CAS is lost, so the client retries it. Between the first
     * apply and the retry another client resets the key. With sessions the
     * retry returns the cached result and does nothing; without them it swaps again.
     */
    @Test
    void retriedWriteAppliesExactlyOnce() {
        assertEquals("a", lostReplyScenario(false));
        assertEquals("b", lostReplyScenario(true), "the scenario really does retry the CAS");
    }

    private static String lostReplyScenario(boolean noDedupe) {
        RaftConfig cfg = SimCluster.defaultConfig(3);
        cfg.bugs.noDedupe = noDedupe;
        SimCluster c = new SimCluster(3, 11, cfg, false);
        c.startAll();
        int leader = c.awaitLeader(1000);
        SimClient setup = new SimClient(c, 100, 1, 1);
        SimClient victim = new SimClient(c, 101, 2, 2).timeouts(200, 5000);
        assertTrue(setup.call(Commands.put("x", "a")).known());

        c.net.setLinkBlocked(leader, victim.address(), true); // replies to the victim are lost
        SimClient.Outcome[] out = new SimClient.Outcome[1];
        Command cas = Commands.cas("x", "a", "b");
        victim.submit(cas, o -> out[0] = o);
        c.runFor(150); // CAS commits and applies; the reply is dropped
        assertEquals("b", c.node(leader).stateMachine().get("x"));
        assertTrue(setup.call(Commands.put("x", "a")).known());
        c.runFor(700); // victim retries (same seq) several times
        c.net.setLinkBlocked(leader, victim.address(), false);
        c.sched.runWhile(() -> out[0] == null, c.now() + 6000);
        assertNotNull(out[0]);
        assertTrue(out[0].known() && out[0].attempts() > 1);
        if (!noDedupe) {
            assertTrue(out[0].result().getOk(), "client sees its CAS succeeded (cached result)");
        }

        int copies = 0;
        var log = c.node(leader).raft().logStore();
        for (long i = log.firstIndex(); i <= log.lastIndex(); i++) {
            LogEntry e = log.entry(i);
            try {
                Command cmd = Command.parseFrom(e.getData());
                if (cmd.getClientId() == victim.clientId()) copies++;
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        }
        assertTrue(copies >= 2, "retries reached the log (" + copies + " copies)");
        c.runFor(1000);
        return c.node(leader).stateMachine().get("x");
    }

    @Test
    void laggingFollowerCatchesUpWithFastBackup() {
        SimCluster c = cluster(3, 5);
        int l = c.leader();
        int lag = (l + 1) % 5;
        c.net.partition(new int[]{lag}, new int[]{l, (l + 2) % 5, (l + 3) % 5, (l + 4) % 5, 100});
        SimClient cl = new SimClient(c, 100, 1, 1);
        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < 300; i++) {
            cl.call(Commands.put("k" + i, "v"));
            expected.put("k" + i, "v");
        }
        c.net.heal();
        assertConverged(c, expected);
    }
}
