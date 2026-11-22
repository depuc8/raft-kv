package raftkv.raft;

import org.junit.jupiter.api.Test;
import raftkv.harness.SimClient;
import raftkv.harness.SimCluster;
import raftkv.kv.Commands;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

class SnapshotAndCrashTest {

    @Test
    void logStaysBelowLimitAndLaggingFollowerGetsSnapshot() {
        RaftConfig cfg = SimCluster.defaultConfig(5);
        cfg.snapshotThresholdBytes = 4096;
        SimCluster c = new SimCluster(5, 5, cfg, false);
        c.startAll();
        int l = c.awaitLeader(1000);
        int lag = (l + 1) % 5;
        c.crash(lag);
        SimClient cl = new SimClient(c, 100, 1, 1);
        Map<String, String> expected = new HashMap<>();
        long maxLogBytes = 0;
        for (int i = 0; i < 1500; i++) {
            String k = "key" + (i % 40);
            String v = "value-" + i + "-".repeat(20);
            assertTrue(cl.call(Commands.put(k, v)).known());
            expected.put(k, v);
            for (int n = 0; n < 5; n++) {
                if (c.alive(n)) maxLogBytes = Math.max(maxLogBytes, c.node(n).raft().logStore().sizeBytes());
            }
        }
        assertTrue(maxLogBytes < 3 * cfg.snapshotThresholdBytes, "log bounded, max seen " + maxLogBytes);
        assertTrue(c.node(l).raft().status().snapshotIndex() > 1000, "leader compacted its log");

        c.restart(lag); // its log is far behind the leader's snapshot point
        c.runFor(3000);
        assertTrue(c.node(lag).raft().status().snapshotIndex() > 0, "follower was sent a snapshot");
        assertEquals(new TreeMap<>(expected), c.node(lag).stateMachine().dump());
        assertTrue(c.violations().isEmpty(), c.violations().toString());
    }

    @Test
    void nodeRecoversFromSnapshotPlusLogAfterCrash() {
        RaftConfig cfg = SimCluster.defaultConfig(3);
        cfg.snapshotThresholdBytes = 2048;
        SimCluster c = new SimCluster(3, 9, cfg, false);
        c.startAll();
        c.awaitLeader(1000);
        SimClient cl = new SimClient(c, 100, 1, 1);
        for (int i = 0; i < 300; i++) {
            assertTrue(cl.call(Commands.put("k" + (i % 50), "v" + i)).known());
        }
        TreeMap<String, String> before = c.node(c.leader()).stateMachine().dump();
        for (int i = 0; i < 3; i++) c.crash(i); // whole cluster loses power
        for (int i = 0; i < 3; i++) c.restart(i);
        assertTrue(c.awaitLeader(2000) >= 0);
        assertTrue(cl.call(Commands.get("k1")).known());
        c.runFor(500);
        for (int i = 0; i < 3; i++) {
            assertEquals(before, c.node(i).stateMachine().dump(), "node " + i);
        }
    }

    /** Crash and restart random nodes (any of them, any time); no acknowledged write may be lost. */
    @Test
    void killingNodesAtAnyMomentLosesNoAcknowledgedWrite() {
        long totalAcked = 0;
        for (long seed = 1; seed <= 100; seed++) {
            RaftConfig cfg = SimCluster.defaultConfig(5);
            cfg.snapshotThresholdBytes = 2048;
            SimCluster c = new SimCluster(5, seed, cfg, false);
            c.net.dropRate(0.05);
            c.startAll();
            Random r = new Random(seed);
            SimClient cl = new SimClient(c, 100, 1, seed).timeouts(300, 3000);
            Map<String, String> acked = new HashMap<>();
            int ops = 0;
            boolean[] done = {false};
            // nemesis: every 50-400ms crash or restart a random node
            Runnable[] nemesis = new Runnable[1];
            nemesis[0] = () -> {
                if (done[0]) return;
                int n = r.nextInt(5);
                if (c.alive(n)) c.crash(n); else c.restart(n);
                c.sched.at(50 + r.nextInt(350), nemesis[0]);
            };
            c.sched.at(100, nemesis[0]);
            while (c.now() < 8000) {
                String k = "k" + ops;
                SimClient.Outcome o = cl.call(Commands.put(k, "v" + ops));
                if (o.known()) acked.put(k, "v" + ops);
                ops++;
            }
            done[0] = true;
            for (int i = 0; i < 5; i++) c.restart(i);
            assertTrue(c.awaitLeader(3000) >= 0, "seed " + seed);
            assertTrue(cl.call(Commands.put("final", "x")).known());
            c.runFor(2000);
            TreeMap<String, String> state = c.node(c.leader()).stateMachine().dump();
            for (var e : acked.entrySet()) {
                assertEquals(e.getValue(), state.get(e.getKey()), "seed " + seed + ": acknowledged write lost: " + e.getKey());
            }
            totalAcked += acked.size();
            c.checkLogMatching();
            assertTrue(c.violations().isEmpty(), "seed " + seed + ": " + c.violations());
        }
        assertTrue(totalAcked > 100 * 20, "made progress despite the nemesis: " + totalAcked);
    }

    /** With fsync skipped the same nemesis must lose acknowledged writes (shows the test has teeth). */
    @Test
    void skippingFsyncLosesAcknowledgedWrites() {
        int lostRuns = 0;
        for (long seed = 1; seed <= 30; seed++) {
            RaftConfig cfg = SimCluster.defaultConfig(3);
            cfg.bugs.skipFsync = true;
            SimCluster c = new SimCluster(3, seed, cfg, false);
            c.startAll();
            c.awaitLeader(1000);
            SimClient cl = new SimClient(c, 100, 1, seed).timeouts(300, 3000);
            Map<String, String> acked = new HashMap<>();
            for (int i = 0; i < 50; i++) {
                if (cl.call(Commands.put("k" + i, "v")).known()) acked.put("k" + i, "v");
            }
            for (int i = 0; i < 3; i++) c.crash(i);
            for (int i = 0; i < 3; i++) c.restart(i);
            c.awaitLeader(3000);
            cl.call(Commands.put("final", "x"));
            c.runFor(500);
            int l = c.leader();
            if (l < 0) continue;
            TreeMap<String, String> state = c.node(l).stateMachine().dump();
            if (acked.keySet().stream().anyMatch(k -> !state.containsKey(k))) lostRuns++;
        }
        assertTrue(lostRuns > 0, "without fsync a full-cluster crash loses acknowledged writes");
    }
}
