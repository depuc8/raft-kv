package raftkv.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.client.KvClient;
import raftkv.raft.RaftNode;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/** Three real nodes: gRPC transport, thread event loops, files with fsync. */
class RealClusterTest {

    @TempDir
    Path dir;

    static List<String> members(int n) throws Exception {
        List<String> m = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            try (ServerSocket s = new ServerSocket(0)) {
                m.add("127.0.0.1:" + s.getLocalPort());
            }
        }
        return m;
    }

    RaftServer start(int id, List<String> members) throws Exception {
        RaftServer.Options o = new RaftServer.Options();
        o.id = id;
        o.members = members;
        o.dataDir = dir.resolve("n" + id);
        o.raft.snapshotThresholdBytes = 8 * 1024;
        return new RaftServer(o);
    }

    static int awaitLeader(RaftServer[] nodes) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            for (int i = 0; i < nodes.length; i++) {
                if (nodes[i] != null && nodes[i].status().role() == RaftNode.Role.LEADER) return i;
            }
            Thread.sleep(10);
        }
        return -1;
    }

    @Test
    void replicatesSurvivesLeaderLossAndFullRestart() throws Exception {
        List<String> m = members(3);
        RaftServer[] nodes = new RaftServer[3];
        for (int i = 0; i < 3; i++) nodes[i] = start(i, m);
        try (KvClient c = new KvClient(m, Duration.ofMillis(500), Duration.ofSeconds(10))) {
            int leader = awaitLeader(nodes);
            assertTrue(leader >= 0);
            for (int i = 0; i < 300; i++) c.put("k" + i, "v" + i);
            assertTrue(c.compareAndSet("k1", "v1", "changed"));
            assertEquals(Optional.of("changed"), c.get("k1"));

            // lose the leader: the other two elect a new one and keep serving
            nodes[leader].close();
            nodes[leader] = null;
            long t0 = System.nanoTime();
            c.put("after-failover", "yes");
            System.out.printf("first write after leader loss took %d ms%n", (System.nanoTime() - t0) / 1_000_000);
            assertEquals(Optional.of("v200"), c.get("k200"));

            // restart everything from disk
            for (int i = 0; i < 3; i++) if (nodes[i] != null) nodes[i].close();
            for (int i = 0; i < 3; i++) nodes[i] = start(i, m);
            assertEquals(Optional.of("yes"), c.get("after-failover"));
            assertEquals(Optional.of("changed"), c.get("k1"));
            assertEquals(Optional.of("v299"), c.get("k299"));
            assertTrue(nodes[0].status().snapshotIndex() > 0 || nodes[1].status().snapshotIndex() > 0,
                    "snapshots were taken");
        } finally {
            for (RaftServer s : nodes) if (s != null) s.close();
        }
    }
}
