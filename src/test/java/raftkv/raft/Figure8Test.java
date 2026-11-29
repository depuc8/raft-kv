package raftkv.raft;

import org.junit.jupiter.api.Test;
import raftkv.harness.SimCluster;
import raftkv.kv.Commands;
import raftkv.proto.LogEntry;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Replays Figure 8 of the Raft paper on the simulated network.
 *
 * <ol>
 *   <li>Leader L1 (term t) writes X at index i, replicated only to F.</li>
 *   <li>The other three elect L2 (term t+1), whose no-op lands at index i on L2 alone.</li>
 *   <li>L2 is cut off; L1 or F becomes L3 (term t+2) and replicates X to a majority.
 *       With the bug, L3 commits X by counting replicas, before its own no-op is on a
 *       majority, and applies it. We isolate L3 at that instant.</li>
 *   <li>L2 returns. Its last log term (t+1) beats the X holders (t), so it wins and
 *       overwrites index i: an applied entry is lost.</li>
 * </ol>
 *
 * With the correct rule, step 3 cannot commit X before L3's no-op is on a
 * majority, which then stops L2 from winning.
 */
class Figure8Test {

    @Test
    void correctCommitRuleIsSafe() {
        for (long seed = 1; seed <= 30; seed++) {
            Run r = scenario(seed, false);
            assertTrue(r.violations.isEmpty(), "seed " + seed + ": " + r.violations);
        }
    }

    @Test
    void countingOldTermReplicasLosesACommittedEntry() {
        int caught = 0, reached = 0;
        for (long seed = 1; seed <= 30; seed++) {
            Run r = scenario(seed, true);
            if (r.reachedStep3) reached++;
            if (!r.violations.isEmpty()) caught++;
        }
        assertTrue(reached > 0, "scenario reached the dangerous step");
        assertTrue(caught > 0, "Figure 8 bug detected in " + caught + "/30 seeds");
        System.out.println("Figure 8 bug caught in " + caught + "/30 scripted seeds (" + reached + " reached step 3)");
    }

    record Run(List<String> violations, boolean reachedStep3) {}

    private static Run scenario(long seed, boolean bug) {
        RaftConfig cfg = SimCluster.defaultConfig(5);
        cfg.preVote = false;
        cfg.checkQuorum = false;
        cfg.maxEntriesPerAppend = 1;
        cfg.snapshotThresholdBytes = 0;
        cfg.bugs.commitOldTermByCount = bug;
        SimCluster c = new SimCluster(5, seed, cfg, false);
        c.startAll();
        int l1 = c.awaitLeader(2000);
        assertTrue(l1 >= 0);
        c.runFor(200);
        int f = (l1 + 1) % 5;
        List<Integer> others = new ArrayList<>();
        for (int i = 0; i < 5; i++) if (i != l1 && i != f) others.add(i);

        // Step 1: X reaches only L1 and F.
        c.net.partition(new int[]{l1, f}, others.stream().mapToInt(Integer::intValue).toArray());
        long[] xIndex = {-1};
        long[] xTerm = {-1};
        c.node(l1).raft().propose(Commands.put("x", "X").toByteString(), p -> {
            xIndex[0] = p.index();
            xTerm[0] = p.term();
        });
        c.runFor(50);
        assertTrue(xIndex[0] > 0);

        // Step 2: the other three elect L2; L2's entries go nowhere.
        int[] l2 = {-1};
        boolean[] phase2 = {true};
        for (int o : others) {
            c.node(o).raft().addListener(new RaftNode.Listener() {
                @Override
                public void onRoleChange(int id, RaftNode.Role role, long term, int leader) {
                    if (phase2[0] && role == RaftNode.Role.LEADER && l2[0] < 0) {
                        l2[0] = id;
                        for (int k = 0; k < 5; k++) c.net.setLinkBlocked(id, k, true);
                    }
                }
            });
        }
        c.sched.runWhile(() -> l2[0] < 0, c.now() + 3000);
        phase2[0] = false;
        if (l2[0] < 0) return new Run(c.violations(), false);
        c.runFor(20);
        long l2Term = c.node(l2[0]).raft().status().term();
        assertEquals(l2Term, c.node(l2[0]).raft().logStore().term(xIndex[0]), "L2's no-op sits at X's index");

        // Step 3: cut L2 off; L1/F's side elects L3, which replicates X.
        c.net.heal();
        List<Integer> rest = new ArrayList<>();
        for (int i = 0; i < 5; i++) if (i != l2[0]) rest.add(i);
        c.net.partition(new int[]{l2[0]}, rest.stream().mapToInt(Integer::intValue).toArray());
        boolean[] reached = {false};
        int[] l3 = {-1};
        for (int i : rest) {
            int node = i;
            c.node(i).applier().addListener((LogEntry e, Object result) -> {
                if (!reached[0] && e.getIndex() == xIndex[0] && e.getTerm() == xTerm[0]
                        && c.node(node).raft().status().role() == RaftNode.Role.LEADER) {
                    // L3 just applied X: isolate it before anything else leaves it
                    reached[0] = true;
                    l3[0] = node;
                    List<Integer> others3 = new ArrayList<>();
                    for (int k = 0; k < 5; k++) if (k != node) others3.add(k);
                    c.net.partition(new int[]{node}, others3.stream().mapToInt(Integer::intValue).toArray());
                }
            });
        }
        c.sched.runWhile(() -> !reached[0], c.now() + 3000);

        // Step 4: L2 is back with everyone except L3.
        List<String> v = new ArrayList<>();
        try {
            c.runFor(3000);
            c.net.heal();
            c.runFor(3000);
        } catch (IllegalStateException e) {
            v.add("assertion: " + e.getMessage()); // L3 told to overwrite an entry it already committed
        }
        v.addAll(c.violations());
        return new Run(v, reached[0]);
    }
}
