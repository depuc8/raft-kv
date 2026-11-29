package raftkv.harness;

import raftkv.kv.Commands;
import raftkv.proto.Command;
import raftkv.proto.CommandResult;
import raftkv.raft.Bugs;
import raftkv.raft.RaftConfig;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/**
 * One randomized fault-injection run (one seed = one run):
 * <ol>
 *   <li>start a cluster on the simulated network,</li>
 *   <li>run concurrent clients doing get/put/delete/CAS on a few keys,</li>
 *   <li>meanwhile a nemesis partitions (including a minority leader), crashes
 *       and restarts nodes, and turns on 10-20% message loss with delays and reordering,</li>
 *   <li>heal everything and let clients finish,</li>
 *   <li>return the history (for the linearizability checker) plus any
 *       violation of the invariants checked inside the simulation.</li>
 * </ol>
 */
public final class FuzzRun {

    public static final class Options {
        public int nodes = 5;
        public int clients = 8;
        public int keys = 5;
        public long faultMs = 15_000;
        public long tailMs = 3_000;
        public long minFaultGapMs = 200;
        public long maxFaultGapMs = 1_200;
        public Boolean readIndex; // null = decided by seed
        public Bugs bugs = Bugs.none();
        /** For the stale-read bug test: leader does not step down when cut off. */
        public boolean disableCheckQuorum;
    }

    public record Result(long seed, History history, List<String> violations, String stats, String trace,
                         int crashes, int partitions, long terms) {
        public boolean safe() {
            return violations.isEmpty();
        }
    }

    private final long seed;
    private final Options opt;
    private final Random rnd;
    private final SimCluster cluster;
    private final History history = new History();
    private final List<SimClient> clients = new ArrayList<>();
    private final Map<Integer, Map<String, String>> lastSeen = new HashMap<>();
    private final StringBuilder trace = new StringBuilder();
    private boolean faultsOn = true;
    private boolean stopClients;
    private int crashes;
    private int partitions;
    private int ops;

    public FuzzRun(long seed, Options opt) {
        this.seed = seed;
        this.opt = opt;
        this.rnd = new Random(seed);
        RaftConfig cfg = SimCluster.defaultConfig(opt.nodes);
        cfg.bugs = opt.bugs;
        cfg.snapshotThresholdBytes = 8 * 1024 + rnd.nextInt(16 * 1024);
        cfg.maxEntriesPerAppend = rnd.nextBoolean() ? 64 : 1 + rnd.nextInt(4);
        if (opt.disableCheckQuorum) {
            cfg.checkQuorum = false;
        }
        boolean readIndex = opt.readIndex != null ? opt.readIndex : rnd.nextBoolean();
        cluster = new SimCluster(opt.nodes, seed, cfg, readIndex);
        cluster.net.delay(1, 10);
        cluster.onEvent(e -> trace.append(e).append('\n'));
        for (int i = 0; i < opt.clients; i++) {
            SimClient c = new SimClient(cluster, 1000 + i, i + 1, seed * 31 + i)
                    .timeouts(300, 3000).useReadIndex(readIndex);
            clients.add(c);
            lastSeen.put(i, new HashMap<>());
        }
    }

    public Result run() {
        try {
            return runUnchecked();
        } catch (RuntimeException e) {
            // a node's internal safety assertion fired (e.g. asked to overwrite a committed entry)
            // or its state became impossible; either way the run is unsafe
            cluster.violation("node failure: " + e);
            return new Result(seed, history, cluster.violations(), "seed=" + seed + " aborted at t=" + cluster.now(),
                    trace.toString(), crashes, partitions, cluster.maxTerm());
        }
    }

    private Result runUnchecked() {
        cluster.startAll();
        for (int i = 0; i < clients.size(); i++) {
            int ci = i;
            cluster.sched.at(rnd.nextInt(50), () -> nextOp(ci));
        }
        cluster.sched.at(300 + rnd.nextInt(500), this::nemesis);
        cluster.sched.runUntil(opt.faultMs);

        // heal everything, bring every node back
        faultsOn = false;
        cluster.net.heal();
        cluster.net.dropRate(0).longDelays(0, 0);
        for (int i = 0; i < opt.nodes; i++) {
            cluster.restart(i);
        }
        log("heal all");
        cluster.sched.runUntil(opt.faultMs + opt.tailMs);
        stopClients = true;
        // let in-flight operations finish (they give up after their deadline)
        cluster.sched.runWhile(() -> clients.stream().anyMatch(SimClient::busy), cluster.now() + 10_000);
        cluster.runFor(2_000);

        cluster.checkLogMatching();
        checkConvergence();
        String stats = String.format("seed=%d ops=%d unknown=%d maxTerm=%d crashes=%d partitions=%d applied=%d "
                        + "msgs=%d dropped=%d events=%d",
                seed, ops, history.countUnknown(), cluster.maxTerm(), crashes, partitions,
                cluster.appliedCount(), cluster.net.sent(), cluster.net.dropped(), cluster.sched.eventsExecuted());
        return new Result(seed, history, cluster.violations(), stats, trace.toString(), crashes, partitions,
                cluster.maxTerm());
    }

    /** After healing and quiescing, every replica holds the same data. */
    private void checkConvergence() {
        TreeMap<String, String> ref = null;
        int refNode = -1;
        for (int i = 0; i < opt.nodes; i++) {
            if (!cluster.alive(i)) {
                continue;
            }
            TreeMap<String, String> s = cluster.node(i).stateMachine().dump();
            if (ref == null) {
                ref = s;
                refNode = i;
            } else if (!ref.equals(s)
                    && cluster.node(i).raft().status().lastApplied() == cluster.node(refNode).raft().status().lastApplied()) {
                cluster.violation("convergence: nodes " + refNode + " and " + i + " differ at the same applied index");
            }
        }
    }

    // ---- workload ---------------------------------------------------------

    private void nextOp(int ci) {
        if (stopClients) {
            return;
        }
        SimClient client = clients.get(ci);
        Command cmd = randomCommand(ci);
        History.Op op = history.invoke(ci, cmd);
        ops++;
        client.submit(cmd, outcome -> {
            if (outcome.known()) {
                history.complete(op, outcome.result());
                remember(ci, cmd, outcome.result());
            } else {
                history.timeout(op);
            }
            cluster.sched.at(rnd.nextInt(30), () -> nextOp(ci));
        });
    }

    private Command randomCommand(int ci) {
        String key = "k" + rnd.nextInt(opt.keys);
        int r = rnd.nextInt(100);
        if (r < 40) {
            return Commands.get(key);
        }
        String value = "c" + ci + "-" + ops;
        if (r < 65) {
            return Commands.put(key, value);
        }
        if (r < 90) {
            String seen = lastSeen.get(ci).get(key);
            boolean absent = seen == null || rnd.nextInt(5) == 0;
            return Commands.cas(key, absent ? null : seen, value);
        }
        return Commands.delete(key);
    }

    private void remember(int ci, Command cmd, CommandResult r) {
        Map<String, String> seen = lastSeen.get(ci);
        switch (cmd.getOp()) {
            case GET -> {
                if (r.getFound()) seen.put(cmd.getKey(), r.getValue());
                else seen.remove(cmd.getKey());
            }
            case PUT -> seen.put(cmd.getKey(), cmd.getValue());
            case CAS -> {
                if (r.getOk()) seen.put(cmd.getKey(), cmd.getValue());
            }
            case DELETE -> seen.remove(cmd.getKey());
            default -> { }
        }
    }

    // ---- nemesis ----------------------------------------------------------

    private void nemesis() {
        if (!faultsOn) {
            return;
        }
        int n = opt.nodes;
        int r = rnd.nextInt(100);
        if (r < 20) {
            // random minority / majority split
            List<Integer> ids = shuffled(n);
            int k = 1 + rnd.nextInt((n - 1) / 2);
            cluster.net.partition(toArray(ids.subList(0, k)), toArray(ids.subList(k, n)));
            partitions++;
            log("partition " + ids.subList(0, k) + " | " + ids.subList(k, n));
        } else if (r < 35) {
            // cut the leader off into a minority
            int l = cluster.leader();
            if (l >= 0) {
                List<Integer> rest = shuffled(n);
                rest.remove(Integer.valueOf(l));
                int extra = rnd.nextInt((n - 1) / 2);
                List<Integer> minority = new ArrayList<>(rest.subList(0, extra));
                minority.add(l);
                cluster.net.partition(toArray(minority), toArray(rest.subList(extra, rest.size())));
                partitions++;
                log("isolate leader " + minority + " | " + rest.subList(extra, rest.size()));
            }
        } else if (r < 55) {
            int victim = rnd.nextInt(10) < 3 && cluster.leader() >= 0 ? cluster.leader() : rnd.nextInt(n);
            if (cluster.alive(victim) && deadCount() < (n - 1) / 2 + 1) {
                cluster.crash(victim);
                crashes++;
                long down = 50 + rnd.nextInt(2000);
                cluster.sched.at(down, () -> {
                    if (faultsOn) cluster.restart(victim);
                });
            }
        } else if (r < 70) {
            double loss = 0.10 + rnd.nextDouble() * 0.10;
            cluster.net.dropRate(loss).longDelays(0.05, 200);
            log(String.format("message loss %.0f%% + long delays", loss * 100));
        } else if (r < 80) {
            cluster.net.dropRate(0).longDelays(0, 0);
            log("network reliable");
        } else if (r < 85) {
            // one-way link failures
            int a = rnd.nextInt(n), b = rnd.nextInt(n);
            if (a != b) {
                cluster.net.setLinkBlocked(a, b, true);
                log("block link " + a + " -> " + b);
            }
        } else {
            cluster.net.heal();
            log("heal partitions");
        }
        long gap = opt.minFaultGapMs + rnd.nextLong(opt.maxFaultGapMs - opt.minFaultGapMs + 1);
        cluster.sched.at(gap, this::nemesis);
    }

    private int deadCount() {
        int d = 0;
        for (int i = 0; i < opt.nodes; i++) {
            if (!cluster.alive(i)) d++;
        }
        return d;
    }

    private List<Integer> shuffled(int n) {
        List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < n; i++) ids.add(i);
        java.util.Collections.shuffle(ids, rnd);
        return ids;
    }

    private static int[] toArray(List<Integer> l) {
        return l.stream().mapToInt(Integer::intValue).toArray();
    }

    private void log(String s) {
        trace.append(cluster.now()).append(" nemesis: ").append(s).append('\n');
    }
}
