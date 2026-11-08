package raftkv.harness;

import raftkv.kv.KvNode;
import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.LogEntry;
import raftkv.raft.Applier;
import raftkv.raft.RaftConfig;
import raftkv.raft.RaftNode;
import raftkv.storage.MemoryStorage;
import raftkv.transport.sim.SimNetwork;
import raftkv.transport.sim.SimScheduler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * A whole cluster in one thread and virtual time: nodes, simulated network,
 * crashable storage. Continuously checks two safety invariants:
 * <ul>
 *   <li>Election safety: at most one leader per term.</li>
 *   <li>State machine safety / log matching: every node applies the same entry
 *       at each index.</li>
 * </ul>
 */
public final class SimCluster {

    /** Client request / reply as carried by the simulated network. */
    public record ClientRequest(int replyTo, long reqId, KvRequest request) {}

    public record ClientReply(int from, long reqId, KvResponse response) {}

    public final SimScheduler sched = new SimScheduler();
    public final SimNetwork net;
    private final long seed;
    private final RaftConfig template;
    private final int n;
    private final MemoryStorage[] storage;
    private final KvNode[] nodes;
    private final SimScheduler.Actor[] raftActors;
    private final SimScheduler.Actor[] applyActors;
    private final int[] incarnation;
    private final boolean readIndex;
    private long requestTimeoutMs = KvNode.DEFAULT_REQUEST_TIMEOUT_MS;

    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    private final TreeMap<Long, LogEntry> appliedAt = new TreeMap<>();
    private final List<String> violations = new ArrayList<>();
    private final List<Consumer<String>> eventLog = new ArrayList<>();
    private long maxTerm;

    public SimCluster(int n, long seed, RaftConfig template, boolean readIndex) {
        this.n = n;
        this.seed = seed;
        this.template = template;
        this.readIndex = readIndex;
        this.net = new SimNetwork(sched, seed * 0x9E3779B97F4A7C15L + 1);
        storage = new MemoryStorage[n];
        nodes = new KvNode[n];
        raftActors = new SimScheduler.Actor[n];
        applyActors = new SimScheduler.Actor[n];
        incarnation = new int[n];
        for (int i = 0; i < n; i++) {
            storage[i] = new MemoryStorage();
            if (template.bugs.skipFsync) {
                storage[i].setSyncEnabled(false);
            }
        }
    }

    public static RaftConfig defaultConfig(int n) {
        RaftConfig c = new RaftConfig();
        List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            ids.add(i);
        }
        c.members = ids;
        c.snapshotThresholdBytes = 16 * 1024;
        return c;
    }

    public SimCluster requestTimeout(long ms) {
        this.requestTimeoutMs = ms;
        return this;
    }

    public void startAll() {
        for (int i = 0; i < n; i++) {
            boot(i);
        }
    }

    private void boot(int i) {
        int inc = ++incarnation[i];
        RaftConfig c = template.copy();
        c.id = i;
        c.seed = seed * 1_000_003L + i * 7919L + inc * 104_729L;
        raftActors[i] = sched.newActor("n" + i + ".raft#" + inc);
        applyActors[i] = sched.newActor("n" + i + ".apply#" + inc);
        KvNode node = new KvNode(c, raftActors[i], applyActors[i], net.transport(i, raftActors[i]),
                storage[i].open(), requestTimeoutMs, readIndex);
        node.raft().addListener(new RaftNode.Listener() {
            @Override
            public void onRoleChange(int nodeId, RaftNode.Role role, long term, int leaderId) {
                maxTerm = Math.max(maxTerm, term);
                if (role == RaftNode.Role.LEADER) {
                    Integer prev = leaderOfTerm.putIfAbsent(term, nodeId);
                    if (prev != null && prev != nodeId) {
                        violation("election safety: nodes " + prev + " and " + nodeId + " both lead term " + term);
                    }
                    log("n" + nodeId + " leader of term " + term);
                }
            }
        });
        node.applier().addListener(new Applier.Listener() {
            @Override
            public void onApplied(LogEntry entry, Object result) {
                LogEntry prev = appliedAt.putIfAbsent(entry.getIndex(), entry);
                if (prev != null && !prev.equals(entry)) {
                    violation("state machine safety: index " + entry.getIndex() + " applied as term "
                            + prev.getTerm() + " and term " + entry.getTerm() + " (node " + i + ")");
                }
            }
        });
        // client requests share the node's address with Raft traffic; replies go back over the network
        SimScheduler.Actor actor = raftActors[i];
        net.onOther(i, payload -> {
            if (payload instanceof ClientRequest req) {
                node.executor().execute(req.request()).thenAccept(resp -> {
                    if (actor.alive()) {
                        net.send(i, req.replyTo(), new ClientReply(i, req.reqId(), resp));
                    }
                });
            }
        });
        nodes[i] = node;
        node.start();
    }

    public void crash(int i) {
        if (!alive(i)) {
            return;
        }
        raftActors[i].kill();
        applyActors[i].kill();
        storage[i].crash();
        log("crash n" + i);
    }

    public void restart(int i) {
        if (alive(i)) {
            return;
        }
        boot(i);
        log("restart n" + i);
    }

    public boolean alive(int i) {
        return raftActors[i] != null && raftActors[i].alive();
    }

    public int size() {
        return n;
    }

    public KvNode node(int i) {
        return nodes[i];
    }

    public MemoryStorage storage(int i) {
        return storage[i];
    }

    /** The live leader with the highest term, or -1. */
    public int leader() {
        int best = -1;
        long bestTerm = -1;
        for (int i = 0; i < n; i++) {
            if (!alive(i)) {
                continue;
            }
            RaftNode.Status s = nodes[i].raft().status();
            if (s.role() == RaftNode.Role.LEADER && s.term() > bestTerm) {
                best = i;
                bestTerm = s.term();
            }
        }
        return best;
    }

    /** Run until some live node in the majority side leads, or the deadline passes. Returns the leader or -1. */
    public int awaitLeader(long withinMs) {
        long until = sched.now() + withinMs;
        sched.runWhile(() -> stableLeader() < 0, until);
        return stableLeader();
    }

    /** A leader that a majority of live, connected nodes currently follow. */
    public int stableLeader() {
        int l = leader();
        if (l < 0) {
            return -1;
        }
        long term = nodes[l].raft().status().term();
        int followers = 0;
        for (int i = 0; i < n; i++) {
            if (alive(i) && net.connected(l, i) && net.connected(i, l)) {
                RaftNode.Status s = nodes[i].raft().status();
                if (s.term() == term && s.leaderId() == l) {
                    followers++;
                }
            }
        }
        return followers >= n / 2 + 1 ? l : -1;
    }

    public void runFor(long ms) {
        sched.runUntil(sched.now() + ms);
    }

    public long now() {
        return sched.now();
    }

    void violation(String v) {
        violations.add("t=" + sched.now() + " " + v);
        log("VIOLATION " + v);
    }

    public List<String> violations() {
        return violations;
    }

    public Map<Long, Integer> leadersByTerm() {
        return leaderOfTerm;
    }

    public long maxTerm() {
        return maxTerm;
    }

    public int appliedCount() {
        return appliedAt.size();
    }

    public void onEvent(Consumer<String> sink) {
        eventLog.add(sink);
    }

    void log(String s) {
        for (Consumer<String> c : eventLog) {
            c.accept(sched.now() + " " + s);
        }
    }

    /**
     * After a run: every pair of nodes agrees on every committed index both
     * still hold in their logs (Log Matching), and applied state is identical
     * once the cluster has caught up.
     */
    public void checkLogMatching() {
        for (int a = 0; a < n; a++) {
            for (int b = a + 1; b < n; b++) {
                if (!alive(a) || !alive(b)) {
                    continue;
                }
                var la = nodes[a].raft().logStore();
                var lb = nodes[b].raft().logStore();
                long hi = Math.min(nodes[a].raft().commitIndexUnsafe(), nodes[b].raft().commitIndexUnsafe());
                long lo = Math.max(la.firstIndex(), lb.firstIndex());
                for (long i = lo; i <= hi && i <= la.lastIndex() && i <= lb.lastIndex(); i++) {
                    if (!la.entry(i).equals(lb.entry(i))) {
                        violation("log matching: nodes " + a + " and " + b + " differ at committed index " + i);
                        return;
                    }
                }
            }
        }
    }
}
