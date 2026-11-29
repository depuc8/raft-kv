package raftkv.transport.sim;

import raftkv.proto.RaftMessage;
import raftkv.transport.Transport;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;

/**
 * In-memory network for simulated clusters. Every message gets a random delay
 * (which also reorders messages), may be dropped, and is blocked while sender
 * and receiver sit in different partitions. All randomness comes from one
 * seeded {@link Random}, so the same seed replays the exact same message order.
 *
 * <p>Addresses are ints: Raft nodes use their node id, simulated clients use
 * ids of their own. Payloads are arbitrary objects.
 */
public final class SimNetwork {

    private final SimScheduler sched;
    private final Random rnd;
    private final Map<Integer, Consumer<Object>> receivers = new HashMap<>();
    private final Map<Integer, SimScheduler.Actor> actors = new HashMap<>();
    private final Map<Integer, Integer> partitionOf = new HashMap<>();
    private final Map<Long, Boolean> blockedLinks = new HashMap<>();
    private final Map<Integer, Consumer<Object>> otherHandlers = new HashMap<>();

    private double dropRate;
    private long minDelay = 1;
    private long maxDelay = 5;
    private double longDelayRate;
    private long longDelayMax = 100;

    private long sent;
    private long delivered;
    private long dropped;
    private long traceHash = 17;
    private StringBuilder trace;

    public SimNetwork(SimScheduler sched, long seed) {
        this.sched = sched;
        this.rnd = new Random(seed);
    }

    // ---- configuration --------------------------------------------------

    public SimNetwork dropRate(double p) {
        this.dropRate = p;
        return this;
    }

    public SimNetwork delay(long min, long max) {
        this.minDelay = min;
        this.maxDelay = max;
        return this;
    }

    /** With probability {@code p} a message is delayed up to {@code max} ms (heavy reordering). */
    public SimNetwork longDelays(double p, long max) {
        this.longDelayRate = p;
        this.longDelayMax = max;
        return this;
    }

    public double dropRate() {
        return dropRate;
    }

    /** Record a human-readable log of every delivery (for replay tests and debugging). */
    public SimNetwork recordTrace() {
        trace = new StringBuilder();
        return this;
    }

    // ---- topology -------------------------------------------------------

    /**
     * Attach {@code address}: deliveries run as events of {@code actor}, so a
     * crashed (killed) actor silently receives nothing.
     */
    public void register(int address, SimScheduler.Actor actor, Consumer<Object> receiver) {
        receivers.put(address, receiver);
        actors.put(address, actor);
    }

    /** Handler for non-Raft payloads (client requests) arriving at a node's transport address. */
    public void onOther(int address, Consumer<Object> handler) {
        otherHandlers.put(address, handler);
    }

    /** Split addresses into groups that cannot talk to each other; unlisted addresses reach every group. */
    public void partition(int[]... groups) {
        partitionOf.clear();
        for (int g = 0; g < groups.length; g++) {
            for (int a : groups[g]) {
                partitionOf.put(a, g + 1);
            }
        }
    }

    /** Block or unblock the one-way link from -> to. */
    public void setLinkBlocked(int from, int to, boolean blocked) {
        long k = ((long) from << 32) | (to & 0xffffffffL);
        if (blocked) {
            blockedLinks.put(k, true);
        } else {
            blockedLinks.remove(k);
        }
    }

    public void heal() {
        partitionOf.clear();
        blockedLinks.clear();
    }

    public boolean connected(int from, int to) {
        if (blockedLinks.containsKey(((long) from << 32) | (to & 0xffffffffL))) {
            return false;
        }
        Integer a = partitionOf.get(from), b = partitionOf.get(to);
        return a == null || b == null || a.equals(b); // unlisted addresses (clients) reach everyone
    }

    // ---- sending --------------------------------------------------------

    public void send(int from, int to, Object payload) {
        sent++;
        if (!connected(from, to) || rnd.nextDouble() < dropRate) {
            dropped++;
            return;
        }
        long delay = minDelay + (maxDelay > minDelay ? rnd.nextLong(maxDelay - minDelay + 1) : 0);
        if (longDelayRate > 0 && rnd.nextDouble() < longDelayRate) {
            delay += rnd.nextLong(longDelayMax + 1);
        }
        sched.at(delay, () -> deliver(from, to, payload));
    }

    private void deliver(int from, int to, Object payload) {
        Consumer<Object> r = receivers.get(to);
        SimScheduler.Actor actor = actors.get(to);
        if (r == null || actor == null || !actor.alive() || !connected(from, to)) {
            dropped++;
            return;
        }
        delivered++;
        traceHash = traceHash * 31 + sched.now();
        traceHash = traceHash * 31 + from;
        traceHash = traceHash * 31 + to;
        traceHash = traceHash * 31 + stableHash(payload);
        if (trace != null) {
            trace.append(sched.now()).append(' ').append(from).append("->").append(to).append(' ')
                    .append(describe(payload)).append('\n');
        }
        actor.execute(() -> r.accept(payload));
    }

    /** Identity-free hash (protobuf hashCode mixes in descriptor identity). */
    private static int stableHash(Object p) {
        if (p instanceof com.google.protobuf.MessageLite m) {
            return Arrays.hashCode(m.toByteArray());
        }
        return p.toString().hashCode();
    }

    private static String describe(Object p) {
        if (p instanceof RaftMessage m) {
            return m.getBodyCase() + " t" + m.getTerm();
        }
        return p.getClass().getSimpleName();
    }

    /** A Raft {@link Transport} for node {@code id} backed by this network. */
    public Transport transport(int id, SimScheduler.Actor actor) {
        return new Transport() {
            @Override
            public void start(Consumer<RaftMessage> receiver) {
                register(id, actor, o -> {
                    if (o instanceof RaftMessage m) {
                        receiver.accept(m);
                    } else {
                        Consumer<Object> h = otherHandlers.get(id);
                        if (h != null) {
                            h.accept(o);
                        }
                    }
                });
            }

            @Override
            public void send(RaftMessage msg) {
                if (actor.alive()) {
                    SimNetwork.this.send(id, msg.getTo(), msg);
                }
            }

            @Override
            public void close() {}
        };
    }

    // ---- stats ----------------------------------------------------------

    public long sent() {
        return sent;
    }

    public long delivered() {
        return delivered;
    }

    public long dropped() {
        return dropped;
    }

    /** Hash over (time, from, to, payload) of every delivery, in order. */
    public long traceHash() {
        return traceHash;
    }

    public String trace() {
        return trace == null ? "" : trace.toString();
    }

    @Override
    public String toString() {
        return "SimNetwork{sent=" + sent + ", delivered=" + delivered + ", dropped=" + dropped
                + ", drop=" + dropRate + ", partitions=" + partitionOf + ", blocked=" + Arrays.toString(blockedLinks.keySet().toArray()) + '}';
    }
}
