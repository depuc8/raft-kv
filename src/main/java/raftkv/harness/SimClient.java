package raftkv.harness;

import raftkv.proto.Command;
import raftkv.proto.CommandResult;
import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.Status;
import raftkv.raft.EventLoop;
import raftkv.transport.sim.SimScheduler;

import java.util.Random;
import java.util.function.Consumer;

/**
 * A client living in the simulation, with the same retry behaviour as
 * {@link raftkv.client.KvClient}: follow NOT_LEADER hints, rotate through nodes
 * on timeout, and keep the same (clientId, seq) for every retry of one
 * operation. After {@code opDeadlineMs} it gives up and reports the outcome as
 * unknown (the write may or may not have happened).
 */
public final class SimClient {

    /** Outcome of one operation; {@code result == null} means unknown (timed out). */
    public record Outcome(CommandResult result, int attempts) {
        public boolean known() {
            return result != null;
        }
    }

    private final SimCluster cluster;
    private final int address;
    private final long clientId;
    private final SimScheduler.Actor actor;
    private final Random rnd;
    private long seq;
    private long reqIds;
    private int target;
    private long attemptTimeoutMs = 400;
    private long opDeadlineMs = 4000;
    private boolean readIndex;

    // in-flight op
    private Command current;
    private Consumer<Outcome> done;
    private long currentReq;
    private long opStart;
    private int attempts;
    private EventLoop.Cancellable attemptTimer;

    public SimClient(SimCluster cluster, int address, long clientId, long seed) {
        this.cluster = cluster;
        this.address = address;
        this.clientId = clientId;
        this.rnd = new Random(seed);
        this.actor = cluster.sched.newActor("client" + clientId);
        this.target = rnd.nextInt(cluster.size());
        cluster.net.register(address, actor, this::onMessage);
    }

    public SimClient timeouts(long attemptMs, long opDeadlineMs) {
        this.attemptTimeoutMs = attemptMs;
        this.opDeadlineMs = opDeadlineMs;
        return this;
    }

    public SimClient useReadIndex(boolean on) {
        this.readIndex = on;
        return this;
    }

    public int address() {
        return address;
    }

    public long clientId() {
        return clientId;
    }

    public boolean busy() {
        return current != null;
    }

    /** Start an operation; {@code onDone} runs in the simulation when it finishes. */
    public void submit(Command cmd, Consumer<Outcome> onDone) {
        if (current != null) {
            throw new IllegalStateException("client " + clientId + " already has an operation in flight");
        }
        current = cmd.toBuilder().setClientId(clientId).setSeq(++seq).build();
        done = onDone;
        opStart = cluster.sched.now();
        attempts = 0;
        actor.execute(this::attempt);
    }

    private void attempt() {
        if (current == null) {
            return;
        }
        if (cluster.sched.now() - opStart >= opDeadlineMs) {
            finish(null);
            return;
        }
        attempts++;
        currentReq = ++reqIds;
        cluster.net.send(address, target, new SimCluster.ClientRequest(address, currentReq,
                KvRequest.newBuilder().setCommand(current).setAllowReadIndex(readIndex).build()));
        long req = currentReq;
        attemptTimer = actor.schedule(attemptTimeoutMs, () -> {
            if (current != null && currentReq == req) {
                target = (target + 1) % cluster.size();
                attempt();
            }
        });
    }

    private void onMessage(Object payload) {
        if (!(payload instanceof SimCluster.ClientReply reply) || current == null || reply.reqId() != currentReq) {
            return; // late reply to an older attempt
        }
        attemptTimer.cancel();
        KvResponse r = reply.response();
        if (r.getStatus() == Status.OK) {
            finish(r.getResult());
            return;
        }
        if (r.getStatus() == Status.NOT_LEADER && r.getLeaderHint() >= 0 && r.getLeaderHint() != reply.from()) {
            target = r.getLeaderHint();
            actor.execute(this::attempt);
        } else {
            // no hint (election in progress) or server-side timeout: back off, try another node
            target = (target + 1 + rnd.nextInt(cluster.size() - 1 == 0 ? 1 : cluster.size() - 1)) % cluster.size();
            actor.schedule(10 + rnd.nextInt(40), this::attempt);
        }
    }

    private void finish(CommandResult result) {
        Consumer<Outcome> cb = done;
        int n = attempts;
        current = null;
        done = null;
        currentReq = -1;
        cb.accept(new Outcome(result, n));
    }

    /** Test helper: run the simulation until {@code cmd} completes. */
    public Outcome call(Command cmd) {
        Outcome[] out = new Outcome[1];
        submit(cmd, o -> out[0] = o);
        cluster.sched.runWhile(() -> out[0] == null, cluster.sched.now() + opDeadlineMs + attemptTimeoutMs * 2);
        if (out[0] == null) {
            throw new IllegalStateException("operation did not finish");
        }
        return out[0];
    }
}
