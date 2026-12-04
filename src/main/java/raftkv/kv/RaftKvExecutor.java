package raftkv.kv;

import raftkv.proto.Command;
import raftkv.proto.CommandResult;
import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.LogEntry;
import raftkv.proto.Status;
import raftkv.raft.Applier;
import raftkv.raft.EventLoop;
import raftkv.raft.RaftNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Runs client commands through Raft. Writes (and, by default, reads) are
 * proposed to the log; the future completes when the applier applies the
 * entry. A request whose log slot ends up holding a different term's entry, or
 * whose leader steps down, gets NOT_LEADER and the client retries with the same
 * (clientId, seq), which the session table dedupes.
 */
public final class RaftKvExecutor implements CommandExecutor, Applier.Listener, RaftNode.Listener {

    private record Pending(long term, CompletableFuture<KvResponse> future) {}

    private record InFlight(long seq, CompletableFuture<KvResponse> future) {}

    private final RaftNode raft;
    private final Applier applier;
    private final KvStateMachine sm;
    private final EventLoop timerLoop;
    private final long timeoutMs;
    private final boolean readIndexEnabled;
    private final boolean staleLocalReads;
    private final Map<Long, Pending> pending = new ConcurrentHashMap<>();
    /** Latest proposed (and not yet answered) command per client session. */
    private final Map<Long, InFlight> inFlight = new ConcurrentHashMap<>();

    public RaftKvExecutor(RaftNode raft, Applier applier, KvStateMachine sm, EventLoop timerLoop,
                          long timeoutMs, boolean readIndexEnabled) {
        this.raft = raft;
        this.applier = applier;
        this.sm = sm;
        this.timerLoop = timerLoop;
        this.timeoutMs = timeoutMs;
        this.readIndexEnabled = readIndexEnabled;
        this.staleLocalReads = raft.config().bugs.staleLocalReads;
        applier.addListener(this);
        raft.addListener(this);
    }

    @Override
    public CompletableFuture<KvResponse> execute(KvRequest request) {
        CompletableFuture<KvResponse> f = new CompletableFuture<>();
        timerLoop.schedule(timeoutMs, () -> f.complete(resp(Status.TIMEOUT, null)));
        Command cmd = request.getCommand();
        if (Commands.isRead(cmd) && staleLocalReads) {
            // BUG (injected): trust our own belief that we lead and read local state.
            if (raft.status().role() == RaftNode.Role.LEADER) {
                applier.runNow(() -> f.complete(ok(sm.read(cmd))));
            } else {
                f.complete(notLeader());
            }
            return f;
        }
        if (Commands.isRead(cmd) && readIndexEnabled && request.getAllowReadIndex()) {
            raft.readIndex(index -> {
                if (index < 0) {
                    f.complete(notLeader());
                } else {
                    applier.runWhenApplied(index, () -> f.complete(ok(sm.read(cmd))));
                }
            });
            return f;
        }
        if (cmd.getClientId() != 0 && cmd.getSeq() > 0) {
            // A retry of a command we are still replicating joins the original instead of
            // appending another copy: without this, client timeouts under overload turn into
            // a retry storm that fills the log with duplicates (they would be deduped on apply,
            // but each still costs a log entry and an fsync).
            InFlight mine = new InFlight(cmd.getSeq(), f);
            InFlight prev = inFlight.merge(cmd.getClientId(), mine,
                    (old, nu) -> old.seq == nu.seq && !old.future.isDone() ? old : nu);
            if (prev != mine) {
                return prev.future;
            }
            f.whenComplete((r, e) -> inFlight.remove(cmd.getClientId(), mine));
        }
        raft.propose(cmd.toByteString(), p -> {
            if (!p.accepted()) {
                f.complete(notLeader());
                return;
            }
            pending.put(p.index(), new Pending(p.term(), f));
            f.whenComplete((r, e) -> pending.remove(p.index(), new Pending(p.term(), f)));
        });
        return f;
    }

    @Override
    public void onApplied(LogEntry entry, Object result) {
        Pending p = pending.remove(entry.getIndex());
        if (p == null) {
            return;
        }
        if (p.term == entry.getTerm()) {
            p.future.complete(ok((CommandResult) result));
        } else {
            p.future.complete(notLeader()); // our entry was overwritten by another leader
        }
    }

    @Override
    public void onRoleChange(int nodeId, RaftNode.Role role, long term, int leaderId) {
        if (role != RaftNode.Role.LEADER && !pending.isEmpty()) {
            List<Pending> all = new ArrayList<>(pending.values());
            pending.clear();
            KvResponse r = resp(Status.NOT_LEADER, null).toBuilder().setLeaderHint(leaderId).build();
            all.forEach(p -> p.future.complete(r));
        }
    }

    private KvResponse ok(CommandResult r) {
        return resp(Status.OK, r);
    }

    private KvResponse notLeader() {
        return resp(Status.NOT_LEADER, null);
    }

    private KvResponse resp(Status s, CommandResult r) {
        KvResponse.Builder b = KvResponse.newBuilder().setStatus(s);
        RaftNode.Status st = raft.status();
        b.setLeaderHint(st == null ? -1 : st.leaderId());
        if (r != null) {
            b.setResult(r);
        }
        return b.build();
    }

    public int pendingCount() {
        return pending.size();
    }
}
