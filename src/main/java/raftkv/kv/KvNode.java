package raftkv.kv;

import raftkv.raft.Applier;
import raftkv.raft.EventLoop;
import raftkv.raft.RaftConfig;
import raftkv.raft.RaftNode;
import raftkv.storage.RaftStorage;
import raftkv.transport.Transport;

/**
 * One replica: Raft core + applier + KV state machine + request executor. The
 * same class runs in a real server (thread event loops, gRPC, files) and in
 * the simulator (virtual-time loops, simulated network, memory storage).
 */
public final class KvNode {

    public static final long DEFAULT_REQUEST_TIMEOUT_MS = 2000;

    private final RaftNode raft;
    private final Applier applier;
    private final KvStateMachine sm;
    private final RaftKvExecutor executor;

    public KvNode(RaftConfig cfg, EventLoop raftLoop, EventLoop applierLoop, Transport transport,
                  RaftStorage storage, long requestTimeoutMs, boolean readIndex) {
        this.sm = new KvStateMachine(!cfg.bugs.noDedupe, 0);
        this.applier = new Applier(applierLoop, sm, storage.snapshots());
        this.raft = new RaftNode(cfg, raftLoop, transport, storage, applier);
        this.executor = new RaftKvExecutor(raft, applier, sm, raftLoop, requestTimeoutMs, readIndex);
    }

    public void start() {
        raft.start();
    }

    public void stop() {
        raft.stop();
    }

    public RaftNode raft() {
        return raft;
    }

    public Applier applier() {
        return applier;
    }

    public KvStateMachine stateMachine() {
        return sm;
    }

    public RaftKvExecutor executor() {
        return executor;
    }
}
