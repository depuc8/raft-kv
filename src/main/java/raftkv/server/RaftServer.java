package raftkv.server;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import raftkv.kv.KvGrpcService;
import raftkv.kv.KvNode;
import raftkv.raft.RaftConfig;
import raftkv.raft.RaftNode;
import raftkv.raft.ThreadEventLoop;
import raftkv.storage.FileStorage;
import raftkv.storage.RaftStorage;
import raftkv.transport.GrpcTransport;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A real replica: one gRPC port serving both the KV API and Raft peer traffic,
 * a Raft event-loop thread, an applier thread and files in {@code dataDir}.
 */
public final class RaftServer implements AutoCloseable {

    public static final class Options {
        public int id;
        /** "host:port" of every member, indexed by node id. */
        public List<String> members = new ArrayList<>();
        public Path dataDir;
        public boolean fsync = true;
        public boolean readIndex = true;
        public long requestTimeoutMs = KvNode.DEFAULT_REQUEST_TIMEOUT_MS;
        public RaftConfig raft = new RaftConfig();
        /** Port to bind; defaults to the port in members[id]. */
        public int bindPort = -1;
    }

    private final Options opts;
    private final ThreadEventLoop raftLoop;
    private final ThreadEventLoop applyLoop;
    private final GrpcTransport transport;
    private final RaftStorage storage;
    private final KvNode node;
    private final Server server;

    public RaftServer(Options o) throws IOException {
        this.opts = o;
        RaftConfig cfg = o.raft.copy();
        cfg.id = o.id;
        List<Integer> ids = new ArrayList<>();
        Map<Integer, String> peers = new TreeMap<>();
        for (int i = 0; i < o.members.size(); i++) {
            ids.add(i);
            peers.put(i, o.members.get(i));
        }
        cfg.members = ids;
        raftLoop = new ThreadEventLoop("raft-" + o.id);
        applyLoop = new ThreadEventLoop("apply-" + o.id);
        transport = new GrpcTransport(o.id, peers, Math.max(200, cfg.electionTimeoutMaxMs));
        storage = FileStorage.open(o.dataDir, o.fsync);
        node = new KvNode(cfg, raftLoop, applyLoop, transport, storage, o.requestTimeoutMs, o.readIndex);
        int port = o.bindPort >= 0 ? o.bindPort : portOf(o.members.get(o.id));
        server = NettyServerBuilder.forPort(port)
                .maxInboundMessageSize(256 * 1024 * 1024)
                .addService(transport.service())
                .addService(new KvGrpcService(node.executor()))
                .build()
                .start();
        node.start();
    }

    static int portOf(String hostPort) {
        return Integer.parseInt(hostPort.substring(hostPort.lastIndexOf(':') + 1));
    }

    public RaftNode.Status status() {
        return node.raft().status();
    }

    public KvNode node() {
        return node;
    }

    public void transferLeadership(int target) {
        node.raft().transferLeadership(target);
    }

    /** Graceful stop. (A crash is simulated by killing the process.) */
    @Override
    public void close() {
        node.stop();
        server.shutdownNow();
        transport.close();
        raftLoop.close();
        applyLoop.close();
        try {
            Thread.sleep(20); // let in-flight loop tasks finish before closing files
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        storage.close();
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }
}
