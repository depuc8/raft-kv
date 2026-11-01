package raftkv.transport;

import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import raftkv.proto.Empty;
import raftkv.proto.RaftMessage;
import raftkv.proto.RaftTransportServiceGrpc;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Raft messages over gRPC: each message is one unary {@code Send} call whose
 * reply carries nothing (Raft replies travel as their own messages). The
 * server side is a {@link BindableService} so it can share a port with the KV
 * service.
 */
public final class GrpcTransport implements Transport {

    private static final Empty EMPTY = Empty.getDefaultInstance();
    /** Cap on in-flight RPCs per peer so a dead peer cannot pile up unbounded work. */
    private static final int MAX_IN_FLIGHT = 256;

    private final int selfId;
    private final Map<Integer, ManagedChannel> channels = new HashMap<>();
    private final Map<Integer, RaftTransportServiceGrpc.RaftTransportServiceStub> stubs = new HashMap<>();
    private final Map<Integer, Semaphore> inFlight = new HashMap<>();
    private volatile Consumer<RaftMessage> receiver = m -> {};
    private final long rpcTimeoutMs;

    /** @param peers node id -> "host:port" of every other node */
    public GrpcTransport(int selfId, Map<Integer, String> peers, long rpcTimeoutMs) {
        this.selfId = selfId;
        this.rpcTimeoutMs = rpcTimeoutMs;
        peers.forEach((id, addr) -> {
            if (id != selfId) {
                ManagedChannel ch = NettyChannelBuilder.forTarget(addr).usePlaintext()
                        .maxInboundMessageSize(256 * 1024 * 1024).build();
                channels.put(id, ch);
                stubs.put(id, RaftTransportServiceGrpc.newStub(ch));
                inFlight.put(id, new Semaphore(MAX_IN_FLIGHT));
            }
        });
    }

    /** The service to register on this node's gRPC server. */
    public BindableService service() {
        return new RaftTransportServiceGrpc.RaftTransportServiceImplBase() {
            @Override
            public void send(RaftMessage request, StreamObserver<Empty> out) {
                out.onNext(EMPTY);
                out.onCompleted();
                receiver.accept(request);
            }
        };
    }

    @Override
    public void start(Consumer<RaftMessage> receiver) {
        this.receiver = receiver;
    }

    @Override
    public void send(RaftMessage msg) {
        var stub = stubs.get(msg.getTo());
        Semaphore permits = inFlight.get(msg.getTo());
        if (stub == null || !permits.tryAcquire()) {
            return; // unknown peer or peer is backed up: drop, Raft will retry
        }
        stub.withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS).send(msg, new StreamObserver<>() {
            @Override
            public void onNext(Empty value) {}

            @Override
            public void onError(Throwable t) {
                permits.release();
            }

            @Override
            public void onCompleted() {
                permits.release();
            }
        });
    }

    public int selfId() {
        return selfId;
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
    }
}
