package raftkv.transport;

import raftkv.proto.RaftMessage;

import java.util.function.Consumer;

/**
 * One node's view of the peer network. Messages are one-way and may be lost,
 * delayed, duplicated or reordered; Raft tolerates all of that. Implementations:
 * {@link GrpcTransport} for real clusters, {@link raftkv.transport.sim.SimNetwork}
 * endpoints for tests.
 */
public interface Transport extends AutoCloseable {

    /** Register the receiver for messages addressed to this node. Call once, before traffic. */
    void start(Consumer<RaftMessage> receiver);

    /** Best-effort, non-blocking send to {@code msg.getTo()}. */
    void send(RaftMessage msg);

    @Override
    void close();
}
